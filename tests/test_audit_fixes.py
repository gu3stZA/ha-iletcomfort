"""Security and robustness fixes from the 2026-11 audit."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import time
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.helpers.update_coordinator import UpdateFailed

from custom_components.iletcomfort.api import ApiError, ITSSensors, ITSStatus
from custom_components.iletcomfort.cloud import DollinCloudClient
from custom_components.iletcomfort.const import CONF_LOCAL_HOST, DOMAIN
from custom_components.iletcomfort.coordinator import (
    STALE_AFTER_SECONDS,
    ILetComfortCoordinator,
)
from custom_components.iletcomfort.diagnostics import async_get_config_entry_diagnostics
from custom_components.iletcomfort.local import LocalTransport

from tests.test_local import (
    DEVICE_ID,
    KEY,
    LAN_SENSORS,
    LAN_STATUS,
    LOCAL_OPTIONS,
    SENSORS_QUERY,
    STATUS_QUERY,
    TOKEN,
    FakeLAN,
    _entry,
)
from tests.snapshot_helpers import make_state


@pytest.fixture
def fake_lan():
    FakeLAN.instances = []
    FakeLAN.replies = []
    with patch("msmart.lan.LAN", FakeLAN):
        yield FakeLAN


# --- LAN polls run on the event loop --------------------------------------------


async def test_local_poll_never_uses_the_executor(hass: HomeAssistant, fake_lan):
    """A LAN poll must not hold one of Home Assistant's executor threads."""
    entry = _entry(LOCAL_OPTIONS)
    entry.add_to_hass(hass)
    coord = ILetComfortCoordinator(hass, entry)
    coord._ensure_appliance_meta = AsyncMock()
    fake_lan.replies = [[LAN_STATUS], [LAN_SENSORS]]

    with (
        patch.object(hass, "async_add_executor_job", side_effect=AssertionError("executor used")),
        patch("custom_components.iletcomfort.coordinator.asyncio.sleep", new=AsyncMock()),
    ):
        state = await coord._poll()

    assert fake_lan.instances[0].sent == [STATUS_QUERY, SENSORS_QUERY]
    # Decoded from the LAN replies (test below: identical to the blocking path).
    assert state.status.raw_body and state.sensors.raw_body


async def test_async_and_blocking_local_queries_decode_identically(hass: HomeAssistant, fake_lan):
    entry = _entry(LOCAL_OPTIONS)
    entry.add_to_hass(hass)
    coord = ILetComfortCoordinator(hass, entry)
    fake_lan.replies = [[LAN_STATUS], [LAN_STATUS], [LAN_SENSORS], [LAN_SENSORS]]
    a_status = await coord.client.async_query_status("171000AU")
    b_status = await hass.async_add_executor_job(coord.client.query_status, str(DEVICE_ID), "171000AU")
    a_sensors = await coord.client.async_query_sensors("171000AU")
    b_sensors = await hass.async_add_executor_job(coord.client.query_sensors, str(DEVICE_ID), "171000AU")
    assert a_status == b_status
    assert a_sensors == b_sensors


async def test_async_local_send_rejects_bad_hex_and_times_out(hass: HomeAssistant, fake_lan):
    transport = LocalTransport(hass.loop, "10.0.0.5", 6444, DEVICE_ID, TOKEN, KEY, timeout=0.05)
    with pytest.raises(ApiError, match="Invalid command hex"):
        await transport.async_send_hex_command("zz")

    async def hang(_frame):
        await asyncio.sleep(60)

    transport._lan = object()  # skip connect
    with patch.object(transport, "async_send", side_effect=hang):
        transport._timeout = -4.9  # overall deadline: timeout + 5 = 0.1 s
        with pytest.raises(ApiError, match="timed out"):
            await transport.async_send_hex_command(STATUS_QUERY.hex())


async def test_async_queries_need_local_mode(hass: HomeAssistant):
    entry = _entry()
    entry.add_to_hass(hass)
    coord = ILetComfortCoordinator(hass, entry)
    with pytest.raises(RuntimeError, match="local"):
        await coord.client.async_query_status()


# --- stale streams --------------------------------------------------------------


def _cloud_coordinator(hass: HomeAssistant):
    entry = _entry()
    entry.add_to_hass(hass)
    with patch("custom_components.iletcomfort.coordinator.ILetComfortClient") as cls:
        coord = ILetComfortCoordinator(hass, entry)
    coord._ensure_appliance_meta = AsyncMock()
    return coord, cls.return_value


async def test_one_failing_stream_serves_cache_within_the_grace_period(hass: HomeAssistant):
    coord, client = _cloud_coordinator(hass)
    coord.data = make_state(ITSStatus(mode=1), ITSSensors(), sn8=coord.sn8)
    client.query_status.return_value = ITSStatus(mode=1)
    client.query_sensors.side_effect = ApiError("down")
    coord._sensors_ok_at = time.monotonic() - 60
    with patch("custom_components.iletcomfort.coordinator.asyncio.sleep", new=AsyncMock()):
        state = await coord._async_update_data()
    assert state is not None


async def test_one_failing_stream_goes_unavailable_after_the_grace_period(hass: HomeAssistant):
    """Status keeps working; only sensors fail. Old sensor values must not
    be presented as current forever."""
    coord, client = _cloud_coordinator(hass)
    coord.data = make_state(ITSStatus(mode=1), ITSSensors(), sn8=coord.sn8)
    client.query_status.return_value = ITSStatus(mode=1)
    client.query_sensors.side_effect = ApiError("down")
    coord._sensors_ok_at = time.monotonic() - STALE_AFTER_SECONDS - 1
    with (
        patch("custom_components.iletcomfort.coordinator.asyncio.sleep", new=AsyncMock()),
        pytest.raises(UpdateFailed, match="sensors"),
    ):
        await coord._async_update_data()


async def test_stream_recovers_when_it_reports_again(hass: HomeAssistant):
    coord, client = _cloud_coordinator(hass)
    coord.data = make_state(ITSStatus(mode=1), ITSSensors(), sn8=coord.sn8)
    coord._sensors_ok_at = time.monotonic() - STALE_AFTER_SECONDS - 1
    client.query_status.return_value = ITSStatus(mode=1)
    client.query_sensors.return_value = ITSSensors()
    with patch("custom_components.iletcomfort.coordinator.asyncio.sleep", new=AsyncMock()):
        await coord._async_update_data()
    assert coord.stale_streams() == []


async def test_whole_poll_failure_with_stale_cache_is_unavailable(hass: HomeAssistant):
    coord, _client = _cloud_coordinator(hass)
    coord.data = make_state(ITSStatus(mode=1), ITSSensors(), sn8=coord.sn8)
    coord._status_ok_at = time.monotonic() - STALE_AFTER_SECONDS - 1
    with (
        patch.object(coord, "_poll", side_effect=RuntimeError("boom")),
        pytest.raises(UpdateFailed, match="status"),
    ):
        await coord._async_update_data()


# --- token cache ----------------------------------------------------------------


def test_token_cache_is_private_and_replaced_atomically(tmp_path: Path):
    path = tmp_path / "iletcomfort_token_x"
    path.write_text('{"other": 1}')
    os.chmod(path, 0o644)
    client = DollinCloudClient()
    client._access_token = "tok"
    client.save_token(path)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    data = json.loads(path.read_text())
    assert data["access_token"] == "tok" and data["other"] == 1
    assert [p.name for p in tmp_path.iterdir()] == [path.name], "no temp file left"


def test_token_cache_failed_write_keeps_the_old_file(tmp_path: Path):
    path = tmp_path / "iletcomfort_token_x"
    path.write_text('{"access_token": "old"}')
    client = DollinCloudClient()
    client._access_token = "new"
    with patch("custom_components.iletcomfort.cloud.os.replace", side_effect=OSError("disk")):
        with pytest.raises(OSError):
            client.save_token(path)
    assert json.loads(path.read_text())["access_token"] == "old"
    assert [p.name for p in tmp_path.iterdir()] == [path.name]


# --- diagnostics ----------------------------------------------------------------


async def test_diagnostics_redact_the_lan_address(hass: HomeAssistant):
    entry = _entry(LOCAL_OPTIONS)
    entry.add_to_hass(hass)
    coord = ILetComfortCoordinator(hass, entry)
    coord.data = make_state(ITSStatus(mode=1), ITSSensors(), sn8=coord.sn8)
    hass.data.setdefault(DOMAIN, {})[entry.entry_id] = coord
    result = await async_get_config_entry_diagnostics(hass, entry)
    assert result["entry"]["options"][CONF_LOCAL_HOST] == "**REDACTED**"
    assert "10.0.0.5" not in json.dumps(result)
    await coord.local_transport.async_close()


# --- review follow-ups ------------------------------------------------------------


async def test_retained_atw_subtype_is_reused_only_within_the_grace_period(hass: HomeAssistant):
    from custom_components.iletcomfort.capabilities import ProbeState

    coord, _client = _cloud_coordinator(hass)
    probe = ProbeState()
    good = bytes(range(40))
    calls = {"n": 0}

    def fetcher(_code):
        calls["n"] += 1
        if calls["n"] == 1:
            return good
        raise ApiError("transient")

    async def probe_once():
        frames: dict[int, bytes] = {}
        body = await coord._async_probe_atw_subtype(
            label="unit parameters", subtype=0x10, min_len=10, probe=probe,
            fetcher=fetcher, raw_frames=frames,
        )
        return body, frames

    assert (await probe_once())[0] == good
    body, frames = await probe_once()
    assert body == good and frames[0x10] == good, "recent: last good body reused"
    coord._atw_subtype_ok_at[0x10] = time.monotonic() - STALE_AFTER_SECONDS - 1
    body, frames = await probe_once()
    assert body is None and 0x10 not in frames, "too old: values go unknown"
    assert probe.supported is True, "still probed next poll"


def test_an_existing_world_readable_token_cache_is_tightened_on_load(tmp_path: Path):
    path = tmp_path / "iletcomfort_token_x"
    path.write_text('{"access_token": "old"}')
    os.chmod(path, 0o644)
    assert DollinCloudClient().load_token(path) is True
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


async def test_push_status_keeps_the_status_stream_fresh(hass: HomeAssistant):
    """Phone-app mode has no polling; a pushed status counts as fresh."""
    coord, _client = _cloud_coordinator(hass)
    coord.data = make_state(ITSStatus(mode=1), ITSSensors(), sn8=coord.sn8)
    coord._status_ok_at = time.monotonic() - STALE_AFTER_SECONDS - 1
    coord._apply_push_status(ITSStatus(mode=1))
    assert "status" not in coord.stale_streams()
    coord._cancel_push_status_watchdog()
