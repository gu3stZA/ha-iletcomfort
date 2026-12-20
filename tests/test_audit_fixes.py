"""Security and robustness fixes from the 2026-11 audit."""

from __future__ import annotations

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
from tests.snapshot_helpers import make_state
from tests.test_local import (
    LOCAL_OPTIONS,
    _entry,
)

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
    client.async_query_status = AsyncMock(return_value=ITSStatus(mode=1))
    client.async_query_sensors = AsyncMock(side_effect=ApiError("down"))
    coord._sensors_ok_at = time.monotonic() - 60
    with patch("custom_components.iletcomfort.coordinator.asyncio.sleep", new=AsyncMock()):
        state = await coord._async_update_data()
    assert state is not None


async def test_one_failing_stream_goes_unavailable_after_the_grace_period(hass: HomeAssistant):
    """Status keeps working; only sensors fail. Old sensor values must not
    be presented as current forever."""
    coord, client = _cloud_coordinator(hass)
    coord.data = make_state(ITSStatus(mode=1), ITSSensors(), sn8=coord.sn8)
    client.async_query_status = AsyncMock(return_value=ITSStatus(mode=1))
    client.async_query_sensors = AsyncMock(side_effect=ApiError("down"))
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
    client.async_query_status = AsyncMock(return_value=ITSStatus(mode=1))
    client.async_query_sensors = AsyncMock(return_value=ITSSensors())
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
    with patch("custom_components.iletcomfort.session.os.replace", side_effect=OSError("disk")):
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
    from custom_components.iletcomfort.protocols import get_adapter

    coord, _client = _cloud_coordinator(hass)
    runner = coord.probe_runner
    spec = next(p for p in get_adapter("171H120F").probe_catalogue if p.subtype == 0x10)
    good = bytes([0x10]) + bytes(range(1, max(spec.min_len, 64)))
    calls = {"n": 0}

    class _Client:
        def __getattr__(self, _name):
            async def fetcher(*_args):
                calls["n"] += 1
                if calls["n"] == 1:
                    return good
                raise ApiError("transient")
            return fetcher

    async def probe_once():
        frames: dict[int, bytes] = {}
        body = await runner._async_probe(spec, frames, _Client(), "123")
        return body, frames

    first, _ = await probe_once()
    assert first is not None
    body, frames = await probe_once()
    assert body == first and frames[0x10] == first, "recent: last good body reused"
    runner.last_ok_at[0x10] = time.monotonic() - STALE_AFTER_SECONDS - 1
    body, frames = await probe_once()
    assert body is None and 0x10 not in frames, "too old: values go unknown"
    assert runner.probe_state(spec).supported is True, "still probed next poll"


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
    coord.push_supervisor.handle_status(ITSStatus(mode=1))
    assert "status" not in coord.stale_streams()
    coord.push_supervisor.cancel_status_watchdog()
