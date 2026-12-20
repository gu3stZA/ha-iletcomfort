"""Run the optional C3 subtype probes a dialect asks for in one poll (#348).

The dialect decides *what* to probe (``ProtocolAdapter.optional_probes``),
which probes exist (``probe_catalogue``) and which confirmed subtypes a poll
may reuse without asking again (``reusable_subtypes``). This runner owns the
rest, so the coordinator never names a dialect subtype:

- the session probe state (one ``ProbeState`` per probe, keyed by
  ``OptionalProbe.capability``): a first ``ApiError`` or invalid reply
  disables the probe for the session (AGENTS.md §4), a later error is
  transient. An error marked ``transient`` (a LAN link failure) disables an
  undecided probe only after ``TRANSIENT_PROBE_LIMIT`` failures in a row, so
  one glitch does not;
- the last valid reply per subtype, reused on a transient error and for a
  reusable subtype that this poll did not ask for;
- the subtypes asked for in the current poll, for the probe outcomes.

No Home Assistant import: client calls run asynchronously over the injected
``aiohttp`` client.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from .api import ApiError, AuthError, ITSStatus
from .protocols import OptionalProbe, ProbeOutcome, ProtocolAdapter

_LOGGER = logging.getLogger(__name__)

# Failures in a row, each marked ``transient``, before an undecided probe is
# disabled for the session. A subtype the unit never answers over the LAN
# still gets disabled; a single dropped connection does not.
TRANSIENT_PROBE_LIMIT = 3


@dataclass
class ProbeState:
    """Session-scoped state of an optional C3 subtype probe.

    ``supported`` is ``None`` until probed, ``True`` once a valid response is
    received, and ``False`` after the first ``ApiError`` (e.g. ``code=1214``),
    preventing repeated cloud rejections on unsupported firmwares.
    """

    supported: bool | None = None
    error: str | None = None

    @property
    def should_probe(self) -> bool:
        """Return True unless this probe has already been disabled."""
        return self.supported is not False

    def mark_supported(self) -> None:
        self.supported = True
        self.error = None

    def mark_unsupported(self, error: str) -> None:
        self.supported = False
        self.error = error

    def reset(self) -> None:
        self.supported = None
        self.error = None

    def as_dict(self) -> dict[str, Any]:
        return {"supported": self.supported, "error": self.error}


@dataclass(frozen=True)
class ProbeRound:
    """The result of the optional probes in one poll (#348).

    - ``raw_frames``: the poll's frames with every optional reply added (a
      fresh reply, the transient fallback, or a reused frame).
    - ``outcomes``: the session outcome of each probe in the dialect's
      ``probe_catalogue`` (``counter_source_decision`` input).
    - ``reused``: the subtypes taken from an earlier poll without asking
      again (``OverlayContext.reused_subtypes``).
    """

    raw_frames: dict[int, bytes]
    outcomes: dict[int, ProbeOutcome]
    reused: frozenset[int]


class OptionalProbeRunner:
    """Session probe state and the last valid reply of each optional subtype."""

    def __init__(
        self,
        specs: Iterable[OptionalProbe] | None = None,
        *,
        max_age: float | None = None,
    ) -> None:
        if specs is None:
            from .protocols import all_probe_specs

            specs = all_probe_specs()
        self._probes: dict[str, ProbeState] = {}
        self._diagnostics_keys: dict[str, str] = {}
        for spec in specs:
            self._probes[spec.capability] = ProbeState()
            self._diagnostics_keys[spec.capability] = spec.diagnostics_key
        # A retained reply older than ``max_age`` seconds is no longer reused:
        # its values go unknown until the subtype answers again. None keeps
        # retained replies indefinitely.
        self._max_age = max_age
        # time.monotonic() of each subtype's last valid reply.
        self.last_ok_at: dict[int, float] = {}
        # Last valid optional subtype bodies, retained as transient-error
        # fallback so a single cloud blip never drops telemetry to unknown or
        # resets TOTAL_INCREASING energy (#118).
        self.last_frames: dict[int, bytes] = {}
        # Optional subtypes the dialect asked for in the current poll (#314):
        # an undecided probe that is asked again differs from one not asked.
        self._requested: set[int] = set()
        # Transient failures in a row of each still undecided subtype.
        self._transient_failures: dict[int, int] = {}

    def probe(self, capability: str) -> ProbeState:
        """Return the session ``ProbeState`` for ``capability`` (KeyError if unknown)."""
        return self._probes[capability]

    def probes_as_dict(self) -> dict[str, dict[str, Any]]:
        """Return JSON-serializable probe diagnostics, keyed by ``diagnostics_key``."""
        return {
            self._diagnostics_keys[capability]: probe.as_dict()
            for capability, probe in self._probes.items()
        }

    def reset(self) -> None:
        """Forget every probe decision and reply (the dialect changed)."""
        self.last_frames.clear()
        self.last_ok_at.clear()
        self._requested.clear()
        self._transient_failures.clear()
        for probe in self._probes.values():
            probe.reset()

    def probe_state(self, spec: OptionalProbe) -> ProbeState:
        """Return the session ``ProbeState`` that ``spec`` names."""
        return self._probes[spec.capability]

    async def async_run(
        self,
        adapter: ProtocolAdapter,
        status: ITSStatus,
        raw_frames: Mapping[int, bytes],
        *,
        client: Any,
        appliance_code: str,
        regular_polling: bool,
        zone1_latched: bool,
    ) -> ProbeRound:
        """Run this poll's probes, then the reuse step; return the round.

        Units that reject a subtype on the initial probe (e.g. code=1214 on
        Rotenso) latch unsupported; transient errors after a subtype is
        confirmed retry on the next poll and reuse its last frame.

        A confirmed reusable subtype (ATW: 0x10 and its 0x0A run hours) that
        this poll did not ask for is reused from the last poll, as on a
        transient error, so the counters keep their polled value and never
        fall back to another source (#314). It is marked reused: the dialect
        then applies only its cumulative counters, never its live telemetry,
        which would hide this poll's fresh 0x02 values. The dialect returns no
        reusable subtype in phone app mode, which keeps the rule before #314.

        ``zone1_latched`` is passed to ``optional_probes`` (the KJRH-120L asks
        for 0x05 only on a unit with a Zone 1, #69).
        """
        frames = dict(raw_frames)
        self._requested = set()
        for spec in adapter.optional_probes(status, frames, zone1_latched=zone1_latched):
            self._requested.add(spec.subtype)
            if spec.requires is not None and spec.requires not in frames:
                continue
            await self._async_probe(spec, frames, client, appliance_code)

        reused: set[int] = set()
        catalogue = {spec.subtype: spec for spec in adapter.probe_catalogue}
        for subtype in adapter.reusable_subtypes(regular_polling=regular_polling):
            if (
                self.probe_state(catalogue[subtype]).supported is True
                and subtype not in frames
                and self._retained(subtype, catalogue[subtype].label) is not None
            ):
                frames[subtype] = self.last_frames[subtype]
                reused.add(subtype)

        return ProbeRound(
            raw_frames=frames,
            outcomes=self.outcomes(adapter),
            reused=frozenset(reused),
        )

    def outcomes(self, adapter: ProtocolAdapter) -> dict[int, ProbeOutcome]:
        """Return the session outcome of each probe the dialect can ask (#314)."""
        return {
            spec.subtype: ProbeOutcome(
                supported=self.probe_state(spec).supported,
                requested=spec.subtype in self._requested,
            )
            for spec in adapter.probe_catalogue
        }

    async def _async_probe(
        self,
        spec: OptionalProbe,
        raw_frames: dict[int, bytes],
        client: Any,
        appliance_code: str,
    ) -> bytes | None:
        """Probe one optional C3 subtype, disabling for the session on ApiError."""
        subtype, label, min_len = spec.subtype, spec.label, spec.min_len
        probe = self.probe_state(spec)
        if not probe.should_probe:
            return None
        try:
            body = await client.async_query_optional_probe(appliance_code, spec)
        except AuthError:
            raise
        except ApiError as err:
            failures = self._transient_failures.get(subtype, 0) + 1
            if (
                probe.supported is None
                and getattr(err, "transient", False) is True
                and failures < TRANSIENT_PROBE_LIMIT
            ):
                self._transient_failures[subtype] = failures
                _LOGGER.debug(
                    "Optional subtype 0x%02X %s transient error before any reply "
                    "(%d/%d, retrying next poll): %s",
                    subtype,
                    label,
                    failures,
                    TRANSIENT_PROBE_LIMIT,
                    err,
                )
            elif probe.supported is None:
                self._transient_failures.pop(subtype, None)
                probe.mark_unsupported(str(err))
                _LOGGER.info(
                    "Optional subtype 0x%02X %s not supported (%s); "
                    "disabling 0x%02X polling for this session",
                    subtype,
                    label,
                    err,
                    subtype,
                )
            else:
                _LOGGER.debug(
                    "Transient optional subtype 0x%02X %s ApiError (retrying next poll): %s",
                    subtype,
                    label,
                    err,
                )
        except Exception as err:
            _LOGGER.debug(
                "Optional subtype 0x%02X %s query failed: %s", subtype, label, err
            )
        else:
            if isinstance(body, (bytes, bytearray)) and len(body) >= min_len:
                probe.mark_supported()
                self._transient_failures.pop(subtype, None)
                raw = bytes(body)
                if spec.sanitize is not None:
                    # Before storage: the reply can hold the unit serial.
                    raw = spec.sanitize(raw)
                self.last_frames[subtype] = raw
                self.last_ok_at[subtype] = time.monotonic()
                raw_frames[subtype] = raw
                return raw
            reply_len = len(body) if isinstance(body, (bytes, bytearray)) else 0
            if probe.supported is None:
                # Before any valid reply, an invalid frame disables the probe
                # for the session, as an ApiError does (AGENTS.md §4). Without
                # this, a unit that always answers short would stay undecided
                # and hide its push energy counters all session (#314).
                probe.mark_unsupported(f"short/invalid reply ({reply_len} bytes)")
                _LOGGER.info(
                    "Optional subtype 0x%02X %s returned an invalid reply (%d bytes); "
                    "disabling 0x%02X polling for this session",
                    subtype,
                    label,
                    reply_len,
                    subtype,
                )
            else:
                _LOGGER.debug(
                    "Optional subtype 0x%02X %s returned short/invalid reply (%d bytes)",
                    subtype,
                    label,
                    reply_len,
                )
        if probe.supported is True:
            cached = self._retained(subtype, label)
            if cached is not None:
                raw_frames[subtype] = cached
                return cached
        return None

    def _retained(self, subtype: int, label: str) -> bytes | None:
        """Return the retained reply of ``subtype`` unless it is too old."""
        cached = self.last_frames.get(subtype)
        if cached is None:
            return None
        ok_at = self.last_ok_at.get(subtype)
        if (
            self._max_age is not None
            and ok_at is not None
            and time.monotonic() - ok_at > self._max_age
        ):
            _LOGGER.warning(
                "Optional subtype 0x%02X %s has not answered for over %d minutes; "
                "its values are now unknown",
                subtype,
                label,
                self._max_age // 60,
            )
            del self.last_frames[subtype]
            return None
        return cached
