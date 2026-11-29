"""Execution reports whose clock has no zone must not be read in the host zone.

Gateway execution times often arrive as a calendar date and clock time with
no zone suffix (``YYYYMMDD  HH:MM:SS`` and the other unzoned forms
``parseIBDatetime`` accepts). ``IB.TimezoneTWS`` defaults to empty, so
``Decoder.execDetails`` leaves the parsed value naive. ``datetime.astimezone``
then treats that naive value as host-local time and converts it into the
display timezone (UTC unless the caller overrides it).

These tests are the spec for the fix:

* An unzoned execution timestamp with an empty ``TimezoneTWS`` must not be
  published. Publishing includes the ``fills`` map, the trade log, a live
  ``execDetailsEvent``, and a historical ``reqExecutions`` result. A fill
  recorded before the report is refused is still a failure.
* When ``TimezoneTWS`` is set, that zone is attached first and only then
  converted to the display timezone. The host zone must not change the
  instant.
* A zone suffix on the timestamp wins over both the host zone and
  ``TimezoneTWS``.

``util.formatIBDatetime`` also calls ``astimezone`` on a naive datetime, but
it formats outbound request times the caller supplies. Historical bars, head
timestamps, and historical news keep the ``parseIBDatetime`` result and do
not call ``astimezone``, so they are not part of this shift.
"""

import os
import struct
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from ib_async.contract import Contract
from ib_async.ib import IB
from ib_async.objects import IBDefaults
from ib_async.order import Trade

HOST_ZONES = ["UTC", "America/Los_Angeles"]
UNZONED_TIMES = [
    "20241115  14:30:00",
    "20241115 14:30:00",
    "2024-11-15 14:30:00.0",
]
SERVER_VERSIONS = [177, 178]
TWS_ZONE = "America/New_York"
CLOCK = datetime(2024, 11, 15, 14, 30)
PERM_ID = 1001
CON_ID = 265598


@pytest.fixture
def host_zone(request):
    """Point the process zone at the host zone the report is misread as."""
    previous = os.environ.get("TZ")
    os.environ["TZ"] = request.param
    time.tzset()
    yield request.param
    if previous is None:
        os.environ.pop("TZ", None)
    else:
        os.environ["TZ"] = previous
    time.tzset()


def _frame(fields: list[str]) -> bytes:
    payload = ("\0".join(fields) + "\0").encode()
    return struct.pack(">I", len(payload)) + payload


def _execution_fields(
    req_id: int, exec_id: str, time_str: str, server_version: int
) -> list[str]:
    fields = [
        "11",
        str(req_id),
        "10",
        str(CON_ID),
        "AAPL",
        "STK",
        "",
        "0",
        "",
        "",
        "SMART",
        "USD",
        "AAPL",
        "NMS",
        exec_id,
        time_str,
        "DU123456",
        "NASDAQ",
        "BOT",
        "100",
        "190.5",
        str(PERM_ID),
        "1",
        "0",
        "100",
        "190.5",
        "",
        "",
        "0",
        "",
        "1",
    ]
    if server_version >= 178:
        fields.append("0")
    return fields


def _deliver(ib: IB, fields: list[str], server_version: int) -> None:
    # Same post-handshake state Client._onSocketHasData uses after the
    # version message: server version is known and the frame is interpreted.
    ib.client._serverVersion = server_version
    ib.client.decoder.serverVersion = server_version
    ib.client._data = b""
    ib.client._onSocketHasData(_frame(fields))


def _attach_trade(ib: IB) -> Trade:
    trade = Trade(
        contract=Contract(
            secType="STK",
            conId=CON_ID,
            symbol="AAPL",
            exchange="SMART",
            currency="USD",
        )
    )
    ib.wrapper.permId2Trade[PERM_ID] = trade
    return trade


def _open_session(display_zone: str, historical: bool) -> tuple[IB, Trade, list, int]:
    ib = IB(defaults=IBDefaults(timezone=ZoneInfo(display_zone)))
    ib.TimezoneTWS = ""
    trade = _attach_trade(ib)
    seen: list = []
    ib.execDetailsEvent += lambda trade, fill: seen.append((trade, fill))
    req_id = 42
    if historical:
        ib.wrapper.startReq(req_id)
    return ib, trade, seen, req_id


def _instant(zone: str, display_zone: str) -> datetime:
    return CLOCK.replace(tzinfo=ZoneInfo(zone)).astimezone(ZoneInfo(display_zone))


def _host_reading(display_zone: str) -> datetime:
    """What astimezone does with the naive gateway clock in the process zone."""
    return CLOCK.astimezone(ZoneInfo(display_zone))


@pytest.mark.parametrize("host_zone", HOST_ZONES, indirect=True)
@pytest.mark.parametrize("historical", [False, True], ids=["live", "historical"])
@pytest.mark.parametrize("time_str", UNZONED_TIMES)
@pytest.mark.parametrize("server_version", SERVER_VERSIONS)
def test_unzoned_execution_without_tws_zone_is_not_published(
    host_zone, historical, time_str, server_version
):
    """Empty TimezoneTWS must not turn the gateway clock into host-local time."""
    display_zone = "UTC"
    ib, trade, seen, req_id = _open_session(display_zone, historical)
    _deliver(
        ib,
        _execution_fields(req_id, "exec-unzoned", time_str, server_version),
        server_version,
    )

    fill = ib.wrapper.fills.get("exec-unzoned")
    host_shifted = _host_reading(display_zone)
    if fill is not None:
        log_time = trade.log[-1].time if trade.log else None
        raise AssertionError(
            f"host {host_zone} published execution.time {fill.execution.time!r} "
            f"fill.time {fill.time!r} trade-log time {log_time!r} "
            f"(host reading of the naive clock is {host_shifted!r}) "
            f"from {time_str!r}"
        )
    assert trade.log == []
    assert trade.fills == []
    assert seen == []
    if historical:
        assert ib.wrapper._results[req_id] == []


@pytest.mark.parametrize("historical", [False, True], ids=["live", "historical"])
@pytest.mark.parametrize("time_str", UNZONED_TIMES)
@pytest.mark.parametrize("server_version", SERVER_VERSIONS)
@pytest.mark.parametrize("host_zone", ["America/Los_Angeles"], indirect=True)
def test_unzoned_execution_uses_configured_tws_zone(
    host_zone, historical, time_str, server_version
):
    """A configured TWS zone is the source zone, on either report path."""
    display_zone = "UTC"
    ib, trade, _seen, req_id = _open_session(display_zone, historical)
    ib.TimezoneTWS = TWS_ZONE
    _deliver(
        ib,
        _execution_fields(req_id, "exec-tws", time_str, server_version),
        server_version,
    )

    expected = _instant(TWS_ZONE, display_zone)
    host_shifted = _host_reading(display_zone)
    assert expected != host_shifted

    fill = ib.wrapper.fills["exec-tws"]
    assert fill.execution.time == expected
    assert fill.execution.time != host_shifted
    assert trade.fills == [fill]
    if historical:
        assert fill.time == expected
        assert trade.log[-1].time == expected
        assert ib.wrapper._results[req_id] == [fill]
    else:
        assert fill.time == ib.wrapper.lastTime
        assert fill.time != expected


@pytest.mark.parametrize("historical", [False, True], ids=["live", "historical"])
@pytest.mark.parametrize("host_zone", ["America/Los_Angeles"], indirect=True)
def test_configured_tws_zone_converts_into_display_zone(host_zone, historical):
    """Display timezone is the conversion target after the TWS zone is attached."""
    display_zone = "Asia/Tokyo"
    ib, trade, _seen, req_id = _open_session(display_zone, historical)
    ib.TimezoneTWS = TWS_ZONE
    _deliver(
        ib,
        _execution_fields(req_id, "exec-display", "20241115  14:30:00", 178),
        178,
    )

    expected = _instant(TWS_ZONE, display_zone)
    host_shifted = _host_reading(display_zone)
    assert expected != host_shifted
    fill = ib.wrapper.fills["exec-display"]
    assert fill.execution.time == expected
    assert fill.execution.time != host_shifted
    if historical:
        assert fill.time == expected
        assert trade.log[-1].time == expected


@pytest.mark.parametrize("historical", [False, True], ids=["live", "historical"])
@pytest.mark.parametrize("host_zone", ["America/Los_Angeles"], indirect=True)
def test_zone_suffix_overrides_host_and_empty_tws_setting(host_zone, historical):
    """A zone on the timestamp is used even when TimezoneTWS is left empty."""
    display_zone = "UTC"
    ib, _trade, _seen, req_id = _open_session(display_zone, historical)
    assert ib.TimezoneTWS == ""
    _deliver(
        ib,
        _execution_fields(
            req_id,
            "exec-suffix",
            "20241115 14:30:00 America/New_York",
            178,
        ),
        178,
    )

    expected = _instant(TWS_ZONE, display_zone)
    host_shifted = _host_reading(display_zone)
    assert expected != host_shifted
    fill = ib.wrapper.fills["exec-suffix"]
    assert fill.execution.time == expected
    assert fill.execution.time != host_shifted


@pytest.mark.parametrize("historical", [False, True], ids=["live", "historical"])
@pytest.mark.parametrize("host_zone", ["America/Los_Angeles"], indirect=True)
def test_zone_suffix_overrides_a_different_tws_setting(host_zone, historical):
    """An explicit suffix is not replaced by TimezoneTWS."""
    display_zone = "UTC"
    ib, _trade, _seen, req_id = _open_session(display_zone, historical)
    ib.TimezoneTWS = "Europe/London"
    _deliver(
        ib,
        _execution_fields(
            req_id,
            "exec-suffix-wins",
            "20241115 14:30:00 America/New_York",
            178,
        ),
        178,
    )

    fill = ib.wrapper.fills["exec-suffix-wins"]
    assert fill.execution.time == _instant(TWS_ZONE, display_zone)
    assert fill.execution.time != _instant("Europe/London", display_zone)
