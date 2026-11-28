"""Session zone for historical end times.

A naive datetime, and a calendar date (23:59:59 that day), is a time in the
configured Trader Workstation zone (``IB.TimezoneTWS``). When that setting is
empty, the host zone is used, which is the default documented on ``IB``.
An aware datetime keeps its instant. Strings and empty ends are sent unchanged.

The instant written to the socket is that session instant. These requests all
share the conversion: historical bars, historical schedules, historical ticks,
and historical news.
"""

import os
import struct
import time
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

import pytest

import ib_async as ibi

SESSION = "America/New_York"
CASH_CLOSE = datetime(2024, 1, 15, 16, 0, 0)
SESSION_DAY = date(2024, 1, 15)
HOSTS_OFF_SESSION = ("UTC", "Asia/Tokyo", "America/Los_Angeles")


class _Socket:
    def __init__(self):
        self.payloads: list[bytes] = []

    def write(self, data: bytes) -> None:
        self.payloads.append(data)

    def write_eof(self) -> None:
        return None

    def close(self) -> None:
        return None


@pytest.fixture
def host_zone():
    previous = os.environ.get("TZ")

    def _set(zone_name: str) -> None:
        os.environ["TZ"] = zone_name
        time.tzset()

    yield _set

    if previous is None:
        os.environ.pop("TZ", None)
    else:
        os.environ["TZ"] = previous
    time.tzset()


def _arm(ib: ibi.IB) -> _Socket:
    """Let the real client serialize a request without a brokerage socket."""
    sock = _Socket()
    ib.client._apiReady = True
    ib.client.connState = ib.client.CONNECTED
    ib.client.conn.transport = sock

    def complete(method_name: str) -> None:
        original = getattr(ib.client, method_name)

        def wrapped(*args, **kwargs):
            original(*args, **kwargs)
            req_id = args[0]
            future = ib.wrapper._futures.get(req_id)
            if future is not None and not future.done():
                future.set_result(ib.wrapper._results.get(req_id))

        setattr(ib.client, method_name, wrapped)

    complete("reqHistoricalData")
    complete("reqHistoricalTicks")
    complete("reqHistoricalNews")
    return sock


def _messages(sock: _Socket) -> list[list[str]]:
    decoded: list[list[str]] = []
    for payload in sock.payloads:
        size = struct.unpack(">I", payload[:4])[0]
        assert size == len(payload) - 4
        fields = payload[4:].decode().split("\0")
        if fields and fields[-1] == "":
            fields.pop()
        decoded.append(fields)
    return decoded


def _expected_instant(value: datetime | date, tws_zone: str) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(microsecond=0)
        clock = value.replace(microsecond=0)
    else:
        clock = datetime(value.year, value.month, value.day, 23, 59, 59)
    if tws_zone:
        zoned = clock.replace(tzinfo=ZoneInfo(tws_zone))
    else:
        zoned = clock.astimezone()
    return zoned.astimezone(timezone.utc).replace(microsecond=0)


def _instant_on_wire(raw: str, tws_zone: str) -> datetime:
    """Read an end time the way the historical request documents it.

    ``yyyymmdd HH:mm:ss`` with no zone is the TWS login zone. ``yyyymmdd
    HH:mm:ss <zone>`` uses that zone, including ``UTC``. ``yyyymmdd-HH:mm:ss``
    is the universal-time form.
    """
    if "-" in raw and " " not in raw:
        clock = datetime.strptime(raw, "%Y%m%d-%H:%M:%S")
        return clock.replace(tzinfo=timezone.utc)
    parts = raw.split(" ")
    if len(parts) < 2:
        raise AssertionError(f"unrecognized historical time {raw!r}")
    clock = datetime.strptime(parts[0] + parts[1], "%Y%m%d%H:%M:%S")
    if len(parts) == 2:
        if tws_zone:
            zoned = clock.replace(tzinfo=ZoneInfo(tws_zone))
        else:
            zoned = clock.astimezone()
        return zoned.astimezone(timezone.utc).replace(microsecond=0)
    zone_name = " ".join(parts[2:])
    if zone_name.upper() == "UTC":
        tz = timezone.utc
    else:
        tz = ZoneInfo(zone_name)
    return clock.replace(tzinfo=tz).astimezone(timezone.utc).replace(microsecond=0)


def _clock(instant: datetime, tws_zone: str) -> str:
    zone = ZoneInfo(tws_zone) if tws_zone else instant.tzinfo
    return instant.astimezone(zone).strftime("%Y-%m-%d %H:%M:%S %Z")


def _assert_session_instant(raw: str, value: datetime | date, tws_zone: str) -> None:
    actual = _instant_on_wire(raw, tws_zone)
    expected = _expected_instant(value, tws_zone)
    assert actual == expected, (
        f"sent {raw!r}, which is {_clock(actual, tws_zone)} in the session "
        f"zone; the request asked for {_clock(expected, tws_zone)}"
    )


def _one_message(sock: _Socket, message_id: str) -> list[str]:
    messages = _messages(sock)
    assert len(messages) == 1
    assert messages[0][0] == message_id
    assert "SPY" in messages[0] or message_id == "86"
    return messages[0]


def _field_before(fields: list[str], marker: str) -> str:
    return fields[fields.index(marker) - 1]


async def _bars(ib: ibi.IB, end) -> None:
    await ib.reqHistoricalDataAsync(
        ibi.Stock("SPY", "SMART", "USD"),
        end,
        "1 D",
        "30 mins",
        "TRADES",
        False,
    )


@pytest.mark.parametrize("host", HOSTS_OFF_SESSION)
async def test_historical_bars_naive_end_uses_tws_zone_not_host(host, host_zone):
    host_zone(host)
    ib = ibi.IB()
    ib.TimezoneTWS = SESSION
    sock = _arm(ib)

    await _bars(ib, CASH_CLOSE)

    end = _field_before(_one_message(sock, "20"), "30 mins")
    _assert_session_instant(end, CASH_CLOSE, SESSION)


@pytest.mark.parametrize("host", HOSTS_OFF_SESSION)
async def test_historical_bars_date_end_is_end_of_tws_day(host, host_zone):
    host_zone(host)
    ib = ibi.IB()
    ib.TimezoneTWS = SESSION
    sock = _arm(ib)

    await _bars(ib, SESSION_DAY)

    end = _field_before(_one_message(sock, "20"), "30 mins")
    _assert_session_instant(end, SESSION_DAY, SESSION)


async def test_historical_bars_timezone_setting_is_read_for_each_request(host_zone):
    host_zone("UTC")
    ib = ibi.IB()
    sock = _arm(ib)

    ib.TimezoneTWS = SESSION
    await _bars(ib, CASH_CLOSE)
    ib.TimezoneTWS = "Europe/London"
    await _bars(ib, CASH_CLOSE)

    messages = _messages(sock)
    assert len(messages) == 2
    first = _field_before(messages[0], "30 mins")
    second = _field_before(messages[1], "30 mins")
    _assert_session_instant(first, CASH_CLOSE, SESSION)
    _assert_session_instant(second, CASH_CLOSE, "Europe/London")


@pytest.mark.parametrize("host", HOSTS_OFF_SESSION)
async def test_historical_bars_aware_instant_is_preserved(host, host_zone):
    host_zone(host)
    ib = ibi.IB()
    ib.TimezoneTWS = SESSION
    sock = _arm(ib)
    close_in_new_york = CASH_CLOSE.replace(tzinfo=ZoneInfo(SESSION))
    close_in_utc = close_in_new_york.astimezone(timezone.utc)

    await _bars(ib, close_in_new_york)
    await _bars(ib, close_in_utc)

    messages = _messages(sock)
    assert len(messages) == 2
    for fields, value in (
        (messages[0], close_in_new_york),
        (messages[1], close_in_utc),
    ):
        _assert_session_instant(_field_before(fields, "30 mins"), value, SESSION)


async def test_historical_bars_string_and_empty_end_are_unmodified(host_zone):
    host_zone("Asia/Tokyo")
    ib = ibi.IB()
    ib.TimezoneTWS = SESSION
    sock = _arm(ib)
    literal = "20240115 16:00:00 America/New_York"

    await _bars(ib, literal)
    await _bars(ib, "")
    await _bars(ib, None)

    messages = _messages(sock)
    assert len(messages) == 3
    assert _field_before(messages[0], "30 mins") == literal
    assert _field_before(messages[1], "30 mins") == ""
    assert _field_before(messages[2], "30 mins") == ""


async def test_historical_bars_unset_tws_zone_uses_host_zone(host_zone):
    host_zone("Asia/Tokyo")
    ib = ibi.IB()
    ib.TimezoneTWS = ""
    sock = _arm(ib)

    await _bars(ib, CASH_CLOSE)
    await _bars(ib, SESSION_DAY)

    messages = _messages(sock)
    assert _field_before(messages[0], "30 mins")
    _assert_session_instant(_field_before(messages[0], "30 mins"), CASH_CLOSE, "")
    _assert_session_instant(_field_before(messages[1], "30 mins"), SESSION_DAY, "")


async def test_historical_bars_matching_host_and_tws_zone(host_zone):
    host_zone(SESSION)
    ib = ibi.IB()
    ib.TimezoneTWS = SESSION
    sock = _arm(ib)

    await _bars(ib, CASH_CLOSE)

    end = _field_before(_one_message(sock, "20"), "30 mins")
    _assert_session_instant(end, CASH_CLOSE, SESSION)


@pytest.mark.parametrize("host", HOSTS_OFF_SESSION)
async def test_historical_schedule_uses_tws_zone(host, host_zone):
    host_zone(host)
    ib = ibi.IB()
    ib.TimezoneTWS = SESSION
    sock = _arm(ib)
    contract = ibi.Stock("SPY", "SMART", "USD")

    ib.reqHistoricalScheduleAsync(contract, 3, CASH_CLOSE, True)
    ib.reqHistoricalScheduleAsync(contract, 3, SESSION_DAY, True)

    messages = _messages(sock)
    assert len(messages) == 2
    assert messages[0][0] == "20"
    _assert_session_instant(_field_before(messages[0], "1 day"), CASH_CLOSE, SESSION)
    _assert_session_instant(_field_before(messages[1], "1 day"), SESSION_DAY, SESSION)


@pytest.mark.parametrize("host", HOSTS_OFF_SESSION)
async def test_historical_ticks_bounds_use_tws_zone(host, host_zone):
    host_zone(host)
    ib = ibi.IB()
    ib.TimezoneTWS = SESSION
    sock = _arm(ib)
    contract = ibi.Stock("SPY", "SMART", "USD")
    opening = datetime(2024, 1, 15, 9, 30, 0)

    ib.reqHistoricalTicksAsync(contract, opening, "", 17, "TRADES", False, False)
    ib.reqHistoricalTicksAsync(contract, "", SESSION_DAY, 17, "TRADES", False, False)

    messages = _messages(sock)
    assert len(messages) == 2
    assert messages[0][0] == "96"
    start, end = _bounds_before(messages[0], "17")
    assert end == ""
    _assert_session_instant(start, opening, SESSION)
    start, end = _bounds_before(messages[1], "17")
    assert start == ""
    _assert_session_instant(end, SESSION_DAY, SESSION)


@pytest.mark.parametrize("host", HOSTS_OFF_SESSION)
async def test_historical_news_bounds_use_tws_zone(host, host_zone):
    host_zone(host)
    ib = ibi.IB()
    ib.TimezoneTWS = SESSION
    sock = _arm(ib)
    opening = datetime(2024, 1, 15, 9, 30, 0)

    await ib.reqHistoricalNewsAsync(756733, "BZ", opening, CASH_CLOSE, 13)

    fields = _one_message(sock, "86")
    start, end = _bounds_before(fields, "13")
    _assert_session_instant(start, opening, SESSION)
    _assert_session_instant(end, CASH_CLOSE, SESSION)


def _bounds_before(fields: list[str], marker: str) -> tuple[str, str]:
    index = fields.index(marker)
    return fields[index - 2], fields[index - 1]
