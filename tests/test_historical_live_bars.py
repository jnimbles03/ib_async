"""Keep-up-to-date historical bars must accept a live bar when the seed is empty.

``reqHistoricalDataAsync(..., keepUpToDate=True)`` registers the returned
``BarDataList`` before the broker answers. A window with no trades completes
as a historical message whose bar count is zero, leaving that same list
empty and still subscribed. Later ``historicalDataUpdate`` messages are the
live bars for that subscription.

``reqHistoricalData`` is the blocking wrapper around ``reqHistoricalDataAsync``
and is not called here: ``util.run`` cannot nest a loop that is already
running. Both entry points share ``Wrapper.historicalDataUpdate``.
"""

import asyncio
import struct
from datetime import datetime

import pytest

import ib_async as ibi

pytestmark = pytest.mark.asyncio

SESSION = datetime(2024, 11, 28, 9, 30, 0)
NEXT_MINUTE = datetime(2024, 11, 28, 9, 31, 0)


class RecordingTransport:
    """Stand-in for the asyncio transport write side. Reads go through Client."""

    def __init__(self):
        self.chunks: list[bytes] = []

    def write(self, data: bytes):
        self.chunks.append(data)

    def write_eof(self):
        pass

    def close(self):
        pass


def frame(payload: str) -> bytes:
    raw = payload.encode()
    return struct.pack(">I", len(raw)) + raw


def deliver(ib: ibi.IB, payload: str):
    """Feed one length-prefixed broker message through the socket reader."""
    ib.client._onSocketHasData(frame(payload))


def deliver_split(ib: ibi.IB, payload: str):
    """Feed one message in two socket reads so the length prefix is reassembled."""
    raw = frame(payload)
    split_at = len(raw) // 2
    ib.client._onSocketHasData(raw[:split_at])
    ib.client._onSocketHasData(raw[split_at:])


def sent_fields(ib: ibi.IB) -> list[list[str]]:
    data = b"".join(ib.client.conn.transport.chunks)
    messages = []
    while len(data) >= 4:
        msg_end = 4 + struct.unpack(">I", data[:4])[0]
        if len(data) < msg_end:
            break
        fields = data[4:msg_end].decode().split("\0")
        fields.pop()
        messages.append(fields)
        data = data[msg_end:]
    return messages


def historical_request(ib: ibi.IB) -> list[str]:
    requests = [fields for fields in sent_fields(ib) if fields and fields[0] == "20"]
    assert len(requests) == 1
    return requests[0]


def history_message(req_id: str, bars: list[tuple]) -> str:
    """Message id 17, as decoded by Decoder.historicalData."""
    parts = ["17", req_id, "20241128 09:00:00", "20241128 09:30:00", str(len(bars))]
    for date, open_, high, low, close, volume, average, count in bars:
        parts += [
            date,
            str(open_),
            str(high),
            str(low),
            str(close),
            str(volume),
            str(average),
            str(count),
        ]
    return "\0".join(parts) + "\0"


def update_message(
    req_id: str,
    date: str,
    open_: float,
    high: float,
    low: float,
    close: float,
    volume: float,
    average: float,
    count: int,
) -> str:
    """Message id 90, field order from Decoder.historicalDataUpdate."""
    parts = [
        "90",
        req_id,
        str(count),
        date,
        str(open_),
        str(close),
        str(high),
        str(low),
        str(average),
        str(volume),
    ]
    return "\0".join(parts) + "\0"


async def connected_ib() -> ibi.IB:
    ib = ibi.IB()
    # Handshake is the two-field server greeting, then the two messages
    # Client._onSocketHasData requires before isReady() is true.
    deliver(ib, "178\0" + "20241128 09:00:00\0")
    deliver(ib, "9\0" + "1\0" + "1\0")
    deliver(ib, "15\0" + "1\0" + "DU123456\0")
    assert ib.client.isReady()
    ib.client.conn.transport = RecordingTransport()
    return ib


async def request_history(ib: ibi.IB, keep_up_to_date: bool, bars: list[tuple]):
    task = asyncio_request(ib, keep_up_to_date)
    for _ in range(5):
        await asyncio_sleep()
        if ib.wrapper._futures:
            break
    else:
        raise AssertionError("historical request was not registered")

    request = historical_request(ib)
    req_id = request[1]
    # Contract fields are expanded by the null delimiter, so keepUpToDate
    # sits after formatDate. See Client.reqHistoricalData.
    assert request[0] == "20"
    assert request[3] == "SPY"
    assert request[16] == "1 min"
    assert request[17] == "60 S"
    assert request[19] == "TRADES"
    assert request[21] == ("1" if keep_up_to_date else "0")
    registered = ib.wrapper._results[int(req_id)]
    deliver(ib, history_message(req_id, bars))
    result = await task
    assert result is registered
    assert result.reqId == int(req_id)
    return result


def asyncio_request(ib: ibi.IB, keep_up_to_date: bool):
    return asyncio.create_task(
        ib.reqHistoricalDataAsync(
            ibi.Stock("SPY", "SMART", "USD"),
            endDateTime="",
            durationStr="60 S",
            barSizeSetting="1 min",
            whatToShow="TRADES",
            useRTH=True,
            formatDate=1,
            keepUpToDate=keep_up_to_date,
            timeout=5,
        )
    )


async def asyncio_sleep():
    await asyncio.sleep(0)


def record_updates(ib: ibi.IB, bars: ibi.BarDataList):
    seen = []

    def on_ib(series, has_new_bar):
        seen.append(("ib", series, has_new_bar, snapshot(series)))

    def on_bars(series, has_new_bar):
        seen.append(("bars", series, has_new_bar, snapshot(series)))

    ib.barUpdateEvent.connect(on_ib, keep_ref=True)
    bars.updateEvent.connect(on_bars, keep_ref=True)
    return seen


def snapshot(series):
    return [
        (bar.date, bar.open, bar.high, bar.low, bar.close, bar.volume, bar.barCount)
        for bar in series
    ]


async def test_empty_history_keeps_later_live_bars():
    ib = await connected_ib()
    bars = await request_history(ib, keep_up_to_date=True, bars=[])
    assert len(bars) == 0
    assert ib.wrapper.reqId2Subscriber[bars.reqId] is bars

    updates = record_updates(ib, bars)
    req_id = str(bars.reqId)

    # First socket read is short of a full frame, so nothing is applied yet.
    partial = frame(
        update_message(req_id, "20241128 09:30:00", 100, 101, 99, 100.5, 10, 100.25, 3)
    )
    ib.client._onSocketHasData(partial[:4])
    assert len(bars) == 0
    assert updates == []
    ib.client._onSocketHasData(partial[4:])

    assert len(bars) == 1
    assert bars[0].date == SESSION
    assert bars[0].open == 100
    assert bars[0].high == 101
    assert bars[0].low == 99
    assert bars[0].close == 100.5
    assert bars[0].volume == 10
    assert bars[0].average == 100.25
    assert bars[0].barCount == 3
    assert updates == [
        ("ib", bars, True, snapshot(bars)),
        ("bars", bars, True, snapshot(bars)),
    ]

    # Same minute: the broker revises the forming bar in place.
    deliver(
        ib,
        update_message(req_id, "20241128 09:30:00", 100, 102, 99, 101.25, 40, 100.8, 8),
    )
    assert len(bars) == 1
    assert bars[0].date == SESSION
    assert bars[0].close == 101.25
    assert bars[0].high == 102
    assert bars[0].volume == 40
    assert bars[0].average == 100.8
    assert bars[0].barCount == 8
    assert [item[2] for item in updates] == [True, True, False, False]

    # Next minute is a new bar on the same series.
    deliver_split(
        ib,
        update_message(req_id, "20241128 09:31:00", 101.25, 103, 101, 102, 5, 101.7, 1),
    )
    assert [bar.date for bar in bars] == [SESSION, NEXT_MINUTE]
    assert bars[-1].close == 102
    assert bars[-1].volume == 5
    assert bars[-1].barCount == 1
    assert [item[2] for item in updates] == [True, True, False, False, True, True]
    assert all(item[1] is bars for item in updates)

    before = snapshot(bars)
    event_count = len(updates)
    deliver(
        ib,
        update_message(req_id, "20241128 09:29:00", 1, 1, 1, 1, 1, 1, 1),
    )
    assert snapshot(bars) == before
    assert len(updates) == event_count

    deliver(
        ib,
        update_message(req_id, "20241128 09:31:00", 101.25, 103, 101, 102, 5, 101.7, 1),
    )
    assert snapshot(bars) == before
    assert len(updates) == event_count
    assert ib.wrapper.reqId2Subscriber[bars.reqId] is bars


async def test_non_empty_history_still_accepts_live_bars():
    ib = await connected_ib()
    seed = ("20241128 09:30:00", 100, 101, 99, 100.5, 10, 100.25, 3)
    bars = await request_history(ib, keep_up_to_date=True, bars=[seed])
    assert len(bars) == 1
    assert bars[0].date == SESSION
    assert bars[0].close == 100.5
    assert ib.wrapper.reqId2Subscriber[bars.reqId] is bars

    updates = record_updates(ib, bars)
    req_id = str(bars.reqId)
    deliver(
        ib,
        update_message(req_id, "20241128 09:30:00", 100, 102, 99, 101.25, 40, 100.8, 8),
    )
    assert len(bars) == 1
    assert bars[0].close == 101.25
    assert bars[0].barCount == 8
    deliver(
        ib,
        update_message(req_id, "20241128 09:31:00", 101.25, 103, 101, 102, 5, 101.7, 1),
    )
    assert [bar.date for bar in bars] == [SESSION, NEXT_MINUTE]
    assert bars[-1].close == 102
    assert [item[2] for item in updates] == [False, False, True, True]
    assert all(item[1] is bars for item in updates)

    before = snapshot(bars)
    deliver(
        ib,
        update_message(req_id, "20241128 09:29:00", 1, 1, 1, 1, 1, 1, 1),
    )
    assert snapshot(bars) == before


async def test_update_without_subscription_does_not_change_history():
    ib = await connected_ib()
    seed = ("20241128 09:30:00", 100, 101, 99, 100.5, 10, 100.25, 3)
    bars = await request_history(ib, keep_up_to_date=False, bars=[seed])
    assert bars.reqId not in ib.wrapper.reqId2Subscriber
    updates = record_updates(ib, bars)
    before = snapshot(bars)

    deliver(
        ib,
        update_message(str(bars.reqId), "20241128 09:31:00", 1, 2, 1, 2, 3, 1.5, 1),
    )
    deliver(ib, update_message("99", "20241128 09:31:00", 9, 9, 9, 9, 9, 9, 9))

    assert snapshot(bars) == before
    assert updates == []
    assert ib.wrapper.reqId2Subscriber == {}
