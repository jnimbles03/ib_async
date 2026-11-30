"""Completed tick-count and volume bars must be delivered one bar at a time.

Listeners are documented to receive one completed ``Bar``. Time bars already
do that. Tick-count and volume bars currently pass the whole bar list, so a
handler that reads ``close`` or ``volume`` raises ``AttributeError`` and never
records that bar or any later bar.

These tests are the expected contract. They fail until the tick-count and
volume builders emit the completed bar, while still keeping every bar on
``bars`` and on ``bars.updateEvent``.
"""

import struct
from datetime import datetime

import eventkit as ev
import pytest

from ib_async import IB, Stock
from ib_async.ticker import Bar

REQ_ID_AFTER_HANDSHAKE = 1


def encode(*fields) -> bytes:
    """Encode one IB socket message the way ``Client._onSocketHasData`` reads it."""
    payload = ("\0".join(str(field) for field in fields) + "\0").encode()
    return struct.pack(">I", len(payload)) + payload


class Feed:
    """Market-data session driven through the socket callback the client runs."""

    def __init__(self):
        self.ib = IB()
        conn = self.ib.client.conn
        # Server version, nextValidId, and managedAccounts make the client ready.
        conn.data_received(encode(178, "20260101 12:00:00"))
        conn.data_received(encode(9, 1, REQ_ID_AFTER_HANDSHAKE))
        conn.data_received(encode(15, 1, "DU123456"))
        assert self.ib.client.isReady()
        contract = Stock("AAPL", "SMART", "USD", conId=265598)
        self.ticker = self.ib.reqMktData(contract)
        self.req_id = self.ib.wrapper.ticker2ReqId["mktData"][self.ticker]

    def close(self):
        self.ib.disconnect()

    def push(self, *messages: bytes):
        self.ib.client.conn.data_received(b"".join(messages))

    def price_size(self, tick_type: int, price: float, size: float):
        self.push(encode(1, 6, self.req_id, tick_type, price, size, 0))

    def size_only(self, tick_type: int, size: float):
        self.push(encode(2, 1, self.req_id, tick_type, size))

    def rt_volume(self, tick_type: int, price: float, size: float):
        value = f"{price};{size};1348075471534;67854;{price};true"
        self.push(encode(46, 1, self.req_id, tick_type, value))


def watch(builder):
    received = []
    errors = []
    list_updates = []

    def on_bar(bar):
        # A handler written for a time bar reads the completed bar's fields.
        received.append(
            (bar, bar.open, bar.high, bar.low, bar.close, bar.volume, bar.count)
        )

    builder += on_bar
    builder.error_event += lambda _source, error: errors.append(error)
    builder.bars.updateEvent += lambda bars, has_new_bar: list_updates.append(
        (bars, has_new_bar)
    )
    return received, errors, list_updates


def assert_completed_bars(builder, received, errors, list_updates, expected):
    assert errors == []
    assert [
        (open_, high, low, close, volume, count)
        for _bar, open_, high, low, close, volume, count in received
    ] == expected
    assert len(list_updates) == len(expected)
    for index, (bar, *_fields) in enumerate(received):
        assert isinstance(bar, Bar)
        assert bar is builder.bars[index]
        bars, has_new_bar = list_updates[index]
        assert bars is builder.bars
        assert has_new_bar is True
        assert [item.close for item in bars][: index + 1] == [
            item[3] for item in expected[: index + 1]
        ]


@pytest.fixture
def feed():
    session = Feed()
    yield session
    session.close()


def test_time_bars_emit_each_completed_bar(feed):
    """Time bars are the contract the other builders have to match."""
    timer = ev.Event("timer")
    builder = feed.ticker.updateEvent.trades().timebars(timer)
    received, errors, list_updates = watch(builder)

    timer.emit(datetime(2026, 1, 1, 12, 0))
    feed.price_size(4, 33, 5)
    feed.price_size(4, 34, 2)
    timer.emit(datetime(2026, 1, 1, 12, 1))

    assert errors == []
    assert len(received) == 1
    bar, open_, high, low, close, volume, count = received[0]
    assert isinstance(bar, Bar)
    assert bar is builder.bars[0]
    assert (open_, high, low, close, volume, count) == (33, 34, 33, 34, 7, 2)
    assert any(
        bars is builder.bars and has_new_bar is True
        for bars, has_new_bar in list_updates
    )
    # The timer opens the next bar after emitting the completed one.
    assert len(builder.bars) == 2
    assert received[0][4] == 34


@pytest.mark.parametrize("tick_type", [4, 68])
def test_tickbars_from_last_trades_emit_each_completed_bar(feed, tick_type):
    builder = feed.ticker.updateEvent.trades().tickbars(2)
    received, errors, list_updates = watch(builder)

    feed.price_size(tick_type, 10, 1)
    assert received == []
    assert errors == []

    feed.price_size(tick_type, 11.5, 4)
    feed.price_size(tick_type, 12, 3)
    feed.price_size(tick_type, 9, 1)
    # A later trade starts the next bar and must not erase the bars already delivered.
    feed.price_size(tick_type, 8, 1)

    assert_completed_bars(
        builder,
        received,
        errors,
        list_updates,
        [
            (10, 11.5, 10, 11.5, 5, 2),
            (12, 12, 9, 9, 4, 2),
        ],
    )
    assert len(builder.bars) == 3
    assert builder.bars[2].count == 1
    assert builder.bars[0].close == 11.5
    assert builder.bars[1].close == 9


@pytest.mark.parametrize("price_type,size_type", [(4, 5), (68, 71)])
def test_tickbars_from_last_size_trades_emit_each_completed_bar(
    feed, price_type, size_type
):
    builder = feed.ticker.updateEvent.trades().tickbars(2)
    received, errors, list_updates = watch(builder)

    # A last-size tick is only a trade once a last price exists.
    feed.price_size(price_type, 10, 1)
    feed.size_only(size_type, 4)
    feed.size_only(size_type, 2)
    feed.size_only(size_type, 6)

    assert_completed_bars(
        builder,
        received,
        errors,
        list_updates,
        [
            (10, 10, 10, 10, 5, 2),
            (10, 10, 10, 10, 8, 2),
        ],
    )


def test_tickbars_from_rt_volume_trades_emit_each_completed_bar(feed):
    builder = feed.ticker.updateEvent.trades().tickbars(2)
    received, errors, list_updates = watch(builder)

    feed.rt_volume(48, 20, 1)
    feed.rt_volume(48, 21.5, 2)
    feed.rt_volume(48, 22, 4)
    feed.rt_volume(48, 19, 1)

    assert_completed_bars(
        builder,
        received,
        errors,
        list_updates,
        [
            (20, 21.5, 20, 21.5, 3, 2),
            (22, 22, 19, 19, 5, 2),
        ],
    )


def test_two_last_trades_in_one_packet_complete_one_tick_bar(feed):
    builder = feed.ticker.updateEvent.trades().tickbars(2)
    received, errors, list_updates = watch(builder)

    feed.push(
        encode(1, 6, feed.req_id, 4, 10, 4, 0),
        encode(1, 6, feed.req_id, 4, 14, 6, 0),
    )

    assert_completed_bars(
        builder,
        received,
        errors,
        list_updates,
        [(10, 14, 10, 14, 10, 2)],
    )


@pytest.mark.parametrize("tick_type", [4, 68])
def test_volumebars_from_last_trades_emit_each_completed_bar(feed, tick_type):
    builder = feed.ticker.updateEvent.trades().volumebars(5)
    received, errors, list_updates = watch(builder)

    feed.price_size(tick_type, 10, 2)
    assert received == []
    assert errors == []

    feed.price_size(tick_type, 11, 3)
    feed.price_size(tick_type, 13, 5)
    feed.price_size(tick_type, 8, 1)

    assert_completed_bars(
        builder,
        received,
        errors,
        list_updates,
        [
            (10, 11, 10, 11, 5, 2),
            (13, 13, 13, 13, 5, 1),
        ],
    )
    assert len(builder.bars) == 3
    assert builder.bars[2].volume == 1
    assert builder.bars[0].volume == 5


@pytest.mark.parametrize("price_type,size_type", [(4, 5), (68, 71)])
def test_volumebars_from_last_size_trades_emit_each_completed_bar(
    feed, price_type, size_type
):
    builder = feed.ticker.updateEvent.trades().volumebars(5)
    received, errors, list_updates = watch(builder)

    feed.price_size(price_type, 10, 1)
    feed.size_only(size_type, 4)
    feed.size_only(size_type, 5)

    assert_completed_bars(
        builder,
        received,
        errors,
        list_updates,
        [
            (10, 10, 10, 10, 5, 2),
            (10, 10, 10, 10, 5, 1),
        ],
    )


def test_volumebars_from_rt_volume_trades_emit_each_completed_bar(feed):
    builder = feed.ticker.updateEvent.trades().volumebars(5)
    received, errors, list_updates = watch(builder)

    packet = b"".join(
        (
            encode(46, 1, feed.req_id, 48, "20;2;1348075471534;67854;20;true"),
            encode(46, 1, feed.req_id, 48, "21;3;1348075471534;67854;21;true"),
        )
    )
    feed.push(packet)
    feed.rt_volume(48, 22, 5)

    assert_completed_bars(
        builder,
        received,
        errors,
        list_updates,
        [
            (20, 21, 20, 21, 5, 2),
            (22, 22, 22, 22, 5, 1),
        ],
    )


def test_bid_tickbars_and_volumebars_emit_each_completed_bar(feed):
    tick_builder = feed.ticker.updateEvent.bids().tickbars(2)
    tick_received, tick_errors, tick_updates = watch(tick_builder)
    feed.price_size(1, 100, 1)
    feed.price_size(1, 101, 2)
    assert_completed_bars(
        tick_builder,
        tick_received,
        tick_errors,
        tick_updates,
        [(100, 101, 100, 101, 3, 2)],
    )

    volume_builder = feed.ticker.updateEvent.bids().volumebars(5)
    volume_received, volume_errors, volume_updates = watch(volume_builder)
    feed.price_size(1, 102, 2)
    feed.price_size(1, 103, 3)
    assert_completed_bars(
        volume_builder,
        volume_received,
        volume_errors,
        volume_updates,
        [(102, 103, 102, 103, 5, 2)],
    )


def test_ask_tickbars_and_volumebars_emit_each_completed_bar(feed):
    tick_builder = feed.ticker.updateEvent.asks().tickbars(2)
    tick_received, tick_errors, tick_updates = watch(tick_builder)
    feed.price_size(2, 110, 1)
    feed.price_size(2, 111, 1)
    assert_completed_bars(
        tick_builder,
        tick_received,
        tick_errors,
        tick_updates,
        [(110, 111, 110, 111, 2, 2)],
    )

    volume_builder = feed.ticker.updateEvent.asks().volumebars(4)
    volume_received, volume_errors, volume_updates = watch(volume_builder)
    # Ask size is already 1, and a repeated size is not a new tick.
    feed.size_only(3, 4)
    assert_completed_bars(
        volume_builder,
        volume_received,
        volume_errors,
        volume_updates,
        [(111, 111, 111, 111, 4, 1)],
    )


@pytest.mark.parametrize("price_type,size_type", [(1, 0), (66, 69)])
def test_bid_size_ticks_emit_each_completed_bar(feed, price_type, size_type):
    tick_builder = feed.ticker.updateEvent.bids().tickbars(2)
    tick_received, tick_errors, tick_updates = watch(tick_builder)
    volume_builder = feed.ticker.updateEvent.bids().volumebars(5)
    volume_received, volume_errors, volume_updates = watch(volume_builder)

    feed.price_size(price_type, 100, 1)
    feed.size_only(size_type, 4)

    assert_completed_bars(
        tick_builder,
        tick_received,
        tick_errors,
        tick_updates,
        [(100, 100, 100, 100, 5, 2)],
    )
    assert_completed_bars(
        volume_builder,
        volume_received,
        volume_errors,
        volume_updates,
        [(100, 100, 100, 100, 5, 2)],
    )


@pytest.mark.parametrize("price_type,size_type", [(2, 3), (67, 70)])
def test_ask_size_ticks_emit_each_completed_bar(feed, price_type, size_type):
    tick_builder = feed.ticker.updateEvent.asks().tickbars(2)
    tick_received, tick_errors, tick_updates = watch(tick_builder)
    volume_builder = feed.ticker.updateEvent.asks().volumebars(5)
    volume_received, volume_errors, volume_updates = watch(volume_builder)

    feed.price_size(price_type, 110, 1)
    feed.size_only(size_type, 4)

    assert_completed_bars(
        tick_builder,
        tick_received,
        tick_errors,
        tick_updates,
        [(110, 110, 110, 110, 5, 2)],
    )
    assert_completed_bars(
        volume_builder,
        volume_received,
        volume_errors,
        volume_updates,
        [(110, 110, 110, 110, 5, 2)],
    )


def test_bidask_tickbars_and_volumebars_emit_each_completed_bar(feed):
    tick_builder = feed.ticker.updateEvent.bidasks().tickbars(2)
    tick_received, tick_errors, tick_updates = watch(tick_builder)
    feed.price_size(1, 100, 1)
    feed.price_size(2, 102, 1)
    assert_completed_bars(
        tick_builder,
        tick_received,
        tick_errors,
        tick_updates,
        [(100, 102, 100, 102, 2, 2)],
    )

    volume_builder = feed.ticker.updateEvent.bidasks().volumebars(3)
    volume_received, volume_errors, volume_updates = watch(volume_builder)
    feed.price_size(1, 101, 1)
    feed.price_size(2, 103, 2)
    assert_completed_bars(
        volume_builder,
        volume_received,
        volume_errors,
        volume_updates,
        [(101, 103, 101, 103, 3, 2)],
    )


def test_midpoint_tickbars_emit_each_completed_bar(feed):
    builder = feed.ticker.updateEvent.midpoints().tickbars(2)
    received, errors, list_updates = watch(builder)

    feed.push(
        encode(1, 6, feed.req_id, 1, 100, 1, 0),
        encode(1, 6, feed.req_id, 2, 102, 1, 0),
    )
    feed.price_size(1, 104, 1)

    assert_completed_bars(
        builder,
        received,
        errors,
        list_updates,
        [(101, 103, 101, 103, 0, 2)],
    )


def test_handler_records_every_later_tick_and_volume_bar(feed):
    """Reading close and volume must succeed for every completed bar."""
    tick_closes = []
    volume_bars = []
    ticks = feed.ticker.updateEvent.trades().tickbars(1)
    volumes = feed.ticker.updateEvent.trades().volumebars(2)
    ticks += lambda bar: tick_closes.append((bar.close, bar.volume))
    volumes += lambda bar: volume_bars.append((bar.close, bar.volume))

    feed.price_size(4, 10, 2)
    feed.price_size(4, 11, 2)

    assert tick_closes == [(10, 2), (11, 2)]
    assert volume_bars == [(10, 2), (11, 2)]
    assert len(ticks.bars) == 2
    assert len(volumes.bars) == 2
