"""Tick-by-tick bid/ask quotes must keep zero and negative broker prices.

A bid or ask is empty only for the broker's missing-quote sentinel (price -1
together with size 0), the same pair ``tickByTickAllLast`` already uses.
These tests fail while non-positive prices are replaced with the empty-price
sentinel before ``Ticker.updateEvent`` runs.
"""

import struct

import pytest

import ib_async as ibi
from ib_async.objects import IBDefaults, TickByTickBidAsk

TICK_BY_TICK_MSG = 99
BID_ASK_TICK_TYPE = 3
REQ_ID = 1
# Distinct from any price or size used below, including the broker sentinel -1.
EMPTY_PRICE = -1_000_000.0
EMPTY_SIZE = -2.0


def _frame(*fields: object) -> bytes:
    """One length-prefixed IB socket message, fields terminated by NUL."""
    payload = "".join(f"{field}\0" for field in fields).encode()
    return struct.pack(">I", len(payload)) + payload


def _quote_session(
    empty_price: float = -1,
    empty_size: float = 0,
) -> tuple[ibi.IB, ibi.Ticker, list[tuple[float, float, float, float]]]:
    ib = ibi.IB(defaults=IBDefaults(emptyPrice=empty_price, emptySize=empty_size))
    # Past the two-field version handshake, as a live session is.
    ib.client._serverVersion = ib.client.MaxClientVersion
    ib.client.decoder.serverVersion = ib.client.MaxClientVersion

    # conId is what a qualified contract carries; startTicker hashes on it.
    contract = ibi.Future("CL", "202605", "NYMEX", currency="USD")
    contract.conId = 1
    ticker = ib.wrapper.startTicker(REQ_ID, contract, "BidAsk")
    published: list[tuple[float, float, float, float]] = []
    ticker.updateEvent += lambda updated: published.append(
        (updated.bid, updated.ask, updated.bidSize, updated.askSize)
    )
    return ib, ticker, published


def _deliver_bid_ask(
    ib: ibi.IB,
    bid: str,
    ask: str,
    bid_size: str,
    ask_size: str,
    *,
    time: int = 1_700_000_000,
    mask: int = 0,
) -> None:
    ib.client.conn.data_received(
        _frame(
            TICK_BY_TICK_MSG,
            REQ_ID,
            BID_ASK_TICK_TYPE,
            time,
            bid,
            ask,
            bid_size,
            ask_size,
            mask,
        )
    )


@pytest.mark.parametrize(
    ("bid", "ask", "bid_size", "ask_size"),
    [
        ("-2.5", "1.25", "10", "4"),
        ("-37.63", "-37.62", "1", "2"),
        ("0", "0.01", "7", "8"),
        ("70.1", "0", "3", "5"),
        ("0", "0", "12", "9"),
    ],
)
def test_nonpositive_bid_and_ask_are_published(
    bid: str, ask: str, bid_size: str, ask_size: str
):
    ib, ticker, published = _quote_session()
    _deliver_bid_ask(ib, bid, ask, bid_size, ask_size)

    assert published, "ticker update event did not run"
    tick = ticker.tickByTicks[-1]
    assert isinstance(tick, TickByTickBidAsk)
    assert tick.bidPrice == float(bid)
    assert tick.askPrice == float(ask)
    assert tick.bidSize == float(bid_size)
    assert tick.askSize == float(ask_size)

    assert published[-1] == (
        float(bid),
        float(ask),
        float(bid_size),
        float(ask_size),
    )
    assert ticker.bid == float(bid)
    assert ticker.ask == float(ask)
    assert ticker.bidSize == float(bid_size)
    assert ticker.askSize == float(ask_size)
    assert ticker.hasBidAsk()
    assert ticker.midpoint() == pytest.approx((float(bid) + float(ask)) / 2)


def test_sentinel_price_with_positive_size_is_a_real_quote():
    """Price -1 is the empty sentinel only when that side has no size."""
    ib, ticker, published = _quote_session(EMPTY_PRICE, EMPTY_SIZE)
    _deliver_bid_ask(ib, "-1", "-1", "6", "8")

    assert published[-1] == (-1.0, -1.0, 6.0, 8.0)
    assert ticker.bid == -1.0
    assert ticker.ask == -1.0
    assert ticker.bid != EMPTY_PRICE
    assert ticker.ask != EMPTY_PRICE
    assert ticker.bidSize == 6.0
    assert ticker.askSize == 8.0


def test_later_nonpositive_quote_replaces_the_previous_quote():
    ib, ticker, published = _quote_session()
    _deliver_bid_ask(ib, "-2", "1.5", "3", "4", time=1_700_000_000)
    _deliver_bid_ask(ib, "-4", "0", "5", "6", time=1_700_000_001)

    assert published[-1] == (-4.0, 0.0, 5.0, 6.0)
    assert ticker.bid == -4.0
    assert ticker.ask == 0.0
    assert ticker.prevBid == -2.0
    assert ticker.prevAsk == 1.5
    assert ticker.bidSize == 5.0
    assert ticker.askSize == 6.0


def test_positive_bid_and_ask_are_published():
    ib, ticker, published = _quote_session(EMPTY_PRICE, EMPTY_SIZE)
    _deliver_bid_ask(ib, "70.5", "70.55", "12", "9")

    assert published[-1] == (70.5, 70.55, 12.0, 9.0)
    assert ticker.bid == 70.5
    assert ticker.ask == 70.55
    assert ticker.hasBidAsk()


def test_missing_quote_sentinel_is_still_empty():
    """Broker missing bid and ask: price -1 and size 0 on that side."""
    ib, ticker, published = _quote_session(EMPTY_PRICE, EMPTY_SIZE)
    _deliver_bid_ask(ib, "-1", "-1", "0", "0")

    assert published[-1] == (EMPTY_PRICE, EMPTY_PRICE, EMPTY_SIZE, EMPTY_SIZE)
    assert ticker.bid == EMPTY_PRICE
    assert ticker.ask == EMPTY_PRICE
    assert ticker.bidSize == EMPTY_SIZE
    assert ticker.askSize == EMPTY_SIZE
    assert not ticker.hasBidAsk()


def test_zero_size_is_an_empty_size_and_the_price_is_kept():
    ib, ticker, published = _quote_session(EMPTY_PRICE, EMPTY_SIZE)
    _deliver_bid_ask(ib, "-2.5", "4.25", "0", "0")

    assert published[-1] == (-2.5, 4.25, EMPTY_SIZE, EMPTY_SIZE)
    assert ticker.bid == -2.5
    assert ticker.ask == 4.25
    assert ticker.bidSize == EMPTY_SIZE
    assert ticker.askSize == EMPTY_SIZE


def test_positive_price_with_zero_size_keeps_the_price():
    ib, ticker, published = _quote_session(EMPTY_PRICE, EMPTY_SIZE)
    _deliver_bid_ask(ib, "11.5", "12.5", "0", "4")

    assert published[-1] == (11.5, 12.5, EMPTY_SIZE, 4.0)
    assert ticker.bid == 11.5
    assert ticker.ask == 12.5
    assert ticker.bidSize == EMPTY_SIZE
    assert ticker.askSize == 4.0
