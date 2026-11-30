"""Quote helpers must treat a configured empty size as a missing quote.

None is a documented empty size. A bid or ask update with size zero stores
that sentinel. hasBidAsk, midpoint, and marketPrice must report "no quote"
instead of raising TypeError when the market-data callback runs them.
"""

import math
import struct

import pytest

import ib_async as ibi

SERVER_VERSION = 178


class _Missing:
    """Non-numeric empty-size sentinel, distinct from None."""


MISSING = _Missing()


def _frame(fields) -> bytes:
    body = "\0".join("" if field is None else str(field) for field in fields)
    payload = (body + "\0").encode()
    return struct.pack(">I", len(payload)) + payload


def _deliver(ib: ibi.IB, messages: list[list]) -> None:
    """Hand the same framed bytes asyncio delivers to Connection.data_received."""
    ib.client.conn.data_received(b"".join(_frame(message) for message in messages))


def _ready_client(defaults: ibi.IBDefaults) -> ibi.IB:
    """Finish the real version, nextValidId, and accounts handshake.

    No broker socket is opened. Outbound requests are dropped because the
    transport is absent; inbound frames still run through the decoder.
    """
    ib = ibi.IB(defaults)
    _deliver(ib, [[str(SERVER_VERSION), "20260101 12:00:00"]])
    _deliver(ib, [[9, 1, 1], [15, 1, "DU000000"]])
    assert ib.client.isReady()
    assert ib.client.serverVersion() == SERVER_VERSION
    return ib


def _subscribe(ib: ibi.IB, symbol: str, con_id: int) -> tuple[ibi.Ticker, int, int]:
    contract = ibi.Stock(symbol, "SMART", "USD", conId=con_id)
    ticker = ib.reqMktData(contract)
    ib.reqTickByTickData(contract, "BidAsk")
    market_req_id = ib.wrapper.ticker2ReqId["mktData"][ticker]
    bid_ask_req_id = ib.wrapper.ticker2ReqId["BidAsk"][ticker]
    return ticker, market_req_id, bid_ask_req_id


def _call(fn):
    try:
        return fn()
    except TypeError as exc:
        return exc


def _watch(ticker: ibi.Ticker):
    quotes = []
    errors = []
    mids = []

    def on_ticker(ticker):
        # Call each helper on its own so one TypeError cannot hide the others.
        quotes.append(
            {
                "bid": ticker.bid,
                "bidSize": ticker.bidSize,
                "ask": ticker.ask,
                "askSize": ticker.askSize,
                "has": _call(ticker.hasBidAsk),
                "mid": _call(ticker.midpoint),
                "mkt": _call(ticker.marketPrice),
            }
        )

    ticker.updateEvent += on_ticker
    midpoints = ticker.updateEvent.midpoints()
    midpoints += lambda *args: mids.append(args)
    ticker.updateEvent.error_event += lambda _source, error: errors.append(error)
    return quotes, errors, mids


def _assert_missing_quote(quote, bid, ask, bid_size, ask_size, last):
    assert quote["bid"] == bid
    assert quote["bidSize"] == bid_size
    assert quote["ask"] == ask
    assert quote["askSize"] == ask_size
    raised = {
        name: quote[name]
        for name in ("has", "mid", "mkt")
        if isinstance(quote[name], Exception)
    }
    assert not raised, raised
    assert quote["has"] is False
    assert isinstance(quote["mid"], float) and math.isnan(quote["mid"])
    # Last is outside the spread, so a helper that still treats the empty
    # size as a live quote would return the midpoint instead of last.
    assert quote["mkt"] == last


def _live_quote(ib, market_req_id):
    _deliver(
        ib,
        [
            [1, 6, market_req_id, 4, 90.0, 1, 0],
            [1, 6, market_req_id, 1, 100.0, 10, 0],
            [1, 6, market_req_id, 2, 102.0, 8, 0],
        ],
    )


@pytest.mark.parametrize("empty_size", [None, MISSING], ids=["None", "sentinel"])
@pytest.mark.parametrize(
    ("side", "bid_size_in", "ask_size_in", "bid_size_out", "ask_size_out"),
    [
        ("bid", 0, 8, "EMPTY", 8.0),
        ("ask", 10, 0, 10.0, "EMPTY"),
    ],
)
def test_tick_by_tick_zero_size_is_a_missing_quote(
    empty_size, side, bid_size_in, ask_size_in, bid_size_out, ask_size_out
):
    """Positive bid and ask prices with a zero size store the empty size."""
    ib = _ready_client(ibi.IBDefaults(emptySize=empty_size))
    ticker, market_req_id, bid_ask_req_id = _subscribe(ib, "SPY", 1)
    quotes, errors, mids = _watch(ticker)
    other = ib.reqMktData(ibi.Stock("QQQ", "SMART", "USD", conId=2))
    other_req_id = ib.wrapper.ticker2ReqId["mktData"][other]
    other_lasts = []
    other.updateEvent += lambda ticker: other_lasts.append(ticker.last)

    _live_quote(ib, market_req_id)
    assert quotes[-1]["has"] is True
    assert quotes[-1]["mid"] == 101.0
    assert errors == []

    if bid_size_out == "EMPTY":
        bid_size_out = empty_size
    if ask_size_out == "EMPTY":
        ask_size_out = empty_size

    # Same packet: a price tick keeps ticker.ticks populated so the midpoint
    # operator runs, then tick-by-tick stores the empty size. A later message
    # for another contract must still be dispatched.
    del quotes[:]
    del mids[:]
    _deliver(
        ib,
        [
            [1, 6, market_req_id, 1, 100.0, 10, 0],
            [
                99,
                bid_ask_req_id,
                3,
                1_700_000_000,
                100.0,
                102.0,
                bid_size_in,
                ask_size_in,
                0,
            ],
            [1, 6, other_req_id, 4, 400.0, 1, 0],
        ],
    )
    assert other_lasts == [400.0], side
    assert len(quotes) == 1
    _assert_missing_quote(quotes[0], 100.0, 102.0, bid_size_out, ask_size_out, 90.0)
    assert errors == [], side
    assert len(mids) == 1
    assert isinstance(mids[0][1], float) and math.isnan(mids[0][1])

    del quotes[:]
    _deliver(ib, [[99, bid_ask_req_id, 3, 1_700_000_002, 100.0, 102.0, 6, 7, 0]])
    assert quotes[-1]["has"] is True
    assert quotes[-1]["mid"] == 101.0
    assert quotes[-1]["mkt"] == 101.0
    assert errors == []


@pytest.mark.parametrize(
    ("label", "zero_message", "bid", "bid_size", "ask", "ask_size"),
    [
        ("bid price-size", [1, 6, "REQ", 1, 100.0, 0, 0], None, None, 102.0, 8.0),
        ("ask price-size", [1, 6, "REQ", 2, 102.0, 0, 0], 100.0, 10.0, None, None),
        (
            "delayed bid price-size",
            [1, 6, "REQ", 66, 100.0, 0, 0],
            None,
            None,
            102.0,
            8.0,
        ),
        (
            "delayed ask price-size",
            [1, 6, "REQ", 67, 102.0, 0, 0],
            100.0,
            10.0,
            None,
            None,
        ),
        ("bid size", [2, 6, "REQ", 0, 0], None, None, 102.0, 8.0),
        ("ask size", [2, 6, "REQ", 3, 0], 100.0, 10.0, None, None),
        ("delayed bid size", [2, 6, "REQ", 69, 0], None, None, 102.0, 8.0),
        ("delayed ask size", [2, 6, "REQ", 70, 0], 100.0, 10.0, None, None),
    ],
)
def test_size_zero_price_and_size_ticks_are_missing_quotes(
    label, zero_message, bid, bid_size, ask, ask_size
):
    """priceSizeTick and tickSize store None for both the empty price and size."""
    ib = _ready_client(ibi.IBDefaults(emptyPrice=None, emptySize=None))
    ticker, market_req_id, _bid_ask_req_id = _subscribe(ib, "IWM", 3)
    quotes, errors, _mids = _watch(ticker)
    _live_quote(ib, market_req_id)
    assert quotes[-1]["has"] is True
    assert errors == []

    message = [market_req_id if field == "REQ" else field for field in zero_message]
    del quotes[:]
    _deliver(ib, [message])
    assert quotes, label
    _assert_missing_quote(quotes[-1], bid, ask, bid_size, ask_size, 90.0)
    assert errors == [], label


def test_default_numeric_empty_size_stays_a_missing_quote():
    """Size zero with the default empty size of 0 does not raise."""
    ib = _ready_client(ibi.IBDefaults())
    ticker, market_req_id, bid_ask_req_id = _subscribe(ib, "HYG", 4)
    quotes, errors, _mids = _watch(ticker)
    _deliver(
        ib,
        [
            [1, 6, market_req_id, 4, 70.0, 1, 0],
            [99, bid_ask_req_id, 3, 1_700_000_010, 80.0, 81.0, 0, 4, 0],
        ],
    )
    assert quotes[-1]["bid"] == 80.0
    assert quotes[-1]["bidSize"] == 0
    assert quotes[-1]["has"] is False
    assert isinstance(quotes[-1]["mid"], float) and math.isnan(quotes[-1]["mid"])
    assert quotes[-1]["mkt"] == 70.0
    assert errors == []
