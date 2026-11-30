"""Live bid and ask of exactly -1 must price orders from the quote.

A combo quote of -1 with a positive size is a one-point credit, not an empty
book. These tests push the broker's price-and-size and tick-by-tick messages
through the socket decoder and then read the price an application would send.

They fail while a hardcoded -1 check, or a positive-price-only check, drops
that quote and leaves the last trade in its place.
"""

import math
import struct

import pytest

from ib_async import IB, Bag, Client, ComboLeg, IBDefaults
from ib_async.ticker import Ticker

STALE_LAST = 25.0


def _frame(*fields: object) -> bytes:
    body = "".join(f"{field}\0" for field in fields).encode()
    return struct.pack(">I", len(body)) + body


def _tick_price(req_id: int, tick_type: int, price: float, size: float) -> bytes:
    # Message 1, version 3: reqId, tickType, price, size, attrib.
    return _frame(1, 3, req_id, tick_type, price, size, 0)


def _tick_size(req_id: int, tick_type: int, size: float) -> bytes:
    # Message 2, version 1: reqId, tickType, size.
    return _frame(2, 1, req_id, tick_type, size)


def _tick_by_tick_bid_ask(
    req_id: int, bid: float, ask: float, bid_size: float, ask_size: float
) -> bytes:
    # Message 99 has no version word: reqId, tickType 3 (BidAsk), time,
    # bidPrice, askPrice, bidSize, askSize, mask.
    return _frame(99, req_id, 3, 1_700_000_000, bid, ask, bid_size, ask_size, 0)


def _credit_spread() -> Bag:
    return Bag(
        symbol="SPY",
        exchange="SMART",
        currency="USD",
        comboLegs=[
            ComboLeg(conId=100001, ratio=1, action="SELL", exchange="SMART"),
            ComboLeg(conId=100002, ratio=1, action="BUY", exchange="SMART"),
        ],
    )


def _ready(defaults: IBDefaults | None = None) -> IB:
    ib = IB() if defaults is None else IB(defaults)
    ib.client.connState = Client.CONNECTED
    ib.client._apiReady = True
    ib.client._reqIdSeq = 1
    ib.client._serverVersion = 178
    ib.client.decoder.serverVersion = 178
    return ib


def _deliver(ib: IB, *messages: bytes) -> None:
    ib.client.conn.data_received(b"".join(messages))


def _subscribe(ib: IB, contract: Bag) -> tuple[Ticker, int]:
    ticker = ib.reqMktData(contract)
    req_id = ib.wrapper.ticker2ReqId["mktData"][ticker]
    return ticker, req_id


def _order_prices(ib: IB) -> list[float]:
    prices: list[float] = []

    def on_pending(tickers):
        prices.append(next(iter(tickers)).marketPrice())

    ib.pendingTickersEvent += on_pending
    return prices


def _midpoint_events(ticker: Ticker) -> list[float]:
    prices: list[float] = []
    stream = ticker.updateEvent.midpoints()
    stream += lambda _time, price, _size: prices.append(price)
    # Keep the operator alive for the assertion; the event only holds a weak ref.
    ticker.__dict__["_midpoint_stream"] = stream
    return prices


def _expect_live_quote(
    ticker: Ticker,
    *,
    bid: float,
    ask: float,
    bid_size: float,
    ask_size: float,
    order_prices: list[float],
    midpoint_prices: list[float],
) -> None:
    live = (bid + ask) * 0.5
    assert ticker.bid == pytest.approx(bid)
    assert ticker.ask == pytest.approx(ask)
    assert ticker.bidSize == pytest.approx(bid_size)
    assert ticker.askSize == pytest.approx(ask_size)
    assert ticker.midpoint() == pytest.approx(live)
    assert ticker.marketPrice() == pytest.approx(live)
    assert order_prices == [pytest.approx(live)]
    assert midpoint_prices == [pytest.approx(live)]
    assert ticker.marketPrice() != pytest.approx(STALE_LAST)


@pytest.mark.parametrize("bid_type,ask_type", [(1, 2), (66, 67)])
@pytest.mark.parametrize(
    "bid,ask,bid_size,ask_size",
    [
        (-1, -0.4, 10, 12),
        (-2.5, -1, 7, 9),
        (-1, -1, 4, 5),
    ],
)
def test_streaming_quote_of_minus_one_prices_from_the_book(
    bid_type, ask_type, bid, ask, bid_size, ask_size
):
    ib = _ready()
    ticker, req_id = _subscribe(ib, _credit_spread())
    order_prices = _order_prices(ib)
    midpoint_prices = _midpoint_events(ticker)

    _deliver(
        ib,
        _tick_price(req_id, 4, STALE_LAST, 1),
        _tick_price(req_id, bid_type, bid, bid_size),
        _tick_price(req_id, ask_type, ask, ask_size),
    )

    _expect_live_quote(
        ticker,
        bid=bid,
        ask=ask,
        bid_size=bid_size,
        ask_size=ask_size,
        order_prices=order_prices,
        midpoint_prices=midpoint_prices,
    )


@pytest.mark.parametrize(
    "price_type,size_type,side",
    [(1, 0, "bid"), (2, 3, "ask"), (66, 69, "bid"), (67, 70, "ask")],
)
def test_size_update_keeps_minus_one_quote(price_type, size_type, side):
    ib = _ready()
    ticker, req_id = _subscribe(ib, _credit_spread())
    order_prices = _order_prices(ib)

    if side == "bid":
        bid, ask = -1, 1.5
    else:
        bid, ask = -2.0, -1
    _deliver(
        ib,
        _tick_price(req_id, 4, STALE_LAST, 1),
        _tick_price(req_id, price_type if side == "bid" else 1, bid, 3),
        _tick_price(req_id, price_type if side == "ask" else 2, ask, 3),
    )
    _deliver(ib, _tick_size(req_id, size_type, 11))

    live = (bid + ask) * 0.5
    assert ticker.marketPrice() == pytest.approx(live)
    assert order_prices[-1] == pytest.approx(live)
    if side == "bid":
        assert ticker.bid == pytest.approx(-1)
        assert ticker.bidSize == pytest.approx(11)
    else:
        assert ticker.ask == pytest.approx(-1)
        assert ticker.askSize == pytest.approx(11)


def test_tick_by_tick_minus_one_is_kept_when_empty_price_is_configured():
    empty = 888888.0
    ib = _ready(IBDefaults(emptyPrice=empty, emptySize=0))
    contract = _credit_spread()
    market, market_id = _subscribe(ib, contract)
    book = ib.reqTickByTickData(contract, "BidAsk")
    book_id = ib.wrapper.ticker2ReqId["BidAsk"][book]
    assert book is market
    order_prices = _order_prices(ib)

    bid, ask, bid_size, ask_size = -1, 1.25, 15, 6
    _deliver(ib, _tick_price(market_id, 4, STALE_LAST, 2))
    _deliver(ib, _tick_by_tick_bid_ask(book_id, bid, ask, bid_size, ask_size))

    live = (bid + ask) * 0.5
    assert market.bid == pytest.approx(bid)
    assert market.bid != pytest.approx(empty)
    assert market.ask == pytest.approx(ask)
    assert market.bidSize == pytest.approx(bid_size)
    assert market.askSize == pytest.approx(ask_size)
    assert market.midpoint() == pytest.approx(live)
    assert market.marketPrice() == pytest.approx(live)
    assert order_prices[-1] == pytest.approx(live)


def test_tick_by_tick_zero_price_with_size_is_a_live_combo_quote():
    empty = 888888.0
    ib = _ready(IBDefaults(emptyPrice=empty, emptySize=0))
    contract = _credit_spread()
    market, market_id = _subscribe(ib, contract)
    book = ib.reqTickByTickData(contract, "BidAsk")
    book_id = ib.wrapper.ticker2ReqId["BidAsk"][book]
    order_prices = _order_prices(ib)

    bid, ask, bid_size, ask_size = 0.0, 0.2, 8, 8
    _deliver(ib, _tick_price(market_id, 4, STALE_LAST, 1))
    _deliver(ib, _tick_by_tick_bid_ask(book_id, bid, ask, bid_size, ask_size))

    live = (bid + ask) * 0.5
    assert market.bid == pytest.approx(0.0)
    assert market.bid != pytest.approx(empty)
    assert market.ask == pytest.approx(ask)
    assert market.marketPrice() == pytest.approx(live)
    assert order_prices[-1] == pytest.approx(live)


def test_tick_by_tick_other_negative_price_is_kept():
    empty = 888888.0
    ib = _ready(IBDefaults(emptyPrice=empty, emptySize=0))
    contract = _credit_spread()
    market, market_id = _subscribe(ib, contract)
    book = ib.reqTickByTickData(contract, "BidAsk")
    book_id = ib.wrapper.ticker2ReqId["BidAsk"][book]
    order_prices = _order_prices(ib)

    bid, ask = -1.4, -0.6
    _deliver(ib, _tick_price(market_id, 4, STALE_LAST, 1))
    _deliver(ib, _tick_by_tick_bid_ask(book_id, bid, ask, 5, 5))

    live = (bid + ask) * 0.5
    assert market.bid == pytest.approx(bid)
    assert market.ask == pytest.approx(ask)
    assert market.marketPrice() == pytest.approx(live)
    assert order_prices[-1] == pytest.approx(live)


def test_streaming_zero_bid_with_size_is_used():
    ib = _ready()
    ticker, req_id = _subscribe(ib, _credit_spread())
    order_prices = _order_prices(ib)
    bid, ask = 0.0, 0.3
    _deliver(
        ib,
        _tick_price(req_id, 4, STALE_LAST, 1),
        _tick_price(req_id, 1, bid, 6),
        _tick_price(req_id, 2, ask, 6),
    )
    live = (bid + ask) * 0.5
    assert ticker.marketPrice() == pytest.approx(live)
    assert order_prices == [pytest.approx(live)]


def test_cleared_minus_one_with_zero_size_stays_missing():
    empty = 888888.0
    ib = _ready(IBDefaults(emptyPrice=empty, emptySize=0))
    ticker, req_id = _subscribe(ib, _credit_spread())
    _deliver(
        ib,
        _tick_price(req_id, 4, STALE_LAST, 1),
        _tick_price(req_id, 1, 1.0, 10),
        _tick_price(req_id, 2, 1.2, 10),
    )
    _deliver(ib, _tick_price(req_id, 1, -1, 0))

    assert ticker.bid == pytest.approx(empty)
    assert ticker.bidSize == pytest.approx(0)
    assert math.isnan(ticker.midpoint())
    assert ticker.marketPrice() == pytest.approx(STALE_LAST)
