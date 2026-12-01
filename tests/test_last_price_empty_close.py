"""Last-sale updates when the quote's empty close is None.

The gateway sends a last price of -1 with size 0 both to clear a last sale
and as a real TICK index quote. A quote created with the documented empty
value None starts with that close. ``test_empty_close_stores_last_of_minus_one``
fails until the last-sale handler treats that empty close as missing and
stores a last of -1. The other tests lock the clear rule for a positive close
and a stored last of -1 when the close is zero.
"""

import struct

import pytest

import ib_async as ibi
from ib_async.client import Client

# Tick-price message id, as decoded by Decoder.priceSizeTick.
TICK_PRICE = "1"
# Live last and delayed last share the close comparison.
LAST_TICK_TYPES = (4, 68)
CLOSE_TICK = 9
PRIOR_LAST = 101.25
PRIOR_SIZE = "10"


def _frame(*fields: str) -> bytes:
    """Length-prefixed, NUL-terminated field frame used by the socket client."""
    payload = ("\0".join(fields) + "\0").encode()
    return struct.pack(">I", len(payload)) + payload


def _tick_price(req_id: int, tick_type: int, price: str, size: str) -> bytes:
    # Decoder.priceSizeTick reads: msgId, version, reqId, tickType, price, size, attrib.
    return _frame(TICK_PRICE, "3", str(req_id), str(tick_type), price, size, "0")


class _Session:
    def __init__(self):
        # None is the documented empty value. Distinct empty price and size
        # sentinels make a stored last of -1 observable against a cleared last.
        self.ib = ibi.IB(
            defaults=ibi.IBDefaults(unset=None, emptyPrice=None, emptySize=None)
        )
        self.ib.client._apiReady = True
        self.ib.client.connState = Client.CONNECTED
        contract = ibi.Stock("SPY", "SMART", "USD", conId=756733)
        self.ticker = self.ib.reqMktData(contract)
        self.req_id = self.ib.wrapper.ticker2ReqId["mktData"][self.ticker]

    def push(self, tick_type: int, price: str, size: str) -> None:
        self.ib.client._onSocketHasData(
            _tick_price(self.req_id, tick_type, price, size)
        )

    def close(self) -> None:
        self.ib.disconnect()


@pytest.fixture
def session():
    quote = _Session()
    try:
        yield quote
    finally:
        quote.close()


def _publish_prior_last(session: _Session, tick_type: int) -> None:
    session.push(tick_type, str(PRIOR_LAST), PRIOR_SIZE)
    assert session.ticker.last == PRIOR_LAST
    assert session.ticker.lastSize == 10
    assert session.ticker.close is None


@pytest.mark.parametrize("tick_type", LAST_TICK_TYPES)
def test_empty_close_stores_last_of_minus_one(session: _Session, tick_type: int):
    _publish_prior_last(session, tick_type)

    session.push(tick_type, "-1", "0")

    ticker = session.ticker
    assert ticker.close is None
    assert ticker.last == -1
    assert ticker.lastSize == 0
    assert ticker.prevLast == PRIOR_LAST
    assert ticker.prevLastSize == 10
    assert ticker in session.ib.wrapper.pendingTickers
    assert len(ticker.ticks) == 1
    tick = ticker.ticks[0]
    assert tick.tickType == tick_type
    assert tick.price == -1
    assert tick.size == 0


@pytest.mark.parametrize("tick_type", LAST_TICK_TYPES)
def test_positive_close_clears_last_sale(session: _Session, tick_type: int):
    _publish_prior_last(session, tick_type)
    session.push(CLOSE_TICK, "50.5", "0")
    assert session.ticker.close == 50.5

    session.push(tick_type, "-1", "0")

    ticker = session.ticker
    assert ticker.close == 50.5
    assert ticker.last is None
    assert ticker.lastSize is None
    assert ticker.prevLast == PRIOR_LAST
    assert ticker.prevLastSize == 10
    assert ticker in session.ib.wrapper.pendingTickers


@pytest.mark.parametrize("tick_type", LAST_TICK_TYPES)
def test_zero_close_stores_last_of_minus_one(session: _Session, tick_type: int):
    _publish_prior_last(session, tick_type)
    session.push(CLOSE_TICK, "0", "0")
    assert session.ticker.close == 0

    session.push(tick_type, "-1", "0")

    ticker = session.ticker
    assert ticker.last == -1
    assert ticker.lastSize == 0
    assert ticker.prevLast == PRIOR_LAST
    assert ticker in session.ib.wrapper.pendingTickers
    assert len(ticker.ticks) == 1
    assert ticker.ticks[0].price == -1
    assert ticker.ticks[0].size == 0
