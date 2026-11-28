"""Risk limits from an open-order update must survive the next modify.

An open-order update for an order this client already tracks has to copy the
broker's time in force, outside-regular-hours flag, good-after and good-till
times, and conditions onto the local order. A later placeOrder sends that
local order. Broker-only volatility on a non-volatility order must still be
cleared on the way out.

reqAllOpenOrders uses the same open-order result slot and the same handler as
reqOpenOrders, so the in-flight request test covers both. orderStatus does
not carry these fields. completedOrder does not merge into an order this
client already tracks.
"""

import struct

import ib_async as ibi
from ib_async.order import PriceCondition

SERVER_VERSION = 178
CLIENT_ID = 7
ORDER_ID = 42
PERM_ID = 555001
BROKER_REF = "tightened-by-tws"
BROKER_TIF = "DAY"
BROKER_GOOD_AFTER = "20261128 09:30:00"
BROKER_GOOD_TILL = "20261128 16:00:00"
BROKER_LIMIT = 101.25
REPRICE = 110.5
BROKER_VOLATILITY = "0.424242"
CONDITION_PRICE = "123.45"
CONDITION_CONID = "998877"
CONDITION_EXCHANGE = "ARCA"


def _frame(fields: list[str]) -> bytes:
    payload = ("\0".join(fields) + "\0").encode()
    return struct.pack(">I", len(payload)) + payload


def _message_fields(raw: bytes) -> list[str]:
    size = struct.unpack(">I", raw[:4])[0]
    parts = raw[4 : 4 + size].decode().split("\0")
    parts.pop()
    return parts


def _connected_ib() -> tuple[ibi.IB, list[bytes]]:
    ib = ibi.IB()
    sent: list[bytes] = []
    ib.client.conn.sendMsg = sent.append
    ib.client.connState = ib.client.CONNECTED
    ib.client._serverVersion = SERVER_VERSION
    ib.client.decoder.serverVersion = SERVER_VERSION
    ib.client.clientId = CLIENT_ID
    ib.client._apiReady = True
    ib.wrapper.clientId = CLIENT_ID
    return ib, sent


def _deliver(ib: ibi.IB, fields: list[str]) -> None:
    ib.client.conn.data_received(_frame(fields))


def _tightened_open_order_fields() -> list[str]:
    """Open-order fields as Decoder.openOrder reads them at server version 178."""
    return [
        "5",
        str(ORDER_ID),
        "265598",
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
        "BUY",
        "100",
        "LMT",
        str(BROKER_LIMIT),
        "",
        BROKER_TIF,
        "",
        "DU123456",
        "O",
        "0",
        BROKER_REF,
        str(CLIENT_ID),
        str(PERM_ID),
        "0",  # outsideRth turned off at the broker
        "0",
        "0",
        BROKER_GOOD_AFTER,
        "",
        "",
        "",
        "",
        "",  # modelCode; faProfile is absent at server version >= 177
        BROKER_GOOD_TILL,
        "",
        "",
        "",
        "0",
        "",
        "-1",
        "0",
        "",
        "",
        "",
        "",
        "",
        "0",
        "0",
        "0",
        "0",
        "",
        "0",
        "0",
        "0",
        "",
        "0",
        "0",
        BROKER_VOLATILITY,
        "1",
        "",
        "",
        "0",
        "",
        "",
        "",
        "",
        "",
        "",
        "0",
        "0",
        "0",
        "",
        "",
        "",
        "",
        "0",  # optOutSmartRouting
        "",  # clearingAccount
        "",  # clearingIntent
        "0",  # notHeld
        "0",  # delta-neutral contract present
        "",  # algoStrategy
        "0",  # solicited
        "0",  # whatIf
        "Submitted",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "0",
        "0",
        "1",  # one price condition
        "1",
        "a",
        "1",
        CONDITION_PRICE,
        CONDITION_CONID,
        CONDITION_EXCHANGE,
        "0",
        "0",  # conditionsIgnoreRth
        "1",  # conditionsCancelOrder
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "0",
        "",
        "",
        "",
        "",
        "0",
        "0",
        "0",
        "0",
        "",
        "",
        "0",
        "",
        "",
        "",
        "",
        "",
    ]


def _expected_condition() -> PriceCondition:
    return PriceCondition(
        condType=1,
        conjunction="a",
        isMore=True,
        price=float(CONDITION_PRICE),
        conId=int(CONDITION_CONID),
        exch=CONDITION_EXCHANGE,
        triggerMethod=0,
    )


def _assert_broker_risk_limits(order: ibi.Order) -> None:
    assert order.tif == BROKER_TIF
    assert order.outsideRth is False
    assert order.goodAfterTime == BROKER_GOOD_AFTER
    assert order.goodTillDate == BROKER_GOOD_TILL
    assert order.conditions == [_expected_condition()]
    assert order.conditionsIgnoreRth is False
    assert order.conditionsCancelOrder is True


def _assert_modify_message(raw: bytes) -> None:
    parts = _message_fields(raw)
    assert parts[0] == "3"
    ref = parts.index(BROKER_REF)
    # tif, ocaGroup, account, openClose, origin, orderRef
    assert parts[ref - 5] == BROKER_TIF
    assert parts[ref - 7] == str(REPRICE)
    # orderRef, transmit, parentId, blockOrder, sweepToFill,
    # displaySize, triggerMethod, outsideRth
    assert parts[ref + 7] == "0"
    # outsideRth, hidden, empty, discretionaryAmt, goodAfterTime, goodTillDate
    assert parts[ref + 11] == BROKER_GOOD_AFTER
    assert parts[ref + 12] == BROKER_GOOD_TILL
    condition = [
        "1",
        "a",
        "1",
        CONDITION_PRICE,
        CONDITION_CONID,
        CONDITION_EXCHANGE,
        "0",
        "0",
        "1",
    ]
    assert any(parts[i : i + len(condition)] == condition for i in range(len(parts)))
    assert "GTC" not in parts
    assert BROKER_VOLATILITY not in parts


def _place_loose_order(ib: ibi.IB) -> tuple[ibi.Contract, ibi.Order, ibi.Trade]:
    contract = ibi.Stock("AAPL", "SMART", "USD")
    order = ibi.LimitOrder(
        "BUY",
        100,
        100.0,
        orderId=ORDER_ID,
        tif="GTC",
        outsideRth=True,
        orderRef="client-orig",
    )
    trade = ib.placeOrder(contract, order)
    assert trade.order is order
    assert order.tif == "GTC"
    assert order.outsideRth is True
    assert order.conditions == []
    assert order.goodAfterTime == ""
    assert order.goodTillDate == ""
    return contract, order, trade


async def test_untracked_open_order_keeps_broker_risk_limits():
    """A first open-order message is stored whole, including risk limits.

    This is the control for the wire layout. The tracked-order tests below
    use the same message.
    """
    ib, _sent = _connected_ib()
    _deliver(ib, _tightened_open_order_fields())
    trades = list(ib.wrapper.trades.values())
    assert len(trades) == 1
    order = trades[0].order
    assert order.orderRef == BROKER_REF
    assert order.lmtPrice == BROKER_LIMIT
    assert order.volatility == float(BROKER_VOLATILITY)
    _assert_broker_risk_limits(order)


async def test_live_update_then_modify_sends_tightened_risk_limits():
    ib, sent = _connected_ib()
    contract, order, trade = _place_loose_order(ib)
    initial = _message_fields(sent[-1])
    initial_ref = initial.index("client-orig")
    assert initial[initial_ref - 5] == "GTC"
    assert initial[initial_ref + 7] == "1"

    _deliver(ib, _tightened_open_order_fields())
    assert trade.order is order
    assert order.orderRef == BROKER_REF
    assert order.lmtPrice == BROKER_LIMIT

    order.lmtPrice = REPRICE
    ib.placeOrder(contract, order)
    _assert_modify_message(sent[-1])
    _assert_broker_risk_limits(order)
    assert order.volatility is None


async def test_open_orders_request_then_modify_sends_tightened_risk_limits():
    ib, sent = _connected_ib()
    contract, order, trade = _place_loose_order(ib)

    pending = ib.reqOpenOrdersAsync()
    _deliver(ib, _tightened_open_order_fields())
    _deliver(ib, ["53", "1"])
    reported = await pending

    assert reported == [trade]
    assert trade.order is order
    assert order.orderRef == BROKER_REF
    assert order.lmtPrice == BROKER_LIMIT

    order.lmtPrice = REPRICE
    ib.placeOrder(contract, order)
    _assert_modify_message(sent[-1])
    _assert_broker_risk_limits(order)
    assert order.volatility is None
