"""Contracts that share a gateway conId must stay distinct instruments.

Combination contracts are documented to arrive with one shared conId, and a
continuous future is documented to arrive with the front-month outright's
conId. Equality, hashing, order selection, execution handling, and position
storage must not treat those as the same instrument.

These tests fail while that identity bug is present.
"""

import asyncio
import struct

import pytest

from ib_async import IB, Bag, ComboLeg, ContFuture, Future, Stock
from ib_async.order import LimitOrder, OrderStatus

# Documented in Contract.isHashable: every bag is given this conId.
SHARED_BAG_CONID = 28812380
FRONT_MONTH_CONID = 551601673
ACCOUNT = "DU1234567"


def deliver(ib: IB, *fields: object) -> None:
    """Feed one length-prefixed gateway message through the socket parser."""
    payload = ("\0".join(str(field) for field in fields) + "\0").encode()
    ib.client._onSocketHasData(struct.pack(">I", len(payload)) + payload)


def contract_details_fields(
    req_id: int,
    con_id: int,
    symbol: str,
    sec_type: str,
    exchange: str,
    currency: str,
    last_trade: str = "",
) -> list[str]:
    """Fields of a server-version >= 164 contractDetails message.

    The layout matches Decoder.contractDetails. That message has no combo
    legs, which is the gateway shape this library parses.
    """
    return [
        "10",
        str(req_id),
        symbol,
        sec_type,
        last_trade,
        "0",
        "",
        exchange,
        currency,
        "",
        "",
        "",
        str(con_id),
        "0.01",
        "",
        "",
        exchange,
        "1",
        "0",
        symbol,
        "",
        "",
        "",
        "",
        "",
        "US/Central",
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
        "",
        "0",
        "0",
        "0",
    ]


def open_order_fields(
    order_id: int,
    perm_id: int,
    con_id: int,
    symbol: str,
    sec_type: str,
    exchange: str,
    currency: str,
    legs: list[tuple[int, int, str]],
    last_trade: str = "",
    order_ref: str = "",
) -> list[str]:
    """Fields of an openOrder message, including combo legs when present.

    The layout matches Decoder.openOrder at server version 178.
    """
    fields = [
        "5",
        str(order_id),
        str(con_id),
        symbol,
        sec_type,
        last_trade,
        "0",
        "",
        "",
        exchange,
        currency,
        "",
        "",
        "BUY",
        "1",
        "LMT",
        "1.25",
        "0",
        "GTC",
        "",
        ACCOUNT,
        "",
        "0",
        order_ref,
        "1",
        str(perm_id),
        "0",
        "0",
        "0",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "0",
        "",
        "0",
        "",
        "-1",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "",
        "",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "",
        str(len(legs)),
    ]
    for leg_con_id, ratio, action in legs:
        fields += [str(leg_con_id), str(ratio), action, exchange, "0", "0", "", "-1"]
    fields += [
        "0",
        "0",
        "0",
        "0",
        "0",
        "",
        "0",
        "",
        "",
        "0",
        "0",
        "",
        "0",
        "0",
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
        "0",
        "0",
        "0",
        "USD",
        "",
        "0",
        "0",
        "0",
        "",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "",
        "",
        "",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
        "0",
    ]
    return fields


def position_fields(
    con_id: int,
    symbol: str,
    sec_type: str,
    exchange: str,
    currency: str,
    size: float,
    last_trade: str = "",
) -> tuple[object, ...]:
    """Fields of a position message. The layout matches Decoder.position."""
    return (
        "61",
        "1",
        ACCOUNT,
        con_id,
        symbol,
        sec_type,
        last_trade,
        "0",
        "",
        "",
        exchange,
        currency,
        "",
        "",
        size,
        "1.5",
    )


def portfolio_fields(
    con_id: int,
    symbol: str,
    sec_type: str,
    exchange: str,
    currency: str,
    size: float,
    last_trade: str = "",
) -> tuple[object, ...]:
    """Fields of an updatePortfolio message. The layout matches Decoder.updatePortfolio."""
    return (
        "7",
        "1",
        con_id,
        symbol,
        sec_type,
        last_trade,
        "0",
        "",
        "",
        exchange,
        currency,
        "",
        "",
        size,
        "1",
        "1",
        "1",
        "0",
        "0",
        ACCOUNT,
    )


def exec_details_fields(
    order_id: int,
    con_id: int,
    symbol: str,
    sec_type: str,
    exchange: str,
    currency: str,
    exec_id: str,
    last_trade: str = "",
) -> tuple[object, ...]:
    """Fields of an execDetails message at server version 178."""
    return (
        "11",
        "-1",
        order_id,
        con_id,
        symbol,
        sec_type,
        last_trade,
        "0",
        "",
        "",
        exchange,
        currency,
        "",
        "",
        exec_id,
        "20260101 12:00:00",
        ACCOUNT,
        exchange,
        "BOT",
        "1",
        "1.25",
        "0",
        "1",
        "0",
        "1",
        "1.25",
        "",
        "",
        "0",
        "",
        "0",
        "0",
    )


@pytest.fixture
def ib():
    session = IB()
    session.wrapper.clientId = 1
    session.client.clientId = 1
    deliver(session, "178", "20260101 12:00:00")
    deliver(session, "9", "1", "1")
    deliver(session, "15", "1", ACCOUNT)
    assert session.client.isReady()
    assert session.client.serverVersion() == 178
    yield session
    if session.client.isConnected():
        session.disconnect()


def legs(*specs: tuple[int, int, str]) -> list[ComboLeg]:
    return [
        ComboLeg(conId=con_id, ratio=ratio, action=action, exchange="SMART")
        for con_id, ratio, action in specs
    ]


async def qualify(ib: IB, specs: list[tuple[object, dict]]) -> None:
    """Run qualifyContractsAsync and answer each request from ``specs``.

    ``specs`` is a list of ``(contract, response)``. The response is the
    contract-details message the gateway returns for that request.
    """
    sent: list[str] = []
    original = ib.client.sendMsg

    def capture(msg: str) -> None:
        sent.append(msg)
        original(msg)

    ib.client.sendMsg = capture  # type: ignore[method-assign]
    task = asyncio.create_task(ib.qualifyContractsAsync(*(contract for contract, _ in specs)))
    await asyncio.sleep(0)
    ib.client.sendMsg = original  # type: ignore[method-assign]

    assert len(sent) == len(specs)
    for (contract, response), msg in zip(specs, sent):
        fields = msg.split("\0")
        assert fields[0] == "9"
        req_id = int(fields[2])
        deliver(
            ib,
            *contract_details_fields(
                req_id,
                response["conId"],
                response.get("symbol", contract.symbol),
                response["secType"],
                response.get("exchange", contract.exchange),
                response.get("currency", contract.currency),
                response.get("lastTrade", ""),
            ),
        )
        deliver(ib, "52", "1", str(req_id))

    result = await asyncio.wait_for(task, 2)
    assert all(item is not None for item in result)


def assert_identity(left, right, equal: bool) -> None:
    """Equality and hashing must agree, and a set must count that way."""
    assert (left == right) is equal
    assert (hash(left) == hash(right)) is equal
    assert (right in {left}) is equal
    assert len({left, right}) == (1 if equal else 2)
    if equal:
        assert {left: "kept"}[right] == "kept"


def test_distinct_stock_conids_stay_distinct_and_same_conid_stays_equal():
    apple = Stock("AAPL", "SMART", "USD", conId=265598)
    apple_routed = Stock("AAPL", "NASDAQ", "USD", conId=265598)
    ibm = Stock("IBM", "SMART", "USD", conId=8314)

    assert_identity(apple, apple_routed, True)
    assert_identity(apple, ibm, False)


async def test_qualified_combos_keep_their_legs_and_do_not_match(ib):
    """Two qualified SPY combos share the bag conId and must still differ by legs."""
    spread = Bag(
        symbol="SPY",
        exchange="SMART",
        currency="USD",
        comboLegs=legs((43645865, 1, "BUY"), (9408, 1, "SELL")),
    )
    reverse_spread = Bag(
        symbol="SPY",
        exchange="SMART",
        currency="USD",
        comboLegs=legs((320227571, 1, "BUY"), (9408, 1, "SELL")),
    )
    requested_spread = list(spread.comboLegs)
    requested_reverse = list(reverse_spread.comboLegs)
    response = {
        "conId": SHARED_BAG_CONID,
        "secType": "BAG",
        "symbol": "SPY",
        "exchange": "SMART",
        "currency": "USD",
    }

    await qualify(ib, [(spread, response), (reverse_spread, response)])

    assert spread.conId == SHARED_BAG_CONID
    assert reverse_spread.conId == SHARED_BAG_CONID
    assert spread.comboLegs == requested_spread
    assert reverse_spread.comboLegs == requested_reverse
    assert_identity(spread, reverse_spread, False)


async def test_qualified_continuous_future_is_not_the_front_month(ib):
    cont = ContFuture("ES", "CME", currency="USD")
    front = Future("ES", "202603", "CME", currency="USD")
    await qualify(
        ib,
        [
            (cont, {"conId": FRONT_MONTH_CONID, "secType": "CONTFUT", "symbol": "ES"}),
            (
                front,
                {
                    "conId": FRONT_MONTH_CONID,
                    "secType": "FUT",
                    "symbol": "ES",
                    "lastTrade": "202603",
                },
            ),
        ],
    )

    assert cont.secType == "CONTFUT"
    assert front.secType == "FUT"
    assert cont.conId == front.conId == FRONT_MONTH_CONID
    assert_identity(cont, front, False)

    same_continuous = ContFuture(
        "ES", "CME", currency="USD", conId=FRONT_MONTH_CONID
    )
    assert_identity(cont, same_continuous, True)


async def test_cancelling_one_qualified_instrument_leaves_the_other(ib):
    cont = ContFuture("ES", "CME", currency="USD")
    front = Future("ES", "202603", "CME", currency="USD")
    await qualify(
        ib,
        [
            (cont, {"conId": FRONT_MONTH_CONID, "secType": "CONTFUT", "symbol": "ES"}),
            (
                front,
                {
                    "conId": FRONT_MONTH_CONID,
                    "secType": "FUT",
                    "symbol": "ES",
                    "lastTrade": "202603",
                },
            ),
        ],
    )
    cont_trade = ib.placeOrder(cont, LimitOrder("BUY", 1, 5000))
    front_trade = ib.placeOrder(front, LimitOrder("SELL", 1, 5100))

    for trade in ib.openTrades():
        if trade.contract == cont:
            ib.cancelOrder(trade.order)

    assert cont_trade.orderStatus.status == OrderStatus.PendingCancel
    assert front_trade.orderStatus.status == OrderStatus.PendingSubmit


def test_open_combo_orders_with_the_shared_conid_do_not_match(ib):
    deliver(
        ib,
        *open_order_fields(
            11,
            9001,
            SHARED_BAG_CONID,
            "SPY",
            "BAG",
            "SMART",
            "USD",
            [(43645865, 1, "BUY"), (9408, 1, "SELL")],
            order_ref="spread",
        ),
    )
    deliver(
        ib,
        *open_order_fields(
            12,
            9002,
            SHARED_BAG_CONID,
            "SPY",
            "BAG",
            "SMART",
            "USD",
            [(320227571, 1, "BUY"), (9408, 1, "SELL")],
            order_ref="reverse-spread",
        ),
    )
    deliver(
        ib,
        *open_order_fields(
            13,
            9003,
            SHARED_BAG_CONID,
            "SPY",
            "BAG",
            "SMART",
            "USD",
            [(9408, 1, "SELL"), (43645865, 1, "BUY")],
            order_ref="spread-leg-order-swapped",
        ),
    )
    by_ref = {trade.order.orderRef: trade for trade in ib.openTrades()}
    spread = by_ref["spread"].contract
    reverse = by_ref["reverse-spread"].contract
    swapped = by_ref["spread-leg-order-swapped"].contract

    assert spread.conId == reverse.conId == SHARED_BAG_CONID
    assert [leg.conId for leg in spread.comboLegs] == [43645865, 9408]
    assert [leg.conId for leg in reverse.comboLegs] == [320227571, 9408]
    assert_identity(spread, reverse, False)
    assert_identity(spread, swapped, True)

    unqualified = Bag(
        symbol=spread.symbol,
        exchange=spread.exchange,
        currency=spread.currency,
        comboLegs=list(spread.comboLegs),
    )
    assert unqualified.conId == 0
    assert_identity(spread, unqualified, True)


def test_cancelling_one_combo_order_leaves_the_other_open(ib):
    deliver(
        ib,
        *open_order_fields(
            21,
            9101,
            SHARED_BAG_CONID,
            "SPY",
            "BAG",
            "SMART",
            "USD",
            [(43645865, 1, "BUY"), (9408, 1, "SELL")],
            order_ref="spread",
        ),
    )
    deliver(
        ib,
        *open_order_fields(
            22,
            9102,
            SHARED_BAG_CONID,
            "SPY",
            "BAG",
            "SMART",
            "USD",
            [(320227571, 1, "BUY"), (9408, 1, "SELL")],
            order_ref="reverse-spread",
        ),
    )
    by_ref = {trade.order.orderRef: trade for trade in ib.openTrades()}
    spread = by_ref["spread"]
    reverse = by_ref["reverse-spread"]

    for trade in ib.openTrades():
        if trade.contract == spread.contract:
            ib.cancelOrder(trade.order)

    assert spread.orderStatus.status == OrderStatus.PendingCancel
    assert reverse.orderStatus.status == OrderStatus.Submitted


def test_execution_is_not_rewritten_to_the_other_instrument(ib):
    deliver(
        ib,
        *open_order_fields(
            31,
            9201,
            FRONT_MONTH_CONID,
            "ES",
            "FUT",
            "CME",
            "USD",
            [],
            last_trade="202603",
            order_ref="front",
        ),
    )
    deliver(
        ib,
        *open_order_fields(
            32,
            9202,
            SHARED_BAG_CONID,
            "SPY",
            "BAG",
            "SMART",
            "USD",
            [(43645865, 1, "BUY"), (9408, 1, "SELL")],
            order_ref="spread",
        ),
    )
    front = next(trade for trade in ib.openTrades() if trade.order.orderRef == "front")
    spread = next(trade for trade in ib.openTrades() if trade.order.orderRef == "spread")

    deliver(
        ib,
        *exec_details_fields(
            front.order.orderId,
            FRONT_MONTH_CONID,
            "ES",
            "CONTFUT",
            "CME",
            "USD",
            "exec-cont",
        ),
    )
    deliver(
        ib,
        *exec_details_fields(
            spread.order.orderId,
            SHARED_BAG_CONID,
            "QQQ",
            "BAG",
            "SMART",
            "USD",
            "exec-other-bag",
        ),
    )

    continuous_fill = ib.fills()[0]
    other_bag_fill = ib.fills()[1]
    assert continuous_fill.contract.secType == "CONTFUT"
    assert continuous_fill.contract.lastTradeDateOrContractMonth == ""
    assert continuous_fill.contract is not front.contract
    assert other_bag_fill.contract.symbol == "QQQ"
    assert other_bag_fill.contract is not spread.contract


def test_position_updates_keep_instruments_that_share_a_conid(ib):
    deliver(ib, *position_fields(SHARED_BAG_CONID, "SPY", "BAG", "SMART", "USD", 3))
    deliver(ib, *position_fields(SHARED_BAG_CONID, "QQQ", "BAG", "SMART", "USD", 5))
    deliver(
        ib,
        *position_fields(
            FRONT_MONTH_CONID, "ES", "FUT", "CME", "USD", 2, last_trade="202603"
        ),
    )
    deliver(ib, *position_fields(FRONT_MONTH_CONID, "ES", "CONTFUT", "CME", "USD", 1))

    held = {(position.contract.secType, position.contract.symbol): position.position for position in ib.positions()}
    assert held == {("BAG", "SPY"): 3.0, ("BAG", "QQQ"): 5.0, ("FUT", "ES"): 2.0, ("CONTFUT", "ES"): 1.0}

    deliver(ib, *position_fields(SHARED_BAG_CONID, "QQQ", "BAG", "SMART", "USD", 0))
    deliver(ib, *position_fields(FRONT_MONTH_CONID, "ES", "FUT", "CME", "USD", 0, last_trade="202603"))

    remaining = {(position.contract.secType, position.contract.symbol): position.position for position in ib.positions()}
    assert remaining == {("BAG", "SPY"): 3.0, ("CONTFUT", "ES"): 1.0}


def test_portfolio_updates_keep_instruments_that_share_a_conid(ib):
    deliver(ib, *portfolio_fields(SHARED_BAG_CONID, "SPY", "BAG", "SMART", "USD", 3))
    deliver(ib, *portfolio_fields(SHARED_BAG_CONID, "QQQ", "BAG", "SMART", "USD", 5))
    deliver(
        ib,
        *portfolio_fields(
            FRONT_MONTH_CONID, "ES", "FUT", "CME", "USD", 2, last_trade="202603"
        ),
    )
    deliver(ib, *portfolio_fields(FRONT_MONTH_CONID, "ES", "CONTFUT", "CME", "USD", 1))

    held = {
        (item.contract.secType, item.contract.symbol): item.position
        for item in ib.portfolio()
    }
    assert held == {
        ("BAG", "SPY"): 3.0,
        ("BAG", "QQQ"): 5.0,
        ("FUT", "ES"): 2.0,
        ("CONTFUT", "ES"): 1.0,
    }

    deliver(ib, *portfolio_fields(SHARED_BAG_CONID, "SPY", "BAG", "SMART", "USD", 0))
    deliver(
        ib,
        *portfolio_fields(
            FRONT_MONTH_CONID, "ES", "CONTFUT", "CME", "USD", 0
        ),
    )
    remaining = {
        (item.contract.secType, item.contract.symbol): item.position
        for item in ib.portfolio()
    }
    assert remaining == {("BAG", "QQQ"): 5.0, ("FUT", "ES"): 2.0}
