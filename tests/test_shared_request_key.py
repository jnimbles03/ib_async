"""Overlapping account refreshes must not share one request slot.

Position, open-order, completed-order, and account-value refreshes finish
through one future stored under a fixed key. These tests drive the public
request methods and the socket decoder. A second refresh has to be rejected
or left unsent until the first refresh's end message, and the first caller
has to receive every row that arrived for it.

The overlap tests fail while a later refresh replaces that future and clears
the row list.
"""

import asyncio
import logging
import struct

import pytest

import ib_async as ibi

SERVER_VERSION = 176

REQ_OPEN_ORDERS = 5
REQ_ACCOUNT_UPDATES = 6
REQ_ALL_OPEN_ORDERS = 16
REQ_REQUEST_FA = 18
REQ_SCANNER_PARAMETERS = 24
REQ_CURRENT_TIME = 49
REQ_POSITIONS = 61
REQ_MKT_DEPTH_EXCHANGES = 82
REQ_NEWS_PROVIDERS = 85
REQ_MARKET_RULE = 91
REQ_COMPLETED_ORDERS = 99


class RecordingTransport:
    """Stand-in for asyncio.Transport.write. Captures framed outbound API messages."""

    def __init__(self):
        self._buf = bytearray()

    def write(self, data: bytes):
        self._buf += data

    def write_eof(self):
        pass

    def close(self):
        pass

    def messages(self) -> list[list[str]]:
        data = bytes(self._buf)
        msgs: list[list[str]] = []
        index = 0
        while index + 4 <= len(data):
            size = struct.unpack_from(">I", data, index)[0]
            index += 4
            if index + size > len(data):
                break
            payload = data[index : index + size].decode()
            index += size
            fields = payload.split("\0")
            if fields and fields[-1] == "":
                fields.pop()
            msgs.append(fields)
        return msgs


def _count(transport: RecordingTransport, msg_id: int) -> int:
    return sum(
        1 for fields in transport.messages() if fields and int(fields[0]) == msg_id
    )


def _feed(client, fields: list[str]) -> None:
    """Deliver one inbound frame the way Connection.data_received does."""
    payload = ("\0".join(fields) + "\0").encode()
    client.conn.data_received(struct.pack(">I", len(payload)) + payload)


def _connect(ib: ibi.IB) -> RecordingTransport:
    transport = RecordingTransport()
    ib.client.conn.transport = transport
    # Handshake: two fields, no message id. Client.connectAsync's reader
    # treats that as the server version and marks the socket connected.
    _feed(ib.client, [str(SERVER_VERSION), "20260101 00:00:00"])
    assert ib.client.isConnected()
    assert ib.client.decoder.serverVersion == SERVER_VERSION
    # disconnect() asks for connection stats, which require a ready API session.
    ib.client._apiReady = True
    transport._buf.clear()
    return transport


async def _begin(awaitable):
    """Start a request. Coroutines run until their first wait; futures are returned as-is."""
    if not asyncio.iscoroutine(awaitable):
        return awaitable
    task = asyncio.ensure_future(awaitable)
    await asyncio.sleep(0)
    if task.done() and not task.cancelled() and task.exception() is not None:
        raise task.exception()
    return task


def _symbols_from_trades(trades) -> set[str]:
    return {trade.contract.symbol for trade in trades}


def _position_symbols(positions) -> set[str]:
    return {position.contract.symbol for position in positions}


def _open_order_fields(
    order_id: int, perm_id: int, symbol: str, con_id: int, client_id: int = 7
) -> list[str]:
    """Inbound openOrder (message 5) for server version 176.

    Field order matches Decoder.openOrder at that version, including the
    faProfile slot used when serverVersion < 177 and the tail used when
    serverVersion >= 170.
    """
    return [
        "5",
        str(order_id),
        str(con_id),
        symbol,
        "STK",
        "",
        "0",
        "",
        "",
        "SMART",
        "USD",
        symbol,
        symbol,
        "BUY",
        "10",
        "LMT",
        "1",
        "0",
        "GTC",
        "",
        "DU111",
        "O",
        "0",
        "",
        str(client_id),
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
        "",
        "",
        "",
        "",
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
        "",
        "",
        "",
        "",
        "0",
        "0",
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
        "",
    ]


def _completed_order_fields(perm_id: int, symbol: str, con_id: int) -> list[str]:
    """Inbound completedOrder (message 101) for server version 176."""
    return [
        "101",
        str(con_id),
        symbol,
        "STK",
        "",
        "0",
        "",
        "",
        "SMART",
        "USD",
        symbol,
        symbol,
        "SELL",
        "4",
        "LMT",
        "2",
        "0",
        "DAY",
        "",
        "DU111",
        "C",
        "0",
        "",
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
        "",
        "",
        "0",
        "",
        "-1",
        "",
        "",
        "",
        "",
        "",
        "0",
        "0",
        "0",
        "",
        "0",
        "0",
        "",
        "",
        "",
        "",
        "0",
        "0",
        "",
        "",
        "",
        "0",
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
        "",
        "",
        "Filled",
        "0",
        "0",
        "0",
        "",
        "",
        "",
        "",
        "0",
        "0",
        "",
        "",
        "",
        "",
        "0",
        "",
        "0",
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
    ]


def _position_fields(
    symbol: str, con_id: int, size: str, account: str = "DU111"
) -> list[str]:
    return [
        "61",
        "1",
        account,
        str(con_id),
        symbol,
        "STK",
        "",
        "0",
        "",
        "",
        "SMART",
        "USD",
        symbol,
        symbol,
        size,
        "5",
    ]


@pytest.fixture
def ib():
    return ibi.IB()


@pytest.fixture
def gateway(ib):
    return _connect(ib)


async def test_one_open_order_refresh_returns_every_row(ib, gateway, caplog):
    """A single refresh is the control: both rows survive the real decoder."""

    async def scenario():
        with caplog.at_level(logging.ERROR):
            pending = await _begin(ib.reqOpenOrdersAsync())
            assert _count(gateway, REQ_OPEN_ORDERS) == 1
            _feed(ib.client, _open_order_fields(1, 101, "AAA", 11))
            _feed(ib.client, _open_order_fields(2, 102, "BBB", 12))
            _feed(ib.client, ["53", "1"])
            trades = await asyncio.wait_for(pending, 0.2)
        assert _symbols_from_trades(trades) == {"AAA", "BBB"}
        assert not [
            record for record in caplog.records if record.levelno >= logging.ERROR
        ]

    await scenario()


async def test_one_position_refresh_returns_every_row(ib, gateway, caplog):
    async def scenario():
        with caplog.at_level(logging.ERROR):
            pending = await _begin(ib.reqPositionsAsync())
            assert _count(gateway, REQ_POSITIONS) == 1
            _feed(ib.client, _position_fields("AAA", 11, "10"))
            _feed(ib.client, _position_fields("BBB", 12, "3"))
            _feed(ib.client, ["62", "1"])
            positions = await asyncio.wait_for(pending, 0.2)
        assert _position_symbols(positions) == {"AAA", "BBB"}
        assert not [
            record for record in caplog.records if record.levelno >= logging.ERROR
        ]

    await scenario()


async def test_one_completed_order_refresh_returns_every_row(ib, gateway, caplog):
    async def scenario():
        with caplog.at_level(logging.ERROR):
            pending = await _begin(ib.reqCompletedOrdersAsync(False))
            assert _count(gateway, REQ_COMPLETED_ORDERS) == 1
            _feed(ib.client, _completed_order_fields(201, "AAA", 11))
            _feed(ib.client, _completed_order_fields(202, "BBB", 12))
            _feed(ib.client, ["102", "1"])
            trades = await asyncio.wait_for(pending, 0.2)
        assert _symbols_from_trades(trades) == {"AAA", "BBB"}
        assert not [
            record for record in caplog.records if record.levelno >= logging.ERROR
        ]

    await scenario()


async def _overlap_snapshot(
    ib,
    gateway,
    start_first,
    start_second,
    second_msg,
    deliver_row,
    deliver_end,
    identity,
):
    """Second refresh must not be on the wire, and must not drop rows already stored."""
    first = await _begin(start_first())
    deliver_row("AAA", 11)
    before = _count(gateway, second_msg)
    try:
        second = await _begin(start_second())
    except Exception:  # noqa: BLE001 - a rejected refresh may raise any error
        second = None
    sent_early = _count(gateway, second_msg) != before
    deliver_row("BBB", 12)
    deliver_end()
    await asyncio.sleep(0)
    if (
        second is not None
        and second.done()
        and not second.cancelled()
        and second.exception() is None
    ):
        got = identity(second.result())
        assert {"AAA", "BBB"} <= got and first.done(), (
            f"overlapping refresh finished the later caller with {got} "
            f"(first done={first.done()}), omitting rows stored before "
            "the second refresh replaced the list"
        )
    assert first.done(), "the first refresh is still pending after its end message"
    assert identity(first.result()) == {"AAA", "BBB"}
    assert not sent_early, (
        "a second refresh was written while the first refresh was still pending"
    )
    if second is not None and not second.done():
        deliver_row("CCC", 13)
        deliver_end()
        second_rows = await asyncio.wait_for(asyncio.ensure_future(second), 0.2)
        assert "CCC" in identity(second_rows)
        assert "AAA" not in identity(second_rows)


async def test_own_and_all_open_orders_keep_a_full_snapshot(ib, gateway):
    async def scenario():
        await _overlap_snapshot(
            ib,
            gateway,
            ib.reqOpenOrdersAsync,
            ib.reqAllOpenOrdersAsync,
            REQ_ALL_OPEN_ORDERS,
            lambda symbol, con_id: _feed(
                ib.client, _open_order_fields(con_id, 100 + con_id, symbol, con_id)
            ),
            lambda: _feed(ib.client, ["53", "1"]),
            _symbols_from_trades,
        )

    await scenario()


async def test_second_position_refresh_keeps_a_full_snapshot(ib, gateway):
    async def scenario():
        calls = {"n": 0}

        def start():
            calls["n"] += 1
            return ib.reqPositionsAsync()

        await _overlap_snapshot(
            ib,
            gateway,
            start,
            start,
            REQ_POSITIONS,
            lambda symbol, con_id: _feed(
                ib.client, _position_fields(symbol, con_id, "10")
            ),
            lambda: _feed(ib.client, ["62", "1"]),
            _position_symbols,
        )

    await scenario()


async def test_second_completed_order_refresh_keeps_a_full_snapshot(ib, gateway):
    async def scenario():
        def start():
            return ib.reqCompletedOrdersAsync(False)

        await _overlap_snapshot(
            ib,
            gateway,
            start,
            start,
            REQ_COMPLETED_ORDERS,
            lambda symbol, con_id: _feed(
                ib.client, _completed_order_fields(100 + con_id, symbol, con_id)
            ),
            lambda: _feed(ib.client, ["102", "1"]),
            _symbols_from_trades,
        )

    await scenario()


async def test_second_account_update_does_not_finish_on_the_first_download(ib, gateway):
    async def scenario():
        first = await _begin(ib.reqAccountUpdatesAsync("DU111"))
        assert _count(gateway, REQ_ACCOUNT_UPDATES) == 1
        _feed(ib.client, ["6", "2", "NetLiquidation", "1000", "USD", "DU111"])
        before = _count(gateway, REQ_ACCOUNT_UPDATES)
        try:
            second = await _begin(ib.reqAccountUpdatesAsync("DU222"))
        except Exception:  # noqa: BLE001 - a rejected refresh may raise any error
            second = None
        sent_early = _count(gateway, REQ_ACCOUNT_UPDATES) != before
        _feed(ib.client, ["54", "1", "DU111"])
        await asyncio.sleep(0)
        if (
            second is not None
            and second.done()
            and not second.cancelled()
            and second.exception() is None
            and not first.done()
        ):
            raise AssertionError(
                "the first account download completed the later caller and left the first waiting"
            )
        assert first.done(), (
            "the first account refresh is still pending after its download end"
        )
        assert not sent_early, (
            "a second account refresh was written while the first was still pending"
        )
        assert any(
            value.account == "DU111"
            and value.tag == "NetLiquidation"
            and value.value == "1000"
            for value in ib.accountValues()
        )
        if second is not None:
            assert not second.done() or any(
                value.account == "DU222" for value in ib.accountValues()
            )
            if not second.done():
                _feed(ib.client, ["6", "2", "NetLiquidation", "50", "USD", "DU222"])
                _feed(ib.client, ["54", "1", "DU222"])
                await asyncio.wait_for(asyncio.ensure_future(second), 0.2)
                assert any(
                    value.account == "DU222" and value.value == "50"
                    for value in ib.accountValues()
                )

    await scenario()


async def _overlap_single_payload(ib, gateway, start, msg_id, deliver, read):
    first = await _begin(start("one"))
    try:
        second = await _begin(start("two"))
    except Exception:  # noqa: BLE001 - a rejected refresh may raise any error
        second = None
    sent_early = _count(gateway, msg_id) != 1
    deliver("one")
    await asyncio.sleep(0)
    if (
        second is not None
        and second.done()
        and not second.cancelled()
        and second.exception() is None
        and not first.done()
    ):
        raise AssertionError(
            "the first reply completed the later caller with "
            f"{read(second.result())!r} and left the first caller waiting"
        )
    assert first.done(), "the first request is still pending after its reply"
    assert read(first.result()) == "one"
    assert not sent_early, (
        "a second request was written while the first was still pending"
    )
    if second is not None and not second.done():
        deliver("two")
        await asyncio.sleep(0)
        second_value = await asyncio.wait_for(asyncio.ensure_future(second), 0.2)
        assert read(second_value) == "two"


async def test_second_current_time_does_not_take_the_first_reply(ib, gateway):
    async def scenario():
        def start(_which):
            return ib.reqCurrentTimeAsync()

        def deliver(which):
            stamp = "1700000000" if which == "one" else "1700000060"
            _feed(ib.client, ["49", "1", stamp])

        def read(value):
            return "one" if int(value.timestamp()) == 1700000000 else "two"

        await _overlap_single_payload(
            ib, gateway, start, REQ_CURRENT_TIME, deliver, read
        )

    await scenario()


async def test_second_market_depth_exchange_request_does_not_take_the_first_reply(
    ib, gateway
):
    async def scenario():
        def start(_which):
            return ib.reqMktDepthExchangesAsync()

        def deliver(which):
            exchange = "AAA" if which == "one" else "BBB"
            _feed(ib.client, ["80", "1", exchange, "STK", "NYSE", "Deep", "1"])

        def read(value):
            assert len(value) == 1
            return "one" if value[0].exchange == "AAA" else "two"

        await _overlap_single_payload(
            ib, gateway, start, REQ_MKT_DEPTH_EXCHANGES, deliver, read
        )

    await scenario()


async def test_second_scanner_parameter_request_does_not_take_the_first_reply(
    ib, gateway
):
    async def scenario():
        def start(_which):
            return ib.reqScannerParametersAsync()

        def deliver(which):
            _feed(ib.client, ["19", "1", which])

        await _overlap_single_payload(
            ib, gateway, start, REQ_SCANNER_PARAMETERS, deliver, lambda value: value
        )

    await scenario()


async def test_second_news_provider_request_does_not_take_the_first_reply(ib, gateway):
    async def scenario():
        def start(_which):
            return ib.reqNewsProvidersAsync()

        def deliver(which):
            _feed(ib.client, ["85", "1", which, which])

        def read(value):
            assert len(value) == 1
            return value[0].code

        await _overlap_single_payload(
            ib, gateway, start, REQ_NEWS_PROVIDERS, deliver, read
        )

    await scenario()


async def test_second_request_fa_does_not_take_the_first_reply(ib, gateway):
    async def scenario():
        def start(which):
            # faDataType is only echoed on the request, not on the reply.
            return ib.requestFAAsync(1 if which == "one" else 2)

        def deliver(which):
            _feed(ib.client, ["16", "1", "1", which])

        try:
            await _overlap_single_payload(
                ib, gateway, start, REQ_REQUEST_FA, deliver, lambda value: value
            )
        finally:
            current = asyncio.current_task()
            for task in asyncio.all_tasks():
                if task is not current and not task.done():
                    task.cancel()

    await scenario()


async def test_second_market_rule_request_for_the_same_id_does_not_take_the_first_reply(
    ib, gateway
):
    async def scenario():
        def start(_which):
            return ib.reqMarketRuleAsync(26)

        def deliver(which):
            low = "0" if which == "one" else "10"
            _feed(ib.client, ["93", "26", "1", low, "0.01"])

        def read(value):
            assert value is not None and len(value) == 1
            return "one" if value[0].lowEdge == 0 else "two"

        try:
            await _overlap_single_payload(
                ib, gateway, start, REQ_MARKET_RULE, deliver, read
            )
        finally:
            current = asyncio.current_task()
            for task in asyncio.all_tasks():
                if task is not current and not task.done():
                    task.cancel()

    await scenario()
