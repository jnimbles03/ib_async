"""Portfolio rows with a blank numeric field must still be stored.

The IB socket protocol encodes an unset number as an empty field (see
``Client.send``). ``Decoder.updatePortfolio`` currently passes those fields
to ``float`` directly, ``Decoder.interpret`` logs the exception, and the
portfolio cache never receives the holding. These tests fail until each
portfolio number keeps the unset sentinel and the holding is stored.
"""

import asyncio
import inspect
import struct

import pytest

from ib_async.client import Client
from ib_async.ib import IB, StartupFetch, StartupFetchALL
from ib_async.util import UNSET_DOUBLE

ACCOUNT = "DU1111111"
SERVER_VERSION = 176

# Decoder.updatePortfolio unpacks these six numbers with a bare float().
PORTFOLIO_NUMBERS = (
    "position",
    "marketPrice",
    "marketValue",
    "averageCost",
    "unrealizedPNL",
    "realizedPNL",
)


def frame(fields: list[str]) -> bytes:
    """Length-prefixed message, the framing ``Client._onSocketHasData`` reads."""
    body = ("\0".join(fields) + "\0").encode()
    return struct.pack(">I", len(body)) + body


def portfolio_fields(
    *,
    con_id: int = 265598,
    symbol: str = "AAPL",
    sec_type: str = "STK",
    position: str = "100",
    market_price: str = "150.25",
    market_value: str = "15025",
    average_cost: str = "149.5",
    unrealized_pnl: str = "75",
    realized_pnl: str = "-3.25",
    account: str = ACCOUNT,
) -> list[str]:
    """One updatePortfolio message (id 7) in the order the decoder unpacks."""
    return [
        "7",
        "1",
        str(con_id),
        symbol,
        sec_type,
        "",
        "0",
        "",
        "",
        "NASDAQ",
        "USD",
        symbol,
        "NMS",
        position,
        market_price,
        market_value,
        average_cost,
        unrealized_pnl,
        realized_pnl,
        account,
    ]


def deliver(ib: IB, payload: bytes) -> None:
    """Feed socket bytes through the same callback the connection uses."""
    ib.client._serverVersion = SERVER_VERSION
    ib.client.decoder.serverVersion = SERVER_VERSION
    ib.client._onSocketHasData(payload)


def item_for(ib: IB, account: str, con_id: int):
    for item in ib.portfolio(account):
        if item.contract.conId == con_id:
            return item
    return None


def exposure(ib: IB, account: str) -> float:
    """Size a strategy would see if it summed the cached portfolio."""
    return sum(item.position for item in ib.portfolio(account))


class Gateway:
    """Minimal peer that speaks the handshake and startup replies.

    It only builds the bytes this client already parses. The client code
    under test does the decoding.
    """

    def __init__(self, portfolio_rows: list[list[str]]):
        self.portfolio_rows = portfolio_rows
        self.requests: list[list[str]] = []
        self.server: asyncio.AbstractServer | None = None

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    async def close(self) -> None:
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            await reader.readuntil(b"API\0")
            version_len = struct.unpack(">I", await reader.readexactly(4))[0]
            await reader.readexactly(version_len)
            writer.write(frame([str(SERVER_VERSION), "20260101 00:00:00"]))
            await writer.drain()
            while True:
                header = await reader.readexactly(4)
                size = struct.unpack(">I", header)[0]
                raw = await reader.readexactly(size)
                fields = raw.decode().split("\0")
                fields.pop()
                self.requests.append(fields)
                for reply in self._replies(fields):
                    writer.write(frame(reply))
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except (ConnectionResetError, BrokenPipeError):
                pass

    def _replies(self, fields: list[str]) -> list[list[str]]:
        msg_id = int(fields[0])
        if msg_id == 71:  # startApi
            return [["9", "1", "1"], ["15", "1", ACCOUNT]]
        if msg_id == 61:  # reqPositions
            return [["62", "1"]]
        if msg_id == 5:  # reqOpenOrders
            return [["53", "1"]]
        if msg_id == 99:  # reqCompletedOrders
            return [["102"]]
        if msg_id == 6:  # reqAccountUpdates
            return [*self.portfolio_rows, ["54", "1", ACCOUNT]]
        if msg_id == 76:  # reqAccountUpdatesMulti
            return [["74", "1", fields[2]]]
        if msg_id == 7:  # reqExecutions
            return [["55", "1", fields[2]]]
        return []


@pytest.fixture
def ib():
    app = IB()
    yield app
    app.disconnect()


def test_default_connect_requests_account_and_portfolio_updates():
    """Default startup is what subscribes to portfolio rows."""
    assert StartupFetch.ACCOUNT_UPDATES in StartupFetchALL
    for method in (IB.connect, IB.connectAsync):
        default = inspect.signature(method).parameters["fetchFields"].default
        assert default == StartupFetchALL
    app = IB()
    sent: list[str] = []
    app.client.connState = Client.CONNECTED
    app.client.sendMsg = sent.append  # type: ignore[method-assign]
    try:
        app.client.reqAccountUpdates(True, ACCOUNT)
    finally:
        app.client.connState = Client.DISCONNECTED
    fields = sent[0].split("\0")
    assert fields[:4] == ["6", "2", "1", ACCOUNT]


def test_populated_portfolio_row_is_cached(ib: IB):
    deliver(ib, frame(portfolio_fields()))
    item = item_for(ib, ACCOUNT, 265598)
    assert item is not None
    assert item.position == 100
    assert item.marketPrice == 150.25
    assert item.marketValue == 15025
    assert item.averageCost == 149.5
    assert item.unrealizedPNL == 75
    assert item.realizedPNL == -3.25
    assert item.account == ACCOUNT
    assert exposure(ib, ACCOUNT) == 100


def test_explicit_zero_is_not_the_unset_sentinel(ib: IB):
    deliver(
        ib,
        frame(
            portfolio_fields(
                position="1",
                market_price="0",
                market_value="0",
                average_cost="0",
                unrealized_pnl="0",
                realized_pnl="0",
            )
        ),
    )
    item = item_for(ib, ACCOUNT, 265598)
    assert item is not None
    assert item.position == 1
    assert item.marketPrice == 0
    assert item.marketValue == 0
    assert item.averageCost == 0
    assert item.unrealizedPNL == 0
    assert item.realizedPNL == 0

    deliver(ib, frame(portfolio_fields(position="0", market_price="0")))
    assert item_for(ib, ACCOUNT, 265598) is None
    assert exposure(ib, ACCOUNT) == 0


@pytest.mark.parametrize("blank", PORTFOLIO_NUMBERS)
def test_blank_portfolio_number_keeps_the_holding(ib: IB, blank: str):
    kwargs = {
        "position": "100",
        "market_price": "150.25",
        "market_value": "15025",
        "average_cost": "149.5",
        "unrealized_pnl": "75",
        "realized_pnl": "-3.25",
    }
    wire_name = {
        "position": "position",
        "marketPrice": "market_price",
        "marketValue": "market_value",
        "averageCost": "average_cost",
        "unrealizedPNL": "unrealized_pnl",
        "realizedPNL": "realized_pnl",
    }[blank]
    kwargs[wire_name] = ""
    seen: list = []
    ib.updatePortfolioEvent += seen.append
    deliver(ib, frame(portfolio_fields(**kwargs)))

    item = item_for(ib, ACCOUNT, 265598)
    assert item is not None
    assert seen and seen[0].contract.conId == 265598
    expected = {
        "position": 100.0,
        "marketPrice": 150.25,
        "marketValue": 15025.0,
        "averageCost": 149.5,
        "unrealizedPNL": 75.0,
        "realizedPNL": -3.25,
    }
    expected[blank] = UNSET_DOUBLE
    for name, value in expected.items():
        assert getattr(item, name) == value
    if blank != "position":
        assert exposure(ib, ACCOUNT) == 100


def test_blank_price_and_profit_in_one_row_keep_the_holding(ib: IB):
    deliver(
        ib,
        frame(
            portfolio_fields(
                market_price="",
                unrealized_pnl="",
                realized_pnl="",
            )
        ),
    )
    item = item_for(ib, ACCOUNT, 265598)
    assert item is not None
    assert item.position == 100
    assert item.marketValue == 15025
    assert item.averageCost == 149.5
    assert item.marketPrice == UNSET_DOUBLE
    assert item.unrealizedPNL == UNSET_DOUBLE
    assert item.realizedPNL == UNSET_DOUBLE
    assert exposure(ib, ACCOUNT) == 100


def test_blank_row_does_not_drop_a_sibling_holding(ib: IB):
    blank = portfolio_fields(market_price="", unrealized_pnl="")
    other = portfolio_fields(
        con_id=756733,
        symbol="SPY",
        position="5",
        market_price="500",
        market_value="2500",
        average_cost="480",
        unrealized_pnl="100",
        realized_pnl="2",
    )
    deliver(ib, frame(blank) + frame(other) + frame(["54", "1", ACCOUNT]))
    blank_item = item_for(ib, ACCOUNT, 265598)
    other_item = item_for(ib, ACCOUNT, 756733)
    assert blank_item is not None
    assert blank_item.position == 100
    assert blank_item.marketPrice == UNSET_DOUBLE
    assert blank_item.unrealizedPNL == UNSET_DOUBLE
    assert other_item is not None
    assert other_item.position == 5
    assert other_item.marketPrice == 500
    assert exposure(ib, ACCOUNT) == 105


def test_closing_update_with_blank_price_removes_the_holding(ib: IB):
    deliver(ib, frame(portfolio_fields(position="40", market_price="10")))
    assert exposure(ib, ACCOUNT) == 40
    deliver(
        ib,
        frame(
            portfolio_fields(
                position="0",
                market_price="",
                market_value="",
                unrealized_pnl="",
                realized_pnl="",
            )
        ),
    )
    assert item_for(ib, ACCOUNT, 265598) is None
    assert exposure(ib, ACCOUNT) == 0


def test_blank_field_survives_a_split_tcp_packet(ib: IB):
    payload = frame(portfolio_fields(market_price=""))
    deliver(ib, payload[:3])
    assert item_for(ib, ACCOUNT, 265598) is None
    deliver(ib, payload[3:])
    item = item_for(ib, ACCOUNT, 265598)
    assert item is not None
    assert item.position == 100
    assert item.marketPrice == UNSET_DOUBLE
    assert exposure(ib, ACCOUNT) == 100


@pytest.mark.asyncio
async def test_default_connect_keeps_holding_when_gateway_leaves_numbers_blank():
    """The attack path: default connect, then a portfolio row with blanks."""
    rows = [
        portfolio_fields(market_price="", unrealized_pnl=""),
        portfolio_fields(
            con_id=756733,
            symbol="SPY",
            position="5",
            market_price="500",
            market_value="2500",
            average_cost="480",
            unrealized_pnl="100",
            realized_pnl="2",
        ),
    ]
    gateway = Gateway(rows)
    port = await gateway.start()
    app = IB()
    try:
        await app.connectAsync("127.0.0.1", port, clientId=1, timeout=2)
        account_updates = [req for req in gateway.requests if req[0] == "6"]
        assert account_updates
        assert account_updates[0][:4] == ["6", "2", "1", ACCOUNT]

        item = item_for(app, ACCOUNT, 265598)
        assert item is not None
        assert item.position == 100
        assert item.marketValue == 15025
        assert item.averageCost == 149.5
        assert item.realizedPNL == -3.25
        assert item.marketPrice == UNSET_DOUBLE
        assert item.unrealizedPNL == UNSET_DOUBLE
        other = item_for(app, ACCOUNT, 756733)
        assert other is not None and other.position == 5
        assert exposure(app, ACCOUNT) == 105
    finally:
        app.disconnect()
        await gateway.close()
