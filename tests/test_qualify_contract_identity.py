"""Contract qualification must not adopt a different instrument.

The gateway answers reqContractDetails on the socket. qualifyContractsAsync
may copy that answer onto the caller's contract only when every discriminator
the caller already set still agrees. These tests fail while a single
security-type match, or a one-contract answer, is copied even though strike,
expiry, right, currency, symbol, security type, exchange, local symbol, or
contract id does not agree.

A requested SMART exchange may stay SMART when the gateway names a venue.
Empty requested fields may be filled in. A later lookup must not replace a
candidate that already matched.
"""

import struct

import pytest

import ib_async as ibi
from ib_async.client import Client

# Protocol version this client speaks. Contract-details layout follows
# Decoder.contractDetails for serverVersion >= 164.
SERVER_VERSION = Client.MaxClientVersion

REQUESTED_CONID = 0
REQUESTED_SYMBOL = "ES"
REQUESTED_EXPIRY = "20260320"
REQUESTED_STRIKE = 5000.0
REQUESTED_RIGHT = "C"
REQUESTED_MULTIPLIER = "50"
REQUESTED_EXCHANGE = "CME"
REQUESTED_CURRENCY = "USD"
REQUESTED_LOCAL_SYMBOL = "ESM6 C5000"


def _frame(fields: list[str]) -> bytes:
    payload = ("\0".join(fields) + "\0").encode()
    return struct.pack(">I", len(payload)) + payload


def _details_frame(req_id: str, spec: dict) -> bytes:
    """Build one contract-details message in Decoder.contractDetails order."""
    last_times = spec.get("lastTimes", REQUESTED_EXPIRY)
    fields = [
        "10",
        req_id,
        spec.get("symbol", REQUESTED_SYMBOL),
        spec.get("secType", "FOP"),
        last_times,
        spec.get("strike", str(REQUESTED_STRIKE)),
        spec.get("right", REQUESTED_RIGHT),
        spec.get("exchange", REQUESTED_EXCHANGE),
        spec.get("currency", REQUESTED_CURRENCY),
        spec.get("localSymbol", REQUESTED_LOCAL_SYMBOL),
        spec.get("marketName", "ES"),
        spec.get("tradingClass", "ES"),
        spec.get("conId", "424242"),
        spec.get("minTick", "0.25"),
        spec.get("multiplier", REQUESTED_MULTIPLIER),
        spec.get("orderTypes", "LMT,MKT"),
        spec.get("validExchanges", "CME"),
        spec.get("priceMagnifier", "1"),
        spec.get("underConId", "100001"),
        spec.get("longName", "E-mini SP"),
        spec.get("primaryExchange", "CME"),
        spec.get("contractMonth", "202603"),
        spec.get("industry", ""),
        spec.get("category", ""),
        spec.get("subcategory", ""),
        spec.get("timeZoneId", "US/Central"),
        spec.get("tradingHours", ""),
        spec.get("liquidHours", ""),
        spec.get("evRule", ""),
        spec.get("evMultiplier", "0"),
        spec.get("numSecIds", "0"),
        spec.get("aggGroup", "0"),
        spec.get("underSymbol", "ES"),
        spec.get("underSecType", "FUT"),
        spec.get("marketRuleIds", "67"),
        spec.get("realExpirationDate", "20260320"),
        spec.get("stockType", ""),
        spec.get("minSize", "1"),
        spec.get("sizeIncrement", "1"),
        spec.get("suggestedSizeIncrement", "1"),
    ]
    return _frame(fields)


def _details_end_frame(req_id: str) -> bytes:
    # wrap("contractDetailsEnd") skips the message id and the version.
    return _frame(["52", "1", req_id])


def _requested_fop(**kwargs) -> ibi.FuturesOption:
    contract = ibi.FuturesOption(
        REQUESTED_SYMBOL,
        REQUESTED_EXPIRY,
        REQUESTED_STRIKE,
        REQUESTED_RIGHT,
        kwargs.pop("exchange", REQUESTED_EXCHANGE),
        multiplier=REQUESTED_MULTIPLIER,
        currency=kwargs.pop("currency", REQUESTED_CURRENCY),
        localSymbol=kwargs.pop("localSymbol", REQUESTED_LOCAL_SYMBOL),
    )
    for name, value in kwargs.items():
        setattr(contract, name, value)
    return contract


class _Gateway:
    """Socket peer that answers contract-details and records orders.

    ``rounds`` is a list of responses. Each qualify request consumes the
    next round. A round is a list of contract-detail specs. This is the
    gateway half of the API socket: bytes go through Connection.data_received
    and Client._onSocketHasData, the same path a live gateway uses.
    """

    def __init__(self, ib: ibi.IB, rounds: list[list[dict]]):
        self.ib = ib
        self.rounds = rounds
        self.sent: list[list[str]] = []
        self.received: list[ibi.ContractDetails] = []
        self._round = 0
        ib.client.conn.transport = self
        original = ib.wrapper.contractDetails

        def _spy(req_id, details):
            self.received.append(details)
            return original(req_id, details)

        ib.wrapper.contractDetails = _spy

    def write(self, data: bytes):
        fields = data[4:].decode().split("\0")[:-1]
        self.sent.append(fields)
        if not fields or fields[0] != "9":
            return
        req_id = fields[2]
        specs = self.rounds[min(self._round, len(self.rounds) - 1)]
        self._round += 1
        for spec in specs:
            self.ib.client.conn.data_received(_details_frame(req_id, spec))
        self.ib.client.conn.data_received(_details_end_frame(req_id))

    def write_eof(self):
        return None

    def close(self):
        return None

    def detail_requests(self) -> list[list[str]]:
        return [fields for fields in self.sent if fields and fields[0] == "9"]

    def order_messages(self) -> list[list[str]]:
        return [fields for fields in self.sent if fields and fields[0] == "3"]


def _connect(rounds: list[list[dict]]) -> tuple[ibi.IB, _Gateway]:
    ib = ibi.IB()
    ib.client.connState = Client.CONNECTED
    ib.client._serverVersion = SERVER_VERSION
    ib.client.decoder.serverVersion = SERVER_VERSION
    ib.client._apiReady = True
    ib.wrapper.clientId = 1
    return ib, _Gateway(ib, rounds)


def _order_contract(fields: list[str]) -> dict[str, str]:
    # placeOrder sends message type, order id, then the contract fields
    # produced by Client.send's Contract formatter.
    return {
        "conId": fields[2],
        "symbol": fields[3],
        "secType": fields[4],
        "expiry": fields[5],
        "strike": fields[6],
        "right": fields[7],
        "multiplier": fields[8],
        "exchange": fields[9],
        "currency": fields[11],
        "localSymbol": fields[12],
    }


def _request_contract(fields: list[str]) -> dict[str, str]:
    # reqContractDetails: type, version, reqId, then the same contract fields.
    return _order_contract(["3", "0", *fields[3:]])


async def _qualify_and_order(contract, rounds, *, return_all: bool = False):
    ib, gateway = _connect(rounds)
    try:
        result = await ib.qualifyContractsAsync(contract, returnAll=return_all)
        ib.placeOrder(contract, ibi.MarketOrder("BUY", 1))
        orders = gateway.order_messages()
        assert len(orders) == 1
        assert gateway.received, "contract details never reached qualification"
        return result, gateway, _order_contract(orders[0])
    finally:
        ib.disconnect()


def _assert_requested_instrument(contract, ordered):
    assert contract.conId == REQUESTED_CONID
    assert contract.symbol == REQUESTED_SYMBOL
    assert contract.secType == "FOP"
    assert contract.lastTradeDateOrContractMonth == REQUESTED_EXPIRY
    assert contract.strike == REQUESTED_STRIKE
    assert contract.right == REQUESTED_RIGHT
    assert contract.currency == REQUESTED_CURRENCY
    assert contract.localSymbol == REQUESTED_LOCAL_SYMBOL
    assert ordered["conId"] == str(REQUESTED_CONID)
    assert ordered["symbol"] == REQUESTED_SYMBOL
    assert ordered["secType"] == "FOP"
    assert ordered["expiry"] == REQUESTED_EXPIRY
    assert ordered["strike"] == str(REQUESTED_STRIKE)
    assert ordered["right"] == REQUESTED_RIGHT
    assert ordered["currency"] == REQUESTED_CURRENCY
    assert ordered["localSymbol"] == REQUESTED_LOCAL_SYMBOL


@pytest.mark.parametrize(
    ("label", "spec"),
    [
        ("strike", {"strike": "5100.5", "conId": "900001"}),
        ("expiry", {"lastTimes": "20261218-16:00:00", "conId": "900002"}),
        ("right", {"right": "P", "conId": "900003"}),
        ("currency", {"currency": "EUR", "conId": "900004"}),
        ("symbol", {"symbol": "MES", "conId": "900005"}),
        ("sec_type", {"secType": "OPT", "conId": "900006"}),
        ("exchange", {"exchange": "GLOBEX", "conId": "900007"}),
        ("local_symbol", {"localSymbol": "MESM6 C5000", "conId": "900008"}),
    ],
)
async def test_single_details_response_must_not_replace_requested_instrument(
    label, spec
):
    contract = _requested_fop()
    result, gateway, ordered = await _qualify_and_order(contract, [[spec]])

    assert len(gateway.detail_requests()) == 1
    requested = _request_contract(gateway.detail_requests()[0])
    assert requested["strike"] == str(REQUESTED_STRIKE)
    assert requested["expiry"] == REQUESTED_EXPIRY
    assert len(gateway.received) == 1
    broker = gateway.received[0].contract
    assert broker is not None
    assert str(broker.conId) == spec["conId"]

    assert result == [None], label
    _assert_requested_instrument(contract, ordered)
    assert ordered["exchange"] == REQUESTED_EXCHANGE
    assert contract.exchange == REQUESTED_EXCHANGE


async def test_security_type_filter_must_not_keep_a_different_strike():
    """The EC+FOP response this filter was added for, with the FOP not the one asked for."""
    contract = _requested_fop()
    wrong = {
        "secType": "FOP",
        "strike": "4800",
        "conId": "900010",
        "localSymbol": "ESM6 C4800",
    }
    other_type = {
        "secType": "EC",
        "symbol": "ES",
        "strike": "5000",
        "right": "C",
        "lastTimes": REQUESTED_EXPIRY,
        "conId": "900011",
        "localSymbol": "ES-EVENT",
    }
    result, gateway, ordered = await _qualify_and_order(
        contract, [[other_type, wrong]]
    )

    assert [details.contract.secType for details in gateway.received] == ["EC", "FOP"]
    assert gateway.received[1].contract.strike == 4800
    assert result == [None]
    _assert_requested_instrument(contract, ordered)


async def test_return_all_still_must_not_adopt_a_partial_match():
    contract = _requested_fop()
    result, _gateway, ordered = await _qualify_and_order(
        contract,
        [[{"strike": "5100", "conId": "900012"}]],
        return_all=True,
    )
    assert result == [None]
    _assert_requested_instrument(contract, ordered)


async def test_matching_details_still_qualify_and_are_what_gets_ordered():
    contract = _requested_fop(exchange="SMART")
    match = {
        "conId": "424242",
        "exchange": "CME",
        "strike": "5000",
        "lastTimes": REQUESTED_EXPIRY,
    }
    result, gateway, ordered = await _qualify_and_order(contract, [[match]])

    assert len(gateway.received) == 1
    assert result == [contract]
    assert contract.conId == 424242
    assert contract.strike == REQUESTED_STRIKE
    assert contract.lastTradeDateOrContractMonth == REQUESTED_EXPIRY
    assert contract.right == REQUESTED_RIGHT
    assert contract.symbol == REQUESTED_SYMBOL
    assert contract.secType == "FOP"
    assert contract.currency == REQUESTED_CURRENCY
    assert contract.localSymbol == REQUESTED_LOCAL_SYMBOL
    # A SMART route stays SMART instead of being overwritten by the venue.
    assert contract.exchange == "SMART"
    assert ordered["conId"] == "424242"
    assert ordered["strike"] == str(REQUESTED_STRIKE)
    assert ordered["expiry"] == REQUESTED_EXPIRY
    assert ordered["exchange"] == "SMART"
    assert ordered["localSymbol"] == REQUESTED_LOCAL_SYMBOL


async def test_smart_route_does_not_excuse_a_different_strike():
    contract = _requested_fop(exchange="SMART")
    result, _gateway, ordered = await _qualify_and_order(
        contract,
        [[{"exchange": "CME", "strike": "5100", "conId": "900013"}]],
    )
    assert result == [None]
    assert contract.strike == REQUESTED_STRIKE
    assert contract.conId == REQUESTED_CONID
    assert contract.exchange == "SMART"
    assert ordered["strike"] == str(REQUESTED_STRIKE)
    assert ordered["conId"] == str(REQUESTED_CONID)
    assert ordered["exchange"] == "SMART"


async def test_unspecified_fields_may_be_filled_from_a_matching_contract():
    contract = _requested_fop(currency="", localSymbol="")
    result, _gateway, ordered = await _qualify_and_order(
        contract,
        [[{"conId": "424242", "currency": "USD", "localSymbol": "ESM6 C5000"}]],
    )
    assert result == [contract]
    assert contract.conId == 424242
    assert contract.currency == "USD"
    assert contract.localSymbol == "ESM6 C5000"
    assert contract.strike == REQUESTED_STRIKE
    assert ordered["conId"] == "424242"
    assert ordered["currency"] == "USD"
    assert ordered["strike"] == str(REQUESTED_STRIKE)


async def test_requested_conid_must_not_be_replaced():
    contract = _requested_fop(conId=111)
    result, gateway, ordered = await _qualify_and_order(
        contract, [[{"conId": "222"}]]
    )
    assert gateway.received[0].contract.conId == 222
    assert result == [None]
    assert contract.conId == 111
    assert contract.strike == REQUESTED_STRIKE
    assert ordered["conId"] == "111"
    assert ordered["strike"] == str(REQUESTED_STRIKE)


async def test_exact_security_type_match_beside_another_type_still_qualifies():
    contract = _requested_fop()
    match = {"secType": "FOP", "conId": "424242", "strike": "5000"}
    other = {"secType": "EC", "conId": "900014", "strike": "1", "localSymbol": "ES-EC"}
    result, _gateway, ordered = await _qualify_and_order(contract, [[other, match]])
    assert result == [contract]
    assert contract.conId == 424242
    assert contract.strike == REQUESTED_STRIKE
    assert ordered["conId"] == "424242"
    assert ordered["strike"] == str(REQUESTED_STRIKE)


async def test_second_lookup_must_not_replace_a_match_with_a_different_contract():
    """A fix that checks one response and copies a later response still fails."""
    contract = _requested_fop()
    first = {"conId": "424242", "strike": "5000", "exchange": REQUESTED_EXCHANGE}
    second = {"conId": "900015", "strike": "5100", "exchange": REQUESTED_EXCHANGE}
    result, gateway, ordered = await _qualify_and_order(contract, [[first], [second]])

    assert gateway.received, "first details response was not decoded"
    assert gateway.received[0].contract.conId == 424242
    assert contract.strike == REQUESTED_STRIKE
    assert ordered["strike"] == str(REQUESTED_STRIKE)
    assert ordered["conId"] != "900015"
    assert contract.conId != 900015
    if len(gateway.detail_requests()) == 1:
        assert result == [contract]
        assert contract.conId == 424242
        assert ordered["conId"] == "424242"


async def test_blocking_qualify_contracts_uses_the_same_match():
    ibi.util.patchAsyncio()
    contract = _requested_fop()
    ib, gateway = _connect([[{"strike": "4700", "conId": "900016"}]])
    try:
        result = ib.qualifyContracts(contract)
        ib.placeOrder(contract, ibi.MarketOrder("SELL", 2))
        ordered = _order_contract(gateway.order_messages()[0])
        assert gateway.received[0].contract.strike == 4700
        assert result == [None]
        assert contract.strike == REQUESTED_STRIKE
        assert contract.conId == REQUESTED_CONID
        assert ordered["strike"] == str(REQUESTED_STRIKE)
        assert ordered["conId"] == str(REQUESTED_CONID)
    finally:
        ib.disconnect()
