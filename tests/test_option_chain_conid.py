"""Broker option-chain rows must come back with an integer underlying id.

The gateway speaks a text protocol. A chain whose id is still that text does
not compare equal to the numeric contract id the request was made with, so a
selector written against the published int field drops every chain.
"""

import asyncio
import struct

import pytest

import ib_async as ibi
from ib_async.client import Client
from ib_async.contract import Contract

pytestmark = pytest.mark.asyncio


class _RecordingTransport:
    """Stand-in for the socket write side. Reads nothing and opens no connection."""

    def __init__(self):
        self.writes: list[bytes] = []

    def write(self, data: bytes):
        self.writes.append(data)

    def write_eof(self):
        return None

    def close(self):
        return None


def _frame(*fields: str) -> bytes:
    """Length-prefixed, NUL-terminated gateway message, as Client._onSocketHasData reads it."""
    body = ("\0".join(fields) + "\0").encode()
    return struct.pack(">I", len(body)) + body


def _push_fragmented(client: Client, data: bytes):
    """Deliver one frame in TCP pieces: the 4-byte length, then the body."""
    client._onSocketHasData(data[:4])
    assert client._data == data[:4]
    client._onSocketHasData(data[4:])


def _chain_row(req_id: int, exchange: str, con_id: str, expirations, strikes) -> bytes:
    # Message 75 layout decoded by Decoder.securityDefinitionOptionParameter:
    # msgId, reqId, exchange, underlyingConId, tradingClass, multiplier,
    # expiration count, expirations, strike count, strikes.
    return _frame(
        "75",
        str(req_id),
        exchange,
        con_id,
        "SPY",
        "100",
        str(len(expirations)),
        *expirations,
        str(len(strikes)),
        *[str(strike) for strike in strikes],
    )


async def test_option_chain_selector_keeps_chains_for_numeric_contract_id():
    ib = ibi.IB()
    client = ib.client
    client.conn.transport = _RecordingTransport()
    client.connState = Client.CONNECTED
    client._apiReady = True
    client._serverVersion = 176
    client.decoder.serverVersion = 176
    client._reqIdSeq = 41

    underlying = Contract(conId=265598, symbol="SPY", secType="STK")
    assert type(underlying.conId) is int

    chains_future = ib.reqSecDefOptParamsAsync(
        underlying.symbol, "", underlying.secType, underlying.conId
    )
    req_id = 41
    assert client._reqIdSeq == req_id + 1

    sent = b"".join(client.conn.transport.writes)
    assert b"265598" in sent

    smart = _chain_row(
        req_id, "SMART", "265598", ["20261218", "20270115"], [450, 455, 460]
    )
    cboe = _chain_row(req_id, "CBOE", "265598", ["20261218"], [450])
    other = _chain_row(req_id, "BOX", "999001", ["20261218"], [10])
    not_an_id = _chain_row(req_id, "NASDAQ", "not-an-id", ["20261218"], [450])
    decimal_id = _chain_row(req_id, "NYSE", "265598.0", ["20261218"], [450])
    blank_id = _chain_row(req_id, "AMEX", "", ["20261218"], [450])
    end = _frame("76", str(req_id))

    client._onSocketHasData(smart + cboe)
    _push_fragmented(client, other)
    _push_fragmented(client, not_an_id)
    _push_fragmented(client, decimal_id)
    _push_fragmented(client, blank_id)
    _push_fragmented(client, end)

    chains = await asyncio.wait_for(chains_future, 1)

    kept = [chain for chain in chains if chain.underlyingConId == underlying.conId]

    assert [chain.exchange for chain in kept] == ["SMART", "CBOE"]
    assert all(type(chain.underlyingConId) is int for chain in chains)
    assert kept[0].tradingClass == "SPY"
    assert kept[0].multiplier == "100"
    assert kept[0].expirations == ["20261218", "20270115"]
    assert kept[0].strikes == [450.0, 455.0, 460.0]
    assert kept[1].expirations == ["20261218"]
    assert kept[1].strikes == [450.0]
    other_underlying = [
        chain.exchange for chain in chains if chain.underlyingConId == 999001
    ]
    assert other_underlying == ["BOX"]
    assert {chain.exchange for chain in chains}.isdisjoint({"NASDAQ", "NYSE", "AMEX"})
