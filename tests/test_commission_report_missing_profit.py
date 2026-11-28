"""Commission reports must not publish an unknown profit as zero.

The IB socket protocol leaves a numeric field blank, or sends the unset
sentinel (``UNSET_DOUBLE`` / ``UNSET_INTEGER``), when the value is not
available. ``Client.send`` encodes those sentinels as an empty field
(``ib_async/client.py``). A blank realized-profit field and the unset
sentinel are the same missing value. A report stores a numeric zero only
when the broker sends a numeric zero.

These tests feed framed socket messages through ``Client._onSocketHasData``
into the live execution and commission-report handlers. They fail while a
blank field or the unset sentinel is coerced to ``0``.
"""

from __future__ import annotations

import logging
import struct

import pytest

from ib_async.contract import Contract
from ib_async.ib import IB, StartupFetch, StartupFetchALL
from ib_async.order import Order, OrderState
from ib_async.util import UNSET_DOUBLE, UNSET_INTEGER

# Java Double.MAX_VALUE, the unset double on the wire when it is not left blank.
WIRE_UNSET_DOUBLE = "1.7976931348623157E308"
WIRE_UNSET_INTEGER = str(UNSET_INTEGER)


class _LogCapture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


def _frame(body: str) -> bytes:
    payload = body.encode()
    return struct.pack(">I", len(payload)) + payload


def _deliver(ib: IB, *bodies: str) -> None:
    ib.client._onSocketHasData(b"".join(_frame(body) for body in bodies))


def _handshake(ib: IB) -> None:
    """Reach the same post-login state ``connectAsync`` leaves before sync."""
    _deliver(
        ib,
        "178\x0020261128 10:00:00\0",
        "9\x001\x001\0",
        "15\x001\x00DU123456\0",
    )
    assert ib.client.isReady()
    assert ib.client.serverVersion() == 178
    ib.wrapper.clientId = 1
    ib.client.clientId = 1


def _register_order(ib: IB, *, order_id: int, perm_id: int) -> None:
    """Register a working order the way a live ``openOrder`` callback does.

    Commission events are emitted only for a permId already in
    ``permId2Trade``. The profit coercion under test happens later, in the
    commission-report decoder and wrapper.
    """
    contract = Contract(
        conId=265598,
        symbol="AAPL",
        secType="STK",
        exchange="SMART",
        currency="USD",
        localSymbol="AAPL",
        tradingClass="NMS",
    )
    order = Order(
        orderId=order_id,
        clientId=1,
        permId=perm_id,
        action="SELL",
        totalQuantity=10,
        orderType="MKT",
    )
    ib.wrapper.openOrder(order_id, contract, order, OrderState(status="Submitted"))
    assert perm_id in ib.wrapper.permId2Trade


def _exec_details(exec_id: str, perm_id: int, req_id: str, order_id: int = 10) -> str:
    return (
        "\0".join(
            [
                "11",
                req_id,
                str(order_id),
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
                exec_id,
                "20261128 10:00:00",
                "DU123456",
                "NASDAQ",
                "SLD",
                "10",
                "190.25",
                str(perm_id),
                "1",
                "0",
                "10",
                "190.25",
                "",
                "",
                "0",
                "",
                "1",
                "0",
            ]
        )
        + "\0"
    )


def _commission(
    exec_id: str,
    commission: str,
    realized: str,
    yield_: str,
    yield_date: str,
) -> str:
    return f"59\x001\x00{exec_id}\x00{commission}\x00USD\x00{realized}\x00{yield_}\x00{yield_date}\0"


class _Session:
    def __init__(self):
        self.ib = IB()
        self.logs = _LogCapture()
        self.logs.setLevel(logging.DEBUG)
        logging.getLogger("ib_async.Decoder").addHandler(self.logs)
        logging.getLogger("ib_async.Decoder").setLevel(logging.DEBUG)
        self.reports: list = []
        self.ib.commissionReportEvent += lambda trade, fill, report: (
            self.reports.append((trade, fill, report))
        )
        _handshake(self.ib)
        _register_order(self.ib, order_id=10, perm_id=17001)

    def close(self) -> None:
        logging.getLogger("ib_async.Decoder").removeHandler(self.logs)
        self.ib.disconnect()

    def receive_fill(self, exec_id: str, req_id: str, *commission_fields: str) -> None:
        bodies = [_exec_details(exec_id, 17001, req_id)]
        if commission_fields:
            commission, realized, yield_, yield_date = commission_fields
            bodies.append(
                _commission(exec_id, commission, realized, yield_, yield_date)
            )
        _deliver(self.ib, *bodies)
        if exec_id not in self.ib.wrapper.fills:
            detail = "\n".join(self.logs.messages) or "(no decoder log)"
            raise AssertionError(
                f"execution {exec_id} was not stored; decoder log:\n{detail}"
            )


def _realized(session: _Session, exec_id: str):
    fill = session.ib.wrapper.fills[exec_id]
    assert session.reports, "commissionReportEvent was not emitted"
    trade, event_fill, report = session.reports[-1]
    assert trade is session.ib.wrapper.permId2Trade[17001]
    assert event_fill is fill
    assert report is fill.commissionReport
    assert fill in trade.fills
    return report


def test_wire_unset_double_matches_library_sentinel():
    """The broker's numeric unset sentinel is the value the wrapper compares."""
    assert float(WIRE_UNSET_DOUBLE) == UNSET_DOUBLE
    assert float(str(UNSET_DOUBLE)) == UNSET_DOUBLE
    assert int(WIRE_UNSET_INTEGER) == UNSET_INTEGER


def test_live_blank_profit_is_missing_not_zero():
    session = _Session()
    try:
        session.receive_fill("blank-1", "-1", "1.25", "", "", "")
        report = _realized(session, "blank-1")
        assert report.commission == 1.25
        assert report.realizedPNL == UNSET_DOUBLE
        assert report.yield_ == UNSET_DOUBLE
        assert report.yieldRedemptionDate == UNSET_INTEGER
        assert report.realizedPNL != 0
    finally:
        session.close()


@pytest.mark.parametrize("sentinel", [WIRE_UNSET_DOUBLE, str(UNSET_DOUBLE)])
def test_live_unset_sentinel_profit_is_missing_not_zero(sentinel: str):
    session = _Session()
    try:
        session.receive_fill(
            f"sentinel-{sentinel}",
            "-1",
            "1.25",
            sentinel,
            sentinel,
            WIRE_UNSET_INTEGER,
        )
        report = _realized(session, f"sentinel-{sentinel}")
        assert report.commission == 1.25
        assert report.realizedPNL == UNSET_DOUBLE
        assert report.yield_ == UNSET_DOUBLE
        assert report.yieldRedemptionDate == UNSET_INTEGER
        assert report.realizedPNL != 0
    finally:
        session.close()


def test_live_blank_commission_is_missing_not_zero():
    session = _Session()
    try:
        session.receive_fill("blank-commission", "-1", "", "-4.5", "0.5", "20261128")
        report = _realized(session, "blank-commission")
        assert report.realizedPNL == -4.5
        assert report.yield_ == 0.5
        assert report.yieldRedemptionDate == 20261128
        assert report.commission == UNSET_DOUBLE
        assert report.commission != 0
    finally:
        session.close()


def test_numeric_zero_profit_stays_zero():
    session = _Session()
    try:
        session.receive_fill("zero-1", "-1", "0", "0", "0", "0")
        report = _realized(session, "zero-1")
        assert report.commission == 0.0
        assert report.realizedPNL == 0.0
        assert report.yield_ == 0.0
        assert report.yieldRedemptionDate == 0
    finally:
        session.close()


def test_known_profit_and_loss_are_preserved():
    session = _Session()
    try:
        session.receive_fill("loss-1", "-1", "2", "-4.5", "1.5", "20261128")
        report = _realized(session, "loss-1")
        assert report.commission == 2.0
        assert report.realizedPNL == -4.5
        assert report.yield_ == 1.5
        assert report.yieldRedemptionDate == 20261128
    finally:
        session.close()


def test_fill_placeholder_profit_is_missing_before_commission_report():
    session = _Session()
    seen: list = []
    session.ib.execDetailsEvent += lambda trade, fill: seen.append((trade, fill))
    try:
        session.receive_fill("placeholder-1", "-1")
        fill = session.ib.wrapper.fills["placeholder-1"]
        assert not session.reports
        assert seen, "execDetailsEvent was not emitted for the live fill"
        assert seen[-1][1] is fill
        assert fill.commissionReport.realizedPNL == UNSET_DOUBLE
        assert fill.commissionReport.commission == UNSET_DOUBLE
        assert fill.commissionReport.yield_ == UNSET_DOUBLE
        assert fill.commissionReport.yieldRedemptionDate == UNSET_INTEGER
    finally:
        session.close()


def test_default_execution_sync_blank_profit_is_missing_not_zero():
    """``connectAsync`` requests executions by default, then stores the reply."""
    assert StartupFetch.EXECUTIONS in StartupFetchALL
    session = _Session()
    try:
        before = set(session.ib.wrapper._futures)
        pending = session.ib.reqExecutionsAsync()
        req_ids = [
            key
            for key in session.ib.wrapper._futures
            if key not in before and isinstance(key, int)
        ]
        assert req_ids, "reqExecutionsAsync did not register a request"
        req_id = req_ids[-1]
        session.receive_fill("sync-blank", str(req_id), "1.25", "", "", "")
        stored = session.ib.wrapper._results[req_id]
        assert stored, "execution sync did not record the fill"
        report = stored[-1].commissionReport
        assert report is session.ib.wrapper.fills["sync-blank"].commissionReport
        emitted = _realized(session, "sync-blank")
        assert emitted is report
        assert report.realizedPNL == UNSET_DOUBLE
        assert report.yield_ == UNSET_DOUBLE
        assert report.yieldRedemptionDate == UNSET_INTEGER
        assert report.commission == 1.25
        assert not pending.done()
    finally:
        session.close()


def test_client_encodes_missing_double_as_an_empty_field():
    """The field the decoder reads as blank is the field this client sends for unset."""
    ib = IB()
    try:
        _handshake(ib)
        sent: list[bytes] = []
        ib.client.conn.sendMsg = sent.append  # type: ignore[method-assign]
        ib.client.send(59, 1, "exec-encode", UNSET_DOUBLE, "USD", UNSET_DOUBLE)
        assert sent, "Client.send did not write a message"
        body = sent[-1][4:].decode()
        fields = body.split("\0")
        fields.pop()
        assert fields[0] == "59"
        assert fields[3] == ""
        assert fields[5] == ""
    finally:
        ib.disconnect()
