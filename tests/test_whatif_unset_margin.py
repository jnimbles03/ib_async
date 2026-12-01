"""What-if previews must finish when the gateway leaves margin unset.

These tests drive a what-if order through the real socket reader, decoder,
and wrapper. They fail while a blank or unset margin leaves the preview
future pending, and while the blocking preview waits forever when no
follow-up message arrives.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import struct
import threading

import pytest

import ib_async as ibi

# Longest a blocking what-if preview may sit with IB.RequestTimeout left at 0.
# The bound matches the default connect timeout in Client.connect.
MAX_BLOCKING_PREVIEW_SECONDS = 2.0
SERVER_VERSION = 178
ORDER_REF = "whatif-preview"
# placeOrder field index of Order.whatIf after the contract is expanded
# onto the wire. Counted from Client.placeOrder for a non-combo stock
# order at server version 178.
WHAT_IF_WIRE_INDEX = 84


def _frame(payload: str) -> bytes:
    raw = payload.encode()
    return struct.pack(">I", len(raw)) + raw


def _read_exact(conn: socket.socket, count: int) -> bytes:
    buf = b""
    while len(buf) < count:
        chunk = conn.recv(count - len(buf))
        if not chunk:
            raise EOFError
        buf += chunk
    return buf


def _read_frame(conn: socket.socket) -> str:
    size = struct.unpack(">I", _read_exact(conn, 4))[0]
    return _read_exact(conn, size).decode()


def _open_order_fields(order_id: str, init_margin: str) -> list[str]:
    """Build an OPEN_ORDER body the decoder accepts at SERVER_VERSION.

    Field positions match Decoder.openOrder for server version 178: no
    faProfile, and the versioned tail through midOffsetAtHalf is present.
    Index 89 is initMarginChange.
    """
    fields = [
        "5",
        order_id,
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
        "1",
        "MKT",
        "",
        "",
        "DAY",
        "",
        "DU123456",
        "O",
        "0",
        ORDER_REF,
        "1",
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
        "0",
        "0",
        "0",
        "0",
        "",
        "0",
        "0",
        "",
        "0",
        "",
        "",
        "0",
        "0",
        "",
        "",
        "",
        "0",
        "",
        "0",
        "0",
        "0",
        "",
        "",
        "",
        "",
        "0",
        "",
        "",
        "0",
        "0",
        "",
        "0",
        "1",
        "PreSubmitted",
        "100",
        "80",
        "1000",
        init_margin,
        "10",
        "",
        "110",
        "90",
        "1010",
        "1.5",
        "1.5",
        "1.5",
        "USD",
        "unset-margin",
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
    return fields


class _PreviewGateway(threading.Thread):
    """Minimal TWS handshake that answers one what-if placeOrder.

    ``init_margin`` is the OPEN_ORDER initMarginChange field. ``None`` means
    the gateway accepts the preview and sends no later message at all.
    """

    def __init__(self, init_margin: str | None):
        super().__init__(daemon=True)
        self.init_margin = init_margin
        self.place_fields: list[str] | None = None
        self._listen = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listen.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listen.bind(("127.0.0.1", 0))
        self._listen.listen(1)
        self.port = self._listen.getsockname()[1]
        self._conn: socket.socket | None = None

    def close(self) -> None:
        for sock in (self._conn, self._listen):
            if sock is None:
                continue
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def run(self) -> None:
        try:
            self._listen.settimeout(5)
            conn, _addr = self._listen.accept()
        except OSError:
            return
        self._conn = conn
        conn.settimeout(5)
        try:
            self._handshake(conn)
            self._finish_api_start(conn)
            place = self._read_until(conn, "3")
            fields = place.split("\0")[:-1]
            self.place_fields = fields
            if self.init_margin is None:
                self._read_until(conn, None)
                return
            order_id = fields[1]
            body = "\0".join(_open_order_fields(order_id, self.init_margin)) + "\0"
            conn.sendall(_frame(body))
            self._read_until(conn, None)
        except (OSError, EOFError, TimeoutError):
            return

    def _handshake(self, conn: socket.socket) -> None:
        buf = b""
        while b"API\0" not in buf:
            chunk = conn.recv(4096)
            if not chunk:
                raise EOFError
            buf += chunk
        _prefix, buf = buf.split(b"API\0", 1)
        while len(buf) < 4:
            chunk = conn.recv(4096)
            if not chunk:
                raise EOFError
            buf += chunk
        size = struct.unpack(">I", buf[:4])[0]
        buf = buf[4:]
        while len(buf) < size:
            chunk = conn.recv(4096)
            if not chunk:
                raise EOFError
            buf += chunk
        conn.sendall(_frame(f"{SERVER_VERSION}\x0020260101 00:00:00 EST\x00"))

    def _finish_api_start(self, conn: socket.socket) -> None:
        # startApi is message 71. nextValidId (9) and managedAccounts (15)
        # together make Client report the API as ready.
        self._read_until(conn, "71")
        conn.sendall(_frame("9\x001\x001\x00") + _frame("15\x001\x00DU123456\x00"))

    def _read_until(self, conn: socket.socket, msg_id: str | None) -> str:
        while True:
            payload = _read_frame(conn)
            fields = payload.split("\0")
            if msg_id is None:
                continue
            if fields and fields[0] == msg_id:
                return payload


def _preview(init_margin: str | None, blocking: bool):
    gateway = _PreviewGateway(init_margin)
    gateway.start()
    holder: dict = {}

    def worker() -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        ib = ibi.IB()
        holder["ib"] = ib
        holder["loop"] = loop
        contract = ibi.Stock("AAPL", "SMART", "USD")
        order = ibi.MarketOrder("BUY", 1, orderRef=ORDER_REF)
        try:
            ib.client.connect("127.0.0.1", gateway.port, clientId=1, timeout=2)
            assert ib.RequestTimeout == 0
            if blocking:
                holder["state"] = ib.whatIfOrder(contract, order)
            else:
                holder["state"] = loop.run_until_complete(
                    asyncio.wait_for(
                        ib.whatIfOrderAsync(contract, order),
                        MAX_BLOCKING_PREVIEW_SECONDS,
                    )
                )
        except (AssertionError, ConnectionError, OSError, RuntimeError, TimeoutError) as exc:
            holder["error"] = exc
        finally:
            with contextlib.suppress(ConnectionError, OSError, RuntimeError):
                ib.disconnect()
            with contextlib.suppress(RuntimeError):
                loop.close()

    thread = threading.Thread(target=worker, daemon=True)
    thread.start()
    thread.join(MAX_BLOCKING_PREVIEW_SECONDS + 1)
    if thread.is_alive():
        loop = holder.get("loop")
        ib = holder.get("ib")
        if loop is not None and ib is not None and not loop.is_closed():
            loop.call_soon_threadsafe(ib.disconnect)
        gateway.close()
        thread.join(2)
        pytest.fail(
            "what-if preview was still blocked after "
            f"{MAX_BLOCKING_PREVIEW_SECONDS}s"
        )
    gateway.close()
    thread.join(1)
    return holder, gateway.place_fields


def _assert_request_was_whatif(place_fields: list[str] | None) -> None:
    assert place_fields is not None, "gateway never saw a placeOrder"
    assert place_fields[0] == "3"
    assert place_fields[WHAT_IF_WIRE_INDEX] == "1"
    assert ORDER_REF in place_fields


def _assert_unset_preview(state, place_fields) -> None:
    _assert_request_was_whatif(place_fields)
    assert isinstance(state, ibi.OrderState)
    assert state.status == "PreSubmitted"
    assert state.warningText == "unset-margin"
    assert state.commission == 1.5
    numeric = state.numeric()
    assert numeric.initMarginChange is None
    assert numeric.maintMarginChange == 10
    assert numeric.initMarginBefore == 100
    assert numeric.equityWithLoanChange is None


def test_whatif_order_async_completes_on_blank_margin():
    holder, place_fields = _preview("", blocking=False)
    if "error" in holder:
        raise holder["error"]
    _assert_unset_preview(holder["state"], place_fields)


def test_whatif_order_completes_on_blank_margin():
    holder, place_fields = _preview("", blocking=True)
    if "error" in holder:
        raise holder["error"]
    _assert_unset_preview(holder["state"], place_fields)


def test_whatif_order_async_completes_on_unset_double_margin():
    # Java's Double.toString(Double.MAX_VALUE), the usual wire sentinel.
    holder, place_fields = _preview("1.7976931348623157E308", blocking=False)
    if "error" in holder:
        raise holder["error"]
    _assert_unset_preview(holder["state"], place_fields)


def test_whatif_order_completes_on_unset_double_margin():
    holder, place_fields = _preview(str(ibi.util.UNSET_DOUBLE), blocking=True)
    if "error" in holder:
        raise holder["error"]
    _assert_unset_preview(holder["state"], place_fields)


def test_whatif_order_returns_numeric_margin():
    holder, place_fields = _preview("250.5", blocking=False)
    if "error" in holder:
        raise holder["error"]
    _assert_request_was_whatif(place_fields)
    state = holder["state"]
    assert isinstance(state, ibi.OrderState)
    assert state.numeric().initMarginChange == 250.5
    assert state.commission == 1.5


def test_whatif_order_times_out_when_no_followup_arrives():
    holder, place_fields = _preview(None, blocking=True)
    _assert_request_was_whatif(place_fields)
    error = holder.get("error")
    assert isinstance(error, asyncio.TimeoutError)
