"""Empty option greeks must stay unknown when records are combined.

A model-computation message uses -1 for a missing implied volatility or
option price and -2 for a missing delta or gamma. The client stores those
as empty. Adding, subtracting, or scaling the stored records has to leave
each empty greek empty. A numeric zero is a real greek and has to stay zero.

The vega and theta sentinels are not turned into empty values on the way in,
so they are not part of that wire path. The same three operators still
coerce an empty vega or theta, and these tests cover that too.

Not covered, because the helpers do not combine them:

* ``pvDividend`` is not read by addition, subtraction, or scaling.
* ``undPrice`` is copied from the left record only.
* There is no right-hand multiply, division, or negation.
"""

import struct

import pytest

from ib_async import IB, Option, OptionComputation
from ib_async.ticker import Ticker

_MODEL_TICK = 13
_FIELDS = (
    "impliedVol",
    "delta",
    "optPrice",
    "pvDividend",
    "gamma",
    "vega",
    "theta",
    "undPrice",
)
_MISSING_SENTINEL = {
    "impliedVol": -1,
    "delta": -2,
    "optPrice": -1,
    "gamma": -2,
}
_LONG = {
    "impliedVol": 0.25,
    "delta": 0.40,
    "optPrice": 2.50,
    "pvDividend": 0.15,
    "gamma": 0.05,
    "vega": 0.10,
    "theta": -0.03,
    "undPrice": 100.0,
}
_SHORT = {
    "impliedVol": 0.30,
    "delta": 0.15,
    "optPrice": 1.25,
    "pvDividend": 0.10,
    "gamma": 0.02,
    "vega": 0.08,
    "theta": -0.01,
    "undPrice": 101.0,
}
_SCALE = -2.5


def _ready_ib() -> IB:
    ib = IB()
    ib.client.connState = ib.client.CONNECTED
    ib.client._apiReady = True
    ib.client._serverVersion = ib.client.MaxClientVersion
    ib.client.decoder.serverVersion = ib.client.MaxClientVersion
    ib.client._reqIdSeq = 1
    return ib


def _option(con_id: int, strike: float) -> Option:
    contract = Option("SPY", "20261218", strike, "C", "SMART", currency="USD")
    contract.conId = con_id
    return contract


def _with(base: dict[str, float], **overrides: float) -> dict[str, float]:
    values = dict(base)
    values.update(overrides)
    return values


def _deliver(ib: IB, req_id: int, values: dict[str, float]) -> None:
    parts: list[object] = [21, req_id, _MODEL_TICK, 0]
    parts.extend(values[name] for name in _FIELDS)
    payload = ("\0".join(str(part) for part in parts) + "\0").encode()
    ib.client._onSocketHasData(struct.pack(">I", len(payload)) + payload)


def _subscribe_pair(ib: IB) -> tuple[Ticker, Ticker]:
    long_leg = ib.reqMktData(_option(1001, 500))
    short_leg = ib.reqMktData(_option(1002, 520))
    return long_leg, short_leg


def _feed(ib: IB, ticker: Ticker, values: dict[str, float]) -> OptionComputation:
    req_id = ib.wrapper.ticker2ReqId["mktData"][ticker]
    _deliver(ib, req_id, values)
    greeks = ticker.modelGreeks
    assert greeks is not None
    assert ticker.bidGreeks is None
    assert ticker in ib.wrapper.pendingTickers
    return greeks


def _combine(operation: str, left: OptionComputation, right: OptionComputation):
    if operation == "add":
        return left + right
    if operation == "sub":
        return left - right
    raise AssertionError(operation)


@pytest.mark.parametrize("field", ["impliedVol", "delta", "optPrice", "gamma"])
@pytest.mark.parametrize("operation", ["add", "sub"])
@pytest.mark.parametrize("missing_on", ["left", "right"])
def test_missing_wire_greek_stays_unknown_when_legs_are_combined(
    field: str, operation: str, missing_on: str
):
    ib = _ready_ib()
    long_leg, short_leg = _subscribe_pair(ib)
    long_values = dict(_LONG)
    short_values = dict(_SHORT)
    if missing_on == "left":
        long_values[field] = _MISSING_SENTINEL[field]
    else:
        short_values[field] = _MISSING_SENTINEL[field]

    left = _feed(ib, long_leg, long_values)
    right = _feed(ib, short_leg, short_values)
    assert getattr(left if missing_on == "left" else right, field) is None

    combined = _combine(operation, left, right)
    assert getattr(combined, field) is None
    if operation == "add":
        assert combined.vega == pytest.approx(left.vega + right.vega)
    else:
        assert combined.vega == pytest.approx(left.vega - right.vega)


@pytest.mark.parametrize("field", ["impliedVol", "delta", "optPrice", "gamma"])
def test_missing_wire_greek_stays_unknown_when_scaled(field: str):
    ib = _ready_ib()
    _long_leg, short_leg = _subscribe_pair(ib)
    short_values = _with(_SHORT, **{field: _MISSING_SENTINEL[field]})
    right = _feed(ib, short_leg, short_values)

    scaled = right * _SCALE
    assert getattr(scaled, field) is None
    assert scaled.vega == pytest.approx(right.vega * _SCALE)


def test_priced_leg_minus_unpriced_leg_is_not_the_priced_leg_alone():
    """Two subscribed legs: the short model has empty delta and gamma."""
    ib = _ready_ib()
    long_leg, short_leg = _subscribe_pair(ib)
    left = _feed(ib, long_leg, _LONG)
    right = _feed(
        ib,
        short_leg,
        _with(_SHORT, impliedVol=-1, delta=-2, optPrice=-1, gamma=-2),
    )
    assert right.delta is None
    assert right.gamma is None
    assert right.impliedVol is None
    assert right.optPrice is None

    spread = left - right
    assert spread.delta is None
    assert spread.gamma is None
    assert spread.impliedVol is None
    assert spread.optPrice is None
    assert spread.vega == pytest.approx(left.vega - right.vega)
    assert spread.theta == pytest.approx(left.theta - right.theta)

    opposite = right - left
    assert opposite.delta is None
    assert opposite.gamma is None

    short_position = right * -1
    assert short_position.delta is None
    assert short_position.gamma is None
    assert short_position.vega == pytest.approx(right.vega * -1)


def test_two_unpriced_legs_do_not_become_a_flat_book():
    ib = _ready_ib()
    long_leg, short_leg = _subscribe_pair(ib)
    blank = _with(_LONG, impliedVol=-1, delta=-2, optPrice=-1, gamma=-2)
    left = _feed(ib, long_leg, blank)
    right = _feed(ib, short_leg, _with(blank, vega=0.08, theta=-0.01))

    added = left + right
    subtracted = left - right
    scaled = left * _SCALE
    for field in ("impliedVol", "delta", "optPrice", "gamma"):
        assert getattr(added, field) is None
        assert getattr(subtracted, field) is None
        assert getattr(scaled, field) is None
    assert added.vega == pytest.approx(left.vega + right.vega)


def test_missing_greek_plus_real_zero_stays_unknown():
    ib = _ready_ib()
    long_leg, short_leg = _subscribe_pair(ib)
    left = _feed(
        ib,
        long_leg,
        _with(_LONG, impliedVol=0.0, delta=0.0, optPrice=0.0, gamma=0.0),
    )
    right = _feed(
        ib,
        short_leg,
        _with(_SHORT, impliedVol=-1, delta=-2, optPrice=-1, gamma=-2),
    )

    added = left + right
    subtracted = right - left
    scaled = right * _SCALE
    for field in ("impliedVol", "delta", "optPrice", "gamma"):
        assert getattr(left, field) == pytest.approx(0)
        assert getattr(added, field) is None
        assert getattr(subtracted, field) is None
        assert getattr(scaled, field) is None


def test_real_zero_greeks_stay_zero_through_arithmetic():
    ib = _ready_ib()
    long_leg, short_leg = _subscribe_pair(ib)
    left = _feed(ib, long_leg, _LONG)
    right = _feed(
        ib,
        short_leg,
        _with(
            _SHORT,
            impliedVol=0.0,
            delta=0.0,
            optPrice=0.0,
            gamma=0.0,
            vega=0.0,
            theta=0.0,
        ),
    )

    added = left + right
    subtracted = left - right
    scaled = right * _SCALE
    for field in ("impliedVol", "delta", "optPrice", "gamma", "vega", "theta"):
        assert getattr(right, field) == pytest.approx(0)
        assert getattr(added, field) == pytest.approx(getattr(left, field))
        assert getattr(subtracted, field) == pytest.approx(getattr(left, field))
        assert getattr(scaled, field) == pytest.approx(0)

    flat = right + right
    assert flat.delta == pytest.approx(0)
    assert flat.gamma == pytest.approx(0)


def test_empty_vega_and_theta_stay_unknown():
    left = OptionComputation(
        tickAttrib=0,
        impliedVol=0.25,
        delta=0.40,
        optPrice=2.50,
        pvDividend=0.15,
        gamma=0.05,
        vega=None,
        theta=-0.03,
        undPrice=100.0,
    )
    right = OptionComputation(
        tickAttrib=0,
        impliedVol=0.30,
        delta=0.15,
        optPrice=1.25,
        pvDividend=0.10,
        gamma=0.02,
        vega=0.08,
        theta=None,
        undPrice=101.0,
    )

    added = left + right
    assert added.vega is None
    assert added.theta is None
    assert added.delta == pytest.approx(left.delta + right.delta)

    subtracted = right - left
    assert subtracted.vega is None
    assert subtracted.theta is None
    assert subtracted.gamma == pytest.approx(right.gamma - left.gamma)

    assert (left * _SCALE).vega is None
    assert (left * _SCALE).theta == pytest.approx(left.theta * _SCALE)
    assert (right * _SCALE).theta is None
    assert (right * _SCALE).vega == pytest.approx(right.vega * _SCALE)

    both_empty = OptionComputation(
        tickAttrib=0,
        vega=None,
        theta=None,
        delta=0.0,
        gamma=0.0,
    )
    summed = both_empty + both_empty
    assert summed.vega is None
    assert summed.theta is None
    assert summed.delta == pytest.approx(0)
    assert (both_empty * _SCALE).vega is None
    assert (both_empty * _SCALE).delta == pytest.approx(0)


def test_calculation_reply_missing_greeks_stay_unknown_in_a_spread():
    ib = _ready_ib()
    long_leg, _short_leg = _subscribe_pair(ib)
    priced = _feed(ib, long_leg, _LONG)
    future = ib.wrapper.startReq(99, _option(1003, 510))
    _deliver(
        ib,
        99,
        _with(_SHORT, impliedVol=-1, delta=-2, optPrice=-1, gamma=-2),
    )
    assert future.done()
    unpriced = future.result()
    assert unpriced.delta is None
    assert unpriced.gamma is None
    assert unpriced.impliedVol is None
    assert unpriced.optPrice is None

    spread = priced - unpriced
    assert spread.delta is None
    assert spread.gamma is None
    assert spread.impliedVol is None
    assert spread.optPrice is None
    assert spread.vega == pytest.approx(priced.vega - unpriced.vega)
    assert (unpriced * _SCALE).delta is None
    assert (unpriced + unpriced).gamma is None
