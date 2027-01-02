"""Pre-holiday overlay: long SPY over the last three trading days before each NYSE holiday.

What it is
    A calendar rule, not an optimizer book, run on top of :mod:`core_multiasset` (listed in
    its ``OVERLAYS``). It holds ``SIZE`` of SPY, funded from cash, from the close four trading
    days before a market holiday to the last close before it (the returns of days -3, -2 and
    -1), and nothing otherwise. Holidays are the NYSE's regular full-day holidays
    (:class:`treasury_month_end.NYSEHolidays`), known years ahead; one-off closures are not
    traded.
Why it might work
    US stocks have earned several times a normal day's return on the days before holidays
    (Ariel 1990; Kim and Park 1994), usually put down to investors' mood or to short sellers
    covering before the long weekend. ^GSPC 1970-2026: day -1 +14.5 bp vs +1.5 bp on other
    days (t 3.4), day -3 +12.6 bp (t 2.6), day -2 ~0.
Evidence (``research/research_pre_holiday_window.py``) and why it is a bet
    At 0.5x, 2008-09 .. 2026-10: the book +0.089 Sharpe (train +0.086, test +0.089, both
    interleaved folds positive, +2.0% a year on its own at ~27 days a year), but block t 1.74
    against the family bar of 2.12 (four hold lengths tried), so it fails the alpha rule; it
    passes no-harm (max drawdown -15.2% vs -14.5%). Adopted 2027-01-02 by the user as a bet,
    as the XLK / QQQ 0.35 prior was: judge it on live results. The profile's flat day -2 has
    no explanation, and the 2000-2016 stretch was weak (day -1 t 0.6).
Trading
    Market-on-close: buy at the close the day before the window, sell at the last close
    before the holiday (an early close on Jul 3 and Dec 24). One basis point each way. It
    can coincide with the month-end overlays (Memorial Day, New Year): the daily job's margin
    scale-back shrinks the overlays if the book would pass Reg T.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from quantzy.returns import holding_returns
from quantzy.strategies import treasury_month_end as tme

NAME = "pre_holiday"
ASSET = "SPY"
SIZE = 0.5
DAYS = 3  # trading days held: -3, -2, -1 before the holiday
COST_BPS = 1.0  # one way
PANEL = "market"  # the bundle panel with SPY's closes


def asset_prices(bundle) -> pd.Series:
    return bundle[PANEL].iloc[:, 0]


def in_window(days: pd.DatetimeIndex) -> pd.Series:
    """True on each trading day whose return the overlay earns: the ``DAYS`` trading days
    ending at the last one before an NYSE holiday (a weekday the market is shut).

    Judged on the NYSE calendar, extended past ``days``' end, so a holiday just after the
    last day still flags the window days before it."""
    if not len(days):
        return pd.Series(dtype=bool)
    start, end = days[0] - pd.Timedelta(days=10), days[-1] + pd.Timedelta(days=21)
    cal = tme.trading_days(start, end)
    shut = pd.bdate_range(start, end).difference(cal)
    nxt = cal[1:]
    last = np.zeros(len(cal), dtype=bool)
    # the last trading day before a holiday: a shut weekday lies before the next trading day
    gap = shut.searchsorted(cal[:-1], side="right") < shut.searchsorted(nxt, side="left")
    last[:-1] = gap
    flag = np.zeros(len(cal), dtype=bool)
    for i in np.flatnonzero(last):
        flag[max(i - DAYS + 1, 0): i + 1] = True
    return pd.Series(flag, index=cal).reindex(days, fill_value=False)


def target_after_close(day, bundle=None, current: float = 0.0) -> float:
    """The weight in SPY to hold from ``day``'s close: ``SIZE`` when the next trading day's
    return is in a pre-holiday window, else 0 (a calendar rule: the data and the current
    holding are not used)."""
    day = pd.Timestamp(day).normalize()
    cal = tme.trading_days(day - pd.Timedelta(days=10), day + pd.Timedelta(days=40))
    nxt = cal[cal > day][0]
    return SIZE if bool(in_window(cal)[nxt]) else 0.0


def backtest_returns(bundle) -> pd.Series:
    """The overlay's return over cash on the bundle's dates, after costs."""
    idx = bundle.index
    held = SIZE * in_window(idx).astype(float)
    r = holding_returns(asset_prices(bundle)).reindex(idx).fillna(0.0)
    cash = holding_returns(bundle.prices["TBILL"]).fillna(0.0)
    trades = held.diff().abs().fillna(held.abs())
    return held * (r - cash) - trades * COST_BPS / 1e4
