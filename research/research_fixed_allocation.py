"""Side study: fixed-percentage allocations rebalanced every 3, 6 or 12 months.

The user's question (2026-12-20): what would a friend who will not run the core book do best
to hold, rebalanced on a calendar? Not a candidate for ``core_multiasset``; nothing here
changes it.

**Fixed before running (2026-12-20).** Assets, own prices with fund proxies before listing
(as ``core_proxies``): SPY; QQQ (^NDX before 1999-03); EFA (60% VEURX + 40% VPACX before
2001-08); GLD (GC=F before 2004-11); SHY (VFISX before 2002-07); IEF (VFITX, excess x 1.33)
and TLT (VUSTX, excess x 1.11) before 2002-07. URTH (MSCI World) is not modelled separately:
it is ~70% US, so ~0.7 SPY + 0.3 EFA. Mixes, from what the research taught (an equity
premium; Treasuries hedge in some eras and not others; gold diversifies; non-US deserves a
place on valuation, not on its record; no single-asset concentration):
  SPY 100, QQQ 100                        benchmarks
  60/40          SPY 60, IEF 40           the standard
  Permanent      SPY/TLT/GLD/SHY 25 each  Browne
  All Weather    SPY 30, TLT 40, IEF 15, GLD 15 (Dalio's simplified; gold for commodities)
  Balanced 65    SPY 35, QQQ 10, EFA 20, GLD 15, IEF 10, TLT 10
  Growth 80      SPY 40, QQQ 15, EFA 25, GLD 10, IEF 10
  Moderate 50    SPY 25, QQQ 5, EFA 20, GLD 15, IEF 20, SHY 15
Rebalanced to target every 3, 6 or 12 months; each frequency at every possible start month
(3, 6 and 12 offsets), averaged, so a lucky rebalance month does not decide; buy-and-hold
for reference. 5 bp per unit traded. Sharpe over T-bills (^IRX). Periods: full 2000-09 ..,
2000-09 .. 2007, 2008 .. 2016, 2017 .. 2021, 2022 on.

**Result (2026-12-20, data 2000-09 .. 2026-12-18).**

* Rebalance frequency hardly matters: 3, 6 and 12 months differ by <= 0.02 Sharpe, and the
  start month moves it by <= 0.04. Annual is marginally best (within-year momentum) and the
  cheapest; drifting never-rebalanced books end up a different mix, not a better one.
* Sharpe over T-bills, 6-month rebalance: SPY 0.41 (max DD -55%), QQQ 0.36 (-80%), 60/40
  0.52 (-31%), Permanent 0.67 (-19%, vol 7%), All Weather 0.62 (-25%), Balanced 65 0.51
  (-35%), Growth 80 0.44 (-45%), Moderate 50 0.54 (-27%). CAGR 6.6-8.2% for all of them.
* By era the order flips. Bond-heavy mixes led 2000-16 and lost since 2022 (All Weather
  -0.14, Permanent 0.16, 60/40 0.21) when Treasuries fell with stocks (correlation -0.3 in
  2000-07, +0.1 since 2022); equity-heavy mixes the reverse. Gold is the one diversifier
  with a positive Sharpe in all four periods, its correlation with SPY ~0 -- but 2000-26 is
  gold's best era, so a 25% gold sleeve (Permanent) is a bet on that continuing.
* QQQ adds no Sharpe over SPY across the full period (0.36 against 0.41) and deeper falls;
  EFA earned less than SPY (0.10 in 2008-16) but is a valuation hedge, not a record bet.
* The fixed mixes reach ~0.5-0.65 where the core book has ~1.0 (proxy history from 1997):
  the gap is the timing (trend, VRP, carry) and the leverage, not the asset list.

Usage:
    uv run python research/research_fixed_allocation.py
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from quantzy.data import CachedReader, YFinanceReader
from quantzy.strategies.core_proxies import yahoo

START = "2000-09-01"
COST = 5e-4
SOURCES = {  # ticker: (own, proxy)
    "SPY": ("SPY", yahoo({"SPY": 1.0})),
    "QQQ": ("QQQ", yahoo({"^NDX": 1.0})),
    "EFA": ("EFA", yahoo({"VEURX": 0.6, "VPACX": 0.4})),
    "GLD": ("GLD", yahoo({"GC=F": 1.0})),
    "SHY": ("SHY", yahoo({"VFISX": 1.0})),
    "IEF": ("IEF", yahoo({"VFITX": 1.0}, excess_scale=1.33)),
    "TLT": ("TLT", yahoo({"VUSTX": 1.0}, excess_scale=1.11)),
}
MIXES = {
    "SPY 100": {"SPY": 1.0},
    "QQQ 100": {"QQQ": 1.0},
    "60/40": {"SPY": 0.6, "IEF": 0.4},
    "Permanent": {"SPY": 0.25, "TLT": 0.25, "GLD": 0.25, "SHY": 0.25},
    "All Weather": {"SPY": 0.30, "TLT": 0.40, "IEF": 0.15, "GLD": 0.15},
    "Balanced 65": {"SPY": 0.35, "QQQ": 0.10, "EFA": 0.20, "GLD": 0.15, "IEF": 0.10,
                    "TLT": 0.10},
    "Growth 80": {"SPY": 0.40, "QQQ": 0.15, "EFA": 0.25, "GLD": 0.10, "IEF": 0.10},
    "Moderate 50": {"SPY": 0.25, "QQQ": 0.05, "EFA": 0.20, "GLD": 0.15, "IEF": 0.20,
                    "SHY": 0.15},
}
PERIODS = {"2000-07": ("2000-09-01", "2007-12-31"), "2008-16": ("2008-01-01", "2016-12-31"),
           "2017-21": ("2017-01-01", "2021-12-31"), "2022-26": ("2022-01-01", None)}


def returns() -> tuple[pd.DataFrame, pd.Series]:
    px = CachedReader(YFinanceReader()).history([v[0] for v in SOURCES.values()] + ["^IRX"],
                                                start="1995-01-01")
    days = px["SPY"].dropna().index
    days = days[days >= START]

    def on_days(ret: pd.Series) -> pd.Series:  # compound onto SPY's trading days
        level = (1 + ret.fillna(0.0)).cumprod()
        return level.reindex(level.index.union(days)).ffill().reindex(days).pct_change()

    out = {}
    for t, (own, proxy) in SOURCES.items():
        first = px[own].first_valid_index()
        own_r = on_days(px[own].pct_change(fill_method=None))
        prox_r = on_days(proxy(None, None))
        out[t] = own_r.where(own_r.index > first, prox_r)
    r = pd.DataFrame(out).iloc[1:]
    assert r.notna().all().all(), r.isna().sum()
    irx = px["^IRX"].ffill().reindex(r.index).ffill() / 100.0
    rf = ((1 + irx) ** (1 / 252) - 1).shift(1).fillna(0.0)
    return r, rf


def backtest(r: pd.DataFrame, target: dict, months: int | None, offset: int = 0) -> pd.Series:
    """Daily returns of a fixed mix rebalanced at the last close of every ``months``-th month
    (``offset`` shifts which months), drifting in between; ``None`` is buy-and-hold."""
    tgt = pd.Series(target).reindex(r.columns).fillna(0.0).to_numpy()
    month = r.index.to_period("M")
    last = np.r_[month[1:] != month[:-1], True]
    mnum = (r.index.year * 12 + r.index.month).to_numpy()
    reb = last & ((mnum - offset) % months == 0) if months else np.zeros(len(r), bool)
    w = tgt.copy()
    out = np.empty(len(r))
    x = r.to_numpy()
    for i in range(len(r)):
        g = w * (1 + x[i])
        out[i] = g.sum() - 1
        w = g / g.sum()
        if reb[i]:
            out[i] -= COST * np.abs(w - tgt).sum() * (1 + out[i])
            w = tgt.copy()
    return pd.Series(out, r.index)


def stats(p: pd.Series, rf: pd.Series) -> dict:
    ex = p - rf.reindex(p.index)
    eq = (1 + p).cumprod()
    yrs = len(p) / 252
    yearly = (1 + p).groupby(p.index.year).prod() - 1
    return {"CAGR": eq.iloc[-1] ** (1 / yrs) - 1, "vol": p.std() * np.sqrt(252),
            "Sharpe": ex.mean() / ex.std() * np.sqrt(252), "max DD": (eq / eq.cummax() - 1).min(),
            "worst yr": yearly.min(), "2008": yearly.get(2008, np.nan),
            "2022": yearly.get(2022, np.nan)}


def main() -> None:
    pd.set_option("display.width", 220)
    r, rf = returns()
    print(f"data {r.index[0].date()} .. {r.index[-1].date()}\n")
    rows, per = {}, {}
    for name, mix in MIXES.items():
        runs = {f"{m}m": [backtest(r, mix, m, o) for o in range(m)] for m in (3, 6, 12)}
        runs["hold"] = [backtest(r, mix, None)]
        for k, rs in runs.items():
            s = pd.DataFrame([stats(x, rf) for x in rs])
            spread = s["Sharpe"].max() - s["Sharpe"].min()
            rows[(name, k)] = {**s.mean().to_dict(), "Sharpe range": spread}
        base = runs["6m"]
        per[name] = {lab: np.mean([stats(x.loc[a:z], rf)["Sharpe"] for x in base])
                     for lab, (a, z) in PERIODS.items()}
    t = pd.DataFrame(rows).T
    fmt = {c: "{:+.1%}".format for c in ("CAGR", "max DD", "worst yr", "2008", "2022")}
    fmt |= {"vol": "{:.1%}".format, "Sharpe": "{:.2f}".format, "Sharpe range": "{:.2f}".format}
    print("Full period; each rebalance frequency averaged over its start months")
    print(t.to_string(formatters=fmt))
    print("\nSharpe over T-bills by period (6-month rebalance)")
    print(pd.DataFrame(per).T.round(2).to_string())
    print("\nAsset Sharpe by period")
    print(pd.DataFrame({lab: {c: stats(r[c].loc[a:z], rf)["Sharpe"] for c in r}
                        for lab, (a, z) in PERIODS.items()}).round(2).to_string())
    print("\ncorrelation with SPY, 2000-07 / 2022-26:")
    for lab in ("2000-07", "2022-26"):
        a, z = PERIODS[lab]
        print(lab, r.loc[a:z].corr()["SPY"].round(2).to_dict())


if __name__ == "__main__":
    main()
