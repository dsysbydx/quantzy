"""Buy equities when the VIX is high, neutral otherwise: does a raw VIX threshold time SPY?

A common hypothesis: a high VIX marks fear that pays to buy into. Hold SPY when the VIX is
at or above a threshold, nothing otherwise. The book already leans this way through the VRP
(VIX^2 minus SPY's realized variance, equities only); this asks whether the raw level, which
also fires in the middle of a crash, adds anything. Related: ``research_rebound`` (buying
inside drawdowns, fails), ``research_bounce_filtered`` (VIX-filtered bounce overlay, +0.01).

**Fixed before any test (2026-11-23, run first as a scratch test and recorded here
unchanged; nothing fitted).** The VIX close at ``t`` sets the position for day ``t+1``.

Rules, thresholds 20, 25, 30, 35, 40:
  flat        SPY weight 1 while VIX >= th, else 0.
  vol-scaled  SPY weight ``min(1, th / VIX)``: smaller as the VIX rises past the threshold.

Tests:
1. Standalone, SPY's excess return over T-bills (^IRX), 1993-02 on: Sharpe overall, before
   2008, 2008 .. 2017-07-25 and from 2017-07-26; max drawdown; against SPY always. And SPY's
   excess return over the next 21 / 63 days by VIX bucket (overlapping windows).
2. The saved book (core plus overlays, actual prices, 2008-09 on) with the rule added on top
   as an overlay at 0.10x and 0.25x of NAV (thresholds 20-35), split 2017-07-26, and a
   control: SPY always on at 0.025x (about the 30-threshold rule's average exposure at 0.25x).
   No extra costs or margin limits (gross can exceed 1.3x), which favours the overlay.
   Rule: +0.02 Sharpe over the window and in both halves.

**Result (2026-11-23, data to 2026-11-20): fails, not adopted.** The higher forward return
is real but the risk rises faster, so timing SPY by the VIX level loses to holding it.
* Forward SPY excess return by VIX bucket (1993-2026): next 63 days +1.9% (VIX < 15),
  +0.9% (20-25), +3.4% (25-30), +6.5% (30-40, positive 81% of the time), +7.7% (40+).
* Standalone Sharpe: SPY always 0.50 (max drawdown -60%); flat >= 20 / 25 / 30 / 35 / 40:
  0.37 / 0.33 / 0.31 / 0.28 / 0.16 (drawdowns -55% to -35%); vol-scaled 0.15-0.35. Weakest
  in 2008-2017 (0.07-0.25). The high-VIX days hold 2008 and March 2020.
* Book: saved 1.382 (train 1.412 / test 1.360). Best variants vol-scaled >= 35 x0.10 1.374
  (1.385 / 1.368) and flat >= 35 x0.10 1.365; flat >= 20 x0.25 1.227. None passes in either
  half. Every variant deepens the max drawdown (-15.2% to -16.2 .. -24.2%) and the 2020
  crash (-6.1% to -7.4 .. -14.1%). The always-on control scores 1.368, level with the best
  rules: the VIX timing adds nothing over a little more equity all the time.
* Reading: the VRP already does this in a risk-aware way (implied against realized, not the
  level), and the book holds less equity when the VIX is high (46% of NAV at VIX >= 30 vs
  78% below 20). A raw level adds equity into crashes as well as into recoveries.

Usage:
    uv run python research/research_vix_buy.py
"""

from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

import export as ex  # noqa: E402
from quantzy.config import TRADING_DAYS as T  # noqa: E402
from quantzy.data import CachedReader, YFinanceReader  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

SPLIT = pd.Timestamp("2017-07-26")
THS = (20, 25, 30, 35, 40)
BOOK_THS, SIZES = (20, 25, 30, 35), (0.10, 0.25)
CONTROL = 0.025
EQUITIES = core.CLASSES["US sectors"] + core.CLASSES["equity index"]


def sr(x: pd.Series) -> float:
    x = x.dropna()
    return x.mean() / x.std() * np.sqrt(T) if len(x) > 20 else np.nan


def max_dd(r: pd.Series) -> float:
    n = (1 + r).cumprod()
    return (n / n.cummax() - 1).min()


def rule(spy_x: pd.Series, vix: pd.Series, th: float, mode: str) -> tuple[pd.Series, pd.Series]:
    """The rule's return (SPY excess at its weight) and whether it is on, from the prior close."""
    v = vix.shift(1)
    on = (v >= th).astype(float)
    w = on if mode == "flat" else on * (th / v).clip(upper=1.0)
    return w * spy_x, on


def standalone() -> None:
    px = CachedReader(YFinanceReader()).history(["SPY", "^VIX", "^IRX"], start="1993-01-01").ffill()
    rf = (px["^IRX"] / 100 / T).shift(1)
    x = (px["SPY"].pct_change(fill_method=None) - rf).dropna()
    vix = px["^VIX"].reindex(x.index)

    def row(r: pd.Series, on: pd.Series) -> dict:
        return {"on%": on.mean() * 100, "SR": sr(r), "<2008": sr(r[:"2007"]),
                "2008-17": sr(r["2008":SPLIT - pd.Timedelta(days=1)]), "test": sr(r[SPLIT:]),
                "SPY on-days %/yr": x[on > 0].mean() * T * 100, "maxDD%": max_dd(r) * 100}

    rows = {"SPY always": row(x, pd.Series(1.0, index=x.index))}
    for mode in ("flat", "vol-scaled"):
        for th in THS:
            rows[f"{mode} >={th}"] = row(*rule(x, vix, th, mode))
    print(f"\n1. STANDALONE: SPY excess of T-bills while VIX >= th, {x.index[0].date()} .. "
          f"{x.index[-1].date()}")
    print(pd.DataFrame(rows).T.to_string(float_format="{:.2f}".format))

    fwd = {h: (1 + x).rolling(h).apply(np.prod, raw=True).shift(-h) - 1 for h in (21, 63)}
    b = pd.cut(vix, [0, 15, 20, 25, 30, 40, np.inf], right=False)
    g = {h: f.groupby(b, observed=False) for h, f in fwd.items()}
    print("\n   SPY excess return over the next 21 / 63 days by VIX bucket (overlapping)")
    print(pd.DataFrame({"days%": b.value_counts(normalize=True).sort_index() * 100,
                        "21d mean%": g[21].mean() * 100, "21d hit": (fwd[21] > 0).groupby(b, observed=False).mean(),
                        "63d mean%": g[63].mean() * 100, "63d hit": (fwd[63] > 0).groupby(b, observed=False).mean(),
                        "21d mean/sd": g[21].mean() / g[21].std()})
          .to_string(float_format="{:.2f}".format))


def book() -> None:
    with ProcessPoolExecutor(2) as pool:
        s = pool.submit(ex.run, "strategy", "actual")
        b0 = pool.submit(ex.run, "baseline", "actual")
        res = ex.results("actual", s.result(), b0.result())
    b, rets, w = res["b"], res["rets"], res["w"]
    idx = rets.index
    vix = b["vix"].iloc[:, 0].reindex(idx).ffill()
    rc = b.prices[core.CASH].pct_change(fill_method=None).reindex(idx).fillna(0)
    spy_x = b["market"].iloc[:, 0].reindex(idx).pct_change(fill_method=None).fillna(0) - rc
    base = rets["strategy"]
    rows = {}

    def add(name: str, r: pd.Series) -> None:
        rows[name] = {"SR": sr(r), "train": sr(r[:SPLIT - pd.Timedelta(days=1)]),
                      "test": sr(r[SPLIT:]), "ret%": r.mean() * T * 100,
                      "vol%": r.std() * np.sqrt(T) * 100, "maxDD%": max_dd(r) * 100,
                      "2020 crash%": ((1 + r["2020-02-19":"2020-03-23"]).prod() - 1) * 100,
                      "2022%": ((1 + r["2022"]).prod() - 1) * 100}

    add("saved", base)
    for mode in ("flat", "vol-scaled"):
        for th in BOOK_THS:
            o, _ = rule(spy_x, vix, th, mode)
            for size in SIZES:
                add(f"{mode} >={th} x{size}", base + size * o)
    add(f"control: SPY always x{CONTROL}", base + CONTROL * spy_x)
    print(f"\n2. SAVED BOOK + RULE as an overlay, {idx[0].date()} .. {idx[-1].date()}, split "
          f"{SPLIT.date()}; no extra costs; VIX last {vix.iloc[-1]:.1f}")
    print(pd.DataFrame(rows).T.to_string(float_format="{:.3f}".format))
    eq = w[[t for t in EQUITIES if t in w]].sum(axis=1)
    v = vix.shift(1)
    print(f"\n   book equity weight: VIX < 20 {eq[v < 20].mean():.0%}, 20-30 "
          f"{eq[(v >= 20) & (v < 30)].mean():.0%}, >= 30 {eq[v >= 30].mean():.0%}")


if __name__ == "__main__":
    pd.set_option("display.width", 250)
    standalone()
    book()
