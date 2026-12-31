"""Factors as assets in the optimizer: static priors against 12-month on/off timing.

Follow-up to ``research_factor_momentum`` (2026-12-25). The user asked to see the result
**assuming the factors can be held** (a long-short stock book or swaps, not built yet), with
factor momentum as an alpha inside the optimizer rather than a separate sleeve. A what-if:
no adoption rests on it, since no vehicle exists.

**Fixed before running (2026-12-25).**

* Assets: SMB, HML, RMW, CMA, MOM (French), BAB, QMJ (AQR USA), each as a funded asset:
  price = cumprod(1 + T-bill + factor return - drag / 252), drag a year per unit for
  rebalancing and borrow (an assumption, as in the cost check of 2026-12-24): 1% SMB, HML,
  RMW, CMA; 3% MOM; 2% BAB; 1.5% QMJ. 10 bp a trade. Their own class, excluded from trend,
  EWMAC (trend on a factor would time it twice) and VRP. Saved ``PORTFOLIO`` otherwise
  (20%-of-book cap per asset, 1.3x leverage); all five overlays on.
* Variants (``mu = vol x Sharpe``; the optimizer is long-only, so no long/short variant):
    saved     the saved book, no factors
    static    each factor at a prior Sharpe of 0.30 (the equity prior; about two thirds of
              the factors' 1964-2026 gross average, ~0.44), always
    on/off    prior 0, plus 0.30 while the factor's trailing 252-day net return is > 0
              (``PanelScore``, so lagged a day like every signal): the study's rule
  0.20 for both as a sensitivity check.
* Window: the saved book's start .. 2026-09-30 (QMJ's last day); split 2017-07-26.

Read: on/off must beat static (otherwise any gain is the factor tilt, not momentum) and the
saved book, on the chronological split and the interleaved check (gain in both folds, block
t >= 1.5 or win share >= 55%, positive without the best block, test not lower).

**Result (2026-12-25, to 2026-09-30): factors in the optimizer lower the book; on/off
beats static, but not significantly.** Sharpe over T-bills, full / train / test / 2022 on:

* saved 1.251 / 1.372 / 1.147 / 0.760.
* static 0.30: 1.046 / 1.028 / 1.067 / 1.137; on/off 0.30: 1.117 / 1.201 / 1.060 / 0.984.
  At 0.20: static 1.012, on/off 1.120. Folds for on/off 1.074 / 1.159 against saved
  1.057 / 1.433 (one up slightly, one down); max drawdown -16.6% vs -15.1%.
* Paired blocks, vol-matched: on/off 0.30 vs saved -1.3% a year (t -1.06, wins 37%);
  on/off vs static +0.55% (t 0.77, wins 54%), at 0.20 +0.90% (t 1.38, wins 59%). Timing
  helps relative to holding the factors, as in the study, but below the bar.
* Why it hurts: low-vol, low-correlation assets at a 0.30 prior buy large weights. Factors
  take 61% of NAV (static) / 40% (on/off), QMJ at the 20%-of-book cap (21.5% / 18.2%), and
  as funded assets under the 1.3x gross cap they displace the diversifiers: Treasuries 34% ->
  13% / 19%, gold and commodities 14% -> 4% / 9%, the dollar 7% -> 0%. The factors then
  earned less than the prior (static net ~0.16 since 2008): against saved, static lost 18.7
  points in 2019 and 25.2 in 2020, on/off 6.5 and 17.1 (value and size crashed). Better since 2022 (static 1.14 vs 0.76).
* Funded is the harsh case: a long-short factor needs only margin, so it should not eat the
  gross cap. The unfunded version is the 3%-vol sleeve of 2026-12-24 (on/off +0.06 full,
  +0.005 since 2017-08, monthly).

Usage:
    uv run python research/research_factor_assets.py
"""

from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))
sys.path.insert(0, str(ROOT / "research"))

from export import tbill_returns, with_overlays  # noqa: E402
from research_factor_exposure import factors  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.config import TRADING_DAYS  # noqa: E402
from quantzy.data import DataBundle  # noqa: E402
from quantzy.research.compare import fold_sharpe, paired_blocks  # noqa: E402
from quantzy.signals import (CarrySharpePrior, EwmacTrend, Identity, PanelScore,  # noqa: E402
                             VolScaledTrend)
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategy import Strategy  # noqa: E402
from quantzy.universe import Asset, Universe  # noqa: E402

FACTORS = ["SMB", "HML", "RMW", "CMA", "MOM", "BAB", "QMJ"]
DRAG = {"SMB": .01, "HML": .01, "RMW": .01, "CMA": .01, "MOM": .03, "BAB": .02, "QMJ": .015}
COST_BPS, END, SPLIT = 10.0, "2026-09-30", "2017-07-26"
VARIANTS = {"saved": None, "static 0.30": ("static", 0.30), "on/off 0.30": ("on/off", 0.30),
            "static 0.20": ("static", 0.20), "on/off 0.20": ("on/off", 0.20)}


def base_bundle() -> DataBundle:
    return core.load().upto(pd.Timestamp(END))


def factor_bundle() -> DataBundle:
    b = base_bundle()
    rf = b.prices[core.CASH].pct_change(fill_method=None).fillna(0.0)
    f = factors()[FACTORS].reindex(b.index).fillna(0.0)
    net = f - pd.Series(DRAG) / TRADING_DAYS
    px = b.prices.drop(columns=core.CASH).copy()
    for c in FACTORS:
        px[c] = (1 + net[c] + rf).cumprod()
    px[core.CASH] = b.prices[core.CASH]
    on = ((1 + net).rolling(TRADING_DAYS).apply(np.prod, raw=True) - 1 > 0).astype(float)
    on = on.where((1 + net).rolling(TRADING_DAYS).count() == TRADING_DAYS)
    fmom = pd.DataFrame(np.nan, index=px.index, columns=px.columns)
    fmom[FACTORS] = on
    panels = {k: b[k].reindex(columns=px.columns) for k in b if k != "prices"}
    for k in ("vix", "market", "vixy"):
        for c in FACTORS:
            panels[k][c] = panels[k].iloc[:, 0]
    return DataBundle.build(px, **panels, fmom=fmom)


def strategy(rule: str, k: float) -> Strategy:
    tickers = [*core.RISKY, *FACTORS]
    sr = {**core.PRIOR_SR, **{c: (k if rule == "static" else 0.0) for c in FACTORS}}
    excl = (core.CASH, *FACTORS)
    alphas = {
        **core.ALPHAS,
        "prior": (CarrySharpePrior(sr, carry_vol=core.CARRY_VOL, carry_weight=0.5,
                                   normalizer=Identity()), 1.0),
        "trend": (VolScaledTrend(200, exclude=excl, ma="ema", ewm_tol=core.EWM_TOL,
                                 normalizer=Identity()), core.ALPHAS["trend"][1]),
        "ewmac": (EwmacTrend(64, exclude=excl, ewm_tol=core.EWM_TOL, normalizer=Identity()),
                  core.ALPHAS["ewmac"][1]),
    }
    if rule == "on/off":
        alphas["fmom"] = (PanelScore("fmom", normalizer=Identity()), k)
    p = replace(core.PORTFOLIO, execution_cost_bps={**core.EXECUTION_COST_BPS,
                                                    **{c: COST_BPS for c in FACTORS}})
    uni = Universe(name="core_factors", assets=[Asset(t, t, "etf") for t in tickers]
                   + [Asset(core.CASH, "Synthetic 13-week T-bill (^IRX)", "cash_equivalent")])
    return Strategy(universe=uni, signals={n: s for n, (s, _) in alphas.items()},
                    weights={n: w for n, (_, w) in alphas.items()},
                    risk_model=p.risk_model(), optimizer=p.optimizer(core.CASH), name=uni.name)


def one(name: str):
    b0 = base_bundle()
    warm = core.warmup(b0, core.build())
    spec = VARIANTS[name]
    if spec is None:
        bundle, strat = b0, core.build()
    else:
        bundle, strat = factor_bundle(), strategy(*spec)
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(bundle, strat)
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    r = with_overlays(r, b0, res.weights)
    turn = sum(d.turnover for d in res.decisions) / (len(r) / TRADING_DAYS)
    return name, r, res.weights, turn


def sharpe(e: pd.Series) -> float:
    return float(e.mean() / e.std() * np.sqrt(TRADING_DAYS))


def main() -> None:
    pd.set_option("display.width", 250)
    with ProcessPoolExecutor(len(VARIANTS)) as pool:
        out = {n: (r, w, t) for n, r, w, t in pool.map(one, VARIANTS)}
    b0 = base_bundle()
    idx = out["saved"][0].index
    for n in out:
        idx = idx.intersection(out[n][0].index)
    rf = tbill_returns(b0, idx)
    rows = {}
    for n, (r, w, t) in out.items():
        e = r.loc[idx] - rf
        nav = (1 + r.loc[idx]).cumprod()
        fw = w.reindex(columns=FACTORS).fillna(0.0)
        f = fold_sharpe(r.loc[idx], rf)
        rows[n] = {"full": sharpe(e), "train": sharpe(e.loc[:SPLIT].iloc[:-1]),
                   "test": sharpe(e.loc[SPLIT:]), "2022 on": sharpe(e.loc["2022":]),
                   "fold0": f[0], "fold1": f[1], "vol": e.std() * np.sqrt(TRADING_DAYS),
                   "maxDD": (nav / nav.cummax() - 1).min(), "turnover": t,
                   "factor wt": fw.sum(axis=1).mean(),
                   "equity wt": w.reindex(columns=core.EQUITY).fillna(0).sum(axis=1).mean()}
    print(f"\n== {idx[0].date()} .. {idx[-1].date()}, split {SPLIT}, Sharpe over T-bills ==")
    print(pd.DataFrame(rows).T.round(3).to_string())

    print("\n== paired 47-day blocks, vol-matched ==")
    for a, base in [("static 0.30", "saved"), ("on/off 0.30", "saved"),
                    ("on/off 0.30", "static 0.30"), ("static 0.20", "saved"),
                    ("on/off 0.20", "saved"), ("on/off 0.20", "static 0.20")]:
        p = paired_blocks(out[a][0].loc[idx], out[base][0].loc[idx], rf)
        print(f"  {a:12s} vs {base:12s} diff {p['ann_diff']:+.2%}/yr  t {p['t']:+.2f}  "
              f"win {p['win_share']:.0%}  ex-best-block {p['ann_diff_ex_best_block']:+.2%}  "
              f"ex-best-year({p['best_year']}) {p['ann_diff_ex_best_year']:+.2%}")

    print("\n== average weight per factor (% of NAV) ==")
    print(pd.DataFrame({n: out[n][1].reindex(columns=FACTORS).fillna(0).loc[idx].mean()
                        for n in VARIANTS if n != "saved"}).round(3).to_string())
    print("\n== average weight by class (% of NAV), 0.30 runs ==")
    cls = {**core.CLASSES, "factors": FACTORS}
    print(pd.DataFrame({n: {c: out[n][1].reindex(columns=ts).fillna(0).loc[idx].sum(axis=1)
                            .mean() for c, ts in cls.items()}
                        for n in ("saved", "static 0.30", "on/off 0.30")}).round(3).to_string())
    yr = pd.DataFrame({n: (1 + out[n][0].loc[idx]).groupby(idx.year).prod() - 1
                       for n in ("saved", "static 0.30", "on/off 0.30")})
    print("\n== calendar years ==")
    print(yr.to_string(float_format="{:+.1%}".format))


if __name__ == "__main__":
    main()
