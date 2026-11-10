"""DBC Sharpe prior: 0.15 (saved) against the S&P GSCI's long-run 0.09 and zero.

The question (2026-11-10): on 2026-11-06 the book moved ~10% of NAV into DBC when XLK was cut,
and 0.15 of DBC's 0.26 expected Sharpe was the prior. The prior is judgment: the GSCI earned
0.09 excess Sharpe since 1984 (``research_prior_check``), one standard error (~0.15) from both
0.15 and zero. The economic case is weak (hedging-pressure premium mixed; inflation hedging
argues for a *lower* return, not a higher one), so the question is whether the book needs the
0.15 at all.

**Fixed before any run.** Variants: DBC prior 0.15 (saved), 0.09, 0.0. Everything else as
saved, overlays included (the VIX hedge sized on each variant's own equity weight, as in the
tear-sheet). Periods: history (proxy data, 1995-10 .. 2008-09, a sanity check only), train
2008-09-10 .. 2017-07-25, test 2017-07-26 .. 2026-10-30, production from 2026-11-01 (too
short to read). Also reported: 2021-07 .. 2022-12, the inflation shock DBC is meant to pay
off in. Reported: Sharpe, return, vol, max drawdown, average DBC weight, and the difference in
daily returns against saved with its t-statistic.

Rule: a lower prior is the honest default, since the data cannot tell 0.15 from 0. Adopt the
lowest variant whose train Sharpe is no more than 0.02 below saved, if its test Sharpe is
also no more than 0.02 below saved. History is reported, not part of the rule.

**Result (2026-11-10): by the rule, DBC 0.0 passes; the prior barely matters historically.**
Train Sharpe 1.418 / 1.412 / 1.402 (0.0 / 0.09 / saved), test 1.475 / 1.476 / 1.475; no
difference in daily returns is significant (t -0.19 to +1.54). DBC averaged only 0.1% /
1.2% of NAV in train / test at 0.15, so the prior rarely binds: the optimizer passed it over
for the defensive sectors. History favours the saved prior a little (1.224 vs 1.199 at 0.0,
DBC 7.8% vs 0.6%, t -0.21), the inflation shock of 2021-22 not at all (0.515 vs 0.495, DBC
3.0% vs 0.0%). It matters now: on 2026-11-09 DBC is 14.8% at 0.15, 10.4% at 0.09, 7.7% at 0.0
(its trend alone still earns it a weight); XLE + DBC 39.6% / 36.4% / 33.7%. Adopted at 0.09
(the user's call: the GSCI's own long-run Sharpe, a middle step from 0.15).
"""

from __future__ import annotations

from concurrent.futures import ProcessPoolExecutor

import numpy as np
import pandas as pd

from quantzy.backtest import WalkForwardBacktester
from quantzy.config import TRADING_DAYS
from quantzy.signals import CarrySharpePrior, Identity
from quantzy.strategies import core_multiasset as core
from quantzy.strategies import core_proxies, overlays

PERIODS = {"history": (None, "2008-09-09"), "train": ("2008-09-10", "2017-07-25"),
           "test": ("2017-07-26", "2026-10-30"), "production": ("2026-11-01", None),
           "inflation 21-22": ("2021-07-01", "2022-12-31")}
VARIANTS = {"saved 0.15": 0.15, "DBC 0.09": 0.09, "DBC 0.00": 0.0}
LOADERS = {"actual": core.load, "proxy": core_proxies.load}


def alphas(dbc: float) -> dict:
    prior = CarrySharpePrior({**core.PRIOR_SR, "DBC": dbc}, carry_vol=core.CARRY_VOL,
                             carry_weight=0.5, normalizer=Identity())
    return {**core.ALPHAS, "prior": (prior, 1.0)}


def run(variant: str, data: str):
    b = LOADERS[data]()
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b)).run(
        b, core.build(alphas=alphas(VARIANTS[variant])))
    w = res.weights.reindex(res.returns.index).fillna(0.0)
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    equity = w.reindex(columns=core.EQUITY).fillna(0.0).sum(axis=1)
    for ov in overlays(core):
        kw = {"equity": equity} if getattr(ov, "USES_EQUITY", False) else {}
        r = r + ov.backtest_returns(b, **kw).reindex(r.index).fillna(0.0)
    return variant, data, r, w


def stats(r: pd.Series) -> dict:
    nav = (1 + r).cumprod()
    ann = np.sqrt(TRADING_DAYS)
    return {"sharpe": r.mean() / r.std() * ann, "ret": r.mean() * TRADING_DAYS,
            "vol": r.std() * ann, "dd": (nav / nav.cummax() - 1).min()}


def main() -> None:
    pd.set_option("display.width", 200)
    with ProcessPoolExecutor(6) as pool:
        out = list(pool.map(run, *zip(*[(v, d) for v in VARIANTS for d in LOADERS])))
    runs = {(v, d): (r, w) for v, d, r, w in out}
    rows = []
    for (variant, data), (r, w) in runs.items():
        base = runs["saved 0.15", data][0]
        for p, (a, z) in PERIODS.items():
            if (p == "history") != (data == "proxy") or len(r.loc[a:z]) < 21:
                continue
            d = (r - base).loc[a:z]
            t = d.mean() / d.std() * np.sqrt(len(d)) if d.std() > 0 else 0.0
            rows.append({"period": p, "variant": variant, **stats(r.loc[a:z]),
                         "DBC w": w["DBC"].loc[a:z].mean(), "diff t": t})
    bt = pd.DataFrame(rows).set_index(["period", "variant"]).sort_index()
    fmt = {"sharpe": "{:.3f}", "ret": "{:.1%}", "vol": "{:.1%}", "dd": "{:.1%}",
           "DBC w": "{:.1%}", "diff t": "{:+.2f}"}
    print("Book (core + overlays) by period and variant:")
    print(bt.apply(lambda c: c.map(fmt[c.name].format)).to_string())

    r0, w0 = runs["saved 0.15", "actual"]
    for v in ("DBC 0.09", "DBC 0.00"):
        r1, w1 = runs[v, "actual"]
        print(f"\n{v}: where DBC's weight went (test period, mean weight change):")
        dw = (w1 - w0).loc["2017-07-26":"2026-10-30"].mean()
        print((dw[dw.abs() > 0.002] * 100).round(2).sort_values().to_string())
    print("\nWeights on 2026-11-09 (% of NAV):")
    now = pd.DataFrame({v: runs[v, "actual"][1].iloc[-1] for v in VARIANTS}) * 100
    print(now[now.abs().max(axis=1) > 0.5].round(1).to_string())


if __name__ == "__main__":
    main()
