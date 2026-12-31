"""Gold Sharpe prior: 0.20 (saved) against 0.10, with 0 as a reference.

The question (2026-11-10): the long-run case for each prior (comment above ``CLASS_SR`` in
``core_multiasset.py``) found gold's 0.20 the weakest. Gold pays no cash flow and roughly keeps
purchasing power, so ~0 over bills in the long run, and as crisis insurance, if anything below.
Its record depends on the start date: ~0.2-0.25 from the 1971 peg, ~0 since 1980, 0.60 since
2000 (``research_prior_check``). Its diversification is already in the covariance, so with a
low prior the book should still hold it when it hedges. The question is what the extra 0.10-0.20
of prior buys.

**Fixed before any run.** Variants: GLD prior 0.20 (saved), 0.10, 0.0 (reference only, not a
candidate here). DBC stays 0.09; everything else as saved, overlays included (the VIX hedge on
each variant's own equity weight). Periods: history (proxy data, 1995-10 .. 2008-09, a sanity
check; gold before 2000 is a miner-based proxy, tracking 0.57), train 2008-09-10 .. 2017-07-25,
test 2017-07-26 .. 2026-10-30, production from 2026-11-01 (too short). Crises, since gold is
meant to hedge: 2000-03 .. 2002-10 (proxy), 2008-09 .. 2009-03, 2020-02-19 .. 2020-03-23, 2022.
Reported: Sharpe, return, vol, max drawdown, average GLD weight, the difference in daily
returns against saved with its t-statistic, and where gold's weight goes.

Rule: adopt 0.10 if its train Sharpe is no more than 0.02 below saved and its test Sharpe is
also no more than 0.02 below saved, and its max drawdown is no more than 1 point deeper in
train, test or history. History Sharpe and the crises are reported, not part of the rule.

**Result (2026-11-10): 0.10 fails the rule; keep 0.20.** Train 1.307 against 1.412 (-0.105),
test 1.390 against 1.476 (-0.086), difference t -1.6 / -2.0; drawdowns within a point
(train -15.8% vs -15.2%, test -12.7% vs -13.4%, history -21.8% vs -20.7%). Gold's prior
binds: GLD averaged 13-14% of NAV at 0.20, 5-6% at 0.10, 1.5-2.5% at 0; the covariance alone
does not keep it in the book. The freed weight goes mostly to IEF, QQQ and EEM. Gold earned its
place as a hedge in the GFC (-23.9% annualized vs -30.0% at 0.10) and the dot-com bust (proxy),
not in covid (25% GLD, no better) or 2022. History, which starts in gold's 1995-2001 bear
market, is level (1.192 vs 1.159, 0 at 1.186), so 0.20 did not cost Sharpe even in a bad era for
gold. The tension stays: the economics say ~0-0.10, and train and test are gold's best era
(0.60 Sharpe since 2000). On 2026-11-09 at 0.10, GLD 5% -> 0 and DBC 10% -> 13%.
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
           "dot-com 00-02": ("2000-03-24", "2002-10-09"), "GFC 08-09": ("2008-09-10", "2009-03-09"),
           "covid 2020": ("2020-02-19", "2020-03-23"), "2022": ("2022-01-03", "2022-12-30")}
SAVED = "saved 0.20"
VARIANTS = {SAVED: 0.20, "GLD 0.10": 0.10, "GLD 0.00": 0.0}
PROXY_ONLY = {"history", "dot-com 00-02"}
LOADERS = {"actual": core.load, "proxy": core_proxies.load}


def alphas(gld: float) -> dict:
    prior = CarrySharpePrior({**core.PRIOR_SR, "GLD": gld}, carry_vol=core.CARRY_VOL,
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
        base = runs[SAVED, data][0]
        for p, (a, z) in PERIODS.items():
            if (p in PROXY_ONLY) != (data == "proxy") or len(r.loc[a:z]) < 15:
                continue
            d = (r - base).loc[a:z]
            t = d.mean() / d.std() * np.sqrt(len(d)) if d.std() > 0 else 0.0
            rows.append({"period": p, "variant": variant, **stats(r.loc[a:z]),
                         "GLD w": w["GLD"].loc[a:z].mean(), "diff t": t})
    bt = pd.DataFrame(rows).set_index(["period", "variant"]).sort_index()
    fmt = {"sharpe": "{:.3f}", "ret": "{:.1%}", "vol": "{:.1%}", "dd": "{:.1%}",
           "GLD w": "{:.1%}", "diff t": "{:+.2f}"}
    print("Book (core + overlays) by period and variant:")
    print(bt.apply(lambda c: c.map(fmt[c.name].format)).to_string())

    r0, w0 = runs[SAVED, "actual"]
    for v in ("GLD 0.10", "GLD 0.00"):
        r1, w1 = runs[v, "actual"]
        print(f"\n{v}: where gold's weight went (test period, mean weight change):")
        dw = (w1 - w0).loc["2017-07-26":"2026-10-30"].mean()
        print((dw[dw.abs() > 0.002] * 100).round(2).sort_values().to_string())
    print("\nWeights on 2026-11-09 (% of NAV):")
    now = pd.DataFrame({v: runs[v, "actual"][1].iloc[-1] for v in VARIANTS}) * 100
    print(now[now.abs().max(axis=1) > 0.5].round(1).to_string())


if __name__ == "__main__":
    main()
