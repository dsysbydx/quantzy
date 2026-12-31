"""Regional split: EFA replaced by Europe, Japan, Pacific ex-Japan and Canada.

The user's question (2026-12-20): why does the book hold almost nothing outside the US? Since
2008-09 EFA has been above 1% of NAV on 2% of days, and on proxy history it held 0% through
2003-07, when it returned +10% to +37% a year. Equal per-asset Sharpe priors favour narrow
assets: an index's ``mu`` is 0.30 x its own (diversified, low) vol, so nine US sectors at
0.30 each combine into more expected return than one broad EFA (0.89 correlated with the
sector basket); SPY gets weight 0 for the same reason (``research_universe_broad``). Only
the US is cut finely. This study cuts developed ex-US the way the US already is. The 1995-
2000 EFA weight on proxy history (16-24%) came from mutual-fund prices struck at foreign
closes, which understate the correlation: an artifact.

**Fixed before running (2026-12-20).**

Variant: EFA out; in, at the equity prior 0.30 with trend, EWMAC and VRP like every equity
ETF, one-way cost in brackets:
  IEV  iShares Europe (S&P Europe 350), 2000-07 (3 bp)
  EWJ  iShares MSCI Japan, 1996-03 (2 bp)
  EPP  iShares MSCI Pacific ex-Japan (Australia, Hong Kong, Singapore, NZ), 2001-10 (3 bp)
  EWC  iShares MSCI Canada, 1996-03 (2 bp); Canada is in neither EFA nor the 17 today
EEM stays (splitting it hits the high-vol pile-up of ``research_broad_universe``).

Data: actual prices, from the saved book's first day (2008-09-10; all four are warm by then),
split 2017-07-26. Proxy history (sanity only, not in the rule): the 17's proxies with the
four new ETFs on their own prices, from the first day EPP is warm, both books on the same
dates; 2003-07 weights reported.

Rule, a structural correction rather than an alpha, so judged on doing no harm and on being
held: (a) Sharpe over T-bills full no more than 0.02 below saved, train and test each no more
than 0.03 below; (b) paired blocks (``paired_blocks``) t above -1.5; (c) the four new ETFs
average at least 5% of NAV together. Reported: weights by region and year, non-US share of
equity, max drawdown, the interleaved folds.

**Result (2026-12-20, data to 2026-12-18): passes the do-no-harm rule; adopted.**

* Sharpe over T-bills 1.212 against 1.217 (train 1.372 / 1.380, test 1.210 / 1.216, since
  2022 0.664 / 0.675); max drawdown -15.1% / -15.2%; folds 1.113 / 1.305 against 1.096 /
  1.329; paired blocks t -0.26 (no difference).
* It is held: the four average 6.9% of NAV, non-US equity 8.4% of NAV against 2.8%, and
  11.6% of the equity book against 4.2%. Not evenly: Japan 9-16% in 2013-18 (Abenomics),
  Pacific ex-Japan and Canada 4-8% each in 2010-11 (the commodity boom), Europe 3% in
  2022-24. EFA's slot was empty; the regions are not.
* Not a full fix. In 2003-07 (proxy history, sanity only) the regional book still held
  almost no developed ex-US (EEM 6-17%, as saved), and non-US stays ~12% of equities
  against ~35% of world market cap. What is left is the era and the missing valuation view
  (idea 11), not the granularity.
* Proxy history from 2003-05: 1.136 against 1.147.

Adopted 2026-12-20: ``core_multiasset`` is now the regional book, so this script compares
against the 17 with EFA only at the commit before adoption (4ca67ef); after it, it refuses.

Usage:
    uv run python research/research_regional_split.py
"""

from __future__ import annotations

import dataclasses
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import LOADERS, overlays, tbill_returns  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.data import CachedReader, DataBundle, YFinanceReader  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402
from quantzy.signals import CarrySharpePrior, Identity, VarianceRiskPremium  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.universe import Asset, Universe  # noqa: E402

NEW = {"IEV": 3.0, "EWJ": 2.0, "EPP": 3.0, "EWC": 2.0}
DROP = "EFA"
SPLIT, START, TRAIN_END, TEST_END = "2017-07-26", "2008-09-10", "2017-07-25", "2026-10-30"
BROADCAST = ("vix", "market", "vixy")


def tickers(regional: bool) -> tuple[list[str], list[str]]:
    """(risky, equity) for the saved or the regional universe."""
    if DROP not in core.RISKY:
        raise SystemExit("core_multiasset is already the regional book: run at 4ca67ef")
    if not regional:
        return list(core.RISKY), list(core.EQUITY)
    risky = [t for t in core.RISKY if t != DROP]
    risky = [*risky[:risky.index("EEM") + 1], *NEW, *risky[risky.index("EEM") + 1:]]
    equity = [*[t for t in core.EQUITY if t != DROP], *NEW]
    return risky, equity


def load(data: str, regional: bool) -> DataBundle:
    b = LOADERS[data]()
    if not regional:
        return b
    risky, _ = tickers(True)
    extra = CachedReader(YFinanceReader()).history(list(NEW), start="1996-01-01").reindex(b.index)
    px = pd.concat([b.prices, extra], axis=1)[[*risky, core.CASH]]
    panels = {}
    for k in b:
        if k == "prices":
            continue
        p = b[k].reindex(columns=px.columns)
        if k in BROADCAST:
            for t in NEW:
                p[t] = b[k].iloc[:, 0]
        panels[k] = p
    return DataBundle.build(px, **panels)


def strategy(regional: bool):
    if not regional:
        return core.build()
    risky, equity = tickers(True)
    sr = {t: v for t, v in core.PRIOR_SR.items() if t != DROP} | {t: 0.30 for t in NEW}
    alphas = {**core.ALPHAS,
              "prior": (CarrySharpePrior(sr, carry_vol=core.CARRY_VOL, carry_weight=0.5,
                                         normalizer=Identity()), 1.0),
              "vrp": (VarianceRiskPremium(tuple(equity), normalizer=Identity()),
                      core.ALPHAS["vrp"][1])}
    cost = {t: v for t, v in core.EXECUTION_COST_BPS.items() if t != DROP} | NEW
    pc = dataclasses.replace(core.PORTFOLIO, execution_cost_bps=cost)
    s = core.build(alphas=alphas, portfolio=pc)
    universe = Universe(name=core.NAME, assets=[*(Asset(t, t, "etf") for t in risky),
                                                core.UNIVERSE.assets[-1]])
    return dataclasses.replace(s, universe=universe)


def start_row(b: DataBundle, risky) -> int:
    s = core.build()
    per_asset = max([s.risk_model.min_history]
                    + [getattr(x, "asset_history", x.min_history) + x.lag + 1
                       for x in s.signals.values()])
    first = b.prices[risky].apply(lambda c: b.index.get_loc(c.first_valid_index()))
    return int(max(first.max() + per_asset, s.min_history))


def with_overlays(r: pd.Series, b, w: pd.DataFrame, equity) -> pd.Series:
    out = r.copy()
    eq = w.reindex(columns=equity).fillna(0.0).sum(axis=1)
    for ov in overlays(core):
        kw = {"equity": eq} if getattr(ov, "USES_EQUITY", False) else {}
        out = out + ov.backtest_returns(b, **kw).reindex(out.index).fillna(0.0)
    return out


def go(job):
    data, regional = job
    b = load(data, regional)
    warm = max(start_row(load(data, True), tickers(True)[0]),
               start_row(load(data, False), core.RISKY))
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(b, strategy(regional))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights, tickers(regional)[1])
    return data, regional, full, tbill_returns(b, full.index), res.weights


def table(r, rf, w, equity) -> dict:
    sh = lambda a=None, z=None: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
    w = w.reindex(r.index).fillna(0.0)
    us = [t for t in equity if t not in ("EFA", "EEM", *NEW)]
    non_us = [t for t in equity if t not in us]
    eq = w.reindex(columns=equity).fillna(0.0).sum(axis=1)
    return {"start": r.index[0].date(), "Sharpe full": sh(), "Sharpe train": sh(None, TRAIN_END),
            "Sharpe test": sh(SPLIT, TEST_END), "Sharpe 2022 on": sh("2022-01-01"),
            "vol": r.std() * np.sqrt(252), "max DD": max_drawdown(r),
            "w US equity": w[us].sum(axis=1).mean(),
            "w non-US equity": w.reindex(columns=non_us).fillna(0.0).sum(axis=1).mean(),
            "non-US share of equity": (w.reindex(columns=non_us).fillna(0.0).sum(axis=1)
                                       / eq.where(eq > 0)).mean(),
            **{f"w {t}": w.reindex(columns=[t]).fillna(0.0)[t].mean()
               for t in ("EFA", "EEM", *NEW)}}


def main() -> None:
    pd.set_option("display.width", 220)
    jobs = [(d, reg) for d in ("actual", "proxy") for reg in (False, True)]
    with ProcessPoolExecutor(4) as pool:
        out = {(d, reg): (r, rf, w) for d, reg, r, rf, w in pool.map(go, jobs)}
    for d in ("actual", "proxy"):
        t = {("saved" if not reg else "regional"): table(*out[(d, reg)], tickers(reg)[1])
             for reg in (False, True)}
        print(f"\n== {d}")
        print(pd.DataFrame(t).to_string(float_format="{:.3f}".format))
        (r0, rf, w0), (r1, _, w1) = out[(d, False)], out[(d, True)]
        print("folds saved", fold_sharpe(r0, rf).round(3).tolist(),
              " regional", fold_sharpe(r1, rf).round(3).tolist())
        pb = paired_blocks(r1, r0, rf)
        print("paired blocks:", {k: round(v, 3) for k, v in pb.items()})
        cols = [t for t in ("EEM", *NEW) if t in w1.columns]
        yr = w1[cols].groupby(w1.index.year).mean().mul(100).round(1)
        print("regional book, average weight by year (% of NAV):")
        print(yr.to_string())
        if d == "actual":
            a, b_ = table(r0, rf, w0, tickers(False)[1]), table(r1, rf, w1, tickers(True)[1])
            dd = {k: b_[f"Sharpe {k}"] - a[f"Sharpe {k}"] for k in ("full", "train", "test")}
            held = sum(b_[f"w {t}"] for t in NEW)
            ok = dd["full"] >= -0.02 and dd["train"] >= -0.03 and dd["test"] >= -0.03 \
                and pb["t"] > -1.5 and held >= 0.05
            print(f"rule: d full {dd['full']:+.3f} train {dd['train']:+.3f} test {dd['test']:+.3f}"
                  f", block t {pb['t']:+.2f}, new ETFs held {held:.1%}"
                  f" -> {'PASS' if ok else 'fail'}")


if __name__ == "__main__":
    main()
