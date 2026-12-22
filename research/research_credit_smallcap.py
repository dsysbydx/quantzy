"""Add small caps (IWM), high yield (HYG), convertibles (CWB) or munis (MUB) to the 20.

The user's question (2026-12-22). Earlier answers: IWM was in the 65-ETF universe
(``research_broad_universe``, +0.02, t 0.8); LQD (``research_trend_plus``) and TIP
(``research_tips_intl_bonds``) were held ~2% for no gain. HYG and CWB are mostly equity beta,
MUB is Treasury-like duration whose edge is a US tax exemption the user (a non-resident) does
not get, so everything here is pre-tax. Expected: no.

**Fixed before running (2026-12-22).** Each added with trend and EWMAC like every ETF, at
(Sharpe prior, one-way cost):
  IWM  Russell 2000, 2000-05     (0.30, 1 bp)  equity prior; also in VRP and the equity weight
  HYG  high yield, 2007-04       (0.25, 2 bp)  a credit premium, below equities
  CWB  convertibles, 2009-04     (0.30, 3 bp)  ~60% equity, ~40% credit
  MUB  municipal bonds, 2007-09  (0.20, 2 bp)  term premium on a lower yield
Window A (the saved book's start, 2008-09-10): saved, + IWM, + HYG. Window B (from when CWB
has warmed up; every run on it starts there): saved, + CWB, + MUB, + all four. Split
2017-07-26 for both.

Rule (an addition, so the alpha bar): Sharpe over T-bills full +0.02 or more, train and test
not lower; the interleaved check (both folds up; block t >= 1.5 or 55% of blocks; positive
without the best block); max drawdown no worse by more than 1.5 points; each addition held
at least 2% of NAV on average.

**Result (2026-12-22, data to 2026-12-19): all fail; none added.**

* Window A (from 2008-10-20, when HYG has warmed up; saved 1.279): + IWM 1.269 (held 0.6%,
  block t -1.88, both folds lower); + HYG 1.292 (+0.012, under the +0.02 bar; train +0.029,
  test -0.001, folds +0.044 / -0.024, held 1.8%), its gain the 2009 junk-bond rebound
  (2008-10 .. 2009-03 +7.5% against +4.1%).
* Window B (from 2010-10-26; saved 1.190): + CWB 1.199 (+0.009, held 1.3%, block t 1.11);
  + MUB 1.182 (held 3.2%, mostly in place of nothing better: both folds lower, 2020 Q1
  +2.3% against +3.7%, the March 2020 muni sell-off); all four 1.181.
* As expected: IWM is one more US equity basket under the sectors, HYG and CWB equity beta
  the sectors already give, MUB weaker duration with crash-time selling. Pre-tax; for a
  non-resident there is no muni tax edge to add back.

Usage:
    uv run python research/research_credit_smallcap.py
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

from export import overlays, tbill_returns  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.data import CachedReader, DataBundle, YFinanceReader  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402
from quantzy.signals import CarrySharpePrior, Identity, VarianceRiskPremium  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.universe import Asset, Universe  # noqa: E402

NEW = {"IWM": (0.30, 1.0), "HYG": (0.25, 2.0), "CWB": (0.30, 3.0), "MUB": (0.20, 2.0)}
EQUITY_LIKE = ("IWM",)  # joins VRP and the equity weight the overlays size on
SPLIT, TRAIN_END, TEST_END = "2017-07-26", "2017-07-25", "2026-10-30"
VARIANTS = {"A saved": ((), "A"), "A + IWM": (("IWM",), "A"), "A + HYG": (("HYG",), "A"),
            "B saved": ((), "B"), "B + CWB": (("CWB",), "B"), "B + MUB": (("MUB",), "B"),
            "B + all four": (tuple(NEW), "B")}


def load(added) -> DataBundle:
    """The saved bundle plus only the tickers this run trades: the risk model reads every column."""
    b = core.load()
    extra = CachedReader(YFinanceReader()).history(list(NEW), start="1999-01-01")
    extra = extra[list(added)].reindex(b.index)
    px = pd.concat([b.prices.drop(columns=core.CASH), extra, b.prices[[core.CASH]]], axis=1)
    panels = {}
    for k in b:
        if k == "prices":
            continue
        p = b[k].reindex(columns=px.columns)
        if k in ("vix", "market", "vixy"):
            for t in added:
                p[t] = b[k].iloc[:, 0]
        panels[k] = p
    return DataBundle.build(px, **panels)


def equity(added) -> list[str]:
    return [*core.EQUITY, *(t for t in added if t in EQUITY_LIKE)]


def strategy(added):
    sr = dict(core.PRIOR_SR) | {t: NEW[t][0] for t in added}
    alphas = {**core.ALPHAS,
              "prior": (CarrySharpePrior(sr, carry_vol=core.CARRY_VOL, carry_weight=0.5,
                                         normalizer=Identity()), 1.0),
              "vrp": (VarianceRiskPremium(tuple(equity(added)), normalizer=Identity()),
                      core.ALPHAS["vrp"][1])}
    pc = dataclasses.replace(core.PORTFOLIO, execution_cost_bps={
        **core.EXECUTION_COST_BPS, **{t: NEW[t][1] for t in added}})
    s = core.build(alphas=alphas, portfolio=pc)
    assets = list(core.UNIVERSE.assets)
    universe = Universe(name=core.NAME, assets=[*assets[:-1],
                                                *(Asset(t, t, "etf") for t in added), assets[-1]])
    return dataclasses.replace(s, universe=universe)


def start_row(b: DataBundle, tickers) -> int:
    """The saved book's warmup, or later if an added ticker needs it (same per-asset rule)."""
    s = core.build()
    per_asset = max([s.risk_model.min_history]
                    + [getattr(x, "asset_history", x.min_history) + x.lag + 1
                       for x in s.signals.values()])
    rows = [core.warmup(b, s)]
    rows += [b.index.get_loc(b.prices[t].first_valid_index()) + per_asset for t in tickers]
    return int(max(rows))


def with_overlays(r: pd.Series, b, w: pd.DataFrame, eq_cols) -> pd.Series:
    out = r.copy()
    eq = w.reindex(columns=eq_cols).fillna(0.0).sum(axis=1)
    for ov in overlays(core):
        kw = {"equity": eq} if getattr(ov, "USES_EQUITY", False) else {}
        out = out + ov.backtest_returns(b, **kw).reindex(out.index).fillna(0.0)
    return out


def go(name):
    added, window = VARIANTS[name]
    b = load(added)
    warm = start_row(load(("IWM", "HYG")), ("IWM", "HYG")) if window == "A" else \
        start_row(load(tuple(NEW)), tuple(NEW))
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(b, strategy(added))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights, equity(added))
    return name, full, tbill_returns(b, full.index), res.weights


def metrics(r, rf, w) -> dict:
    sh = lambda a=None, z=None: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
    w = w.reindex(r.index).fillna(0.0)
    get = lambda cols: w.reindex(columns=cols).fillna(0.0).sum(axis=1).mean()  # noqa: E731
    return {"start": r.index[0].date(), "Sharpe full": sh(), "Sharpe train": sh(None, TRAIN_END),
            "Sharpe test": sh(SPLIT, TEST_END), "Sharpe 2022 on": sh("2022-01-01"),
            "CAGR": (1 + r).prod() ** (252 / len(r)) - 1, "vol": r.std() * np.sqrt(252),
            "max DD": max_drawdown(r), "2008-09": (1 + r.loc[:"2009-03-31"]).prod() - 1,
            "2020 Q1": (1 + r.loc["2020-01-01":"2020-03-31"]).prod() - 1,
            "2022": (1 + r.loc["2022"]).prod() - 1,
            **{f"w {t}": get([t]) for t in NEW}, "w equity": get([*core.EQUITY, "IWM"]),
            "w IEF+TLT": get(["IEF", "TLT"])}


def main() -> None:
    pd.set_option("display.width", 220)
    with ProcessPoolExecutor(4) as pool:
        out = {n: (r, rf, w) for n, r, rf, w in pool.map(go, VARIANTS)}
    t = {n: metrics(*v) for n, v in out.items()}
    for win in ("A", "B"):
        df = pd.DataFrame({n: v for n, v in t.items() if VARIANTS[n][1] == win})
        print(f"\n== window {win}")
        print(df.to_string(float_format="{:.3f}".format))
    print("\n== rule")
    for n, (added, win) in VARIANTS.items():
        if not added:
            continue
        (r0, rf, _), (r1, _, _) = out[f"{win} saved"], out[n]
        base, v = t[f"{win} saved"], t[n]
        d = {k: v[f"Sharpe {k}"] - base[f"Sharpe {k}"] for k in ("full", "train", "test")}
        fs = fold_sharpe(r1, rf) - fold_sharpe(r0, rf)
        pb = paired_blocks(r1, r0, rf)
        robust = (fs > 0).all() and (pb["t"] >= 1.5 or pb["win_share"] >= 0.55) \
            and pb["ann_diff_ex_best_block"] > 0
        held = all(v[f"w {a}"] >= 0.02 for a in added)
        ok = (d["full"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0 and robust and held
              and (v["max DD"] - base["max DD"]) * 100 >= -1.5)
        print(f"{n:14s} d full {d['full']:+.3f} train {d['train']:+.3f} test {d['test']:+.3f}"
              f" | folds {fs.round(3).tolist()} block t {pb['t']:+.2f}"
              f" win {pb['win_share']:.0%} | held {held!s:5s} -> {'PASS' if ok else 'fail'}")


if __name__ == "__main__":
    main()
