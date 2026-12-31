"""Is the optimizer's cost band too strict for the signals it filters? Band x speed x VRP band.

The user's question (2026-12-23): the optimizer prices a unit of turnover at 5 bp x 48 =
2.4%, against 1-5 bp actually charged, so the book may trade more slowly than real costs
justify, and a faster trend signal may only have lost because the band damped it.
``research_execution_cost`` tuned the band with the signals fixed (17 ETFs, before VRP's
final weight and the regional split); ``research_ewmac_accel`` / ``research_ewmac_slow``
chose the speed by IC (cost-free) with the band fixed. Neither tested them together, nor a
looser band only where the fast signal (VRP, equities only) acts.

**Fixed before running (2026-12-23).** A 3 x 2 x 2 grid, everything else as saved:

* cost aversion 24, 48 (saved), 96 on the flat 5 bp penalty (cash charged, as saved);
* EWMAC fast span 64 (saved, 64/256) or 32 (32/128), its weight matched to the saved one's
  train-window dispersion (RMS of the unit score to 2017-07-25), so the trend budget is
  unchanged;
* equity band: the same 5 bp penalty on every asset, or half (2.5 bp) on the 15 equity ETFs,
  the assets VRP moves, so they trade at half the band of the rest.

Costs charged to returns are the saved per-ETF estimates in every run; overlays included.
Rule against the saved book (the alpha bar): Sharpe over T-bills +0.02 or more, train and
test not lower; the interleaved check (both folds up; block t >= 1.5 or 55% of blocks
won; positive without the best block); max drawdown no worse by more than 1.5 points.

**Result (2026-12-24, data to 2026-12-23): all fail; the saved band and speed stay.**

* Saved (ca 48, 64/256, same band): Sharpe 1.212 (train 1.372, test 1.210), turnover 1.7x a
  year, cost 0.04% a year.
* A looser band is worse although trading stays cheap: ca 24 gives 1.127 (test -0.16, both
  folds lower, block t -1.53) at 3.0x turnover and only 0.10% a year of cost. The lost
  Sharpe is not cost (+0.06% a year) but trading on the noisy daily target: return falls
  (13.3% vs 13.7%) and vol rises. ca 96 is too slow (1.140, 2008-09 -6.9% vs -5.6%).
* A looser band on equities only (where VRP acts) is worse at 24 and 48 (-0.07 to -0.13);
  at 96 it is ~ the saved book (32/128 1.206), being about ca 48 on equities and 96
  elsewhere: no gain.
* EWMAC 32/128 = 64/256 (+0.002, block t 0.10): the speed does not matter in the book.
* 48 is a sharp peak (neighbours -0.07 / -0.09), as in ``research_execution_cost``: the
  exact value is partly luck, but no setting tried beats it in either half.

Usage:
    uv run python research/research_cost_band_grid.py [--workers 6]
"""

from __future__ import annotations

import argparse
import dataclasses
import sys
from concurrent.futures import ProcessPoolExecutor
from itertools import product
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))
sys.path.insert(0, str(ROOT / "research"))

from export import overlays, tbill_returns  # noqa: E402
from research_execution_cost import PerAssetCost  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402
from quantzy.signals import EwmacTrend, Identity  # noqa: E402
from quantzy.signals.indicators import realized_vol  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

SPLIT, TRAIN_END, TEST_END = "2017-07-26", "2017-07-25", "2026-10-30"
AVERSIONS, SPEEDS, BANDS = (24.0, 48.0, 96.0), (64, 32), ("same", "equity half")
SAVED = (48.0, 64, "same")
PENALTY_BPS = 5.0


def label(ca, fast, band) -> str:
    return f"ca {ca:.0f} | ewmac {fast}/{4 * fast} | {band}"


def ewmac(fast: int) -> EwmacTrend:
    return EwmacTrend(fast, exclude=(core.CASH,), ewm_tol=core.EWM_TOL, normalizer=Identity())


def ewmac_weight(fast: int) -> float:
    """The saved weight, rescaled so the score's train-window RMS matches 64/256's."""
    k64 = core.ALPHAS["ewmac"][1]
    if fast == 64:
        return k64
    b = core.load()
    vol = realized_vol(b.prices, 60, annualize=True)

    def rms(sig: EwmacTrend) -> float:
        u = (sig.raw(b) / vol).drop(columns=core.CASH).loc[:TRAIN_END]
        return float(np.sqrt(np.nanmean(u.to_numpy() ** 2)))

    return k64 * rms(ewmac(64)) / rms(ewmac(fast))


def strategy(ca, fast, band, k):
    alphas = {**core.ALPHAS, "ewmac": (ewmac(fast), k)}
    s = core.build(alphas=alphas, portfolio=dataclasses.replace(core.PORTFOLIO,
                                                                cost_aversion=ca))
    if band == "equity half":
        rates = [PENALTY_BPS / 2 if t in core.EQUITY else PENALTY_BPS
                 for t in core.UNIVERSE.tickers]
        s.optimizer.cost_model = PerAssetCost(np.array(rates) / 1e4)
    return s


def with_overlays(r: pd.Series, b, w: pd.DataFrame) -> pd.Series:
    out = r.copy()
    eq = w.reindex(columns=core.EQUITY).fillna(0.0).sum(axis=1)
    for ov in overlays(core):
        kw = {"equity": eq} if getattr(ov, "USES_EQUITY", False) else {}
        out = out + ov.backtest_returns(b, **kw).reindex(out.index).fillna(0.0)
    return out


def go(args):
    ca, fast, band, k = args
    b = core.load()
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b)).run(
        b, strategy(ca, fast, band, k))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    cost = pd.Series({d.asof: d.trades.cost or 0.0 for d in res.decisions})
    return label(ca, fast, band), full, tbill_returns(b, full.index), res.weights, cost


def metrics(r, rf, w, cost) -> dict:
    sh = lambda a=None, z=None: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
    years = len(r) / 252
    risky = w.reindex(r.index).drop(columns=core.CASH).fillna(0.0)
    return {"Sharpe full": sh(), "Sharpe train": sh(None, TRAIN_END),
            "Sharpe test": sh(SPLIT, TEST_END), "Sharpe 2022 on": sh("2022-01-01"),
            "CAGR": (1 + r).prod() ** (252 / len(r)) - 1, "vol": r.std() * np.sqrt(252),
            "max DD": max_drawdown(r), "2008-09": (1 + r.loc[:"2009-03-31"]).prod() - 1,
            "2020 Q1": (1 + r.loc["2020-01-01":"2020-03-31"]).prod() - 1,
            "2022": (1 + r.loc["2022"]).prod() - 1,
            "turnover/yr": risky.diff().abs().sum(axis=1).sum() / 2 / years,
            "cost/yr": cost.reindex(r.index).fillna(0.0).sum() / years}


def main(workers: int) -> None:
    pd.set_option("display.width", 260)
    k = {f: ewmac_weight(f) for f in SPEEDS}
    print("EWMAC weights (dispersion-matched):", {f: round(v, 4) for f, v in k.items()})
    jobs = [(ca, f, bd, k[f]) for ca, f, bd in product(AVERSIONS, SPEEDS, BANDS)]
    with ProcessPoolExecutor(workers) as pool:
        out = {n: rest for n, *rest in pool.map(go, jobs)}
    names = [label(ca, f, bd) for ca, f, bd, _ in jobs]
    t = pd.DataFrame({n: metrics(*out[n]) for n in names}).T
    pct = "{:.1%}".format
    print(t.to_string(formatters={
        **{c: "{:.3f}".format for c in t.columns if c.startswith("Sharpe")},
        **{c: pct for c in ("CAGR", "vol", "max DD", "2008-09", "2020 Q1", "2022")},
        "turnover/yr": "{:.2f}x".format, "cost/yr": "{:.3%}".format}))

    base_n = label(*SAVED)
    r0, rf, _, _ = out[base_n]
    base = t.loc[base_n]
    print(f"\n== rule against the saved book ({base_n})")
    for n in names:
        if n == base_n:
            continue
        r1 = out[n][0]
        v = t.loc[n]
        d = {p: v[f"Sharpe {p}"] - base[f"Sharpe {p}"] for p in ("full", "train", "test")}
        fs = fold_sharpe(r1, rf) - fold_sharpe(r0, rf)
        pb = paired_blocks(r1, r0, rf)
        robust = ((fs > 0).all() and (pb["t"] >= 1.5 or pb["win_share"] >= 0.55)
                  and pb["ann_diff_ex_best_block"] > 0)
        ok = (d["full"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0 and robust
              and (v["max DD"] - base["max DD"]) * 100 >= -1.5)
        print(f"{n:36s} d full {d['full']:+.3f} train {d['train']:+.3f} test {d['test']:+.3f}"
              f" | folds {fs.round(3).tolist()} block t {pb['t']:+.2f}"
              f" win {pb['win_share']:.0%} ex-best {pb['ann_diff_ex_best_block']:+.4f}"
              f" -> {'PASS' if ok else 'fail'}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=6)
    main(ap.parse_args().workers)
