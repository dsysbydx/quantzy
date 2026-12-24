"""VIX term-structure slope (VIX / VIX3M) as an equity view beside VRP.

The user's pick (2026-12-24) from the ideas list. VRP (VIX^2 minus realized variance) is the
book's only fast equity view, and it is slow to turn after a crash: at the March 2020 low it
sat at -2 because realized variance was even higher than implied (``research_reentry``). The
slope of the VIX curve is different information: in an acute panic one-month implied vol
rises above three-month (backwardation), and the premium for bearing that near-term risk has
been high (Johnson 2017, "Risk premia and the VIX term structure"; the VIX-futures roll
literature). If the slope adds to VRP, it would also give re-entry a second input. The VIX
level alone was rejected earlier (``core_multiasset`` docstring); this is its shape.

Data: ^VIX and ^VIX3M closes from Yahoo (VIX3M, formerly VXV, from 2006-07), SPY.

**Fixed before running (2026-12-24).**
* Slope ``s = log(VIX / VIX3M)``, z-scored against its trailing 1260 days (from 252),
  capped +/-2; the score applies to the 15 equity ETFs, as VRP does. Expected sign +
  (backwardation, fear, then higher equity returns). A negative result is reported, not
  flipped: the other sign would need its own pre-specified test.
* Weight 0.05 Sharpe per z (half the trend budget, as the COT test); 0.025 and 0.10 printed
  as a sensitivity, not a choice.

Tests: (a) SPY's next 1, 5 and 21 days' excess return over trailing 60-day vol on the score,
NW (lags = horizon), alone and with the VRP z as a control, 2007-2016 and 2017-2026 apart;
the score's correlation with VRP. (b) Days with backwardation (VIX > VIX3M) against the rest:
next 21 days' mean SPY return, by VRP below / above 0. (c) The book from 2008-09-10, the
alpha bar: +0.02 Sharpe over T-bills, train and test not lower, the interleaved check, max
drawdown no worse by more than 1.5 points; 2020 Q1-Q2 and 2022 shown for the re-entry
question.

**Result (2026-12-24, data to 2026-12-23): fails; the slope adds nothing to VRP since 2017.**

* The score is nearly independent of VRP (corr +0.09); the curve was backwardated on 10.7%
  of days.
* (a) SPY's next 1 / 5 / 21 days: +0.016 / +0.036 / +0.035 per z (t 0.82 / 1.14 / 0.61),
  all from 2007-16 (t up to 1.49 at 5 days); 2017-26 ~0 (t 0.05 / 0.09 / -0.25). VRP
  beside it keeps t ~2, the slope falls to t 0.5-1.0.
* (b) Backwardation days are followed by higher 21-day returns (+1.4% to +2.0% against
  +0.7% to +1.0%) but at about twice the vol (7-9% against 4%) and from a few clustered
  episodes: per unit of risk about the same as contango.
* (c) Book at 0.05: 1.185 against 1.212 (train +0.005, test -0.061, one fold lower, block t
  -0.87); 0.025 and 0.10 lower too. It does what was hoped on re-entry (2020-03-24 .. 06-30
  +8.6% against +7.0%) but buys too early into the fall (2020-02-19 .. 03-23 -7.3% against
  -5.4%) and runs ~3 points more equity and more vol.
* Closes the VIX curve as an equity view; with ``research_reentry``, ``research_rebound``
  and ``research_drawdown_bounce``, re-entry timing from vol and price data is closed.

Usage:
    uv run python research/research_vix_term.py
"""

from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import tbill_returns, with_overlays  # noqa: E402
from research_factor_exposure import nw_ols  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.data import CachedReader, DataBundle, YFinanceReader  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402
from quantzy.signals import Identity, PanelScore  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

SPLIT, TRAIN_END, TEST_END = "2017-07-26", "2017-07-25", "2026-10-30"
Z_WIN, Z_MIN, CAP = 1260, 252, 2.0
VARIANTS = {"saved": None, "+ slope 0.05": 0.05, "+ slope 0.025": 0.025, "+ slope 0.10": 0.10}
MAIN = "+ slope 0.05"


def raw_vix() -> pd.DataFrame:
    return CachedReader(YFinanceReader()).history(["^VIX", "^VIX3M"], start="2006-01-01")


def score(v: pd.DataFrame) -> pd.Series:
    s = np.log(v["^VIX"] / v["^VIX3M"]).dropna()
    roll = s.rolling(Z_WIN, min_periods=Z_MIN)
    return ((s - roll.mean()) / roll.std()).clip(-CAP, CAP)


def on(x: pd.Series, days: pd.DatetimeIndex) -> pd.Series:
    return x.reindex(x.index.union(days)).ffill().reindex(days)


def tests_ab(sc: pd.Series, v: pd.DataFrame) -> None:
    b = core.load()
    days = b.index
    spy = b["market"].iloc[:, 0]
    rf = tbill_returns(b, days)
    r = spy.pct_change(fill_method=None) - rf
    vol = r.rolling(60).std()
    s = on(sc, days)
    vrp = core.ALPHAS["vrp"][0].premium(b).reindex(days)
    print(f"score {sc.dropna().index[0].date()} .. {sc.index[-1].date()}; latest "
          f"{sc.iloc[-1]:+.2f} (VIX/VIX3M {v['^VIX'].iloc[-1] / v['^VIX3M'].iloc[-1]:.3f}); "
          f"corr with VRP z {s.corr(vrp):+.2f}; share of days backwardated "
          f"{(v['^VIX'] > v['^VIX3M']).mean():.1%}")
    print("\n(a) SPY's next h days' excess return / (vol sqrt h) on the score, NW lags = h")
    for h in (1, 5, 21):
        fwd = sum(r.shift(-1 - j) for j in range(h)) / (vol * np.sqrt(h))  # traded next close
        d = pd.DataFrame({"y": fwd, "s": s, "vrp": vrp}).dropna()
        for era, a, z in (("all", None, None), ("2007-16", None, "2016-12-31"),
                          ("2017-26", "2017-01-01", None)):
            g = d.loc[a:z].reset_index(drop=True)
            f0 = nw_ols(g.y, g[["s"]], lags=h)
            f1 = nw_ols(g.y, g[["s", "vrp"]], lags=h)
            print(f"   h {h:2d} {era:8s} score {f0.loc['s', 'coef']:+.3f} "
                  f"(t {f0.loc['s', 't']:+.2f}) | with VRP: score {f1.loc['s', 'coef']:+.3f} "
                  f"(t {f1.loc['s', 't']:+.2f}), VRP {f1.loc['vrp', 'coef']:+.3f} "
                  f"(t {f1.loc['vrp', 't']:+.2f})  n {len(g)}")
    fwd21 = (1 + spy.pct_change(fill_method=None)).rolling(21).apply(np.prod, raw=True) \
        .shift(-22) - 1
    back = on((v["^VIX"] > v["^VIX3M"]).astype(float), days)
    t = pd.DataFrame({"fwd": fwd21, "curve": back.map({0.0: "contango", 1.0: "backwardation"}),
                      "VRP": np.where(vrp > 0, "VRP > 0", "VRP <= 0")}).dropna()
    print("\n(b) SPY's next 21 days' mean return (from the next close)")
    print(t.groupby(["curve", "VRP"]).fwd.agg(["mean", "std", "count"]).to_string(
        formatters={"mean": "{:+.2%}".format, "std": "{:.2%}".format}))


def go(name):
    k = VARIANTS[name]
    b = core.load()
    s = on(score(raw_vix()), b.index)
    panel = pd.DataFrame(index=b.index, columns=b.prices.columns, dtype=float)
    for t in core.EQUITY:
        panel[t] = s
    b = DataBundle.build(b.prices, **{x: b[x] for x in b if x != "prices"}, slope=panel)
    alphas = dict(core.ALPHAS)
    if k is not None:
        alphas["slope"] = (PanelScore("slope", normalizer=Identity()), k)
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b, core.build())).run(
        b, core.build(alphas=alphas))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return name, full, tbill_returns(b, full.index), res.weights


def main() -> None:
    pd.set_option("display.width", 220)
    v = raw_vix()
    sc = score(v)
    tests_ab(sc, v)

    with ProcessPoolExecutor(4) as pool:
        out = {n: (r, rf, w) for n, r, rf, w in pool.map(go, list(VARIANTS))}
    r0, rf, _ = out["saved"]
    rows = {}
    for n, (r, _, w) in out.items():
        sh = lambda a=None, z=None, r=r: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
        cum = lambda a, z, r=r: (1 + r.loc[a:z]).prod() - 1  # noqa: E731
        rows[n] = {"Sharpe full": sh(), "train": sh(None, TRAIN_END),
                   "test": sh(SPLIT, TEST_END), "2022 on": sh("2022-01-01"),
                   "vol": r.std() * np.sqrt(252), "max DD": max_drawdown(r),
                   "2020 Feb-Mar": cum("2020-02-19", "2020-03-23"),
                   "2020 Mar24-Jun": cum("2020-03-24", "2020-06-30"),
                   "2022": cum("2022-01-01", "2022-12-31"),
                   "w equity": w.reindex(columns=core.EQUITY).sum(axis=1).mean()}
    print("\n(c) the book")
    print(pd.DataFrame(rows).round(3).to_string())
    for n in VARIANTS:
        if n == "saved":
            continue
        new, old = rows[n], rows["saved"]
        d = {k: new[k] - old[k] for k in ("Sharpe full", "train", "test")}
        fs = fold_sharpe(out[n][0], rf) - fold_sharpe(r0, rf)
        pb = paired_blocks(out[n][0], r0, rf)
        robust = ((fs > 0).all() and (pb["t"] >= 1.5 or pb["win_share"] >= 0.55)
                  and pb["ann_diff_ex_best_block"] > 0)
        ok = (d["Sharpe full"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0 and robust
              and (new["max DD"] - old["max DD"]) * 100 >= -1.5)
        print(f"{n:14s} d full {d['Sharpe full']:+.3f} train {d['train']:+.3f} "
              f"test {d['test']:+.3f} | folds {fs.round(3).tolist()} block t {pb['t']:+.2f} "
              f"win {pb['win_share']:.0%} -> {'PASS' if ok else 'fail'}"
              f"{'' if n == MAIN else ' (sensitivity)'}")


if __name__ == "__main__":
    main()
