"""Economic trend, step 1: monetary-policy momentum (the 2-year yield's 12-month change).

The user's pick (2026-12-24). AQR's "economic trend" (Brooks 2017, "A Half Century of Macro
Momentum"; AQR 2023, "Economic Trend") trades trends in growth, inflation and monetary
policy, and reports that they add to price trend, most in equity and bond drawdowns. The
policy leg is the cheapest to test here: easing (a falling 2-year yield) is good for bonds
and, through discount rates and liquidity, for equities. Our trend signals see prices only.
The inflation leg was tested as breakeven momentum (``research_inflation_regime``, no IC);
growth (step 2) only if this shows anything.

Data: the 2-year zero yield from the Fed's GSW curve (``.cache/gsw/raw``, from 1961), known 5
trading days later, then the book's one-day lag. Long-run tests: ^GSPC over ^IRX bills, and
a constant-maturity 10-year zero built from the GSW curve (from 1971).

**Fixed before running (2026-12-24).**
* ``m = -(y2_t - y2_{t-252})``: easing positive. z against its trailing 2520 days (from 1260),
  capped +/-2. Applied to the 15 equity ETFs and to IEF and TLT, +0.05 Sharpe per z (half
  the trend budget, as COT and the VIX slope). Expected sign + on both.
* Book variants: both legs (the test); equities only and bonds only (diagnostics, not a
  choice).

Tests: (a) next month's excess return over trailing vol, month-end samples, NW 3 lags, on
the score, alone and with the asset's own past 12-month return (price trend) as a control:
S&P 500 and the 10y zero, 1972-1999 and 2000-2026 (the stock-bond correlation changed sign
around 1998), and IEF / TLT / SPY on proxy history. (b) The book from 2008-09-10,
the alpha bar: +0.02 Sharpe over T-bills, train and test not lower, the interleaved check,
max drawdown no worse by more than 1.5 points.

**Result (2026-12-24, GSW to 2026-12-18): fails, a near miss; the gate to step 2 not met.**

* (a) S&P 500: +0.139 per z (t 2.27) in 1972-1999, -0.013 (t -0.24) since 2000; SPY since
  1990 -0.016 (t -0.31). The equity leg is a pre-2000 effect: once stocks and bonds turned
  negatively correlated, falling yields more often meant bad growth news. Bonds: the score
  is 0.5-0.76 correlated with the bond's own past year (it restates price trend); 10y zero
  +0.060 (t 1.17) alone, -0.005 with the past year; IEF / TLT t 0.4-0.8.
* (b) Book, both legs: 1.233 against 1.212 (+0.022, test +0.063) but train lower (-0.021),
  block t 0.66, 51% of blocks: the gain is thin and in the test half only; max DD -15.9%
  against -15.1%, 2008-09 -7.0% against -5.6%, 2022 -0.3% against +1.0%. Equities only
  +0.017, bonds only +0.012 (train flat): neither leg carries it.
* Not adopted. The pattern (equity IC gone since 2000, bond leg = trend, US-only breadth)
  would apply to the growth leg too, so step 2 is not run by default.

Usage:
    uv run python research/research_policy_trend.py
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
from quantzy.strategies import core_proxies  # noqa: E402

GSW = ROOT / ".cache" / "gsw" / "raw" / "feds200628.csv"
SPLIT, TRAIN_END, TEST_END = "2017-07-26", "2017-07-25", "2026-10-30"
PUB_LAG, LOOK, Z_WIN, Z_MIN, CAP, WEIGHT = 5, 252, 2520, 1260, 2.0, 0.05
BONDS = ["IEF", "TLT"]
VARIANTS = {"saved": (), "+ policy, both": (*core.EQUITY, *BONDS),
            "+ policy, equities": tuple(core.EQUITY), "+ policy, bonds": tuple(BONDS)}
MAIN = "+ policy, both"


def gsw() -> pd.DataFrame:
    d = pd.read_csv(GSW, skiprows=9, index_col=0, parse_dates=True)
    return (d[["SVENY02", "SVENY10"]] / 100).dropna(subset=["SVENY02"])


def score(y2: pd.Series) -> pd.Series:
    m = -(y2 - y2.shift(LOOK))
    roll = m.rolling(Z_WIN, min_periods=Z_MIN)
    return ((m - roll.mean()) / roll.std()).clip(-CAP, CAP).shift(PUB_LAG)


def on(x: pd.Series, days: pd.DatetimeIndex) -> pd.Series:
    return x.reindex(x.index.union(days)).ffill().reindex(days)


def monthly_ic(r: pd.Series, s: pd.Series, label: str, eras) -> None:
    """Next month's excess return / vol on the score at month-ends, with past 12m return."""
    r = r.dropna()
    days = r.index
    s = on(s, days)
    vol = r.rolling(60).std()
    past = r.rolling(LOOK).sum() / (vol * np.sqrt(LOOK))
    ends = pd.Series(days, index=days).groupby(days.to_period("M")).last().to_numpy()
    rows = []
    for i0, i1 in zip(ends[:-1], ends[1:], strict=True):
        j0, j1 = days.get_loc(i0), days.get_loc(i1)
        if j1 + 2 > len(days):
            break
        fwd = (1 + r.iloc[j0 + 2: j1 + 2]).prod() - 1  # traded the day after the signal
        rows.append({"date": i0, "y": fwd / (vol.iloc[j0] * np.sqrt(j1 - j0)),
                     "s": s.iloc[j0], "past": past.iloc[j0]})
    p = pd.DataFrame(rows).dropna().set_index("date")
    for era, a, z in eras:
        g = p.loc[a:z].reset_index(drop=True)
        f0 = nw_ols(g.y, g[["s"]], lags=3)
        f1 = nw_ols(g.y, g[["s", "past"]], lags=3)
        print(f"   {label:12s} {era:10s} score {f0.loc['s', 'coef']:+.3f} "
              f"(t {f0.loc['s', 't']:+.2f})"
              f" | with past 12m: {f1.loc['s', 'coef']:+.3f} (t {f1.loc['s', 't']:+.2f}),"
              f" past {f1.loc['past', 'coef']:+.3f} (t {f1.loc['past', 't']:+.2f})  n {len(g)}"
              f"  corr(score, past) {g.s.corr(g.past):+.2f}")


def test_a(sc: pd.Series, y: pd.DataFrame) -> None:
    raw = CachedReader(YFinanceReader()).history(["^GSPC", "^IRX"], start="1962-01-01")
    bill = (raw["^IRX"].ffill() / 100 / 252).shift(1)
    spx = raw["^GSPC"].pct_change(fill_method=None) - bill
    y10 = y["SVENY10"].dropna()
    z10 = (-10 * y10.diff() + y10.shift() / 252) - bill.reindex(y10.index).ffill()
    long_eras = (("1972-1999", "1972-01-01", "1999-12-31"), ("2000-2026", "2000-01-01", None),
                 ("all", "1972-01-01", None))
    print("\n(a) next month's excess return / vol on the score, month-ends, NW 3 lags")
    monthly_ic(spx, sc, "S&P 500", long_eras)
    monthly_ic(z10, sc, "10y zero", long_eras)
    b = core_proxies.load()
    rf = tbill_returns(b, b.index)
    eras = (("to 2007", None, "2007-12-31"), ("2008-2026", "2008-01-01", None),
            ("all", None, None))
    for t in ("SPY", "IEF", "TLT"):
        px = b.prices[t] if t in b.prices else b["market"].iloc[:, 0]
        monthly_ic(px.pct_change(fill_method=None) - rf, sc, t, eras)


def go(name):
    assets = VARIANTS[name]
    b = core.load()
    s = on(score(gsw()["SVENY02"]), b.index)
    panel = pd.DataFrame(index=b.index, columns=b.prices.columns, dtype=float)
    for t in assets:
        panel[t] = s
    b = DataBundle.build(b.prices, **{x: b[x] for x in b if x != "prices"}, policy=panel)
    alphas = dict(core.ALPHAS)
    if assets:
        alphas["policy"] = (PanelScore("policy", normalizer=Identity()), WEIGHT)
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b, core.build())).run(
        b, core.build(alphas=alphas))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return name, full, tbill_returns(b, full.index), res.weights


def main() -> None:
    pd.set_option("display.width", 240)
    y = gsw()
    sc = score(y["SVENY02"])
    print(f"GSW {y.index[0].date()} .. {y.index[-1].date()}; score from "
          f"{sc.dropna().index[0].date()}; latest {sc.dropna().iloc[-1]:+.2f} (2y "
          f"{y['SVENY02'].iloc[-1]:.2%}, 12m change "
          f"{y['SVENY02'].iloc[-1] - y['SVENY02'].iloc[-1 - LOOK]:+.2%})")
    test_a(sc, y)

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
                   "2008-09": cum(None, "2009-03-31"), "2020 Q1": cum("2020-01-01", "2020-03-31"),
                   "2022": cum("2022-01-01", "2022-12-31"),
                   "w equity": w.reindex(columns=core.EQUITY).sum(axis=1).mean(),
                   "w IEF+TLT": w[BONDS].sum(axis=1).mean()}
    print("\n(b) the book")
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
        print(f"{n:20s} d full {d['Sharpe full']:+.3f} train {d['train']:+.3f} "
              f"test {d['test']:+.3f} | folds {fs.round(3).tolist()} block t {pb['t']:+.2f} "
              f"win {pb['win_share']:.0%} -> {'PASS' if ok else 'fail'}"
              f"{'' if n == MAIN else ' (diagnostic)'}")


if __name__ == "__main__":
    main()
