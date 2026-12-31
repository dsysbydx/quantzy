"""Cochrane-Piazzesi forward-rate factor as a Treasury view for IEF and TLT.

The user's pick (2026-12-24) from the ideas list. Treasuries are 40% of NAV and their only
view is carry (the term spread, half the prior: ``research_term_spread_prior``). Cochrane
and Piazzesi (2005) found one tent-shaped combination of the 1-5 year forward rates that
forecasts a year of excess return on every maturity (R2 ~0.35, 1964-2003), much more than
the term spread. Later work doubts it out of sample (Thornton and Valente 2012; Bauer and
Hamilton 2018: small-sample bias, R2 near the spread's), so the prior is modest.

Data: the Fed's Gurkaynak-Sack-Wright zero curve (``feds200628.csv``, daily from 1961-06,
1-30 years; downloaded to ``.cache/gsw/raw``). Rows are known here 5 trading days later (the
file is posted with a lag), then the book's own one-day lag.

**Fixed before running (2026-12-24).**
* Month-end zero yields y1..y5 (continuously compounded); log prices p_n = -n y_n; forwards
  f1 = y1, f_n = p_{n-1} - p_n; excess returns rx(n) = p_{t+12}(n-1) - p_t(n) - y_t(1),
  n = 2..5, and their mean.
* CP fit: mean rx on [1, f1..f5], expanding window, only on months whose 12-month return is
  complete by the forecast month, from 120 months of samples (forecasts from ~1973). The
  forecast fc_t uses month t's latest fit and day t's forwards (daily).
* Score: z of fc against its trailing 2520 days (from 1260), capped +/-2, +0.10 Sharpe per z
  on IEF and TLT (the dollar value's weight), expected sign +. k 0.05 and 0.20 printed as a
  sensitivity, not a choice.

Tests: (a) the 12-month mean rx(2..5) on the out-of-sample fc (NW 12 lags), alone and with the
term spread y5 - y1 as a control, and Campbell-Thompson out-of-sample R2 against the expanding
mean; the full-sample in-sample R2 as a check on the replication. (b) The next month's
IEF and TLT excess return over vol (proxy history from 1997) on the score, with and without
the 10y - 1y spread. (c) The book from 2008-09-10, the alpha bar: +0.02 Sharpe over T-bills,
train and test not lower, the interleaved check, max drawdown no worse by more than 1.5 pt.

**Result (2026-12-24, GSW to 2026-12-18): fails; the term spread already has what CP has.**

* Replication: in-sample R2 0.156 (1961-2025), not CP's ~0.35, and not a clean tent: the
  GSW curve is smoothed (CP used unsmoothed Fama-Bliss yields, CRSP, paid), which is known
  to weaken the factor. Read the rest with that caveat.
* (a) Out of sample (1972-2025) the forecast predicts the year's excess return (t 2.14, R2
  0.045) but less than the 5y - 1y spread (t 3.22, R2 0.097), and with the spread in the
  regression it adds nothing (t 0.42). OOS R2 against the expanding mean: +0.04 to 2003,
  -0.33 since 2004, -0.11 since 2008: the post-publication decay Thornton-Valente report.
* (b) Next month's IEF / TLT return: pooled +0.047 per z (t 0.83); +0.103 (t 1.31) to 2007,
  +0.013 (t 0.17) since 2008. The score is 0.61 correlated with the spread.
* (c) Book: 1.192 against 1.212 at 0.10 (test -0.042, both folds lower, block t -0.80);
  0.05 and 0.20 lower too. Weights hardly move (IEF 13.8% vs 14.9%).
* Closes forward-rate bond timing on free data. Only unsmoothed yields could reopen it,
  and the post-2004 decay says not to expect much.

Usage:
    uv run python research/research_cp_factor.py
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
from quantzy.data import DataBundle  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402
from quantzy.signals import Identity, PanelScore  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategies import core_proxies  # noqa: E402

GSW = ROOT / ".cache" / "gsw" / "raw" / "feds200628.csv"
SPLIT, TRAIN_END, TEST_END = "2017-07-26", "2017-07-25", "2026-10-30"
PUB_LAG, MIN_MONTHS, Z_WIN, Z_MIN = 5, 120, 2520, 1260
WEIGHT, ASSETS = 0.10, ["IEF", "TLT"]
VARIANTS = {"saved": None, "+ CP 0.10": 0.10, "+ CP 0.05": 0.05, "+ CP 0.20": 0.20}


def yields() -> pd.DataFrame:
    d = pd.read_csv(GSW, skiprows=9, index_col=0, parse_dates=True)
    y = d[[f"SVENY{n:02d}" for n in (1, 2, 3, 4, 5, 10)]] / 100
    y.columns = [1, 2, 3, 4, 5, 10]
    return y.dropna(subset=[1, 2, 3, 4, 5])


def forwards(y: pd.DataFrame) -> pd.DataFrame:
    p = {n: -n * y[n] for n in range(1, 6)}
    f = {1: y[1], **{n: p[n - 1] - p[n] for n in range(2, 6)}}
    return pd.DataFrame(f)


def cp_forecast(y: pd.DataFrame):
    """Daily out-of-sample CP forecast, the monthly sample, and the in-sample fit."""
    m = y.resample("ME").last().dropna(subset=[1, 2, 3, 4, 5])
    fm = forwards(m)
    p = {n: -n * m[n] for n in range(1, 6)}
    rx = pd.DataFrame({n: p[n - 1].shift(-12) - p[n] - m[1] for n in range(2, 6)})
    rbar = rx.mean(axis=1, skipna=False)
    X = np.column_stack([np.ones(len(fm)), fm.to_numpy()])
    gammas = {}
    for i in range(len(m)):
        avail = i - 12  # samples whose 12-month return is complete by month i
        if avail + 1 < MIN_MONTHS:
            continue
        g, *_ = np.linalg.lstsq(X[: avail + 1], rbar.iloc[: avail + 1].to_numpy(), rcond=None)
        gammas[m.index[i]] = g
    G = pd.DataFrame(gammas, index=["c", 1, 2, 3, 4, 5]).T
    fd = forwards(y)
    Gd = G.reindex(G.index.union(fd.index)).ffill().reindex(fd.index).shift(1)  # last month's
    fc = Gd["c"] + (fd * Gd[[1, 2, 3, 4, 5]]).sum(axis=1, min_count=5)
    monthly = pd.DataFrame({"rbar": rbar, "fc": (G["c"] + (fm * G[[1, 2, 3, 4, 5]])
                                                 .sum(axis=1, min_count=5)).reindex(m.index),
                            "spread": m[5] - m[1]})
    ok = rbar.notna()
    gin, *_ = np.linalg.lstsq(X[ok], rbar[ok].to_numpy(), rcond=None)
    e = rbar[ok] - X[ok] @ gin
    r2_in = 1 - (e ** 2).sum() / ((rbar[ok] - rbar[ok].mean()) ** 2).sum()
    return fc.dropna(), monthly, gin, r2_in


def score(fc: pd.Series) -> pd.Series:
    mu = fc.rolling(Z_WIN, min_periods=Z_MIN).mean()
    sd = fc.rolling(Z_WIN, min_periods=Z_MIN).std()
    return ((fc - mu) / sd).clip(-2, 2).shift(PUB_LAG)


def test_a(monthly: pd.DataFrame) -> None:
    q = monthly.dropna()
    print(f"(a) 12-month mean rx(2..5) on the out-of-sample CP forecast, {q.index[0]:%Y-%m}"
          f" .. {q.index[-1]:%Y-%m}, NW 12 lags")
    for cols in (["fc"], ["spread"], ["fc", "spread"]):
        f = nw_ols(q.rbar, q[cols], lags=12)
        print("   " + "  ".join(f"{c} {f.loc[c, 'coef']:+.3f} (t {f.loc[c, 't']:+.2f})"
                                for c in cols) + f"  R2 {f.loc['R2', 'coef']:.3f}")
    bench = q.rbar.expanding().mean().shift(12)  # only returns known by then
    for era, a, z in (("all", None, None), ("to 2003", None, "2003-12"),
                      ("2004 on", "2004-01", None), ("2008 on", "2008-01", None)):
        s = q.loc[a:z].assign(b=bench.loc[a:z]).dropna()
        oos = 1 - ((s.rbar - s.fc) ** 2).sum() / ((s.rbar - s.b) ** 2).sum()
        print(f"   OOS R2 vs expanding mean, {era}: {oos:+.3f} (n {len(s)})")


def test_b(sc: pd.Series, y: pd.DataFrame) -> None:
    b = core_proxies.load()
    px = b.prices
    rf = tbill_returns(b, px.index)
    days = px.index
    s = sc.reindex(sc.index.union(days)).ffill().reindex(days)
    spr = (y[10] - y[1]).shift(PUB_LAG)
    spr = spr.reindex(spr.index.union(days)).ffill().reindex(days)
    ends = pd.Series(days, index=days).groupby(days.to_period("M")).last().to_numpy()
    rows = []
    for t in ASSETS:
        r = px[t].pct_change(fill_method=None) - rf
        vol = r.rolling(60).std()
        for i0, i1 in zip(ends[:-1], ends[1:], strict=True):
            j0, j1 = days.get_loc(i0), days.get_loc(i1)
            fwd = (1 + r.iloc[j0 + 2: j1 + 2]).prod() - 1  # traded the day after, held a month
            n = j1 - j0
            if np.isfinite(s.iloc[j0]) and vol.iloc[j0] > 0 and j1 + 2 <= len(days):
                rows.append({"date": i0, "etf": t, "y": fwd / (vol.iloc[j0] * np.sqrt(n)),
                             "s": s.iloc[j0], "spread": spr.iloc[j0]})
    p = pd.DataFrame(rows)
    print(f"\n(b) next month's excess return / vol on the score, {p.date.min():%Y-%m} .. "
          f"{p.date.max():%Y-%m}, NW 3 lags")
    for era, a, z in (("all", None, None), ("to 2007", None, "2007-12-31"),
                      ("2008 on", "2008-01-01", None)):
        for grp, g in [("pooled", p), *p.groupby("etf")]:
            g = g[(g.date >= (a or "1900")) & (g.date <= (z or "2100"))].sort_values("date")
            cells = []
            for cols in (["s"], ["s", "spread"]):
                f = nw_ols(g.y.reset_index(drop=True), g[cols].reset_index(drop=True),
                           lags=3 * g.etf.nunique())
                cells.append(f"{f.loc['s', 'coef']:+.3f} (t {f.loc['s', 't']:+.2f})")
            print(f"   {era:8s} {grp:6s} score {cells[0]}   | with 10y-1y {cells[1]}")


def go(name):
    k = VARIANTS[name]
    b = core.load()
    sc = score(cp_forecast(yields())[0])
    s = sc.reindex(sc.index.union(b.index)).ffill().reindex(b.index)
    panel = pd.DataFrame(index=b.index, columns=b.prices.columns, dtype=float)
    for t in ASSETS:
        panel[t] = s
    b = DataBundle.build(b.prices, **{x: b[x] for x in b if x != "prices"}, cp=panel)
    alphas = dict(core.ALPHAS)
    if k is not None:
        alphas["cp"] = (PanelScore("cp", normalizer=Identity()), k)
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b, core.build())).run(
        b, core.build(alphas=alphas))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return name, full, tbill_returns(b, full.index), res.weights


def main() -> None:
    pd.set_option("display.width", 220)
    y = yields()
    fc, monthly, gin, r2_in = cp_forecast(y)
    print(f"GSW {y.index[0].date()} .. {y.index[-1].date()}; in-sample CP fit "
          f"{monthly.rbar.dropna().index[0]:%Y-%m} .. {monthly.rbar.dropna().index[-1]:%Y-%m}:"
          f" R2 {r2_in:.3f}, gamma (c, f1..f5) {np.round(gin, 2).tolist()}")
    sc = score(fc)
    print(f"latest score {sc.dropna().iloc[-1]:+.2f} ({sc.dropna().index[-1].date()}), "
          f"forecast {fc.iloc[-1]:+.2%}; score vs 5y-1y spread corr "
          f"{sc.corr((y[5] - y[1]).shift(PUB_LAG)):+.2f}")
    test_a(monthly)
    test_b(sc, y)

    with ProcessPoolExecutor(4) as pool:
        out = {n: (r, rf, w) for n, r, rf, w in pool.map(go, list(VARIANTS))}
    r0, rf, _ = out["saved"]
    rows = {}
    for n, (r, _, w) in out.items():
        sh = lambda a=None, z=None, r=r: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
        rows[n] = {"Sharpe full": sh(), "train": sh(None, TRAIN_END),
                   "test": sh(SPLIT, TEST_END), "2022 on": sh("2022-01-01"),
                   "vol": r.std() * np.sqrt(252), "max DD": max_drawdown(r),
                   "2022": (1 + r.loc["2022"]).prod() - 1,
                   **{f"w {a}": w[a].mean() for a in ASSETS}}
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
        print(f"{n:10s} d full {d['Sharpe full']:+.3f} train {d['train']:+.3f} "
              f"test {d['test']:+.3f} | folds {fs.round(3).tolist()} block t {pb['t']:+.2f} "
              f"win {pb['win_share']:.0%} -> {'PASS' if ok else 'fail'}"
              f"{'' if n == '+ CP 0.10' else ' (sensitivity)'}")


if __name__ == "__main__":
    main()
