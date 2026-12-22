"""Hedging pressure from the CFTC's Commitments of Traders, for DBC, GLD, IEF, TLT and UUP.

Keynes' normal backwardation, tested by Bessembinder (1992) and de Roon, Nijman and Veld
(2000): when commercial hedgers are net short a futures market, speculators who take the
other side earn a premium, so hedging pressure predicts the futures' return. The book's
non-equity assets have only priors and trend; this is a positioning signal for them
(the user's request, 2026-12-22, idea 3 of the volume list).

Data: the CFTC's legacy futures-only reports, weekly from 1986 (free; downloaded to
``.cache/cot/x`` and read into ``.cache/cot/legacy.parquet``). Positions are as of Tuesday
and published Friday after 15:30 ET: here a report is known from the Friday close and, with
the book's one-day lag, traded at the next close.

**Fixed before running (2026-12-22).**
* Hedging pressure per market: ``HP = (commercial short - commercial long) / (commercial
  short + commercial long)``, z-scored against its trailing 156 weeks (from 104).
* Markets (contract codes chained where the CFTC changed them): GLD gold; IEF 10-year note;
  TLT Treasury bond; UUP the dollar index; DBC a weighted mean of z's in roughly DBC's
  weights: WTI 0.25, heating oil 0.12, gasoline 0.12, natural gas 0.06, gold 0.08, silver
  0.02, copper 0.12 (for base metals), corn, wheat, soybeans and sugar 0.06 each.
* Score ``clip(z, -2, 2)``, +0.05 Sharpe per z (half the trend budget), expected sign +.

Tests: (a) the next 20 trading days' return of each ETF (proxy history from 1995, so 1995-
2026), sampled at each release, over trailing 60-day vol, on the score, pooled and per ETF,
Newey-West (4 weekly lags), with and without the past 52 weeks' return as a control (hedgers
trade against price moves, so HP partly restates trend); 1995-2007 and 2008-2026 apart.
(b) The book (actual prices, 2008-09-10 on), the alpha bar: +0.02 Sharpe over T-bills, train
and test not lower, the interleaved check, max drawdown no worse by more than 1.5 points.

**Result (2026-12-22, data to 2026-12-21 intraday): fails; hedging pressure is mostly trend.**

* (a) Pooled +0.027 per z (t 1.4) over 1995-2026, +0.002 (t 0.1) once the past 52 weeks'
  return is controlled: the score correlates 0.24-0.49 with the past year's return
  (hedgers sell into rallies), so it restates trend. Per ETF only UUP reaches t 2.0 (1.6
  with the control); gold and TLT have the wrong sign; DBC +0.145 (t 1.6) since 2008 only.
* (b) Book: 1.190 against 1.205 (train -0.024, test -0.010, both folds lower, block t
  -0.65). Weights hardly move (IEF 13.5% against 14.9%).

Usage:
    uv run python research/research_cot_hedging.py
"""

from __future__ import annotations

import glob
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

COT_DIR = ROOT / ".cache" / "cot"
CODES = {  # market: contract codes, oldest first
    "wti": ["067651"], "heating_oil": ["022651"], "gasoline": ["111652", "111659"],
    "natgas": ["023651"], "gold": ["088691"], "silver": ["084691"],
    "copper": ["085691", "085692"], "corn": ["002601", "002602"],
    "wheat": ["001601", "001602"], "soybeans": ["005601", "005602"], "sugar": ["080732"],
    "note10": ["043602"], "bond": ["020601"], "usdx": ["098662"],
}
DBC_WEIGHTS = {"wti": 0.25, "heating_oil": 0.12, "gasoline": 0.12, "natgas": 0.06,
               "gold": 0.08, "silver": 0.02, "copper": 0.12, "corn": 0.06, "wheat": 0.06,
               "soybeans": 0.06, "sugar": 0.06}
ETF_MARKET = {"GLD": "gold", "IEF": "note10", "TLT": "bond", "UUP": "usdx"}
ASSETS = ["DBC", "GLD", "IEF", "TLT", "UUP"]
WEIGHT = 0.05
SPLIT, TRAIN_END, TEST_END = "2017-07-26", "2017-07-25", "2026-10-30"


def legacy() -> pd.DataFrame:
    path = COT_DIR / "legacy.parquet"
    if path.exists():
        return pd.read_parquet(path)
    cols = ["Market and Exchange Names", "As of Date in Form YYYY-MM-DD",
            "CFTC Contract Market Code", "Open Interest (All)",
            "Commercial Positions-Long (All)", "Commercial Positions-Short (All)"]
    files = sorted(glob.glob(str(COT_DIR / "x" / "*" / "*.txt")))
    df = pd.concat([pd.read_csv(f, usecols=cols, dtype={cols[2]: str}, low_memory=False)
                    for f in files])
    df.columns = ["name", "date", "code", "oi", "cl", "cs"]
    df["date"] = pd.to_datetime(df["date"])
    df["code"] = df["code"].str.strip()
    df.to_parquet(path)
    return df


def hp_z() -> pd.DataFrame:
    """Weekly HP z-scores by market, indexed by release day (the Friday after the Tuesday)."""
    df = legacy()
    out = {}
    for m, codes in CODES.items():
        d = df[df.code.isin(codes)].sort_values("date")
        d = d.drop_duplicates("date", keep="last").set_index("date")  # a newer code wins
        hp = (d.cs - d.cl) / (d.cs + d.cl)
        r = hp.rolling(156, min_periods=104)
        out[m] = (hp - r.mean()) / r.std()
    z = pd.DataFrame(out)
    z.index = z.index + pd.Timedelta(days=3)
    return z


def scores(z: pd.DataFrame) -> pd.DataFrame:
    s = {etf: z[m] for etf, m in ETF_MARKET.items()}
    w = pd.Series(DBC_WEIGHTS)
    zz = z[w.index]
    s["DBC"] = (zz * w).sum(axis=1, min_count=1) / zz.notna().mul(w).sum(axis=1)
    return pd.DataFrame(s)[ASSETS].clip(-2, 2)


def on_days(weekly: pd.DataFrame, days: pd.DatetimeIndex) -> pd.DataFrame:
    """Each release from its day on (or the next trading day), held until the next."""
    return weekly.reindex(weekly.index.union(days)).ffill().reindex(days)


def ic(score: pd.DataFrame) -> pd.DataFrame:
    b = core_proxies.load()
    px = b.prices[ASSETS]
    r = px.pct_change(fill_method=None)
    vol = r.rolling(60).std()
    days = b.index
    s = on_days(score, days)
    rel = [d for d in score.index if d >= days[0]]
    rel = pd.DatetimeIndex(sorted({days[days.searchsorted(d)] for d in rel
                                   if days.searchsorted(d) < len(days)}))
    rows = []
    for d in rel:
        i = days.get_loc(d)
        if i + 21 >= len(days) or i < 252:
            continue
        fwd = px.iloc[i + 21] / px.iloc[i + 1] - 1  # from the close after release, 20 days
        past = px.iloc[i] / px.iloc[i - 252] - 1
        for t in ASSETS:
            v = vol[t].iloc[i]
            if np.isfinite(fwd[t]) and np.isfinite(s.loc[d, t]) and v > 0:
                rows.append({"date": d, "etf": t, "y": fwd[t] / (v * np.sqrt(20)),
                             "s": s.loc[d, t], "past": past[t] / (v * np.sqrt(252))})
    p = pd.DataFrame(rows)
    out = {}
    for era, a, z in (("1995-2007", "1995-01-01", "2007-12-31"), ("2008-2026", "2008-01-01", None),
                      ("all", "1995-01-01", None)):
        q = p[(p.date >= a) & ((p.date <= z) if z else True)]
        for grp, g in [("pooled", q), *q.groupby("etf")]:
            g = g.sort_values("date").reset_index(drop=True)
            lags = 4 * g.etf.nunique()  # 4 weeks of overlap, rows stacked by date
            for ctrl in ([], ["past"]):
                fit = nw_ols(g.y, g[["s", *ctrl]], lags=lags)
                key = "score" if not ctrl else "score | past 52w"
                out[(grp, key, era)] = f"{fit.loc['s', 'coef']:+.3f} (t {fit.loc['s', 't']:+.1f})"
    return pd.Series(out).unstack(2)[["1995-2007", "2008-2026", "all"]], p


def go(name):
    b = core.load()
    sc = on_days(scores(hp_z()), b.index)
    p = pd.DataFrame(index=b.index, columns=b.prices.columns, dtype=float)
    p[ASSETS] = sc[ASSETS]
    b = DataBundle.build(b.prices, **{k: b[k] for k in b if k != "prices"}, cot=p)
    alphas = dict(core.ALPHAS)
    if name == "+ hedging pressure":
        alphas["cot"] = (PanelScore("cot", normalizer=Identity()), WEIGHT)
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b, core.build())).run(
        b, core.build(alphas=alphas))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return name, full, tbill_returns(b, full.index), res.weights


def main() -> None:
    pd.set_option("display.width", 220)
    z = hp_z()
    sc = scores(z)
    print("releases", sc.dropna(how="all").index[0].date(), "..", sc.index[-1].date())
    print("latest scores:", sc.iloc[-1].round(2).to_dict())
    print("\n(a) next 20 days' vol-scaled return on the score (t, Newey-West)")
    t, p = ic(sc)
    print(t.to_string())
    print("score vs past 52 weeks' return, correlation:",
          p.groupby("etf").apply(lambda g: round(g.s.corr(g.past), 2)).to_dict())

    with ProcessPoolExecutor(2) as pool:
        out = {n: (r, rf, w) for n, r, rf, w in pool.map(go, ["saved", "+ hedging pressure"])}
    (r0, rf, _), (r1, _, _) = out["saved"], out["+ hedging pressure"]
    rows = {}
    for n, (r, _, w) in out.items():
        sh = lambda a=None, z=None, r=r: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
        rows[n] = {"Sharpe full": sh(), "train": sh(None, TRAIN_END),
                   "test": sh(SPLIT, TEST_END), "2022 on": sh("2022-01-01"),
                   "vol": r.std() * np.sqrt(252), "max DD": max_drawdown(r),
                   **{f"w {a}": w[a].mean() for a in ASSETS}}
    print("\n(b) the book")
    print(pd.DataFrame(rows).round(3).to_string())
    new, old = rows["+ hedging pressure"], rows["saved"]
    d = {k: new[k] - old[k] for k in ("Sharpe full", "train", "test")}
    fs = fold_sharpe(r1, rf) - fold_sharpe(r0, rf)
    pb = paired_blocks(r1, r0, rf)
    robust = (fs > 0).all() and (pb["t"] >= 1.5 or pb["win_share"] >= 0.55) \
        and pb["ann_diff_ex_best_block"] > 0
    ok = d["Sharpe full"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0 and robust and \
        (rows["+ hedging pressure"]["max DD"] - rows["saved"]["max DD"]) * 100 >= -1.5
    print(f"rule: d full {d['Sharpe full']:+.3f} train {d['train']:+.3f} test {d['test']:+.3f}"
          f" | folds {fs.round(3).tolist()} block t {pb['t']:+.2f} win {pb['win_share']:.0%}"
          f" -> {'PASS' if ok else 'fail'}")


if __name__ == "__main__":
    main()
