"""Inflation level as the stock-bond regime: does high inflation turn Treasuries from hedge to risk?

Asked 2026-12-31 (from an asset-correlation table: the full-period stock-bond correlation of
~0 hides -0.3 in 2008-21 and +0.67 in 2022-24). Treasuries are ~40% of NAV and their only
views are carry and trend. The literature ties the sign of the stock-bond correlation to
inflation: when inflation is high and uncertain, inflation news moves stocks and bonds the
same way (both fall on an inflation surprise); when it is low, growth news dominates and
bonds hedge (Ilmanen 2003; Campbell, Sunderam and Viceira 2017; AQR 2023 on the 2022
correlation flip). ``research_inflation_regime`` tested breakeven *momentum* (no IC); the
*level* has not been tested.

Data: US CPI, not seasonally adjusted (FRED CPIAUCNS, not revised), year-on-year. Month m's
CPI is released mid-month m+1; it is used here from the first trading day of month m+2. The
S&P 500 (price, over ^IRX bills) and a constant-maturity 10-year zero from the Fed's GSW
curve (from 1971-08), daily.

**Fixed before running (2026-12-31).**
* State: ``pi`` = CPI year-on-year, as known. High regime: ``pi > 3%``.
* (a) The gate. Month-end samples from 1972: the next 252 days' realized correlation of
  daily S&P and 10-year zero excess returns, regressed on ``pi`` with the trailing 126-day
  correlation as a control (the risk model already sees recent correlation; the question is
  whether inflation adds to it). Newey-West, 12 lags. **Gate: the ``pi`` coefficient
  positive with t >= 2 in 1972-2007 (before the book's window) and positive in 2008-2026.**
  Reported: mean forward correlation by regime and era; the same with a 60-day control.
* (b) Reported, not a gate: the next 12 months' 10-year zero and S&P excess return over
  vol on ``pi``, with the term spread (10y minus bill) as a control for the bond.
* (c) The book, only meaningful if the gate passes, run either way: a Sharpe tilt on IEF
  and TLT (``PanelScore``, as dollar value), two candidates:
  P1 regime: -0.10 Sharpe while ``pi > 3%``;
  P2 continuous: -0.10 x clip((pi - 2.5%) / 2%, 0, 1) (0 at 2.5%, -0.10 at 4.5%+).
  ``adoption_check``, n_variants 2, logged. The high regime is rare in 2008-26 (2008, 2011,
  2021-24), so the alpha bar is out of reach by construction; **adopt only if the gate
  passes, the candidate passes no-harm, and its gain over 2021-01 .. 2024-12 (where it
  acts) is positive.** Proxy history (1997-2008) reported.

**Result (2026-12-31, GSW to 2026-12-18, CPI to 2026-11): the mechanism is real, the gate
fails by a hair, and the book barely changes. Not adopted.**

* (a) Inflation predicts the next year's stock-bond correlation, rising steadily with the
  level: -0.26 below 2% (147 months), -0.01 at 2-3%, +0.15 at 3-5%, +0.26 above 5% (150).
  With the trailing 126-day correlation controlled: +1.28 per unit of inflation (t 1.997) in
  1972-2007 and +4.62 (t 3.75) since 2008. **The gate (t >= 2 before 2008) fails by 0.003**;
  with a 60-day control (reported, not the gate) t 2.33 and 4.60. Inflation adds to recent
  correlation in both eras; it is the clearest regime variable found for the Treasury sleeve.
* (b) Bond returns: only very high inflation hurts. The 10-year zero's next 12 months over vol:
  +0.16 / +0.44 / +0.38 below 2% / 2-3% / 3-5%, -0.64 above 5% (the 1970s-80s and 2022).
  Regressions: 10y zero t -0.79 (1972-2007, term spread t 2.70), -1.79 since 2008; S&P
  -1.55 / -2.08.
* (c) Book: P1 (-0.10 while inflation > 3%) -0.003 +/- 0.020, P2 (continuous) +0.005 +/-
  0.020; both pass no-harm and gain in 2021-24 (+0.028 / +0.035), history ~0. The tilt
  cuts IEF + TLT by only ~4.5 points of NAV in 2021-24: trend and the EWMA covariance had
  already cut the bonds in 2022, so a slow monthly inflation state has little left to add.
  Under the fixed rule (gate, no-harm, 2021-24 gain) neither is adopted.
* Not pursued: inflation in the risk model's stock-bond correlation. (a) says it forecasts
  correlation beyond the recent window, but the five covariance studies (``research_corr_*``)
  found that correlation changes do not move this book.

Usage:
    uv run python research/research_inflation_level.py
"""

from __future__ import annotations

import io
import sys
import urllib.request
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))
sys.path.insert(0, str(ROOT / "research"))

from export import tbill_returns, with_overlays  # noqa: E402
from research_factor_exposure import nw_ols  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.data import CachedReader, DataBundle, YFinanceReader  # noqa: E402
from quantzy.metrics import sharpe_ratio  # noqa: E402
from quantzy.research import adoption_check, format_check  # noqa: E402
from quantzy.signals import Identity, PanelScore  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategies import core_proxies  # noqa: E402

GSW = ROOT / ".cache" / "gsw" / "raw" / "feds200628.csv"
CPI = ROOT / ".cache" / "fred" / "CPIAUCNS.csv"
CPI_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv?id=CPIAUCNS"
HIGH, BONDS, K = 0.03, ("IEF", "TLT"), 0.10
ERAS = (("1972-2007", "1972-01-01", "2007-12-31"), ("2008-2026", "2008-01-01", None))


def cpi_yoy() -> pd.Series:
    """CPI year-on-year by month, indexed by the first day it may be used (month m + 2)."""
    if not CPI.exists():
        CPI.parent.mkdir(parents=True, exist_ok=True)
        CPI.write_bytes(urllib.request.urlopen(CPI_URL, timeout=60).read())
    d = pd.read_csv(io.BytesIO(CPI.read_bytes()), index_col=0, parse_dates=True).iloc[:, 0]
    d = pd.to_numeric(d, errors="coerce").dropna()
    yoy = d / d.shift(12) - 1
    yoy.index = yoy.index + pd.offsets.MonthBegin(2)  # usable from the start of month m + 2
    return yoy.dropna().rename("pi")


def on(x: pd.Series, days: pd.DatetimeIndex) -> pd.Series:
    return x.reindex(x.index.union(days)).ffill().reindex(days)


def market() -> pd.DataFrame:
    raw = CachedReader(YFinanceReader()).history(["^GSPC", "^IRX"], start="1962-01-01")
    bill = (raw["^IRX"].ffill() / 100 / 252).shift(1)
    g = pd.read_csv(GSW, skiprows=9, index_col=0, parse_dates=True)
    y10 = (g["SVENY10"] / 100).dropna()
    z10 = (-10 * y10.diff() + y10.shift() / 252) - bill.reindex(y10.index).ffill()
    spx = (raw["^GSPC"].pct_change(fill_method=None) - bill).reindex(y10.index)
    df = pd.DataFrame({"spx": spx, "z10": z10, "y10": y10,
                       "bill": raw["^IRX"].reindex(y10.index).ffill() / 100}).dropna()
    df["pi"] = on(cpi_yoy(), df.index)
    return df.loc["1971-08-01":]


def samples(df: pd.DataFrame) -> pd.DataFrame:
    """Month-end rows: pi, trailing and forward correlations, forward 12m returns over vol."""
    days = df.index
    ends = pd.Series(days, index=days).groupby(days.to_period("M")).last().to_numpy()
    rows = []
    for e in ends:
        j = days.get_loc(e)
        if j < 126 or j + 253 > len(days):
            continue
        past126, past60 = df.iloc[j - 125: j + 1], df.iloc[j - 59: j + 1]
        fwd = df.iloc[j + 2: j + 254]  # traded the day after the month-end
        out = {"date": e, "pi": df.pi.iloc[j],
               "c_past": past126.spx.corr(past126.z10), "c_past60": past60.spx.corr(past60.z10),
               "c_fwd": fwd.spx.corr(fwd.z10), "term": df.y10.iloc[j] - df.bill.iloc[j]}
        for a in ("spx", "z10"):
            vol = df[a].iloc[j - 59: j + 1].std() * np.sqrt(252)
            out[f"r_{a}"] = fwd[a].sum() / vol
        rows.append(out)
    return pd.DataFrame(rows).dropna().set_index("date")


def test_a(p: pd.DataFrame) -> bool:
    print("(a) next 252 days' stock-bond correlation on CPI y/y (NW 12)")
    gate = []
    for era, a, z in ERAS:
        g = p.loc[a:z]
        f0 = nw_ols(g.c_fwd, g[["pi"]], lags=12)
        f1 = nw_ols(g.c_fwd, g[["pi", "c_past"]], lags=12)
        f2 = nw_ols(g.c_fwd, g[["pi", "c_past60"]], lags=12)
        hi, lo = g.c_fwd[g.pi > HIGH], g.c_fwd[g.pi <= HIGH]
        print(f"  {era}: pi alone {f0.loc['pi', 'coef']:+.2f} per unit (t {f0.loc['pi', 't']:+.2f})"
              f" | with 126d corr {f1.loc['pi', 'coef']:+.2f} (t {f1.loc['pi', 't']:+.2f}),"
              f" past {f1.loc['c_past', 'coef']:+.2f} (t {f1.loc['c_past', 't']:+.2f})"
              f" | with 60d {f2.loc['pi', 'coef']:+.2f} (t {f2.loc['pi', 't']:+.2f})")
        print(f"     forward corr, pi > 3%: {hi.mean():+.2f} (n {len(hi)} months) | "
              f"pi <= 3%: {lo.mean():+.2f} (n {len(lo)}) | R2 alone {f0.attrs.get('r2', np.nan)}")
        gate.append((f1.loc["pi", "coef"], f1.loc["pi", "t"]))
    (b0, t0), (b1, _) = gate
    ok = b0 > 0 and t0 >= 2 and b1 > 0
    print(f"  gate (t >= 2 in 1972-2007, positive since): {'PASS' if ok else 'fail'}")
    for lo_, hi_ in ((None, 0.02), (0.02, 0.03), (0.03, 0.05), (0.05, None)):
        m = (p.pi > (lo_ if lo_ is not None else -1)) & (p.pi <= (hi_ if hi_ is not None else 1))
        print(f"     pi {lo_ or '-'}..{hi_ or '-'}: forward corr {p.c_fwd[m].mean():+.2f} "
              f"(n {m.sum()}), 10y zero next 12m / vol {p.r_z10[m].mean():+.2f}")
    return ok


def test_b(p: pd.DataFrame) -> None:
    print("\n(b) next 12 months' excess return over vol on CPI y/y (NW 12), reported only")
    for era, a, z in ERAS:
        g = p.loc[a:z]
        fb = nw_ols(g.r_z10, g[["pi", "term"]], lags=12)
        fs = nw_ols(g.r_spx, g[["pi"]], lags=12)
        print(f"  {era}: 10y zero pi {fb.loc['pi', 'coef']:+.2f} (t {fb.loc['pi', 't']:+.2f}),"
              f" term {fb.loc['term', 'coef']:+.2f} (t {fb.loc['term', 't']:+.2f}) | "
              f"S&P pi {fs.loc['pi', 'coef']:+.2f} (t {fs.loc['pi', 't']:+.2f})")


def tilt(pi: pd.Series, variant: str) -> pd.Series:
    if variant == "P1 regime":
        return -(pi > HIGH).astype(float)
    return -((pi - 0.025) / 0.02).clip(0.0, 1.0)


def run_book(args):
    variant, data = args
    b = (core.load if data == "actual" else core_proxies.load)()
    alphas = dict(core.ALPHAS)
    if variant != "saved":
        s = tilt(on(cpi_yoy(), b.index), variant)
        panel = pd.DataFrame(np.nan, index=b.index, columns=b.prices.columns)
        for t in BONDS:
            panel[t] = s
        b = DataBundle({**{k: b[k] for k in b}, "infl": panel})
        alphas["infl"] = (PanelScore("infl", normalizer=Identity()), K)
    warm = core.warmup(b, core.build())
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(b, core.build(alphas=alphas))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    bonds = res.weights.reindex(columns=list(BONDS)).fillna(0.0).sum(axis=1)
    return (variant, data), full, tbill_returns(b, full.index), bonds


def test_c(gate: bool) -> None:
    names = ("saved", "P1 regime", "P2 continuous")
    jobs = [(n, d) for n in names for d in ("actual", "proxy")]
    with ProcessPoolExecutor(6) as pool:
        out = {k: v for k, *v in pool.map(run_book, jobs)}
    base, rf, wb = out[("saved", "actual")]
    print(f"\n(c) the book, -{K} Sharpe on IEF / TLT (gate {'passed' if gate else 'FAILED'})")
    for n in names[1:]:
        v, _, wv = out[(n, "actual")]
        c = adoption_check(v, base, rf, n_variants=2, study="research_inflation_level", name=n)
        nh = adoption_check(v, base, rf, rule="no_harm")
        sub = slice("2021-01-01", "2024-12-31")
        d21 = sharpe_ratio(v.loc[sub], rf.loc[sub]) - sharpe_ratio(base.loc[sub], rf.loc[sub])
        hb, hv = out[("saved", "proxy")], out[(n, "proxy")]
        h = slice(None, "2008-09-09")
        dh = sharpe_ratio(hv[0].loc[h], hv[1].loc[h]) - sharpe_ratio(hb[0].loc[h], hb[1].loc[h])
        active = wv.loc[sub].mean() - wb.loc[sub].mean()
        print(format_check(n, c))
        print(f"   no-harm {'PASS' if nh['passed'] else 'fail'} | 2021-24 d Sharpe {d21:+.3f} | "
              f"history d {dh:+.3f} | IEF+TLT weight change 2021-24 {active:+.1%} | adopt: "
              f"{'YES' if gate and nh['passed'] and d21 > 0 else 'no'}")


def main() -> None:
    df = market()
    print(f"daily {df.index[0].date()} .. {df.index[-1].date()}; CPI to "
          f"{cpi_yoy().index[-1].date()} (usable date)")
    p = samples(df)
    gate = test_a(p)
    test_b(p)
    test_c(gate)


if __name__ == "__main__":
    main()
