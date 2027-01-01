"""Inflation as an alpha across assets: the level against its long-run norm, and its change.

Asked 2026-12-31, after ``research_inflation_level`` (inflation forecasts the stock-bond
correlation; a Treasury-only tilt barely moved the book). The user's question: use inflation
as a view on every asset, or a subset, with CPI normalized to its long-run average and its
rate of change normalized too. The literature (Neville, Draaisma, Funnell, Harvey and Van
Hemert 2021, "The Best Strategies for Inflationary Times"; Fama and Schwert 1977): in
inflation surges nominal assets (equities, bonds) lose in real terms and real assets
(commodities, energy, partly gold) gain.

Data: US CPI not seasonally adjusted (FRED CPIAUCNS), year-on-year ``pi``, usable from the
first trading day of month m+2 (``research_inflation_level``). Long history: the S&P 500
(^GSPC over ^IRX), Fama-French 12 value-weighted industries (CRSP, daily; energy separate),
a 10-year zero from the GSW curve, ^SPGSCI commodities and GC=F gold where Yahoo has them.

**Fixed before running (2026-12-31).**
* Signals, monthly, from usable CPI:
  L (level)  ``z(pi)`` against its trailing 120 months (from 60), capped +/-2;
  C (change) ``z(pi - pi 12 months earlier)``, the same normalization.
* Expected signs (the view is sign x z): equities -1, except energy (XLE, FF Enrgy) +1;
  Treasuries -1; gold and commodities (GLD, DBC) +1; the dollar (UUP) and cash none.
* (a) Monthly, next month's excess return over trailing 60-day vol on the signal, per series
  and pooled by group (the group's equal-weight mean of sign x scaled return), NW 3 lags;
  1962-2007 and 2008-2026 (where the data exist). Groups: nominal equities (11 FF industries
  ex energy; S&P), energy, Treasuries (10y zero), real assets (gold, commodities). Also the
  next 3 months (NW 6) as a check: inflation is slow.
* (b) The book: each signal as a ``PanelScore`` at +0.05 Sharpe per z (half the dollar
  value's weight, as the policy trend and COT tests), on three asset sets:
  all (every asset with a sign), real (GLD, DBC, XLE: +), nominal (the other 14 equities,
  IEF, TLT: -). Six candidates, ``adoption_check`` rule alpha, n_variants 6 (t 2.3),
  logged. History (proxy, 1997-2008) and 2021-24 reported.

**Result (2027-01-01, CPI to 2026-11, prices to 2026-12): all six fail in the book.
High inflation does predict lower equity returns; nothing else holds.**

* (a) Nominal equities, expected sign (high / rising inflation -> lower next month): L +0.065
  (t 1.38) in 1962-2007, +0.143 (t 3.30) since 2008; C +0.055 (t 1.09) / +0.098 (t 2.05);
  next 3 months L t 1.16 / 3.59. Per series (1960-2026) L t +1.3 to +3.3 in all 11 FF
  industries and the S&P (+2.5): broad, but one common market effect (Fama-Schwert 1977),
  and since 2008 mostly 2021-22.
* Energy: none (L t -0.3 both eras; C +0.4 / +0.9). Real assets (GSCI from 1984, gold from
  2000): L t +1.41 before 2008, -1.00 since, the wrong sign. Treasuries: as expected before
  2008 (L t 1.88, C t 1.57; 3-month t 1.94 / 2.01), none since (t -0.08 / -0.42).
* (b) Book (+0.05 per z; saved 1.353; bar t 2.27 for 6 candidates): L all -0.013, L real
  -0.033, L nominal +0.021 (train -0.052, test +0.078, t 0.65), C all -0.009, C real -0.043,
  C nominal +0.009. The nominal sets gain in 2021-24 (+0.10 to +0.17) and lose in train
  (2008-17: the 2009 and 2015 deflation readings pushed equities in, the 2008-09 drawdown
  deeper); max drawdown fails for five of six. The minimum detectable gain is 0.10-0.16.
* Closes inflation as a view for now: the equity effect is real over 65 years but acts in
  rare regimes (2022) that trend already partly covers, and it costs in the common ones.

Usage:
    uv run python research/research_inflation_alpha.py
"""

from __future__ import annotations

import io
import sys
import zipfile
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))
sys.path.insert(0, str(ROOT / "research"))

from export import tbill_returns, with_overlays  # noqa: E402
from research_factor_exposure import nw_ols  # noqa: E402
from research_inflation_level import GSW, cpi_yoy  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.data import CachedReader, DataBundle, YFinanceReader  # noqa: E402
from quantzy.metrics import sharpe_ratio  # noqa: E402
from quantzy.research import adoption_check, format_check  # noqa: E402
from quantzy.signals import Identity, PanelScore  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategies import core_proxies  # noqa: E402

FF12 = ROOT / ".cache" / "french" / "12_Industry_Portfolios_daily_CSV.zip"
WIN, MINP, CAP, K = 120, 60, 2.0, 0.05
ERAS = (("1962-2007", "1962-01-01", "2007-12-31"), ("2008-2026", "2008-01-01", None))
REAL = ("GLD", "DBC", "XLE")
NOMINAL = tuple([t for t in core.EQUITY if t != "XLE"] + ["IEF", "TLT"])
SIGN = {**{t: -1.0 for t in NOMINAL}, **{t: 1.0 for t in REAL}}
SETS = {"all": tuple(SIGN), "real": REAL, "nominal": NOMINAL}


def signals() -> pd.DataFrame:
    """Monthly L and C, indexed by the first day each may be used."""
    pi = cpi_yoy()

    def z(x: pd.Series) -> pd.Series:
        r = x.rolling(WIN, min_periods=MINP)
        return ((x - r.mean()) / r.std()).clip(-CAP, CAP)

    return pd.DataFrame({"L": z(pi), "C": z(pi - pi.shift(12))}).dropna()


def ff12() -> pd.DataFrame:
    with zipfile.ZipFile(FF12) as zf:
        text = zf.read(zf.namelist()[0]).decode("latin-1")
    lines = text.splitlines()
    start = next(i for i, x in enumerate(lines) if "Value Weighted" in x) + 1
    end = next(i for i, x in enumerate(lines) if "Equal Weighted" in x)
    d = pd.read_csv(io.StringIO("\n".join(lines[start:end])), index_col=0)
    d.index = pd.to_datetime(d.index.astype(str).str.strip(), format="%Y%m%d")
    return d.apply(pd.to_numeric, errors="coerce").where(lambda x: x > -99) / 100


def long_series() -> tuple[dict[str, pd.Series], pd.Series]:
    """Daily excess returns by name, and the group each belongs to."""
    rd = CachedReader(YFinanceReader())
    raw = rd.history(["^GSPC", "^IRX", "^SPGSCI", "GC=F"], start="1960-01-01")
    bill = (raw["^IRX"].ffill() / 100 / 252).shift(1)
    out, group = {}, {}
    out["S&P 500"] = raw["^GSPC"].pct_change(fill_method=None) - bill
    group["S&P 500"] = "nominal equities"
    ind = ff12()
    for c in ind.columns:
        out[f"FF {c}"] = ind[c] - bill.reindex(ind.index)
        group[f"FF {c}"] = "energy" if c == "Enrgy" else "nominal equities"
    g = pd.read_csv(GSW, skiprows=9, index_col=0, parse_dates=True)
    y10 = (g["SVENY10"] / 100).dropna()
    out["10y zero"] = (-10 * y10.diff() + y10.shift() / 252) - bill.reindex(y10.index).ffill()
    group["10y zero"] = "Treasuries"
    out["GSCI"] = raw["^SPGSCI"].pct_change(fill_method=None)  # an excess-return index
    out["gold (GC=F)"] = raw["GC=F"].pct_change(fill_method=None) - bill
    group["GSCI"] = group["gold (GC=F)"] = "real assets"
    return {k: v.dropna() for k, v in out.items()}, pd.Series(group)


def monthly(r: pd.Series, sig: pd.DataFrame, h: int) -> pd.DataFrame:
    """Month-end rows: the signal as known, and the next h months' return over vol."""
    days = r.index
    s = sig.reindex(sig.index.union(days)).ffill().reindex(days)
    vol = r.rolling(60).std()
    ends = pd.Series(days, index=days).groupby(days.to_period("M")).last()
    pos = [days.get_loc(e) for e in ends]
    rows = []
    for k, j0 in enumerate(pos[:-h]):
        j1 = pos[k + h]
        if j1 + 2 > len(days) or not np.isfinite(vol.iloc[j0]):
            continue
        y = r.iloc[j0 + 2: j1 + 2].sum() / (vol.iloc[j0] * np.sqrt(j1 - j0))
        rows.append({"date": days[j0], "y": y, "L": s.L.iloc[j0], "C": s.C.iloc[j0]})
    return pd.DataFrame(rows).dropna().set_index("date")


def test_a(sig: pd.DataFrame) -> None:
    series, group = long_series()
    sign = {"nominal equities": -1, "energy": 1, "Treasuries": -1, "real assets": 1}
    print("(a) next month's excess return / vol on the signal, sign x coefficient "
          "(positive = as expected), NW")
    for h in (1, 3):
        print(f"  -- next {h} month(s)")
        per = {n: monthly(r, sig, h) for n, r in series.items()}
        for gname, sg in sign.items():
            names = [n for n in series if group[n] == gname]
            for era, a, z in ERAS:
                ys = pd.concat({n: per[n].y for n in names}, axis=1).loc[a:z]
                if ys.dropna(how="all").shape[0] < 60:
                    continue
                y = (sg * ys).mean(axis=1).dropna()
                x = per[names[0]].reindex(y.index)[["L", "C"]]
                cells = []
                for s in ("L", "C"):
                    f = nw_ols(y, x[[s]], lags=2 * h + 1)
                    cells.append(f"{s} {f.loc[s, 'coef']:+.3f} (t {f.loc[s, 't']:+.2f})")
                print(f"  {gname:17s} {era} ({len(names)} series, n {len(y)}): "
                      + " | ".join(cells))
        if h == 1:
            print("  per series, 1962-2026 where available (L t | C t):")
            line = []
            for n, p in per.items():
                sg = sign[group[n]]
                tl = nw_ols(sg * p.y, p[["L"]], lags=3).loc["L", "t"]
                tc = nw_ols(sg * p.y, p[["C"]], lags=3).loc["C", "t"]
                line.append(f"{n} {tl:+.1f}|{tc:+.1f} ({p.index[0].year})")
            print("   " + "; ".join(line))


def run_book(args):
    sname, subset, data = args
    b = (core.load if data == "actual" else core_proxies.load)()
    alphas = dict(core.ALPHAS)
    if sname != "saved":
        s = signals()[sname]
        s = s.reindex(s.index.union(b.index)).ffill().reindex(b.index)
        panel = pd.DataFrame(np.nan, index=b.index, columns=b.prices.columns)
        for t in SETS[subset]:
            panel[t] = SIGN[t] * s
        b = DataBundle({**{k: b[k] for k in b}, "infl": panel})
        alphas["infl"] = (PanelScore("infl", normalizer=Identity()), K)
    warm = core.warmup(b, core.build())
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(b, core.build(alphas=alphas))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return (sname, subset, data), full, tbill_returns(b, full.index)


def test_b() -> None:
    cands = [(s, sub) for s in ("L", "C") for sub in SETS]
    jobs = [("saved", "-", d) for d in ("actual", "proxy")] + [
        (s, sub, d) for s, sub in cands for d in ("actual", "proxy")]
    with ProcessPoolExecutor(7) as pool:
        out = {k: v for k, *v in pool.map(run_book, jobs)}
    base, rf = out[("saved", "-", "actual")]
    hb, hrf = out[("saved", "-", "proxy")]
    h, sub = slice(None, "2008-09-09"), slice("2021-01-01", "2024-12-31")
    saved = sharpe_ratio(base.loc[:"2026-10-30"], rf)
    print(f"\n(b) the book, +{K} Sharpe per z, saved {saved:.3f}")
    for s, st in cands:
        v, _ = out[(s, st, "actual")]
        hv, _ = out[(s, st, "proxy")]
        c = adoption_check(v, base, rf, n_variants=len(cands), study="research_inflation_alpha",
                           name=f"{s} {st}")
        d21 = sharpe_ratio(v.loc[sub], rf.loc[sub]) - sharpe_ratio(base.loc[sub], rf.loc[sub])
        dh = sharpe_ratio(hv.loc[h], hrf.loc[h]) - sharpe_ratio(hb.loc[h], hrf.loc[h])
        print(format_check(f"{s} {st}", c) + f" | 2021-24 {d21:+.3f} | history {dh:+.3f}")


def main() -> None:
    sig = signals()
    print(f"signals {sig.index[0].date()} .. {sig.index[-1].date()}; latest L {sig.L.iloc[-1]:+.2f}"
          f" C {sig.C.iloc[-1]:+.2f}; corr(L, C) {sig.L.corr(sig.C):+.2f}")
    test_a(sig)
    test_b()


if __name__ == "__main__":
    pd.set_option("display.width", 220)
    main()
