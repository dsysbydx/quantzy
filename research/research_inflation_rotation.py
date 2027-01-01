"""Inflation for rotation: does the relative return of any pair move with the inflation z-score?

Asked 2026-12-31, after ``research_inflation_alpha`` (inflation as a signed view on single
assets failed in the book). A pair is a different question: both legs may fall in an
inflation surge, but one may fall less. Known candidates: value over growth and short over
long duration in the 1970s and 2022; energy over the market; long-duration equities (tech)
and bond proxies (utilities) under the market.

Signals as in ``research_inflation_alpha``: L = z(CPI y/y) against its trailing 120 months,
C = z(12-month change in CPI y/y), capped +/-2, usable from month m+2.

**Fixed before running (2026-12-31).** Twelve pairs. Legs that are not already long/short
are each scaled to unit vol by their trailing 60-day vol (through the day before), so the
pair is equal-risk. Expected sign (+ = first leg beats the second when inflation is high or
rising), or two-sided:
  P1  HML (value - growth)                 +
  P2  FF energy - market                   +
  P3  FF business equipment (tech) - mkt   -
  P4  FF utilities - market                -
  P5  2y zero - 10y zero (short duration)  +
  P6  market - 10y zero (stocks vs bonds)  two-sided
  P7  GSCI - 10y zero                      +
  P8  gold - 10y zero                      +
  P9  defensive (NoDur, Utils, Hlth) - cyclical (Durbl, Manuf, BusEq)   two-sided
  P10 SMB, P11 MOM, P12 QMJ                two-sided
* Test: next month's pair return over its trailing vol on L and on C, monthly, NW 3 lags;
  1962-2007 and 2008-2026 where the data exist (GSW from 1971, GSCI 1984, gold 2000).
  24 tests, so the family bar is |t| >= 3.07 (Sidak, 5% two-sided). **A pair passes if the
  full-sample t clears 3.07 with the expected sign (either sign if two-sided) and the
  coefficient has that sign in both eras.** Reported: the next 3 months (NW 6); each of
  the 12 FF industries minus the market as a screen (its own bar, 24 tests).
* Book: only for pairs that pass and have ETF legs in the book, +0.05 Sharpe per z on the
  first leg and -0.05 on the second, ``adoption_check`` rule alpha. None passing, no run.

**Result (2027-01-01, CPI to 2026-11): no pair passes (bar |t| 3.07); no book run.**

* Closest, as expected: energy over the market on the change signal C, +0.120 per z (t 2.18),
  +1.08 before 2008 and +2.79 since; the level L t 1.58 (+0.76 / +2.32). The FF energy
  screen says the same (C t 2.18). Consistent with the literature but short of the bar, and
  since 2008 mostly 2021-22.
* Wrong sign: short over long duration (2y - 10y zero) goes the other way, C -0.104 (t -2.24),
  -3.23 since 2008: once rising inflation is public (with the CPI lag), the 2-year yield
  rises with the Fed and the curve flattens, so the vol-matched 2-year leg loses. Not
  usable as specified (it was fixed as +); a flattener on inflation news is a different
  idea (and the 2y leg needs futures).
* Nothing: value over growth (HML, t -0.47 / -0.55, the wrong sign), tech (BusEq) and
  utilities relative to the market (|t| <= 1.3), stocks over bonds, commodities or gold over
  bonds (|t| <= 1.1), defensive over cyclical, SMB, MOM. QMJ flips sign between eras
  (L -2.44 before 2008, +2.24 since).
* Across the three inflation studies: inflation forecasts the stock-bond correlation and, a
  little, equity and energy-relative returns; none of it survives as a tradable view here.

Usage:
    uv run python research/research_inflation_rotation.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import norm

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "research"))

from research_factor_exposure import factors, nw_ols  # noqa: E402
from research_inflation_alpha import ff12, monthly, signals  # noqa: E402
from research_inflation_level import GSW  # noqa: E402

from quantzy.data import CachedReader, YFinanceReader  # noqa: E402

ERAS = (("1962-2007", "1962-01-01", "2007-12-31"), ("2008-2026", "2008-01-01", None))
N_TESTS = 24
BAR = float(norm.isf((1 - (1 - 0.05) ** (1 / N_TESTS)) / 2))


def unit(r: pd.Series) -> pd.Series:
    """A leg scaled to unit (daily) vol by its trailing 60-day vol through the day before."""
    return r / r.rolling(60, min_periods=40).std().shift(1)


def legs() -> dict[str, pd.Series]:
    rd = CachedReader(YFinanceReader())
    raw = rd.history(["^IRX", "^SPGSCI", "GC=F"], start="1960-01-01")
    bill = (raw["^IRX"].ffill() / 100 / 252).shift(1)
    ind = ff12()
    ex = ind.sub(bill.reindex(ind.index).ffill(), axis=0)
    f = factors()
    mkt = f["Mkt-RF"]
    g = pd.read_csv(GSW, skiprows=9, index_col=0, parse_dates=True)
    y = (g[["SVENY02", "SVENY10"]] / 100).dropna()
    b = bill.reindex(y.index).ffill()
    z2 = -2 * y.SVENY02.diff() + y.SVENY02.shift() / 252 - b
    z10 = -10 * y.SVENY10.diff() + y.SVENY10.shift() / 252 - b
    gsci = raw["^SPGSCI"].pct_change(fill_method=None)
    gold = raw["GC=F"].pct_change(fill_method=None) - bill

    def pair(a: pd.Series, c: pd.Series) -> pd.Series:
        d = pd.concat([unit(a), unit(c)], axis=1).dropna()
        return d.iloc[:, 0] - d.iloc[:, 1]

    defensive = ex[["NoDur", "Utils", "Hlth"]].mean(axis=1)
    cyclical = ex[["Durbl", "Manuf", "BusEq"]].mean(axis=1)
    return {
        "P1 HML": f["HML"], "P2 energy - mkt": pair(ex["Enrgy"], mkt),
        "P3 tech (BusEq) - mkt": pair(ex["BusEq"], mkt),
        "P4 utilities - mkt": pair(ex["Utils"], mkt),
        "P5 2y - 10y zero": pair(z2, z10), "P6 mkt - 10y zero": pair(mkt, z10),
        "P7 GSCI - 10y zero": pair(gsci, z10), "P8 gold - 10y zero": pair(gold, z10),
        "P9 defensive - cyclical": pair(defensive, cyclical), "P10 SMB": f["SMB"],
        "P11 MOM": f["MOM"], "P12 QMJ": f["QMJ"],
    }, {c: pair(ex[c], mkt) for c in ind.columns}


SIGN = {"P1": 1, "P2": 1, "P3": -1, "P4": -1, "P5": 1, "P6": 0, "P7": 1, "P8": 1, "P9": 0,
        "P10": 0, "P11": 0, "P12": 0}


def fit(r: pd.Series, sig: pd.DataFrame, s: str, h: int) -> dict:
    p = monthly(r.dropna(), sig, h)
    out = {"from": p.index[0].year}
    f = nw_ols(p.y, p[[s]], lags=2 * h + 1)
    out["all"] = (f.loc[s, "coef"], f.loc[s, "t"])
    for era, a, z in ERAS:
        g = p.loc[a:z]
        if len(g) >= 60:
            fe = nw_ols(g.y, g[[s]], lags=2 * h + 1)
            out[era] = (fe.loc[s, "coef"], fe.loc[s, "t"])
    return out


def main() -> None:
    sig = signals()
    pairs, screen = legs()
    print(f"Family bar |t| >= {BAR:.2f} ({N_TESTS} tests); coefficient per z of next month's "
          "pair return over vol (NW 3)")
    passed = []
    for name, r in pairs.items():
        sg = SIGN[name.split()[0]]
        for s in ("L", "C"):
            o = fit(r, sig, s, 1)
            o3 = fit(r, sig, s, 3)
            b, t = o["all"]
            eras = [o.get(e[0]) for e in ERAS]
            want = np.sign(b) if sg == 0 else sg
            ok = (t * want >= BAR and all(e is not None and np.sign(e[0]) == want for e in eras))
            if ok:
                passed.append((name, s))
            era_txt = " | ".join(f"{e[0]} {v[0]:+.3f} (t {v[1]:+.2f})" if v else f"{e[0]} -"
                                 for e, v in zip(ERAS, eras, strict=True))
            exp = "+" if sg > 0 else "-" if sg < 0 else "+/-"
            print(f"  {name:26s} {s} (from {o['from']}, expect {exp})"
                  f": all {b:+.3f} (t {t:+.2f}) | {era_txt} | 3m t {o3['all'][1]:+.2f}"
                  f"{'  PASS' if ok else ''}")
    print(f"\nScreen: each FF industry minus the market (bar {BAR:.2f}):")
    cells = []
    for name, r in screen.items():
        for s in ("L", "C"):
            o = fit(r, sig, s, 1)
            e = [o.get(x[0]) for x in ERAS]
            et = " / ".join(f"{v[1]:+.1f}" if v else "-" for v in e)
            cells.append(f"{name} {s} t {o['all'][1]:+.2f} ({et})")
    for i in range(0, len(cells), 4):
        print("   " + "; ".join(cells[i:i + 4]))
    print(f"\nPassed: {passed or 'none'}" + ("" if passed else " -> no book run (fixed rule)"))


if __name__ == "__main__":
    pd.set_option("display.width", 220)
    main()
