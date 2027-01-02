"""Thai dividend season: long Thai equities in the months around the SET's XD dates?

Asked 2027-01-02. Thai companies pay final dividends after their AGMs: most XD dates fall
from early March to early May, a smaller interim wave in August-September. The idea: hold
Thailand through (or into) the dividend season as a calendar overlay. In total return a
dividend is not a gain by itself (the price drops by it on the XD date); what would pay is a
*run-up*: buying ahead of XD dates (dividend capture, tax-driven demand) lifting total returns
in those months.

Data: Yahoo has no SET index history, so two ETFs with dividends reinvested (adjusted
closes), both from 2008: THD (iShares MSCI Thailand, USD, US-listed: the tradable vehicle)
and TDEX.BK (ThaiDEX SET50, THB, Bangkok hours: the local check without the baht).

**Fixed before running (2027-01-02).**
* Windows, whole calendar months, from the dividend calendar above (3 candidates, bar
  t 2.0): W1 Feb-Apr (run-up to the final XD season), W2 Mar-May (through it), W3 Jul-Aug
  (run-up to the interim wave). Known in advance, so held from the first trading day of the
  window to its last close.
* Standalone, per year (THD 2009-2026, TDEX 2009-2026): the window's excess return over
  T-bills minus the same number of days at the asset's average daily excess return over the
  year (the seasonal excess); mean, t across years, share of years positive. Also THD minus
  beta x EEM (beta from the trailing 252 days through t-1), and the placebos EEM and SPY in
  the same windows: a Thai dividend effect should be in THD and TDEX, not in EEM and SPY
  (W1 sits inside "sell in May", Nov-Apr).
* Overlay on the saved book: 0.20 x THD's excess return over T-bills on window days (THD's
  vol ~25%, so ~5% a year while on), 10 bp each way on the notional. ``adoption_check``
  rule alpha, n_variants 3, 2008-09-10 .. 2026-10-30, logged. 0.10 and the hedged version
  reported beside it.

**Result (2027-01-02): no window passes; the final-dividend run-up is mostly the generic
spring seasonal, and holding through the XD season earns nothing extra.**

* W1 Feb-Apr (seasonal excess a year, t over 18 years): TDEX +2.8% (t 2.21, 72% of years),
  THD +2.2% (t 1.18), but THD hedged of EEM only +1.0% (t 0.75), and EEM itself +1.6%: most
  of it is emerging markets' spring, not Thai dividends. On the book at 0.20 x THD: -0.046
  (train +0.137, test -0.185), t -0.96; gone since 2017.
* W2 Mar-May (through the XD season): nothing; THD +0.1%, hedged -1.1%. On the book -0.082.
  As expected in total return: the dividend is paid out of the price.
* W3 Jul-Aug (interim run-up): the one Thai-specific sign: THD hedged +2.7% (t 1.58, 71% of
  years) while EEM is -0.9%. On the book: +0.006 at 0.20, hedged +0.041 (t 1.11, both
  halves and folds positive), below the bar (t 2.0, MDE 0.10). By month, July is THD's best
  (+2.6%, TDEX +2.5%) and April next (+2.4%, EEM +2.3% too).
* 18 seasons give little power: a real +2-3% a year effect needs ~25-30 more years to
  reach t 2 on its own. Not adopted; W3 hedged could be revisited as production data
  accumulate, not refitted.

Usage:
    uv run python research/research_thai_dividend.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import run, tbill_returns, with_overlays  # noqa: E402

from quantzy.data import CachedReader, YFinanceReader  # noqa: E402
from quantzy.research import adoption_check, format_check  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

WINDOWS = {"W1 Feb-Apr": (2, 3, 4), "W2 Mar-May": (3, 4, 5), "W3 Jul-Aug": (7, 8)}
K, COST = 0.20, 0.0010


def prices() -> pd.DataFrame:
    px = CachedReader(YFinanceReader()).history(["THD", "TDEX.BK", "EEM", "SPY"],
                                                start="2007-01-01")
    return px


def seasonal(ex: pd.Series, months: tuple) -> pd.DataFrame:
    """Per calendar year: the window's summed excess return minus its days x the year's mean."""
    rows = {}
    for yr, d in ex.dropna().groupby(ex.dropna().index.year):
        if len(d) < 240:
            continue
        on = d.index.month.isin(months)
        rows[yr] = {"window": d[on].sum(), "seasonal excess": d[on].sum() - on.sum() * d.mean()}
    return pd.DataFrame(rows).T


def summary(s: pd.DataFrame) -> dict:
    x = s["seasonal excess"]
    return {"years": len(x), "window avg": s["window"].mean(), "seasonal excess": x.mean(),
            "t": x.mean() / x.std() * np.sqrt(len(x)), "share > 0": (x > 0).mean()}


def main() -> None:
    pd.set_option("display.width", 200)
    b = core.load()
    r_core, w, *_ = run("strategy")
    book = with_overlays(r_core, b, w)
    rf = tbill_returns(b, book.index)

    px = prices()
    r = pd.DataFrame({c: px[c].dropna().pct_change() for c in px})  # each on its own days
    rf_all = tbill_returns(b, b.index).reindex(r.index).fillna(0.0)
    ex = r.sub(rf_all, axis=0)
    # TDEX trades on Bangkok days: its own returns, over the US T-bill as a stand-in
    ex["TDEX.BK"] = r["TDEX.BK"] - 0.015 / 252
    d = ex[["THD", "EEM"]].dropna()
    beta = (d.THD.rolling(252).cov(d.EEM) / d.EEM.rolling(252).var()).shift(1)
    ex["THD hedged"] = d.THD - beta * d.EEM

    print("Standalone, per calendar year 2009-2026: window excess return and its seasonal excess")
    fmt = {"window avg": "{:+.2%}".format, "seasonal excess": "{:+.2%}".format,
           "t": "{:+.2f}".format, "share > 0": "{:.0%}".format}
    for name, months in WINDOWS.items():
        rows = {a: summary(seasonal(ex[a].loc["2009-01-01":"2026-12-31"], months))
                for a in ["THD", "TDEX.BK", "THD hedged", "EEM", "SPY"]}
        print(f"\n{name}")
        print(pd.DataFrame(rows).T.to_string(formatters=fmt))

    print("\nBy calendar month, THD and TDEX excess return, 2009-2026 average")
    mo = pd.DataFrame({a: ex[a].loc["2009":"2026"].groupby(ex[a].loc["2009":"2026"]
                       .index.month).mean() * 21 for a in ["THD", "TDEX.BK", "EEM"]})
    print(mo.T.to_string(float_format="{:+.1%}".format))

    print("\nOverlay on the saved book, 2008-09-10 .. 2026-10-30")
    thd = ex["THD"].reindex(book.index).fillna(0.0)
    hed = ex["THD hedged"].reindex(book.index).fillna(0.0)
    for name, months in WINDOWS.items():
        on = pd.Series(book.index.month.isin(months), index=book.index).astype(float)
        trade = on.diff().abs().fillna(on.iloc[0])
        for k, leg, label in ((K, thd, ""), (0.10, thd, ""), (K, hed, " hedged")):
            ov = k * on * leg - k * COST * trade
            v = book + ov
            cand = k == K and label == ""
            c = adoption_check(v, book, rf, n_variants=len(WINDOWS),
                               study="research_thai_dividend" if cand else None,
                               name=f"THD {name} {k:.2f}")
            line = format_check(f"{name} {k:.2f}{label}", c)
            print(line if cand else "   " + line.split(" -> ")[0])


if __name__ == "__main__":
    main()
