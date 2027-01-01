"""Quality ETFs as a beta-hedged sleeve: does any of them carry QMJ's hedge for the book?

Asked 2027-01-01, from ``research_macro_exposure`` (the book leans to junk since 2022, QMJ
-0.10) and ``research_quality`` (a paper QMJ sleeve at 3% vol lifted the book and rose in 9
of its 10 worst months, but has no vehicle; QUAL minus beta x SPY loaded only ~0.15-0.20 on
QMJ and lowered the book). Only QUAL was tried. Four long-only quality ETFs:
  SPHQ  Invesco S&P 500 Quality (2005-12; index changed in 2019 to the S&P 500 Quality index)
  QUAL  iShares MSCI USA Quality Factor (2013-07)
  DGRW  WisdomTree U.S. Quality Dividend Growth (2013-05)
  JQUA  JPMorgan U.S. Quality Factor (2017-11)

**Fixed before running (2027-01-01).**
* Spread: ``(r_etf - rf) - beta x (r_SPY - rf)``, beta from the trailing 252 days through
  t-1: a quality bet, not market beta. Cost 0.2% a year per unit of notional (as the QUAL
  check in ``research_quality``).
* (a) Per spread, over its own history (from inception + 252 days) to 2026-09-30 (QMJ's
  end): monthly correlation with QMJ and the QMJ loading; Sharpe; correlation with the book
  (monthly); its return in the book's 10 worst months of the window and how many it was up.
* (b) Sleeve on the book: notional ``k = 3% / trailing 252-day vol`` (capped at 2), as
  ``research_quality``; the book plus the sleeve against the saved book from the spread's
  first warm day to 2026-10-30. ``adoption_check`` rule alpha, n_variants 4, logged.
  Reported beside it: 5% vol, and the paper QMJ sleeve (3%, net 1.5% a year) over the same
  window, the benchmark a vehicle has to approach.

**Result (2027-01-01, QMJ to 2026-09-30, prices to 2026-12): no quality ETF carries QMJ;
all four sleeves fail. The quality hedge needs a short junk leg.**

* (a) Beta-hedged, the ETFs barely load on QMJ: correlation +0.08 (SPHQ) to +0.36 (DGRW),
  loading 0.04-0.12. Spread Sharpe -0.15 to +0.11 (SPHQ +0.07 since 2008-09). None hedges
  the book: up in 2-5 of its 10 worst months, against 8-10 for QMJ in the same windows,
  and about flat on average there (-0.04% to -0.44%).
* (b) Sleeves at 3% vol (bar t 2.12, 4 candidates): SPHQ +0.009 (from 2008-09; train +0.059,
  test -0.032, t 0.15), JQUA -0.002 (from 2019-11), DGRW -0.065, QUAL -0.076. 5% is worse
  for each. The paper QMJ sleeve over the same windows: 1.470 vs 1.322 (from 2008), 1.291
  vs 1.189 (2015), 1.093 vs 1.128 (2019 on: QMJ itself has lost since).
* (First run, discarded: the spreads were built on the book's dates only, so SPHQ started
  in 2010 and missed 2008; its four trial-log rows were removed and the study rerun.)
* Long-only quality funds hold quality names at market-like beta; hedged of that, little is
  left. QMJ's hedge comes from being short junk, which needs a long-short fund or a stock
  book. In this ETF book, quality enters only at the sector level (idea 26).

Usage:
    uv run python research/research_quality_etfs.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))
sys.path.insert(0, str(ROOT / "research"))

from export import run, tbill_returns, with_overlays  # noqa: E402
from research_factor_exposure import factors  # noqa: E402
from research_quality import sleeve  # noqa: E402

from quantzy.config import TEST_END  # noqa: E402
from quantzy.data import CachedReader, YFinanceReader  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import adoption_check, format_check  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

ETFS = ("SPHQ", "QUAL", "DGRW", "JQUA")
QMJ_END, SPREAD_COST, QMJ_COST = "2026-09-30", 0.002, 0.015


def spreads(rf: pd.Series) -> pd.DataFrame:
    px = CachedReader(YFinanceReader()).history([*ETFS, "SPY"], start="2004-01-01")
    px = px.reindex(rf.index.union(px.index)).loc[rf.index[0]:]
    ex = px.pct_change(fill_method=None).sub(rf.reindex(px.index).fillna(0.0), axis=0)
    out = {}
    for t in ETFS:
        d = ex[[t, "SPY"]].dropna()
        beta = (d[t].rolling(252).cov(d.SPY) / d.SPY.rolling(252).var()).shift(1)
        out[t] = (d[t] - beta * d.SPY - SPREAD_COST / 252).dropna()
    return pd.DataFrame(out)


def monthly(r: pd.Series) -> pd.Series:
    return (1 + r).resample("ME").prod() - 1


def main() -> None:
    pd.set_option("display.width", 220)
    b = core.load()
    r_core, w, *_ = run("strategy")
    book = with_overlays(r_core, b, w)
    rf = tbill_returns(b, book.index)
    S_full = spreads(tbill_returns(b, b.index))  # each ETF's whole history, from 1998 dates
    qmj = factors()["QMJ"]

    print(f"(a) each spread over its own history, to {QMJ_END}")
    rows = {}
    for t in ETFS:
        s = S_full[t].dropna().loc[:QMJ_END].iloc[252:]  # from inception + 252 days
        s = s.loc[s.index.intersection(book.index)]
        ms, mq = monthly(s), monthly(qmj.reindex(s.index).fillna(0.0))
        mb = monthly((book - rf).loc[s.index])
        worst = mb.nsmallest(10).index
        loading = np.polyfit(mq, ms, 1)[0]
        rows[t] = {"from": s.index[0].date(), "Sharpe": s.mean() / s.std() * np.sqrt(252),
                   "ann ret": s.mean() * 252, "vol": s.std() * np.sqrt(252),
                   "corr QMJ": ms.corr(mq), "QMJ loading": loading, "corr book": ms.corr(mb),
                   "worst-10 avg": ms.loc[worst].mean(),
                   "worst-10 up": int((ms.loc[worst] > 0).sum()),
                   "QMJ worst-10 up": int((mq.loc[worst] > 0).sum())}
    print(pd.DataFrame(rows).T.to_string(formatters={
        "Sharpe": "{:+.2f}".format, "ann ret": "{:+.2%}".format, "vol": "{:.1%}".format,
        "corr QMJ": "{:+.2f}".format, "QMJ loading": "{:+.2f}".format,
        "corr book": "{:+.2f}".format, "worst-10 avg": "{:+.2%}".format}))

    print(f"\n(b) sleeve on the book, judged to {TEST_END}")
    for t in ETFS:
        s_full = S_full[t].dropna()
        live = s_full.index[252]  # the sleeve's vol is warm from here
        start = max(book.index[0], book.index[book.index.searchsorted(live)])
        for target in (0.03, 0.05):
            sl = sleeve(s_full, target, 0.0)  # costs already in the spread
            v = book + sl.reindex(book.index).fillna(0.0)
            cand = target == 0.03
            c = adoption_check(v, book, rf, start=start, n_variants=len(ETFS),
                               study="research_quality_etfs" if cand else None,
                               name=f"{t} sleeve 3%")
            line = format_check(f"{t} {target:.0%} (from {start.date()})", c)
            if cand:
                win = slice(start, TEST_END)
                print(line + f" | max DD {max_drawdown(v.loc[win]):.1%} vs "
                      f"{max_drawdown(book.loc[win]):.1%}")
            else:
                print("   " + line.split(" -> ")[0].strip())
        q = sleeve(qmj.dropna(), 0.03, QMJ_COST)
        vq = book + q.reindex(book.index).fillna(0.0)
        win = slice(start, QMJ_END)
        print(f"   paper QMJ 3% over the same window (to {QMJ_END}): Sharpe "
              f"{sharpe_ratio(vq.loc[win], rf.loc[win]):.3f} vs "
              f"{sharpe_ratio(book.loc[win], rf.loc[win]):.3f}")


if __name__ == "__main__":
    main()
