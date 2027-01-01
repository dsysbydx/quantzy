"""What is the book betting on? Its returns regressed on macro and style factors. A diagnostic.

Asked 2027-01-01. ``research_factor_exposure`` regressed the book on equity style factors
(FF5, MOM, BAB, QMJ) with the non-equity sleeves as controls. This asks the wider question:
in macro terms, which risks carry the book's return and its risk, and what is left over?

Factors, daily, over the T-bill (spreads already net):
  Macro  US equity (SPY); non-US minus US equity (EFA - SPY); rates (IEF); credit (LQD -
         IEF, similar duration); dollar (UUP); commodities (DBC); gold (GLD); volatility
         (minus the VIX's daily change / 100: short vol earns when the VIX falls).
  Style  trend (time-series momentum: sign of the past 252 days' return through t-1 on SPY,
         EFA, EEM, IEF, TLT, GLD, DBC, UUP, each at 10% vol by its 60-day vol, averaged);
         equity momentum (French MOM); value (HML); size (SMB); quality (AQR QMJ); low beta
         (AQR BAB).
Series: the book (core plus overlays, net of borrowing, the saved strategy), and the core
alone. OLS, Newey-West t with 10 lags. Attribution over each window: a factor's return
contribution is beta x the factor's mean; its risk share is beta x cov(factor, book) / var
(book) (the Euler split; shares sum to R2, the rest is idiosyncratic). Windows: 2008-09-10 ..
2026-09-30 (QMJ's last date), train, test, 2022 on; betas by calendar year (macro model).

**Result (2027-01-01, data to 2026-09-30): a low-beta US equity book hedged with Treasuries and
gold, with commodities rising since 2022; most of the "alpha" is exposure moving over time.**
Book 13.4% a year over T-bills at 10.1% vol; average weights: US sectors 49%, equity index
24% (QQQ and non-US), Treasuries 33%, gold and commodities 14%, dollar 7%, cash -26% (1.26x).

* US equity is the main bet: beta 0.40 (t 10.6) with styles, 47% of the variance, +5.7% a
  year of return. 73% of NAV in equities but beta 0.4: the low-vol sectors and the bonds.
* Rates: beta 0.52 to IEF (t 18), 7% of variance but only +0.4% a year (train +2.5, test
  -0.7, 2022 on -1.2): the hedge, not the return. Its beta fell from 0.67 (train) to 0.20
  (2022 on); by year 0.66-0.96 to 2020, -0.03 to 0.35 since 2023.
* Gold: 0.10 (t 8.8), +0.9% a year, 6% of variance: the best return per unit of risk.
  Commodities: 0.02 in train, 0.11 in test, 0.135 since 2022 (energy), +1.4% a year there.
* Small: dollar +0.08; non-US minus US ~0 (the book is US-centric, -0.08 in test); credit
  ~0; short vol +0.07 in the core, +0.01 in the book (the VIX hedge offsets it).
* Styles: trend 0.36 (t 9.3; 0.11 since 2022), equity momentum +0.06; since 2022 junk
  (quality -0.10, t -4.3), low beta +0.16, value +0.08 (energy).
* Residual: R2 0.71; alpha +5.6% a year (t 4.0), 29% of variance. Year by year the alpha
  averages +1.3% (from -6.1% in 2023 to +8.8% in 2010): most of the static alpha is the
  exposures moving across years (equity beta 0.24-0.85, rates -0.03-0.96), the risk
  weighting and trend at work. Overlays add +1.8% a year (book 13.7% vs core 11.9%), almost
  all residual: uncorrelated with these factors.

Usage:
    uv run python research/research_macro_exposure.py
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
from research_factor_exposure import factors, nw_ols  # noqa: E402

from quantzy.config import TRADING_DAYS  # noqa: E402
from quantzy.data import CachedReader, YFinanceReader  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

END = "2026-09-30"
WINDOWS = {"2008-09 .. 2026-09": (None, END), "train": (None, "2017-07-25"),
           "test": ("2017-07-26", END), "2022 on": ("2022-01-01", END)}
MACRO = ["US equity", "non-US - US", "rates", "credit", "dollar", "commodities", "gold",
         "short vol"]
STYLE = ["trend", "eq momentum", "value", "size", "quality", "low beta"]
TREND_SET = ["SPY", "EFA", "EEM", "IEF", "TLT", "GLD", "DBC", "UUP"]


def factor_panel(b, rf: pd.Series) -> pd.DataFrame:
    rd = CachedReader(YFinanceReader())
    tick = ["SPY", "EFA", "EEM", "IEF", "TLT", "LQD", "UUP", "DBC", "GLD", "^VIX"]
    px = rd.history(tick, start="2006-01-01")
    px = px.reindex(b.index).ffill()
    r = px.drop(columns="^VIX").pct_change(fill_method=None)
    ex = r.sub(rf, axis=0)
    f = pd.DataFrame(index=b.index)
    f["US equity"] = ex.SPY
    f["non-US - US"] = r.EFA - r.SPY
    f["rates"] = ex.IEF
    f["credit"] = r.LQD - r.IEF
    f["dollar"] = ex.UUP
    f["commodities"] = ex.DBC
    f["gold"] = ex.GLD
    f["short vol"] = -px["^VIX"].diff() / 100
    vol = ex[TREND_SET].rolling(60).std().shift(1) * np.sqrt(TRADING_DAYS)
    sign = np.sign(np.log(px[TREND_SET]).diff(252).shift(1))
    f["trend"] = (sign * ex[TREND_SET] * (0.10 / vol)).mean(axis=1)
    ff = factors()
    for name, col in (("eq momentum", "MOM"), ("value", "HML"), ("size", "SMB"),
                      ("quality", "QMJ"), ("low beta", "BAB")):
        f[name] = ff[col].reindex(b.index)
    return f


def attribution(y: pd.Series, F: pd.DataFrame) -> pd.DataFrame:
    d = pd.concat([y.rename("y"), F], axis=1).dropna()
    fit = nw_ols(d.y, d[F.columns], lags=10)
    beta = fit.loc[list(F.columns), "coef"]
    cov = d[F.columns].apply(lambda c: np.cov(c, d.y)[0, 1])
    out = pd.DataFrame({
        "beta": beta, "t": fit.loc[list(F.columns), "t"],
        "ret contrib %/yr": beta * d[F.columns].mean() * TRADING_DAYS * 100,
        "risk share %": beta * cov / d.y.var() * 100,
    })
    resid = d.y - d[F.columns] @ beta
    out.loc["alpha (residual)", ["ret contrib %/yr", "t"]] = (
        fit.loc["alpha", "coef"] * 100, fit.loc["alpha", "t"])  # nw_ols annualizes alpha
    out.loc["alpha (residual)", "risk share %"] = resid.var() / d.y.var() * 100
    out.loc["total", "ret contrib %/yr"] = d.y.mean() * TRADING_DAYS * 100
    out.attrs["n"] = len(d)
    out.attrs["r2"] = 1 - resid.var() / d.y.var()
    out.attrs["vol"] = d.y.std() * np.sqrt(TRADING_DAYS)
    return out


def main() -> None:
    pd.set_option("display.width", 200)
    b = core.load()
    r_core, w, *_ = run("strategy")
    book = with_overlays(r_core, b, w)
    rf = tbill_returns(b, book.index)
    y_book, y_core = book - rf, r_core - rf
    F = factor_panel(b, rf)
    fmt = {"beta": "{:+.3f}".format, "t": "{:+.1f}".format,
           "ret contrib %/yr": "{:+.2f}".format, "risk share %": "{:.1f}".format}

    avg = w.loc[:END].mean()
    cls = {c: avg.reindex(ts).sum() for c, ts in core.CLASSES.items()}
    print("Average weights (share of NAV): " + ", ".join(f"{c} {v:.0%}" for c, v in cls.items())
          + f", cash {avg.get(core.CASH, 0):.0%}")

    for label, y in (("BOOK", y_book), ("CORE only", y_core)):
        for model, cols in (("macro", MACRO), ("macro + style", MACRO + STYLE)):
            for wname, (a, z) in WINDOWS.items():
                if label == "CORE only" and wname != "2008-09 .. 2026-09":
                    continue
                if model == "macro" and wname != "2008-09 .. 2026-09":
                    continue
                t = attribution(y.loc[a:z], F.loc[a:z, cols])
                print(f"\n== {label}, {model}, {wname}: R2 {t.attrs['r2']:.2f}, vol "
                      f"{t.attrs['vol']:.1%}, n {t.attrs['n']}")
                print(t.to_string(formatters=fmt, na_rep=""))

    print("\n== BOOK, macro model betas by calendar year")
    rows = {}
    for yr in range(2009, 2027):
        sl = slice(f"{yr}-01-01", f"{yr}-12-31")
        d = pd.concat([y_book.loc[sl].rename("y"), F.loc[sl, MACRO]], axis=1).dropna()
        if len(d) < 100:
            continue
        fit = nw_ols(d.y, d[MACRO], lags=10)
        rows[yr] = {**fit.loc[MACRO, "coef"].to_dict(),
                    "alpha %": fit.loc["alpha", "coef"] * 100, "R2": fit.loc["R2", "coef"]}
    print(pd.DataFrame(rows).T.round(2).to_string())


if __name__ == "__main__":
    main()
