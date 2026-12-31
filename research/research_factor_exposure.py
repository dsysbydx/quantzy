"""Factor exposure: is the book already low-beta, anti-value, momentum? A diagnostic.

Asked 2026-12-20, before designing a low-beta or value tilt: regress the book's daily
returns over T-bills on the standard equity factors, to see what it already holds. No
adoption decision rests on it.

Factors (daily, US equities, long-short, already over T-bills where they are not spreads):
  Mkt-RF, SMB, HML, RMW, CMA   Fama-French five factors (Ken French data library)
  MOM                          French momentum (prior 250 to 21 days)
  BAB                          AQR Betting Against Beta (USA): levered low beta minus
                               de-levered high beta, beta-neutral by construction
  QMJ                          AQR Quality Minus Junk (USA), to 2026-09-30
  HML_DEVIL                    AQR's "timely" value (current prices), as a check on HML
Files under ``.cache/factors``: the French zips unpacked as published; the AQR workbooks'
USA columns written once to ``aqr_usa_daily.csv`` (needs ``openpyxl``, not a project
dependency: ``uv run --with openpyxl``). Downloaded 2026-12-20.

Series regressed (actual prices; overlays as saved):
  book       core plus overlays, over the T-bill
  core       the optimizer's book alone, over the T-bill
  equity     the equity sleeve alone: sum over the 12 equity ETFs of weight x (return - T-bill)
  baseline   priors-only book (no trend, EWMAC, VRP, dollar value), core, over the T-bill
Models: CAPM; FF5 + MOM; AQR-style (Mkt, SMB, HML, MOM, BAB, QMJ); and for the book the
AQR-style model plus the non-equity sleeves' own returns (IEF, TLT, GLD, DBC, UUP over the
T-bill) as controls, so the equity loadings are not picking up bonds or commodities.
OLS on daily returns, Newey-West t with 10 lags; alpha annualized (x 252). Window
2008-09-10 .. 2026-09-30 (QMJ's last date); also train, test and 2022 on.

**Result (2026-12-20, data to 2026-09-30).** Read the equity sleeve, and the book with the
non-equity sleeves as controls: without them, bonds and gold load on BAB and QMJ.

* Low beta: already there, mostly as low *dollar* beta. The equity sleeve averages 71% of
  NAV with a market beta of 0.43, i.e. ~0.6 per dollar held (staples, health care,
  utilities). Beyond that, BAB +0.04 (t 1.0) full, +0.10 (t 4.8) in train, 0 in test,
  +0.16 (t 6.1) since 2022. The priors alone give it (baseline BAB +0.12, t 4.9): equal
  Sharpe priors plus mean-variance lever the low-vol sectors.
* Value: mildly long, not short (HML +0.08, t 4.8; AQR's timely HML +0.12, t 9.0), rising
  to +0.14 in test and +0.19 (t 10.4) since 2022: the energy concentration reads as value.
* Momentum: +0.09 (t 9.8), from trend and EWMAC (baseline 0.00).
* Quality: none overall, but junk since 2022 (QMJ -0.13, t -6.1 on the equity sleeve).
* Alpha: the book's, net of the factors and its own non-equity sleeves, +5.6% a year
  (t 4.1), but +1.5% (t 0.6) since 2022. The equity sleeve's is +2.2% (t 1.6): it is mostly
  market, value, momentum and low beta (R2 0.74); the book's edge is in the allocation across
  classes.
* In this window BAB earned 0.44 Sharpe (0.19 in test, -0.15 since 2022) and HML -0.07.
  A low-beta tilt would double what the book holds, in the factor's weak era; a value tilt
  would add to the energy bet. The factor the book is short since 2022 and that moves
  against it (correlation -0.33, -0.21 for RMW) is quality, the candidate for a sleeve.

Usage:
    uv run python research/research_factor_exposure.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import LOADERS, run, tbill_returns, with_overlays  # noqa: E402

from quantzy.strategies import core_multiasset as core  # noqa: E402

FDIR = ROOT / ".cache" / "factors"
START, END, SPLIT = "2008-09-10", "2026-09-30", "2017-07-26"
PERIODS = [("full", START, END), ("train", START, "2017-07-25"), ("test", SPLIT, END),
           ("2022 on", "2022-01-01", END)]
MODELS = {
    "CAPM": ["Mkt-RF"],
    "FF5+MOM": ["Mkt-RF", "SMB", "HML", "RMW", "CMA", "MOM"],
    "AQR": ["Mkt-RF", "SMB", "HML", "MOM", "BAB", "QMJ"],
    "AQR, devil HML": ["Mkt-RF", "SMB", "HML_DEVIL", "MOM", "BAB", "QMJ"],
}
CONTROLS = ["IEF", "TLT", "GLD", "DBC", "UUP"]


def french(name: str) -> pd.DataFrame:
    path = FDIR / name
    lines = path.read_text().splitlines()
    head = next(i for i, ln in enumerate(lines) if ln.startswith(","))
    rows = []
    for ln in lines[head + 1:]:
        parts = [p.strip() for p in ln.split(",")]
        if not parts[0].isdigit() or len(parts[0]) != 8:
            break
        rows.append(parts)
    cols = ["date", *[c.strip() for c in lines[head].split(",")[1:]]]
    df = pd.DataFrame(rows, columns=cols).set_index("date")
    df.index = pd.to_datetime(df.index, format="%Y%m%d")
    return df.astype(float) / 100.0


def factors() -> pd.DataFrame:
    ff = french("F-F_Research_Data_5_Factors_2x3_daily.csv")
    mom = french("F-F_Momentum_Factor_daily.csv")
    mom.columns = ["MOM"]
    aqr = pd.read_csv(FDIR / "aqr_usa_daily.csv", index_col=0, parse_dates=True)
    return pd.concat([ff.drop(columns="RF"), mom, aqr], axis=1)


def nw_ols(y: pd.Series, X: pd.DataFrame, lags: int = 10) -> pd.DataFrame:
    d = pd.concat([y.rename("y"), X], axis=1).dropna()
    yv, Xv = d["y"].to_numpy(), np.column_stack([np.ones(len(d)), d[X.columns].to_numpy()])
    XtX_inv = np.linalg.inv(Xv.T @ Xv)
    b = XtX_inv @ Xv.T @ yv
    e = yv - Xv @ b
    u = Xv * e[:, None]
    S = u.T @ u
    for k in range(1, lags + 1):
        g = u[k:].T @ u[:-k]
        S += (1 - k / (lags + 1)) * (g + g.T)
    se = np.sqrt(np.diag(XtX_inv @ S @ XtX_inv))
    r2 = 1 - (e @ e) / ((yv - yv.mean()) @ (yv - yv.mean()))
    out = pd.DataFrame({"coef": b, "t": b / se}, index=["alpha", *X.columns])
    out.loc["alpha", "coef"] *= 252
    out.loc["R2", "coef"] = r2
    out.loc["n", "coef"] = len(d)
    return out


def table(y: pd.Series, F: pd.DataFrame, cols, start=START, end=END) -> pd.Series:
    res = nw_ols(y.loc[start:end], F.loc[start:end, cols])
    cell = {}
    for k in ["alpha", *cols]:
        c, t = res.loc[k, "coef"], res.loc[k, "t"]
        cell[k] = f"{c:+.2%} ({t:+.1f})" if k == "alpha" else f"{c:+.3f} ({t:+.1f})"
    cell["R2"] = f"{res.loc['R2', 'coef']:.2f}"
    return pd.Series(cell)


def main() -> None:
    pd.set_option("display.width", 250)
    pd.set_option("display.max_columns", 30)
    b = LOADERS["actual"]()
    r_core, w, *_ = run("strategy", "actual")
    r_base, *_ = run("baseline", "actual")
    rf = tbill_returns(b, r_core.index)
    px = b.prices.pct_change(fill_method=None).reindex(r_core.index)
    w = w.reindex(r_core.index).fillna(0.0)
    ys = {
        "book": with_overlays(r_core, b, w) - rf,
        "core": r_core - rf,
        "equity": (w[core.EQUITY] * px[core.EQUITY].sub(rf, axis=0)).sum(axis=1),
        "baseline": r_base.reindex(r_core.index).fillna(0.0) - rf,
    }
    F = factors().reindex(r_core.index)
    ctrl = px[CONTROLS].sub(rf, axis=0)
    FC = pd.concat([F, ctrl], axis=1)

    print(f"average weights {START} .. {END}: equity {w.loc[START:END, core.EQUITY].sum(axis=1).mean():.2f}, "
          f"gross {w.loc[START:END, core.RISKY].sum(axis=1).mean():.2f}")
    for model, cols in MODELS.items():
        print(f"\n== {model}, {START} .. {END}  (coef, Newey-West t)")
        print(pd.DataFrame({k: table(y, F, cols) for k, y in ys.items()}).to_string())
    cols = [*MODELS["AQR"], *CONTROLS]
    print("\n== AQR + non-equity sleeves as controls (book)")
    print(pd.DataFrame({p: table(ys["book"], FC, cols, a, z) for p, a, z in PERIODS}).to_string())
    print("\n== AQR model by period: equity sleeve")
    print(pd.DataFrame({p: table(ys["equity"], F, MODELS["AQR"], a, z) for p, a, z in PERIODS}).to_string())
    print("\n== factor Sharpe by period (for context)")
    fs = {p: F.loc[a:z, ["Mkt-RF", "SMB", "HML", "HML_DEVIL", "RMW", "CMA", "MOM", "BAB", "QMJ"]]
          .pipe(lambda x: x.mean() / x.std() * np.sqrt(252)) for p, a, z in PERIODS}
    print(pd.DataFrame(fs).round(2).to_string())
    print("\n== correlation of the book with each factor, full")
    print(F.loc[START:END].corrwith(ys["book"].loc[START:END]).round(2).to_string())


if __name__ == "__main__":
    main()
