"""Factor momentum: does timing equity factors on their own past return beat holding them all?

Asked 2026-12-24 (from a factor-ETF performance screen): factors can lag for a decade, so
should a factor book follow each factor's momentum instead of holding a fixed mix?
Literature: time-series factor momentum (Gupta and Kelly 2019; Ehsani and Linnainmaa 2022)
on long-short academic factors. Two parts.

**A. Academic factors, 1963-07 .. 2026-09 (QMJ's last month).** SMB, HML, RMW, CMA (French),
MOM (French), BAB and QMJ (AQR, USA), monthly from the daily files in ``.cache/factors``
(see ``research_factor_exposure``). Paper portfolios, gross of costs; turnover reported.
Each factor sized ``1 / vol``, vol its trailing 252-day daily vol at the month-end before
the holding month. Signal: the factor's own trailing L-month return through that month-end.
  static   every factor at equal risk, always (the baseline)
  ts_sign  +1 / -1 on the sign of the signal (long/short each factor)
  ts_on    1 if the signal > 0, else 0 (hold a factor only while it is working)
  xs_top   the top half of factors by signal, ranked across factors (cross-sectional)
L = 12 is the candidate; 1 and 6 are reported checks.

**B. Factor ETFs, 2014-08 .. latest.** IWD, IWF, MTUM, USMV, VYM, IJR, QUAL, each as a
spread ``r - beta x r_SPY`` (beta from 252 days through the day before), so a factor bet
and not market beta; the same four rules on the spreads, net of 10 bp per unit of weight
traded (both legs). Also each spread's monthly correlation with its academic factor.

**Fixed before running (2026-12-24).** Timing counts as worth pursuing only if a 12-month
rule (ts_sign or ts_on) has alpha against ``static`` with Newey-West t >= 2 over the full
period and positive alpha in each of 1964-1990, 1991-2007 and 2008-2026. Part B is
descriptive (12 years cannot settle it): timed against static net Sharpe since 2014-08.
Also reported, for "getting stuck": the longest time under water (months below a prior peak).

**Result (2026-12-24, factors to 2026-09, ETFs to 2026-12): factor momentum is real on the
academic factors and passes the bar gross; on factor ETFs there is nothing to time.**

* 12-month time-series momentum: alpha against ``static`` +4.0% a year at 10% vol, t 2.72;
  positive in every period (1964-90 t 0.75, 1991-2007 t 1.44, 2008-26 t 2.54, 2017-07 on t
  2.00). ts_on is exactly half static plus half ts_sign, so it has the same alpha t.
* It helps most where the static mix failed. Static Sharpe 1.92 (1964-90), 1.41, 0.54
  (2008-26), -0.02 since 2017-07: the factors have decayed since publication. ts_on: 1.72 /
  1.44 / 0.76 / 0.38; ts_sign 1.28 / 1.02 / 0.67 / 0.57. Over the full period ts_on ties
  static (1.39 vs 1.38) and ts_sign is lower (1.05): timing adds a return stream, it does not
  replace the diversified mix.
* "Getting stuck": the static mix's longest spell under water is 45 months (2008-26); ts_on
  is also 45, ts_sign 22-27. Per factor, on/off raises Sharpe for 6 of 7 (not MOM, 0.52 ->
  0.45) and cuts SMB's 518 months under water to 186, RMW's 139 to 72; MOM, CMA, QMJ barely
  change. Diversifying across factors shortens the dry spells more than timing does.
* Costs: timing trades 4-6 units of notional a year against static's ~1.4. Break-even is
  ~90 bp per unit traded (ts_sign / ts_on, full period; 36-40 bp in 1964-90). For a liquid
  long-short stock book that is likely survivable; for paper factors with small-cap legs
  (SMB, HML) it is not certain. 1-month momentum is stronger (alpha t 4.85) but trades
  12-24x static: costs decide it.
* xs_top (rank factors against each other) is weaker: t 2.68 overall but 0.95 since 2017.
* ETFs (beta-hedged spreads vs SPY, 2014-08 on, net): static Sharpe -0.04, ts_sign -0.01,
  ts_on -0.02, xs_top 0.00; no alpha (t -0.03 to 0.13). Each spread alone since 2014: IJR
  -0.38, IWD -0.29, VYM -0.06, QUAL 0.01, MTUM 0.10, IWF 0.17, USMV 0.19. Correlation with
  the academic factor: IJR 0.93, IWD / IWF / VYM ~0.75, MTUM 0.67, USMV 0.52, QUAL 0.26.
  Long-only, cap-weighted ETFs hold only part of a factor, and those parts paid nothing over
  this window; there is no trend in them to follow.

Not adopted (no vehicle): the effect needs long-short factor portfolios (a stock book, or
factor futures / swaps), as with QMJ in ``research_quality``.

Usage:
    uv run python research/research_factor_momentum.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "research"))

from research_factor_exposure import factors  # noqa: E402

from quantzy.data import CachedReader, YFinanceReader  # noqa: E402

FACTORS = ["SMB", "HML", "RMW", "CMA", "MOM", "BAB", "QMJ"]
A_START, A_END = "1963-07-01", "2026-09-30"
PERIODS = [("full", None, None), ("1964-1990", None, "1990-12-31"),
           ("1991-2007", "1991-01-01", "2007-12-31"), ("2008-2026", "2008-01-01", None),
           ("2017-07 on", "2017-07-01", None)]
ETFS = {"IWD": "HML", "IWF": "-HML", "MTUM": "MOM", "USMV": "BAB", "VYM": "HML",
        "IJR": "SMB", "QUAL": "QMJ"}
B_START, ETF_COST = "2014-08-01", 0.0010
LOOKBACKS = (12, 1, 6)


def monthly(daily: pd.DataFrame) -> pd.DataFrame:
    return (1 + daily).resample("ME").prod(min_count=1) - 1


def month_end_vol(daily: pd.DataFrame) -> pd.DataFrame:
    vol = daily.rolling(252, min_periods=200).std() * np.sqrt(252)
    return vol.resample("ME").last()


def weights(rule: str, sig: pd.DataFrame, vol: pd.DataFrame) -> pd.DataFrame:
    """Weights decided at month-end t (held in month t+1)."""
    inv = 1.0 / vol
    if rule == "static":
        pos = sig.notna().astype(float)
    elif rule == "ts_sign":
        pos = np.sign(sig)
    elif rule == "ts_on":
        pos = (sig > 0).astype(float)
    elif rule == "xs_top":
        rank = sig.rank(axis=1, pct=True)
        pos = (rank > 0.5).astype(float)
    else:
        raise ValueError(rule)
    w = (pos * inv).where(sig.notna() & vol.notna())
    n = w.notna().sum(axis=1).replace(0, np.nan)
    return w.div(n, axis=0).fillna(0.0)


def book(r_m: pd.DataFrame, w: pd.DataFrame, cost: float = 0.0) -> pd.Series:
    held = w.shift(1)
    gross = (held * r_m).sum(axis=1, min_count=1)
    turn = held.diff().abs().sum(axis=1)
    return (gross - cost * turn).dropna(), turn


def scale(r: pd.Series, target: float = 0.10) -> pd.Series:
    return r * target / (r.std() * np.sqrt(12))


def nw_alpha(y: pd.Series, x: pd.Series, lags: int = 3) -> tuple[float, float]:
    d = pd.concat([y, x], axis=1).dropna()
    Y, X = d.iloc[:, 0].values, np.column_stack([np.ones(len(d)), d.iloc[:, 1].values])
    b = np.linalg.lstsq(X, Y, rcond=None)[0]
    e = Y - X @ b
    xe = X * e[:, None]
    S = xe.T @ xe
    for k in range(1, lags + 1):
        g = xe[k:].T @ xe[:-k]
        S += (1 - k / (lags + 1)) * (g + g.T)
    XtX = np.linalg.inv(X.T @ X)
    cov = XtX @ S @ XtX
    return b[0] * 12, b[0] / np.sqrt(cov[0, 0])


def underwater(r: pd.Series) -> int:
    wealth = (1 + r).cumprod()
    under = wealth < wealth.cummax()
    run = best = 0
    for u in under:
        run = run + 1 if u else 0
        best = max(best, run)
    return best


def sharpe(r: pd.Series) -> float:
    return r.mean() / r.std() * np.sqrt(12) if len(r) > 12 else np.nan


def window(r: pd.Series, a, b) -> pd.Series:
    return r.loc[a:b]


def report(books: dict[str, pd.Series], turns: dict[str, pd.Series], base: str = "static"):
    rows = []
    for name, r in books.items():
        for per, a, b in PERIODS:
            x = window(r, a, b)
            if len(x) < 24:
                continue
            al, t = nw_alpha(scale(x), scale(window(books[base], a, b))) if name != base \
                else (np.nan, np.nan)
            k = 0.10 / (x.std() * np.sqrt(12))
            turn = turns[name].loc[x.index].mean() * 12 * k
            kb = 0.10 / (window(books[base], a, b).std() * np.sqrt(12))
            extra = turn - turns[base].loc[x.index].mean() * 12 * kb
            rows.append({"book": name, "period": per, "sharpe": sharpe(x), "alpha%": al * 100,
                         "alpha_t": t, "underwater_m": underwater(scale(x)),
                         "turn/yr": turn,
                         "breakeven_bp": al / extra * 1e4 if name != base and extra > 0
                         else np.nan})
    return pd.DataFrame(rows)


def part_a() -> pd.DataFrame:
    d = factors()[FACTORS].loc[A_START:A_END]
    r_m, vol = monthly(d), month_end_vol(d)
    out = []
    for L in LOOKBACKS:
        sig = (1 + r_m).rolling(L).apply(np.prod, raw=True) - 1
        books, turns = {}, {}
        for rule in ("static", "ts_sign", "ts_on", "xs_top"):
            books[rule], turns[rule] = book(r_m, weights(rule, sig, vol))
        start = max(b.index[0] for b in books.values())
        books = {k: v.loc[start:] for k, v in books.items()}
        rep = report(books, turns)
        rep.insert(0, "L", L)
        out.append(rep)
    # per factor: stuck time alone vs timed on/off, 12 months
    sig = (1 + r_m).rolling(12).apply(np.prod, raw=True) - 1
    per = []
    for f in FACTORS:
        raw = r_m[f].loc[sig[f].dropna().index[0]:].iloc[1:]
        on = (r_m[f] * (sig[f].shift(1) > 0)).loc[raw.index]
        per.append({"factor": f, "sharpe": sharpe(raw), "sharpe_on": sharpe(on),
                    "underwater_m": underwater(raw), "underwater_on_m": underwater(on),
                    "time_on": float((sig[f].shift(1) > 0).loc[raw.index].mean()),
                    "autocorr_12m->1m": float(pd.concat([sig[f].shift(1), r_m[f]], axis=1)
                                               .dropna().corr().iloc[0, 1])})
    return pd.concat(out), pd.DataFrame(per)


def part_b():
    tick = list(ETFS) + ["SPY"]
    px = CachedReader(YFinanceReader()).history(tick, start="2012-01-01")
    rd = px.pct_change()
    beta = (rd.rolling(252, min_periods=200).cov(rd["SPY"])
            .div(rd["SPY"].rolling(252, min_periods=200).var(), axis=0)).shift(1)
    spread = (rd[list(ETFS)] - beta[list(ETFS)].mul(rd["SPY"], axis=0)).dropna(how="all")
    r_m, vol = monthly(spread), month_end_vol(spread)
    fac = monthly(factors()[FACTORS])
    corr = {}
    for e, f in ETFS.items():
        sgn = -1 if f.startswith("-") else 1
        x = pd.concat([r_m[e], sgn * fac[f.lstrip("-")]], axis=1, sort=True).dropna()
        corr[e] = (f, x.corr().iloc[0, 1], len(x))
    sig = (1 + r_m).rolling(12).apply(np.prod, raw=True) - 1
    books, turns = {}, {}
    for rule in ("static", "ts_sign", "ts_on", "xs_top"):
        r, t = book(r_m, weights(rule, sig, vol), cost=ETF_COST)
        books[rule], turns[rule] = r.loc[B_START:], t.loc[B_START:]
    rows = [{"book": k, "net_sharpe": sharpe(v), "underwater_m": underwater(scale(v)),
             "alpha_t": nw_alpha(scale(v), scale(books["static"]))[1] if k != "static" else np.nan}
            for k, v in books.items()]
    single = pd.DataFrame({e: {"sharpe": sharpe(r_m[e].loc[B_START:]),
                               "cum%": ((1 + r_m[e].loc[B_START:]).prod() - 1) * 100}
                           for e in ETFS}).T
    return pd.DataFrame(rows), corr, single, r_m.index[-1]


def main() -> None:
    pd.set_option("display.width", 200, "display.precision", 3)
    a, per = part_a()
    print("== A. Academic factors, monthly, gross ==")
    print(a.to_string(index=False))
    print("\n== A. Per factor, 12-month on/off ==")
    print(per.to_string(index=False))
    b, corr, single, last = part_b()
    print(f"\n== B. Factor ETF spreads (beta-hedged vs SPY), {B_START} .. {last:%Y-%m}, net ==")
    print(b.to_string(index=False))
    print("\nETF spread alone:")
    print(single.to_string())
    print("\nMonthly corr of ETF spread with its academic factor (to 2026-09):")
    for e, (f, c, n) in corr.items():
        print(f"  {e:5s} vs {f:5s} {c:+.2f}  ({n} months)")


if __name__ == "__main__":
    main()
