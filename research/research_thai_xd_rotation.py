"""SET50 pre-XD rotation as a strategy: hold each stock from XD-10 to XD-1, T-bills otherwise.

Asked 2027-01-02, after ``research_thai_xd_event`` (a +1.18% run-up over days -20 .. -1
against TDEX, almost all in the last ~10 days, t 4.5; no sell-off after). The question now
is absolute: rotating capital through the stocks in their pre-XD windows all year, what
return, vol and Sharpe over Thai T-bills does it earn, net of costs?

Data: as the event study (Yahoo; today's SET50, so survivorship; 2008 on), in THB. Thai
T-bill: IMF IFS monthly 3-month T-bill yield for Thailand (``FITB_PA`` via DBnomics), to
2025-07, held at its last value after.

**Fixed before running (2027-01-02).** N = 10 was read off the event study's profile, so
it is in-sample; 5 and 20 are reported beside it.
* A stock is held on its trading days XD-N .. XD-1 (bought at the close of XD-N-1, sold
  at the close of XD-1: it never collects the dividend). XD dates are announced ahead (the
  final wave's weeks ahead; the interim's with the Q2 results, about two weeks ahead, so at
  N 10-20 partly not yet known: a look-ahead caveat for the interim events).
* Primary: equal weight across the stocks in their window, fully invested when there is at
  least one, T-bills when none; 0.25% of each trade each way (commission plus VAT plus half
  spread for SET50 names); daily total return ``(P_t + D_t) / P_t-1 - 1`` on held days.
* Beside it: N 5 and 20; "through XD" (also held on the XD day, the dividend taxed 10%);
  "slots" (1/10 of capital per position, at most 100% invested, the rest in T-bills); gross.
  Benchmarks: TDEX buy and hold; the 50 stocks equal weight, rebalanced daily, gross.
* Report: annual return (arithmetic and CAGR), vol, Sharpe over T-bills, max drawdown,
  share of days invested, average positions, turnover a year, cost a year; by half
  (2008-2016, 2017-2026) and by year. A standalone diagnostic: not a book candidate.

**Result (2027-01-02): a large gross timing edge that costs eat: net Sharpe 0.68 over
2008-2026, but 0.20 since 2017, and no better than holding the same stocks.**

  2008-2026, THB, over Thai T-bills     ann ret   vol    Sharpe  max DD
  N10 sell XD-1, net (primary)          +14.6%   19.1%   0.68    -42.8%
  N10 sell XD-1, gross                  +26.3%   19.0%   1.29    -28.8%
  N20 net / N10 through XD net          +20.7% / +16.5%  0.89 / 0.76
  N10 slots 1/10 net                    +7.8%    8.3%    0.73    -15.7%
  TDEX buy and hold                     +7.2%    18.6%   0.29    -58.3%
  the 50 stocks equal weight (gross)    +15.0%   18.5%   0.72    -57.9%

* Costs dominate: invested 62% of days in ~4.3 stocks, turnover 47x a year, 11.7% a year at
  0.25% a side (SET ticks are coarse, so 0.25% may be optimistic).
* Survivorship flatters everything: today's SET50 held equal weight earned Sharpe 0.72
  against TDEX's 0.29. Regressed on those same stocks, the timing alpha is +17.7% a year
  gross (t 4.7) but +6.0% net (t 1.6): 2008-2016 +14.5% net (t 2.5), 2017-2026 -1.1% (t -0.2).
* 2017-2026: net Sharpe 0.20 (gross 0.89), below TDEX's 0.30; N20 0.40, slots 0.46. Losing
  years 2023-2025 (-18.2%, -1.0%, -5.7%).
* Not worth trading as is: the edge after costs is gone since 2017. A version with far less
  turnover (fewer, higher-yield events, closing-auction fills) would have to show it back.

Usage:
    uv run python research/research_thai_xd_rotation.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "research"))

from research_thai_xd_event import BENCH, CACHE, SET50, load  # noqa: E402

DAYS, COST, TAX, SLOTS = 244, 0.0025, 0.10, 10


def panel() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Total returns, taxed-dividend returns and XD flags on the Thai trading calendar."""
    close, div = {}, {}
    for t in SET50:
        d = load(f"{t}.BK")
        d = d[d.Close > 0].loc["2007-06-01":]
        close[t], div[t] = d.Close, d.Dividends
    close, div = pd.DataFrame(close), pd.DataFrame(div).fillna(0.0)
    prev = close.ffill().shift(1)
    r = ((close + div) / prev - 1).where(close.notna())
    r_tax = ((close + (1 - TAX) * div) / prev - 1).where(close.notna())
    return r, r_tax, (div > 0)


def held(xd: pd.DataFrame, n: int, through: bool) -> pd.DataFrame:
    """1 on each stock's days XD-n .. XD-1 (and XD itself if ``through``), its own trading days."""
    out = pd.DataFrame(0.0, index=xd.index, columns=xd.columns)
    for t in xd:
        flags = xd[t].to_numpy()
        h = np.zeros(len(xd))
        for i in np.flatnonzero(flags):
            h[max(i - n, 0):i + (1 if through else 0)] = 1.0
        out[t] = h
    return out


def tbill(idx: pd.DatetimeIndex) -> pd.Series:
    s = pd.read_csv(CACHE / "th_tbill_imf.csv", index_col=0, parse_dates=True).iloc[:, 0]
    s = s.reindex(s.index.union(idx)).ffill().reindex(idx) / 100
    return s / DAYS


def strategy(r, r_tax, xd, rf, n=10, through=False, slots=False, cost=COST) -> pd.DataFrame:
    h = held(xd, n, through)
    h = h.where(r.notna(), 0.0)  # not held on a day the stock does not trade
    k = h.sum(axis=1)
    w = h.div(k.replace(0, np.nan), axis=0).fillna(0.0)
    if slots:
        w = h / np.maximum(k, SLOTS).to_numpy()[:, None]
    ret = r_tax if through else r
    gross = (w * ret.fillna(0.0)).sum(axis=1) + (1 - w.sum(axis=1)) * rf
    turn = w.diff().abs().sum(axis=1).fillna(w.abs().sum(axis=1))
    # positions are set at the prior close: today's weights earn today's returns
    net = gross - cost * turn
    return pd.DataFrame({"net": net, "gross": gross, "turn": turn, "k": k,
                         "invested": w.sum(axis=1)})


def stats(x: pd.Series, rf: pd.Series, s: pd.DataFrame | None = None) -> dict:
    x = x.dropna()
    e = x - rf.reindex(x.index)
    nav = (1 + x).cumprod()
    out = {"ann ret": x.mean() * DAYS, "CAGR": nav.iloc[-1] ** (DAYS / len(x)) - 1,
           "vol": x.std() * np.sqrt(DAYS), "Sharpe": e.mean() / e.std() * np.sqrt(DAYS),
           "max DD": (nav / nav.cummax() - 1).min()}
    if s is not None:
        s = s.loc[x.index]
        out |= {"invested days": (s.k > 0).mean(), "avg positions": s.k[s.k > 0].mean(),
                "turnover/yr": s.turn.mean() * DAYS, "cost/yr": s.turn.mean() * DAYS * COST}
    return out


def main() -> None:
    pd.set_option("display.width", 220)
    r, r_tax, xd = panel()
    r, r_tax, xd = r.loc["2008-01-01":], r_tax.loc["2008-01-01":], xd.loc["2008-01-01":]
    rf = tbill(r.index)
    tdex = load(BENCH)["Adj Close"].pct_change().reindex(r.index).fillna(0.0)
    ew = r.mean(axis=1).fillna(0.0)

    variants = {"N10 sell XD-1 (primary)": {}, "N5": {"n": 5}, "N20": {"n": 20},
                "N10 through XD": {"through": True}, "N10 slots 1/10": {"slots": True}}
    runs = {k: strategy(r, r_tax, xd, rf, **v) for k, v in variants.items()}
    pct, f2 = "{:+.1%}".format, "{:.2f}".format
    fmt = {"ann ret": pct, "CAGR": pct, "vol": "{:.1%}".format, "Sharpe": f2,
           "max DD": pct, "invested days": "{:.0%}".format, "avg positions": "{:.1f}".format,
           "turnover/yr": "{:.0f}x".format, "cost/yr": pct}
    for era, (a, z) in {"2008-2026": (None, None), "2008-2016": (None, "2016-12-31"),
                        "2017-2026": ("2017-01-01", None)}.items():
        rows = {}
        for k, s in runs.items():
            rows[k + " net"] = stats(s.net.loc[a:z], rf, s)
            if k.startswith("N10 sell"):
                rows[k + " gross"] = stats(s.gross.loc[a:z], rf)
        rows["TDEX buy and hold"] = stats(tdex.loc[a:z], rf)
        rows["SET50 equal weight"] = stats(ew.loc[a:z], rf)
        rows["Thai T-bill"] = {"ann ret": rf.loc[a:z].mean() * DAYS}
        print(f"\n== {era}")
        print(pd.DataFrame(rows).T.to_string(formatters=fmt, na_rep=""))

    p = runs["N10 sell XD-1 (primary)"]
    yr = pd.DataFrame({"primary net": (1 + p.net).groupby(p.index.year).prod() - 1,
                       "TDEX": (1 + tdex).groupby(tdex.index.year).prod() - 1,
                       "T-bill": (1 + rf).groupby(rf.index.year).prod() - 1,
                       "invested": p.invested.groupby(p.index.year).mean()})
    print("\nBy year (primary):")
    print(yr.T.to_string(float_format="{:+.1%}".format))
    print("\nTiming alpha: excess return regressed on the same 50 stocks held equal weight"
          " (removes their survivor drift), OLS")
    for era, (a0, z0) in {"2008-2026": (None, None), "2008-2016": (None, "2016-12-31"),
                          "2017-2026": ("2017-01-01", None)}.items():
        cells = []
        for k in ("gross", "net"):
            y, x = (p[k] - rf).loc[a0:z0], (ew - rf).loc[a0:z0]
            X = np.column_stack([np.ones(len(x)), x])
            coef, *_ = np.linalg.lstsq(X, y, rcond=None)
            e = y - X @ coef
            se = np.sqrt(np.diag(np.linalg.inv(X.T @ X)) * e.var())
            cells.append(f"{k} alpha {coef[0] * DAYS:+.1%}/yr (t {coef[0] / se[0]:+.1f}), "
                         f"beta {coef[1]:.2f}")
        print(f"   {era}: " + "; ".join(cells))
    c = pd.concat([p.net - rf, tdex - rf], axis=1).dropna().corr().iloc[0, 1]
    print(f"\nDaily correlation of the primary's excess return with TDEX's: {c:+.2f}")


if __name__ == "__main__":
    main()
