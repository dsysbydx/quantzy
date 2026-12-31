"""Forced flows: Russell reconstitution (IWM) and vol-control deleveraging (S&P 500).

IDEAS #13: the mechanisms that have paid lately are forced flows (Treasury month-end,
pension rebalancing, the 10- / 30-year auction concession). Two still untested:

**A. Russell reconstitution.** Index funds trade the Russell 2000's annual change at the
close of reconstitution day: the last Friday of June, or the Friday before when that falls
on the 29th or 30th (the rule as applied in 2018 and 2023; FTSE Russell moved to
semi-annual reconstitution from 2026; only the June events are used). IWM from 2000-05:
26 events, 2000-2025. Event study only: IWM and IWM - SPY over days -10..-6, -5..-1, 0
(the reconstitution close), +1..+5, +6..+10, per-event returns, t across events, in
2000-2012 and 2013-2025. A window counts if |t| >= 2 overall with the same sign in both
halves; an overlay would be a later study. Low power, said in advance.

**B. Vol-control deleveraging.** Funds that target a fixed vol (S&P 500 Daily Risk Control
indices, variable-annuity managed-vol funds, vol-target CTAs and risk parity) set equity
exposure ``e_t = min(1.5, 0.10 / sigma_t)``, ``sigma_t`` the larger of two EWMA vols of the
index (decay 0.94 and 0.97, annualized; the S&P risk-control method), and trade the change
at the next close. Their flow is known a day ahead: ``f_t = e_t - e_{t-1}`` from closes
through ``t``, traded at ``t + 1``. Standardized by its trailing 1260-day sd (causal),
clipped at +/-3: ``z_t``.

  1. Does ``z_t`` predict the S&P 500's return on ``t + 1`` (over its 60-day vol), in the
     flow's direction, beyond the day's own return and the last 5 days' (short-term
     reversal), the controls? OLS, Newey-West t (5 lags), ``^GSPC`` 1957 on. The mechanism
     predicts nothing before such funds were large: 1957-1992 is the placebo; 1993-2007,
     2008-2017 (train), 2017-2026 (test) the live periods. Reported: days ``t+2 .. t+6``
     (does the pressure reverse?).
  2. Overlay on the book: SPY weight ``0.25 x clip(z_t / 2, -1, 1)`` from close ``t`` to
     ``t + 1``, 1 bp each way, over cash (the pension overlay's size and form).

**Fixed before running (2026-12-20).** Rule B: (1) the coefficient on ``z_t`` positive with
NW t >= 2 over 2008-09 .. 2026, positive in train and in test, and not significant in the
1957-1992 placebo (|t| < 1.5); (2) the book plus overlay: Sharpe over T-bills at least +0.02,
train and test not lower, and the interleaved check (``research/README.md``) passed. Proxy
history not run (a sanity check, never a rule).

**Result (2026-12-20, data to 2026-12-18): both fail; IDEAS #13 closes.**

* A. Russell reconstitution, 26 June events: no window counts. The largest is IWM - SPY on
  the reconstitution day itself, +0.36% (t 1.8) in 2000-12 and -0.03% (t -0.2) in 2013-25:
  if there was a close-day effect, it is gone. IWM after the event +0.51% / +0.63% over
  days +1..+5 / +6..+10 (t 0.8 / 1.1), the market's drift.
* B1. The vol-control flow does not predict the next day's S&P 500 return: 2008-26 coef
  +0.026 (t 0.8), train t 0.8, test t 0.4; the 1957-92 placebo (t 1.1) is as large as the
  live period, and 1993-2007 has the wrong sign. No reversal over days 2-6 either. By
  bucket since 2008-09 the next day is +17.7 bp after a deleveraging day of z -1..-2, the
  opposite of the pressure story: the day after a vol spike is the rebound, not more
  selling. Either the funds spread their trades, or the flow is absorbed at the close.
* B2. The overlay alone: Sharpe -0.05, in the market 99% of days; the book 1.205 against
  1.217 (train 1.353 / 1.380, test 1.207 / 1.216); paired blocks t -0.39. Fails.

Usage:
    uv run python research/research_forced_flows.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))
sys.path.insert(0, str(ROOT / "research"))

from export import LOADERS, run, tbill_returns, with_overlays  # noqa: E402
from research_factor_exposure import nw_ols  # noqa: E402

from quantzy.data import CachedReader, YFinanceReader  # noqa: E402
from quantzy.metrics import sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402

SPLIT, START, TRAIN_END, TEST_END = "2017-07-26", "2008-09-10", "2017-07-25", "2026-10-30"
SIZE, CAP_Z, COST_BPS, TARGET, MAX_E = 0.25, 2.0, 1.0, 0.10, 1.5
WINDOWS = {"-10..-6": (-10, -6), "-5..-1": (-5, -1), "0": (0, 0), "+1..+5": (1, 5),
           "+6..+10": (6, 10)}


# ---- A. Russell reconstitution ---------------------------------------------------------

def recon_days(years, cal: pd.DatetimeIndex) -> list[pd.Timestamp]:
    out = []
    for y in years:
        june = pd.date_range(f"{y}-06-01", f"{y}-06-30")
        fri = june[june.weekday == 4][-1]
        if fri.day >= 29:
            fri -= pd.Timedelta(days=7)
        day = cal[cal <= fri][-1]  # a holiday Friday: the trading day before
        out.append(day)
    return out


def part_a(px: pd.DataFrame) -> None:
    r = px[["IWM", "SPY"]].pct_change()
    r["IWM-SPY"] = r["IWM"] - r["SPY"]
    cal = r.dropna().index
    days = recon_days(range(2000, 2026), cal)
    print("== A. Russell reconstitution days:", ", ".join(d.strftime("%m-%d") for d in days[-8:]),
          f"(last 8 of {len(days)})")
    rows = {}
    for d in days:
        i = cal.get_loc(d)
        rows[d.year] = {(s, w): (1 + r[s].loc[cal[i + a]:cal[i + b]]).prod() - 1
                        for w, (a, b) in WINDOWS.items() for s in ("IWM", "IWM-SPY")}
    ev = pd.DataFrame(rows).T
    out = {}
    for (s, w), x in ev.items():
        for lab, sub in (("all", x), ("2000-12", x.loc[:2012]), ("2013-25", x.loc[2013:])):
            t = sub.mean() / sub.std() * np.sqrt(len(sub))
            out[(s, w, lab)] = f"{sub.mean():+.2%} (t {t:+.1f})"
    print(pd.Series(out).unstack(2).to_string())


# ---- B. vol-control flow -----------------------------------------------------------------

def flow_z(price: pd.Series) -> tuple[pd.Series, pd.Series]:
    r = price.pct_change()
    v94 = (r ** 2).ewm(alpha=1 - 0.94, adjust=False).mean()
    v97 = (r ** 2).ewm(alpha=1 - 0.97, adjust=False).mean()
    sigma = np.sqrt(np.maximum(v94, v97) * 252)
    e = (TARGET / sigma).clip(upper=MAX_E)
    f = e.diff()
    z = (f / f.rolling(1260, min_periods=504).std()).clip(-3, 3)
    return z, e


def part_b_ic(gspc: pd.Series) -> None:
    z, e = flow_z(gspc)
    r = gspc.pct_change()
    vol = r.rolling(60).std()
    y1 = r.shift(-1) / vol
    y5 = (gspc.shift(-6) / gspc.shift(-1) - 1) / (vol * np.sqrt(5))
    r5 = (gspc / gspc.shift(5) - 1) / (vol * np.sqrt(5))
    X = pd.DataFrame({"z": z, "r_t": r / vol, "r_5d": r5})
    periods = [("1957-92 placebo", "1957-01-01", "1992-12-31"),
               ("1993-2007", "1993-01-01", "2007-12-31"),
               ("2008-26", START, None), ("train", START, TRAIN_END), ("test", SPLIT, None)]
    print("\n== B1. next-day S&P 500 return (over 60-day vol) on the vol-control flow z_t")
    rows = {}
    for lab, a, b in periods:
        res = nw_ols(y1.loc[a:b], X.loc[a:b], lags=5)
        res5 = nw_ols(y5.loc[a:b], X.loc[a:b], lags=10)
        rows[lab] = {"z coef": res.loc["z", "coef"], "z t": res.loc["z", "t"],
                     "r_t coef": res.loc["r_t", "coef"], "r_t t": res.loc["r_t", "t"],
                     "t+2..t+6 z coef": res5.loc["z", "coef"], "t+2..t+6 z t": res5.loc["z", "t"],
                     "n": res.loc["n", "coef"]}
    print(pd.DataFrame(rows).round(3).to_string())
    big = z.abs() >= 2
    print(f"days with |z| >= 2: {big.loc['2008-09-10':].mean():.1%} since 2008-09; "
          f"exposure now {e.iloc[-1]:.2f}, z now {z.iloc[-1]:+.2f}")
    tail = pd.DataFrame({"z": z, "next": r.shift(-1)}).loc[START:].dropna()
    print("next-day S&P return by z bucket since 2008-09 (mean, bp):",
          tail.groupby(pd.cut(tail["z"], [-3.01, -2, -1, 0, 1, 2, 3.01]), observed=True)["next"]
          .agg(lambda x: round(x.mean() * 1e4, 1)).to_dict())


def overlay(spy: pd.Series, tbill: pd.Series, idx: pd.DatetimeIndex) -> pd.Series:
    z, _ = flow_z(spy)
    w = (SIZE * (z / CAP_Z).clip(-1, 1)).reindex(idx).fillna(0.0)
    r = spy.pct_change().reindex(idx).fillna(0.0)
    cash = tbill.pct_change().reindex(idx).fillna(0.0)
    held = w.shift(1).fillna(0.0)  # set at close t, earns t + 1
    trades = held.diff().abs().fillna(held.abs())
    return held * (r - cash) - trades * COST_BPS / 1e4


def part_b_book() -> None:
    b = LOADERS["actual"]()
    r_core, w, *_ = run("strategy", "actual")
    book = with_overlays(r_core, b, w).loc[START:]
    rf = tbill_returns(b, book.index)
    ov = overlay(b["market"].iloc[:, 0].ffill(), b.prices["TBILL"], book.index)
    new = book + ov
    sh = lambda r, a=None, z=None: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
    print("\n== B2. the book with the vol-control overlay (actual, Sharpe over T-bills)")
    for lab, r in (("saved", book), ("+ overlay", new)):
        print(f"  {lab:10s} full {sh(r):.3f}  train {sh(r, None, TRAIN_END):.3f}  "
              f"test {sh(r, SPLIT, TEST_END):.3f}  2022 on {sh(r, '2022-01-01'):.3f}  "
              f"folds {fold_sharpe(r, rf).round(3).tolist()}")
    print(f"  overlay alone: Sharpe {ov.mean() / ov.std() * np.sqrt(252):.2f}, "
          f"{ov.mean() * 252:+.2%} a year, corr with book {ov.corr(book):+.2f}, "
          f"in the market {(ov != 0).mean():.0%} of days")
    pb = paired_blocks(new, book, rf)
    print("  paired blocks:", {k: round(v, 3) for k, v in pb.items()})
    d = {k: sh(new, a, z) - sh(book, a, z) for k, a, z in
         (("full", None, None), ("train", None, TRAIN_END), ("test", SPLIT, TEST_END))}
    fs = fold_sharpe(new, rf) - fold_sharpe(book, rf)
    robust = (fs > 0).all() and (pb["t"] >= 1.5 or pb["win_share"] >= 0.55) \
        and pb["ann_diff_ex_best_block"] > 0
    ok = d["full"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0 and robust
    print(f"  rule (2): d full {d['full']:+.3f} train {d['train']:+.3f} test {d['test']:+.3f}, "
          f"interleaved {'ok' if robust else 'fails'} -> {'PASS' if ok else 'fail'}")


def main() -> None:
    pd.set_option("display.width", 220)
    reader = CachedReader(YFinanceReader())
    px = reader.history(["IWM", "SPY"], start="2000-05-01")
    part_a(px)
    gspc = reader.history(["^GSPC"], start="1955-01-01")["^GSPC"].dropna()
    part_b_ic(gspc)
    part_b_book()


if __name__ == "__main__":
    main()
