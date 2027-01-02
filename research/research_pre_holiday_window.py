"""Pre-holiday window length: hold SPY for the last N trading days before each holiday.

Asked 2027-01-02, after ``research_event_days`` (the last day before a holiday: ^GSPC +14.5
vs +1.5 bp, t 3.4 since 1970; on the book, 0.5x SPY +0.027, t 0.83 vs 1.5). Would a longer
hold (days -N .. -1) add, if the days before the last one are strong too?

**Fixed before running (2027-01-02).** Days and calendar as ``research_event_days``.
* Profile: mean excess return (over ^IRX) on each trading day -5 .. +3 around each holiday
  (-1 the last day before it, +1 the first after), with its t against all other days; ^GSPC
  1970 on and SPY 1993 on, by era. A day is counted once per holiday it is near.
* Book: 0.5x SPY over T-bills on days -N .. -1, N 2, 3, 5 (N 1 was the first run, logged
  there): a family of 4, bar t 2.12; ``adoption_check`` rule alpha, logged; 2 bp a side.

**Result (2027-01-02): N 3 is a near miss (+0.089, t 1.74 vs 2.12): not adopted on the
alpha rule; it passes no-harm, so holding it would be a bet, the user's call.**

* Profile, ^GSPC 1970 on (bp, t vs days not near a holiday): -5 -0.4, -4 +7.5 (1.5), -3
  +12.6 (2.6), -2 +3.1 (0.6), -1 +14.5 (3.6), +1 +1.5, +2 +5.2, +3 +8.1 (1.8). SPY 1993 on:
  -4 +12.0, -3 +18.7 (2.5), -2 +2.1, -1 +9.5 (1.2). Day -3 is positive in every era (^GSPC
  +6.3 / +15.7 / +23.7).
* After the fact (diagnostics, not candidates): without Christmas / New Year, day -3 is the
  same (^GSPC +14.2, t 2.6); the year-end cluster is strongest just *after* Christmas (+1:
  +29.5, t 2.5, the Santa Claus window). Against the same weekday's normal (most holidays are
  Mondays, so -1 is mostly Friday, -3 Wednesday), day -3 is still +10.9 bp (t 2.4), SPY
  since 2008-09 +19.5 (t 2.2); day -2 stays ~0, which no story explains: treat the shape
  with caution.
* Book, 0.5x SPY on days -N .. -1 (family of 4, bar t 2.12): N1 +0.027 (t 0.83); N2 +0.039
  (t 0.98); N3 +0.089 (train +0.086, test +0.089, folds +0.118 / +0.063, t 1.74) at 27 days
  a year, +2.0% a year alone; N5 +0.081 (t 1.39), fails the drawdown limit. N3 under
  no-harm: passes (max DD -15.2% vs -14.5%).

Usage:
    uv run python research/research_pre_holiday_window.py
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
from research_event_days import COST, ERAS, K, pre_holiday  # noqa: E402

from quantzy.config import TRADING_DAYS  # noqa: E402
from quantzy.data import CachedReader, YFinanceReader  # noqa: E402
from quantzy.research import adoption_check, format_check  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

OFFSETS = [-5, -4, -3, -2, -1, 1, 2, 3]
WINDOWS = (2, 3, 5)


def offset_flags(idx: pd.DatetimeIndex, last: pd.Series) -> dict[int, pd.Series]:
    """Day k relative to each holiday: -1 is the last trading day before it, +1 the first after."""
    pos = np.flatnonzero(last.reindex(idx).fillna(False).to_numpy())
    out = {}
    for k in OFFSETS:
        j = pos + (k + 1 if k < 0 else k)
        j = j[(j >= 0) & (j < len(idx))]
        f = np.zeros(len(idx), bool)
        f[j] = True
        out[k] = pd.Series(f, index=idx)
    return out


def window(idx: pd.DatetimeIndex, last: pd.Series, n: int) -> pd.Series:
    f = offset_flags(idx, last)
    return pd.concat([f[k] for k in range(-n, 0)], axis=1).any(axis=1)


def main() -> None:
    pd.set_option("display.width", 220)
    px = CachedReader(YFinanceReader()).history(["SPY", "^GSPC", "^IRX"], start="1950-01-01")
    irx = px["^IRX"].ffill() / 100
    rf = ((1 + irx) ** (1 / TRADING_DAYS) - 1).shift(1)
    idx = px["^GSPC"].dropna().index
    last = pre_holiday(idx)
    last = last & (last.index >= "1970-01-01")

    for asset, start in (("^GSPC", "1970-01-01"), ("SPY", "1993-02-01")):
        r = px[asset].dropna().pct_change()
        ex = (r - rf.reindex(r.index)).loc[start:].dropna()
        f = offset_flags(ex.index, last.reindex(ex.index).fillna(False))
        near = pd.concat(f.values(), axis=1).any(axis=1)
        rows = {}
        for era, (a, z) in {"all": (None, None), **ERAS}.items():
            x = ex.loc[a:z]
            if len(x) < 500:
                continue
            base = x[~near.loc[x.index]]
            row = {"other bp": base.mean() * 1e4}
            for k in OFFSETS:
                d = x[f[k].loc[x.index]]
                se = np.sqrt(d.var() / len(d) + base.var() / len(base))
                row[f"{k:+d} bp"] = d.mean() * 1e4
                row[f"{k:+d} t"] = (d.mean() - base.mean()) / se
            rows[era] = row
        t = pd.DataFrame(rows).T
        print(f"\n{asset} from {start[:4]}: excess bp a day by day around the holiday "
              "(t against days not near one)")
        print(t[["other bp", *[f"{k:+d} bp" for k in OFFSETS]]].to_string(
            float_format="{:+.1f}".format))
        print(t[[f"{k:+d} t" for k in OFFSETS]].to_string(float_format="{:+.2f}".format))

    print("\nBook: 0.5x SPY on days -N .. -1, 2008-09-10 .. 2026-10-30 (family of 4 with N 1)")
    b = core.load()
    r_core, w, *_ = run("strategy")
    book = with_overlays(r_core, b, w)
    rfb = tbill_returns(b, book.index)
    spy = px["SPY"].dropna().pct_change().reindex(book.index).fillna(0.0) - rfb
    lb = last.reindex(book.index).fillna(False)
    for n in (1, *WINDOWS):
        on = window(book.index, lb, n).astype(float)
        trade = on.diff().abs().fillna(on.iloc[0])
        ov = K * on * spy - K * COST * trade
        c = adoption_check(book + ov, book, rfb, n_variants=4,
                           study="research_pre_holiday_window" if n > 1 else None,
                           name=f"pre-holiday N{n} 0.5x SPY")
        print(format_check(f"N{n}", c) + f" | {on.mean() * 252:.0f} days/yr, overlay "
              f"{ov.loc[:'2026-10-30'].mean() * 252:+.2%}/yr")


if __name__ == "__main__":
    main()
