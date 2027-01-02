"""Macro announcement days (Savor and Wilson 2013) and pre-holiday days (Ariel 1990).

Asked 2027-01-02. Two calendar overlays not tried before (``research_calendar_flows`` did
pre-FOMC drift and the turn of the month):

1. *Announcement days.* Savor and Wilson find that stocks and bonds earn much of their
   premium on the ~30 days a year with scheduled inflation, employment and FOMC news: a
   premium for bearing announcement risk, not a mispricing, so perhaps less prone to
   decay. Days: CPI and payroll releases (the first vintage date in each month's ALFRED
   vintages of CPIAUCSL, from 1972, and PAYEMS, from 1955; one per month, the one nearest the
   series' usual day), and scheduled FOMC announcements (the Fed's calendars, 1994 on, when
   decisions began to be announced). 8:30 releases and 14:00 FOMC both land in that day's
   close-to-close return. All are scheduled ahead.
2. *Pre-holiday days.* The trading day before an NYSE holiday (a weekday the market is shut),
   found from ^GSPC's calendar; unscheduled closures (1968 paperwork Wednesdays excluded by
   starting in 1970; 9/11, Hurricane Sandy, state funerals) removed, as not known ahead.

**Fixed before running (2027-01-02).**
* Standalone: mean excess return (over the 13-week bill, ^IRX) on event days vs other days,
  difference and Welch t, days a year, the share of the asset's total excess return earned
  on event days; by era (to 1999, 2000-2016, 2017-2026) and, for announcements, by type.
  Assets: ^GSPC (price, from 1955) and SPY; a 10-year par bond from ^TNX (1962 on) and TLT.
* Book overlays, ``adoption_check`` rule alpha, 2008-09-10 .. 2026-10-30, 2 bp a side on the
  notional, logged. Family 1 (n_variants 3, bar t 2.0): 0.5x SPY, 0.5x TLT, and both, over
  the T-bill, on announcement days. Family 2 (n_variants 1, bar t 1.5): 0.5x SPY on
  pre-holiday days.

**Result (2027-01-02): neither passes. The announcement premium in stocks is gone since
2017; pre-holiday days are real in the long history but too few and too noisy for the book.**

* Announcements, stocks (excess bp a day, event vs other): ^GSPC +5.3 vs +1.3 over 1960-2026
  (t 1.5); SPY +26.0 vs +3.8 in 1993-99 (t 2.8), +6.9 vs +1.2 in 2000-16, +1.8 vs +5.4 since
  2017 (t -0.5). Nearly all of it was FOMC days to 2016 (SPY +31.6 bp, t 2.8; the pre-FOMC
  drift's era); CPI and payroll days never differed much. Since 2017 FOMC +3.8 vs +5.0.
* Announcements, bonds: 10-year par bond +3.1 vs +0.3 (t 2.0), all before 2000 (t 2.7; 92%
  of its excess return); since 2000 CPI days stay positive (t 0.9-1.3), payroll days turn
  negative (TLT -8.5 bp, t -1.5). Seen after the fact: FOMC days since 2017, TLT +25.5 bp
  (t 2.9), 10y +12.8 (t 2.8), one cell of 48, not tested as a candidate.
* Book (bar t 2.0): 0.5x SPY -0.091 (train +0.016, test -0.179); 0.5x TLT -0.181 (t -2.5:
  payroll days); both -0.228. Adding SPY on ~31 days a year adds beta (+0.26 correlation
  with the book) without a premium since 2017.
* Pre-holiday (about 9 days a year): ^GSPC +14.5 vs +1.5 bp over 1970-2026 (t 3.4; to 1999
  +18.4, t 3.6; 2000-16 +6.3, t 0.6; 2017-26 +17.9, t 1.9), at three-quarters of normal
  vol; SPY since 1993 +9.5 vs +3.5 (t 1.1). Book, 0.5x SPY: +0.027 (train +0.005, test
  +0.043), t 0.83 vs 1.5, folds -0.009 / +0.060; fails. +0.56% a year alone, correlation
  +0.09: harmless, but not shown to add.

Usage:
    uv run python research/research_event_days.py
"""

from __future__ import annotations

import re
import sys
import urllib.request
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))
sys.path.insert(0, str(ROOT / "research"))

from export import run, tbill_returns, with_overlays  # noqa: E402
from research_calendar_flows import daily_par_bond, fomc_dates  # noqa: E402

from quantzy.config import TRADING_DAYS  # noqa: E402
from quantzy.data import CachedReader, YFinanceReader  # noqa: E402
from quantzy.research import adoption_check, format_check  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

CACHE = ROOT / ".cache" / "alfred"
ERAS = {"to 1999": (None, "1999-12-31"), "2000-2016": ("2000-01-01", "2016-12-31"),
        "2017-2026": ("2017-01-01", "2026-12-31")}
UNSCHEDULED = ["2001-09-11", "2001-09-12", "2001-09-13", "2001-09-14", "2012-10-29",
               "2012-10-30", "1972-12-28", "1973-01-25", "1985-09-27", "1994-04-27",
               "2004-06-11", "2007-01-02", "2018-12-05", "2025-01-09"]
K, COST = 0.5, 0.0002


def vintages(sid: str) -> pd.DatetimeIndex:
    CACHE.mkdir(parents=True, exist_ok=True)
    p = CACHE / f"{sid}.html"
    if not p.exists():
        url = f"https://alfred.stlouisfed.org/series/downloaddata?seid={sid}"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        p.write_bytes(urllib.request.urlopen(req, timeout=60).read())
    d = re.findall(r'<option[^>]*value="((?:19|20)\d\d-\d\d-\d\d)"', p.read_text(errors="ignore"))
    d = pd.DatetimeIndex(sorted(set(d)))
    usual = int(np.median(d.day))
    s = pd.Series(d, index=d)
    keep = s.groupby(d.to_period("M")).apply(lambda x: x.iloc[np.argmin(abs(x.dt.day - usual))])
    return pd.DatetimeIndex(keep.values)


def announcement_days(idx: pd.DatetimeIndex) -> pd.DataFrame:
    out = pd.DataFrame(False, index=idx, columns=["CPI", "payrolls", "FOMC"])
    out["CPI"] = idx.isin(vintages("CPIAUCSL"))
    out["payrolls"] = idx.isin(vintages("PAYEMS"))
    out["FOMC"] = idx.isin(pd.DatetimeIndex(fomc_dates()))
    out["any"] = out.any(axis=1)
    return out


def pre_holiday(idx: pd.DatetimeIndex) -> pd.Series:
    """Trading days followed by a weekday the market is shut (scheduled holidays only)."""
    shut = pd.bdate_range(idx[0], idx[-1]).difference(idx).difference(
        pd.DatetimeIndex(UNSCHEDULED))
    nxt = pd.Series(idx, index=idx).shift(-1)
    flag = [bool(((shut > d) & (shut < n)).any()) if pd.notna(n) else False
            for d, n in zip(idx, nxt, strict=True)]
    return pd.Series(flag, index=idx)


def effect(ex: pd.Series, on: pd.Series) -> dict:
    ex, on = ex.dropna(), on.reindex(ex.dropna().index).fillna(False).astype(bool)
    a, n = ex[on], ex[~on]
    se = np.sqrt(a.var() / len(a) + n.var() / len(n))
    yrs = len(ex) / TRADING_DAYS
    return {"days/yr": len(a) / yrs, "event bp": a.mean() * 1e4, "other bp": n.mean() * 1e4,
            "t diff": (a.mean() - n.mean()) / se, "share of excess": a.sum() / ex.sum()
            if ex.sum() > 0 else np.nan, "event vol x": a.std() / n.std()}


def block(name: str, ex: dict[str, pd.Series], flags: dict[str, pd.Series]) -> None:
    rows = {}
    for asset, x in ex.items():
        for fname, f in flags.items():
            for era, (a, z) in {"all": (None, None), **ERAS}.items():
                xs = x.loc[a:z].dropna()
                if len(xs) < 500:
                    continue
                rows[(asset, fname, era)] = {"from": f"{xs.index[0]:%Y}", **effect(xs, f)}
    print(f"\n{name}")
    print(pd.DataFrame(rows).T.to_string(formatters={
        "days/yr": "{:.1f}".format, "event bp": "{:+.1f}".format, "other bp": "{:+.1f}".format,
        "t diff": "{:+.2f}".format, "share of excess": "{:.0%}".format,
        "event vol x": "{:.2f}".format}, na_rep=""))


def main() -> None:
    pd.set_option("display.width", 220)
    px = CachedReader(YFinanceReader()).history(["SPY", "TLT", "^GSPC", "^IRX", "^TNX"],
                                                start="1950-01-01")
    irx = px["^IRX"].ffill() / 100
    rf = ((1 + irx) ** (1 / TRADING_DAYS) - 1).shift(1)
    r = {"^GSPC": px["^GSPC"].dropna().pct_change(), "SPY": px["SPY"].dropna().pct_change(),
         "10y par bond": daily_par_bond(px["^TNX"], 10), "TLT": px["TLT"].dropna().pct_change()}
    ex = {k: (v - rf.reindex(v.index)).loc["1955-01-01":] for k, v in r.items()}
    idx = px["^GSPC"].dropna().index
    ann = announcement_days(idx)
    # before 1994 there were no scheduled FOMC announcements: "any" is CPI or payrolls there
    flags = {"any": ann["any"], "CPI": ann["CPI"], "payrolls": ann["payrolls"],
             "FOMC": ann["FOMC"]}
    print(f"announcement days: CPI {ann.CPI.sum()} ({idx[ann.CPI][0]:%Y} on), payrolls "
          f"{ann.payrolls.sum()} ({idx[ann.payrolls][0]:%Y} on), FOMC {ann.FOMC.sum()} "
          f"({idx[ann.FOMC][0]:%Y} on); any, 2010-2025: "
          f"{ann['any'].loc['2010':'2025'].sum() / 16:.1f} a year")
    block("1. Announcement days: excess return a day", ex, flags)
    ph = pre_holiday(idx)
    ph = ph & (ph.index >= "1970-01-01")
    print(f"\npre-holiday days: {ph.sum()}, {ph.loc['2010':'2025'].sum() / 16:.1f} a year")
    block("2. Pre-holiday days: excess return a day",
          {k: ex[k].loc["1970-01-01":] for k in ("^GSPC", "SPY")}, {"pre-holiday": ph})

    print("\n3. Overlays on the saved book, 2008-09-10 .. 2026-10-30")
    b = core.load()
    r_core, w, *_ = run("strategy")
    book = with_overlays(r_core, b, w)
    rfb = tbill_returns(b, book.index)
    bi = book.index
    leg = {t: (r[t].reindex(bi).fillna(0.0) - rfb)
           for t in ("SPY", "TLT")}
    a_on = ann["any"].reindex(bi).fillna(False).astype(float)
    p_on = ph.reindex(bi).fillna(False).astype(float)

    def overlay(on: pd.Series, legs: tuple[str, ...]) -> pd.Series:
        trade = on.diff().abs().fillna(on.iloc[0])
        return sum(K * on * leg[t] - K * COST * trade for t in legs)

    for name, on, legs, n, study in (
            ("announce 0.5x SPY", a_on, ("SPY",), 3, "research_event_days"),
            ("announce 0.5x TLT", a_on, ("TLT",), 3, "research_event_days"),
            ("announce 0.5x SPY + 0.5x TLT", a_on, ("SPY", "TLT"), 3, "research_event_days"),
            ("pre-holiday 0.5x SPY", p_on, ("SPY",), 1, "research_event_days")):
        ov = overlay(on, legs)
        c = adoption_check(book + ov, book, rfb, n_variants=n, study=study, name=name)
        ov_sh = ov.loc[:"2026-10-30"]
        print(format_check(name, c) + f" | overlay alone {ov_sh.mean() * 252:+.2%}/yr, "
              f"corr with book {ov_sh.corr(book.loc[ov_sh.index] - rfb.loc[ov_sh.index]):+.2f}")


if __name__ == "__main__":
    main()
