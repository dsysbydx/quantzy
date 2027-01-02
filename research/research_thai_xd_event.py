"""SET50 XD event study: do Thai stocks run up before their XD dates and fade after?

Asked 2027-01-02, after ``research_thai_dividend``: the hypothesis is that investors wait for
the dividend, so a stock is held (bid) from XD-n to XD-1 and sold after. Calendar months
blur this (XD dates run from early March to early May and differ by stock); here each
stock is aligned on its own XD dates.

Data: Yahoo, per stock: unadjusted closes, volume, and dividends on their XD dates (Yahoo's
dividend dates are ex-dates). Stocks: the SET50 as of 2026 (historical membership is not
free, so survivorship: today's large caps); benchmark TDEX.BK (the SET50 ETF, dividends
reinvested), so 2008 on. Cached under ``.cache/thai``.

**Fixed before running (2027-01-02).**
* Daily total return ``r_t = (P_t + D_t) / P_t-1 - 1`` (``D_t`` the dividend on its XD day);
  abnormal ``a_t = r_t - r_TDEX,t`` (market-adjusted, beta 1). Events: each cash dividend
  with a full window (day -20 .. +20 in the stock's trading days, no other XD inside +/-20).
* Windows: pre [-20, -1], late pre [-5, -1], XD day [0], post [+1, +20].
* Primary test: the mean pre [-20, -1] abnormal return > 0, with t from yearly means (events
  cluster on the same dates; one observation per year), bar t 2. The post window, < 0, the
  second. Also the raw (not market-adjusted) returns, since in the final season most of the
  SET goes XD together and the benchmark runs up too.
* XD day: the price drop as a share of the dividend ``(P_-1 - P_0) / D`` (1 with no
  frictions; 0.9 if priced at the 10% withholding tax), median and mean.
* Splits: final wave (XD in Feb-May) vs interim (the rest); dividend yield ``D / P_-1``
  terciles; 2008-2016 vs 2017-2026. Volume in each window over the stock's median volume
  on days -60 .. -21.
Standalone; no book candidate, not logged.

**Result (2027-01-02): a real pre-XD run-up, concentrated in the last ~10 trading days, with
no sell-off after. Halved since 2017.** 1,178 events, 50 stocks, 2008-03 .. 2026-11.

* Abnormal (minus TDEX), mean per event, t over yearly means: pre [-20,-1] +1.18% (t 4.5),
  late pre [-5,-1] +0.47% (t 3.7), XD day +0.24% (t 3.2), post [+1,+20] -0.13% (t -0.7).
  The profile is flat to day -10, then rises ~1% into day 0; it does not give it back.
* Final wave (XD Feb-May) +0.96% (t 3.4), interim +1.45% (t 4.7). The interim windows can
  hold the Q2 results and dividend announcement (XD ~2 weeks later), so part of the interim
  run-up may be news; the final wave's dividends are announced with annual results ~6-8
  weeks before XD, mostly outside the window.
* 2008-2016 +2.05% (t 5.7), 2017-2026 +0.65% (t 1.9; late pre +0.44%, t 2.1): it has
  decayed. By yield: low third +0.52% (t 1.3), mid and high +1.5% (t 4.0-4.4).
* XD day: the price falls by a median 0.89 of the dividend (the 10% withholding tax would
  price it at 0.90); volume runs ~19% above normal before XD, 11% after.
* Caveats: survivorship (today's SET50), though the post window's ~0 suggests little
  drift from it; equal-weighted events against a cap-weighted benchmark. Single Thai stocks
  are not in the book, and THD (index level, staggered dates) dilutes it: the calendar test
  in ``research_thai_dividend`` did not pass. A tradable version is a Thai stock rule (buy
  ~XD-10, sell XD-1 or hold through), to test net of SET costs.

Usage:
    uv run python research/research_thai_xd_event.py
"""

from __future__ import annotations

import time
from pathlib import Path

import numpy as np
import pandas as pd
import yfinance as yf

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / ".cache" / "thai"
SET50 = ["ADVANC", "AOT", "AWC", "BANPU", "BBL", "BDMS", "BEM", "BGRIM", "BH", "BJC", "BTS",
         "CBG", "CCET", "COM7", "CPALL", "CPF", "CPN", "CRC", "DELTA", "EGCO", "GLOBAL",
         "GPSC", "GULF", "HMPRO", "ITC", "IVL", "KBANK", "KKP", "KTB", "KTC", "LH", "MINT",
         "MTC", "OR", "OSP", "PTT", "PTTEP", "PTTGC", "RATCH", "SCB", "SCC", "SCGP", "TCAP",
         "TIDLOR", "TISCO", "TLI", "TOP", "TRUE", "TTB", "WHA"]
BENCH = "TDEX.BK"
WIN = {"pre [-20,-1]": (-20, -1), "late pre [-5,-1]": (-5, -1), "XD day [0]": (0, 0),
       "post [+1,+20]": (1, 20)}
N = 20


def load(ticker: str) -> pd.DataFrame:
    CACHE.mkdir(parents=True, exist_ok=True)
    p = CACHE / f"{ticker}.csv"
    if not p.exists():
        h = yf.Ticker(ticker).history(period="max", auto_adjust=False)
        h.index = h.index.tz_localize(None).normalize()
        h[["Close", "Adj Close", "Volume", "Dividends"]].to_csv(p)
        time.sleep(0.3)
    return pd.read_csv(p, index_col=0, parse_dates=True)


def events(t: str, bench: pd.Series) -> list[dict]:
    d = load(f"{t}.BK")
    d = d[d.Close > 0].loc["2008-01-01":]
    if len(d) < 300:
        return []
    r = (d.Close + d.Dividends) / d.Close.shift(1) - 1
    a = r - bench.reindex(d.index)
    vol = d.Volume.replace(0, np.nan)
    xd = np.flatnonzero(d.Dividends.to_numpy() > 0)
    out = []
    for k, i in enumerate(xd):
        if i - 60 < 0 or i + N >= len(d):
            continue
        if (k > 0 and i - xd[k - 1] <= N) or (k + 1 < len(xd) and xd[k + 1] - i <= N):
            continue
        aw, rw = a.iloc[i - N:i + N + 1].to_numpy(), r.iloc[i - N:i + N + 1].to_numpy()
        if np.isnan(aw).sum() > 3:
            continue
        p_1, p0, div = d.Close.iloc[i - 1], d.Close.iloc[i], d.Dividends.iloc[i]
        base = vol.iloc[i - 60:i - 20].median()
        e = {"stock": t, "date": d.index[i], "yield": div / p_1, "drop/div": (p_1 - p0) / div,
             "path": np.nan_to_num(aw)}
        for name, (lo, hi) in WIN.items():
            sl = slice(lo + N, hi + N + 1)
            e[f"abn {name}"] = np.nansum(aw[sl])
            e[f"raw {name}"] = np.nansum(rw[sl])
            e[f"vol {name}"] = vol.iloc[i + lo:i + hi + 1].mean() / base if base > 0 else np.nan
        out.append(e)
    return out


def yearly_t(x: pd.Series, year: pd.Series) -> tuple[float, float, int]:
    m = x.groupby(year).mean()
    return x.mean(), m.mean() / m.std() * np.sqrt(len(m)), len(x)


def table(ev: pd.DataFrame, kind: str) -> pd.DataFrame:
    rows = {}
    groups = {"all": ev, "final wave (Feb-May)": ev[ev.date.dt.month.between(2, 5)],
              "interim (other months)": ev[~ev.date.dt.month.between(2, 5)],
              "2008-2016": ev[ev.date.dt.year <= 2016], "2017-2026": ev[ev.date.dt.year >= 2017]}
    q = ev["yield"].rank(pct=True)
    groups |= {"yield low third": ev[q <= 1 / 3], "yield mid third": ev[(q > 1 / 3) & (q <= 2 / 3)],
               "yield high third": ev[q > 2 / 3]}
    for g, d in groups.items():
        row = {"n": len(d), "avg yield": d["yield"].mean()}
        for name in WIN:
            m, t, _ = yearly_t(d[f"{kind} {name}"], d.date.dt.year)
            row[name], row[f"t {name.split()[0]}"] = m, t
        rows[g] = row
    return pd.DataFrame(rows).T


def main() -> None:
    pd.set_option("display.width", 220)
    b = load(BENCH)
    bench = b["Adj Close"].pct_change()
    ev = pd.DataFrame([e for t in SET50 for e in events(t, bench)])
    print(f"{len(ev)} XD events, {ev.stock.nunique()} stocks, {ev.date.min():%Y-%m} .. "
          f"{ev.date.max():%Y-%m}; median yield per event {ev['yield'].median():.2%}")
    pct = "{:+.2%}".format
    fmt = {**{n: pct for n in WIN}, **{f"t {n.split()[0]}": "{:+.2f}".format for n in WIN},
           "avg yield": "{:.2%}".format, "n": "{:.0f}".format}
    for kind, label in (("abn", "abnormal (minus TDEX)"), ("raw", "raw total return")):
        print(f"\n{label}: mean per event, t from yearly means")
        print(table(ev, kind).to_string(formatters=fmt))
    print("\nXD day: price drop / dividend: median "
          f"{ev['drop/div'].median():.2f}, mean (1-99% trimmed) "
          f"{ev['drop/div'].clip(*ev['drop/div'].quantile([0.01, 0.99])).mean():.2f}")
    print("Volume over the stock's usual (days -60..-21 median): " + ", ".join(
        f"{n} {ev[f'vol {n}'].median():.2f}" for n in WIN))
    print("\nAverage cumulative abnormal return from day -20, by event day:")
    days = np.arange(-N, N + 1)
    prof = {}
    for g, m in (("final wave", ev.date.dt.month.between(2, 5)),
                 ("interim", ~ev.date.dt.month.between(2, 5))):
        prof[g] = pd.Series(np.stack(ev.loc[m, "path"]).mean(axis=0).cumsum(), index=days)
    pr = pd.DataFrame(prof).loc[[-20, -15, -10, -5, -3, -1, 0, 1, 3, 5, 10, 15, 20]]
    print(pr.T.to_string(float_format="{:+.2%}".format))


if __name__ == "__main__":
    main()
