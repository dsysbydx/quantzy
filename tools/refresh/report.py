"""Refresh the data and report on core_multiasset's recent performance and positioning.

    uv run python tools/refresh/report.py [--no-fetch]

1. Refreshes prices: moves ``.cache/prices`` to ``.cache/prices.bak-YYYYMMDD`` (one backup a
   day; a second run on the same day just drops the current cache), so every request refetches.
2. Runs the saved strategy, baseline and benchmarks once and rebuilds the tear-sheet from them
   (``.cache/tearsheet/core_multiasset.html``).
3. Writes a markdown report of the numbers, ``.cache/refresh/<data-through>.md``, and prints
   it: returns by window, the drawdown, daily returns, weights against the previous refresh /
   a week / a month ago, what was added and cut, P&L attribution by asset, class and overlay,
   and the signal and vol changes behind the biggest weight moves.
4. Saves a snapshot, ``.cache/refresh/snapshots/<data-through>.json``, which the next run
   compares against ("since last refresh").

The numbers are the backtest over the live period, not broker fills. The ``/refresh`` skill
(``.claude/skills/refresh``) runs this and writes the commentary.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import compute_runs, export  # noqa: E402

from quantzy.config import TRADING_DAYS  # noqa: E402
from quantzy.signals.indicators import realized_vol  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategies import overlays  # noqa: E402

CACHE = ROOT / ".cache"
OUT = CACHE / "refresh"
TEARSHEET = CACHE / "tearsheet" / "core_multiasset.html"
PRODUCTION = "2026-11-01"
TEST = "2017-07-26"
ET = ZoneInfo("America/New_York")
CLASS_OF = {t: c for c, ts in core.CLASSES.items() for t in ts} | {core.CASH: "T-bill"}
SERIES = {"strategy": "Strategy", "baseline": "Baseline (priors only)", "equal": "Equal weight",
          "qqq": "QQQ"}
MOVE = 0.02  # a weight change this size (of NAV) gets its drivers explained


def refresh_prices() -> str:
    prices = CACHE / "prices"
    if not prices.exists():
        return "no price cache; fetching fresh"
    backup = CACHE / f"prices.bak-{datetime.now(ET):%Y%m%d}"
    if backup.exists():
        shutil.rmtree(prices)
        return f"dropped .cache/prices (today's backup {backup.name} kept)"
    prices.rename(backup)
    return f"moved .cache/prices to {backup.name}"


def pct(x: float, d: int = 2) -> str:
    return "—" if x is None or not np.isfinite(x) else f"{x * 100:+.{d}f}%"


def num(x: float, d: int = 2) -> str:
    return "—" if x is None or not np.isfinite(x) else f"{x:.{d}f}"


def md(df: pd.DataFrame, fmt=pct) -> str:
    """A markdown table; ``fmt`` applied to every numeric cell."""
    cols = [str(c) for c in df.columns]
    lines = ["| " + " | ".join([df.index.name or ""] + cols) + " |",
             "|" + "---|" * (len(cols) + 1)]
    for i, row in df.iterrows():
        cells = [fmt(v) if isinstance(v, (int, float, np.floating)) else str(v) for v in row]
        lines.append("| " + " | ".join([str(i)] + cells) + " |")
    return "\n".join(lines)


def window_stats(r: pd.Series, rf: pd.Series) -> dict:
    """Return, Sharpe over the T-bill ``rf`` and max drawdown over one window."""
    nav = (1 + r).cumprod()
    e = r - rf.reindex(r.index).fillna(0.0)
    sharpe = e.mean() / e.std() * np.sqrt(TRADING_DAYS) if len(e) >= 20 and e.std() > 0 else np.nan
    peak = nav.cummax().clip(lower=1.0)  # the window starts at 1, so a first-day loss counts
    return {"ret": nav.iloc[-1] - 1, "sharpe": sharpe, "dd": (nav / peak - 1).min()}


def asof(idx: pd.DatetimeIndex, when) -> pd.Timestamp:
    """The last row on or before ``when``."""
    i = idx.searchsorted(pd.Timestamp(when), side="right") - 1
    return idx[max(i, 0)]


def latest_snapshot(before: pd.Timestamp) -> dict | None:
    snaps = sorted((OUT / "snapshots").glob("*.json"))
    snaps = [s for s in snaps if pd.Timestamp(s.stem) < before]
    return json.loads(snaps[-1].read_text()) if snaps else None


def overlay_returns(b, w: pd.DataFrame, idx: pd.DatetimeIndex) -> pd.DataFrame:
    equity = w.reindex(columns=core.EQUITY).fillna(0.0).sum(axis=1)
    out = {}
    for ov in overlays(core):
        kw = {"equity": equity} if getattr(ov, "USES_EQUITY", False) else {}
        out[ov.__name__.rsplit(".", 1)[-1]] = ov.backtest_returns(b, **kw).reindex(idx).fillna(0.0)
    return pd.DataFrame(out)


def mu_parts(b, dates: list[pd.Timestamp], assets: list[str]) -> dict[str, pd.DataFrame]:
    """Each alpha's contribution to mu / vol (Sharpe units, times its weight) on ``dates``."""
    out = {}
    for name, (s, k) in core.ALPHAS.items():
        vol = realized_vol(b.prices, s.vol_window, annualize=True).shift(s.lag)
        sc = (s.scores(b) / vol.where(vol > 0)).reindex(dates)[assets] * k
        out[name] = sc.fillna(0.0)
    return out


CALENDAR_YEARS = 5  # years of the strategy's monthly calendar


def monthly_tables(rets: pd.DataFrame, end: pd.Timestamp) -> list[str]:
    """This year's monthly returns for every series, the current month as MTD, and YTD; then the
    strategy's month-by-year calendar for the last :data:`CALENDAR_YEARS` years."""
    m = (1 + rets).resample("ME").prod() - 1
    y = (1 + rets).resample("YE").prod() - 1
    mtd = f"{end:%b} MTD" if end < end + pd.offsets.BMonthEnd(0) else f"{end:%b}"
    this = m.loc[str(end.year)].copy()
    this.index = [f"{d:%b}" for d in this.index[:-1]] + [mtd]
    this = this.T
    this["YTD"] = y.loc[str(end.year)].iloc[0]
    this.index = [SERIES[k] for k in this.index]
    this.index.name = str(end.year)
    out = ["", f"## Monthly returns, {end.year} (through {end.date()})", "", md(this, lambda v: pct(v, 1))]

    s = rets["strategy"].loc[str(end.year - CALENDAR_YEARS + 1):]
    ms = (1 + s).resample("ME").prod() - 1
    cal = pd.DataFrame({"year": ms.index.year, "month": ms.index.strftime("%b"), "r": ms.values})
    cal = cal.pivot(index="year", columns="month", values="r")
    cal = cal[[c for c in pd.date_range("2000-01-01", periods=12, freq="ME").strftime("%b")
               if c in cal.columns]]
    yr = (1 + s).resample("YE").prod() - 1
    cal["Year"] = yr.values
    q = (1 + rets["qqq"].loc[s.index[0]:]).resample("YE").prod() - 1
    b = (1 + rets["baseline"].loc[s.index[0]:]).resample("YE").prod() - 1
    cal["Baseline"], cal["QQQ"] = b.values, q.values
    cal.index = [f"{i}" + (" (YTD)" if i == end.year else "") for i in cal.index]
    cal.index.name = "Strategy"
    out += ["", f"## Strategy calendar, last {CALENDAR_YEARS} years (current month is MTD)", "",
            md(cal, lambda v: pct(v, 1))]
    return out


def report(runs: dict, note: str) -> tuple[str, dict]:
    res = runs["actual"]
    b, rets, w = res["b"], res["rets"], res["w"]
    idx = rets.index
    end = idx[-1]
    now_et = datetime.now(ET)
    intraday = end.date() == now_et.date() and now_et.hour < 16
    ar = b.prices.pct_change(fill_method=None).reindex(idx).fillna(0.0)
    contrib = w[core.RISKY] * ar[core.RISKY]  # weights on day t earn day t's return
    ovr = overlay_returns(b, w, idx)
    financing = rets["strategy"] - contrib.sum(axis=1) - ovr.sum(axis=1)

    prev = latest_snapshot(end)
    starts = {}
    if prev:
        starts[f"Since last refresh ({prev['data_through']})"] = pd.Timestamp(prev["data_through"])
    starts |= {"1 week": idx[-6], "1 month": asof(idx, end - pd.DateOffset(months=1)),
               "3 months": asof(idx, end - pd.DateOffset(months=3)),
               "YTD": asof(idx, f"{end.year - 1}-12-31"),
               "12 months": asof(idx, end - pd.DateOffset(years=1)),
               f"Production (from {PRODUCTION})": asof(idx, pd.Timestamp(PRODUCTION) - pd.Timedelta(days=1)),
               f"Test (from {TEST})": asof(idx, pd.Timestamp(TEST) - pd.Timedelta(days=1))}
    # a window starting at row ``s`` earns the returns after it

    L = [f"# core_multiasset refresh: data through {end.date()}", ""]
    L.append(f"Generated {now_et:%Y-%m-%d %H:%M} ET. Prices: {note}. Backtest returns over the "
             "live period, not broker fills.")
    if intraday:
        L.append(f"\n**INTRADAY DATA:** the last bar ({end.date()}) is intraday, before the 16:00 ET "
                 "close; its returns and weights will change.")

    # returns by window
    rows = []
    for label, s in starts.items():
        r = rets.loc[rets.index > s]
        if len(r) == 0:
            continue
        st = {k: window_stats(r[k], res["rf"]) for k in SERIES}
        rows.append({"window": f"{label}, {len(r)}d", **{SERIES[k]: st[k]["ret"] for k in SERIES},
                     "Strategy Sharpe (over T-bills)": st["strategy"]["sharpe"],
                     "Strategy max DD": st["strategy"]["dd"]})
    t = pd.DataFrame(rows).set_index("window")
    t["Strategy Sharpe (over T-bills)"] = t["Strategy Sharpe (over T-bills)"].map(num)  # a ratio
    L += ["", "## Returns by window", "", md(t)]
    L += monthly_tables(rets, end)

    # drawdown and recent days
    nav = (1 + rets["strategy"]).cumprod()
    peak = nav.idxmax()
    dd_now = nav.iloc[-1] / nav.max() - 1
    trough = nav.loc[peak:].idxmin()
    vol20 = rets["strategy"].tail(20).std() * np.sqrt(TRADING_DAYS)
    L += ["", "## Drawdown and risk", "",
          f"- Current drawdown {pct(dd_now)} from the peak on {peak.date()}"
          + (f"; low {pct(nav[trough] / nav[peak] - 1)} on {trough.date()}" if trough != peak else "")
          + ".",
          f"- 20-day realized vol {pct(vol20, 1)} (long-run ~10%); gross {pct(w[core.RISKY].iloc[-1].sum(), 0)} "
          f"of NAV, equities {pct(w[core.EQUITY].iloc[-1].sum(), 0)}, T-bill {pct(w[core.CASH].iloc[-1], 0)}."]
    daily = rets.tail(10).copy()
    daily.index = daily.index.strftime("%Y-%m-%d")
    daily.index.name = "date"
    daily.columns = [SERIES[c] for c in daily.columns]
    L += ["", "## Last 10 days", "", md(daily)]

    # weights
    cols = {"now": end}
    if prev:
        cols["last refresh"] = pd.Timestamp(prev["data_through"])
    cols |= {"1w ago": idx[-6], "1m ago": asof(idx, end - pd.DateOffset(months=1))}
    W = pd.DataFrame({k: w.loc[asof(idx, d)] for k, d in cols.items()})
    if prev:  # the snapshot's own weights, in case history was revised
        W["last refresh"] = pd.Series(prev["weights"]).reindex(W.index).fillna(0.0)
    W = W.loc[W.abs().max(axis=1) > 0.001]
    W["Δ 1w"], W["Δ 1m"] = W["now"] - W["1w ago"], W["now"] - W["1m ago"]
    if prev:
        W.insert(len(cols), "Δ last", W["now"] - W["last refresh"])
    W.index.name = "asset"
    G = W[list(cols)].groupby(lambda t: CLASS_OF[t]).sum()
    G.index.name = "class"
    G["Δ 1m"] = G["now"] - G["1m ago"]
    L += ["", "## Positions (% of NAV)", "", md(W.sort_values("now", ascending=False), lambda v: f"{v * 100:.1f}"),
          "", md(G, lambda v: f"{v * 100:.1f}")]
    for horizon in ["Δ last", "Δ 1w", "Δ 1m"] if prev else ["Δ 1w", "Δ 1m"]:
        d = W[horizon].drop(core.CASH, errors="ignore")
        up = d[d > 0.005].sort_values(ascending=False)
        dn = d[d < -0.005].sort_values()
        L.append(f"- **{horizon}** added: " + (", ".join(f"{a} {v * 100:+.1f}" for a, v in up.items()) or "none")
                 + "; cut: " + (", ".join(f"{a} {v * 100:+.1f}" for a, v in dn.items()) or "none"))

    # attribution: each day's parts scaled by the book's growth earlier in the window, so the
    # parts add up exactly to the compounded window return
    parts = pd.concat([contrib, ovr.add_prefix("overlay: "),
                       financing.rename("financing + costs")], axis=1)

    def scaled(sel) -> pd.DataFrame:
        r = rets.loc[sel, "strategy"]
        grown = (1 + r).cumprod().shift(1).fillna(1.0)
        return parts.loc[sel].mul(grown, axis=0)

    mtd = asof(idx, (end - pd.offsets.MonthBegin(1)).normalize() - pd.Timedelta(days=1))
    if end.day == 1 or mtd >= end:
        mtd = idx[-2]
    att_windows = {k: s for k, s in starts.items() if k.startswith(("Since last", "1 week"))}
    att_windows |= {f"MTD ({end:%b})": mtd}
    att_windows |= {k: s for k, s in starts.items() if k.startswith(("1 month", "YTD"))}
    A, C = {}, {}
    for label, s in att_windows.items():
        x = scaled(idx > s).sum()
        key = label.split(" (")[0] if not label.startswith("MTD") else label
        A[key] = x[core.RISKY]
        c = x[core.RISKY].groupby(CLASS_OF).sum()
        c = pd.concat([c, x.drop(core.RISKY)])
        c["TOTAL = book return"] = c.sum()
        C[key] = c
    C = pd.DataFrame(C)
    C.index.name = "source"
    A = pd.DataFrame(A)
    A = A.loc[A.abs().max(axis=1) > 0.0002].sort_values(A.columns[0])
    A.index.name = "asset"
    L += ["", "## What drove P&L (contribution to the book's return)", "",
          "Contributions are in NAV terms and add up exactly to the book's compounded return "
          "over each window.", "", md(C), "", "By asset:", "", md(A)]

    # month to date, asset by asset: average weight x the asset's return ~ contribution
    sel = idx > mtd
    x = scaled(sel).sum()
    wavg = w.loc[sel, core.RISKY].mean()
    aret = (1 + ar.loc[sel, core.RISKY]).prod() - 1
    rows = []
    for t in core.RISKY:
        if abs(x[t]) > 0.00005 or abs(wavg[t]) > 0.0005:
            base = wavg[t] * aret[t]
            rows.append({"source": t, "avg weight": f"{wavg[t] * 100:.1f}%",
                         "asset return": pct(aret[t]), "avg weight x return": pct(base),
                         "timing": pct(x[t] - base), "contribution": pct(x[t])})
    for k in x.index.drop(core.RISKY):
        if abs(x[k]) > 0.00005:
            rows.append({"source": k, "avg weight": "", "asset return": "",
                         "avg weight x return": "", "timing": "", "contribution": pct(x[k])})
    D = pd.DataFrame(rows).set_index("source")
    D["_c"] = [x[k] for k in D.index]
    D = D.sort_values("_c").drop(columns="_c")
    total = (1 + rets.loc[sel, "strategy"]).prod() - 1
    D.loc["TOTAL = book return"] = ["", "", "", "", pct(total)]
    L += ["", f"## Month to date ({end:%b %Y}, {sel.sum()}d): where the {pct(total)} came from",
          "", "Contribution = average weight x the asset's return + timing (holding more on "
          "the days it rose, or less on the days it fell, and the book's own growth). The "
          "contribution column sums to the total.", "",
          md(D, fmt=str)]

    # why the weights moved
    movers = W.drop(core.CASH, errors="ignore")
    movers = movers.loc[(movers[["Δ 1w", "Δ 1m"]].abs() > MOVE).any(axis=1)].index.tolist()
    if movers:
        d0, d1 = asof(idx, end - pd.DateOffset(months=1)), end
        parts = mu_parts(b, [d0, d1], movers)
        vol = realized_vol(b.prices, core.ALPHAS["prior"][0].vol_window, annualize=True)
        rows = []
        for a in movers:
            row = {"Δw 1m": W.loc[a, "Δ 1m"]}
            for n, p in parts.items():
                row[f"{n} 1m ago"], row[f"{n} now"] = p.loc[d0, a], p.loc[d1, a]
            tot0 = sum(p.loc[d0, a] for p in parts.values())
            tot1 = sum(p.loc[d1, a] for p in parts.values())
            row |= {"mu/vol 1m ago": tot0, "mu/vol now": tot1,
                    "vol 1m ago": vol.loc[d0, a], "vol now": vol.loc[d1, a],
                    "21d return": b.prices[a].iloc[-1] / b.prices[a].loc[:d0].iloc[-1] - 1}
            rows.append(pd.Series(row, name=a))
        D = pd.DataFrame(rows)
        keep = [c for c in D.columns if not (c.endswith(("1m ago", "now")) and c.split(" ")[0] in parts
                                             and (D[c].abs() < 1e-4).all())]
        D = D[keep].T
        D.index.name = "driver"
        L += ["", f"## Why the big movers moved (|Δw| > {MOVE * 100:.0f} pts; signals in Sharpe "
              "units x alpha weight, vol annualized)", "", md(D, lambda v: f"{v:.3f}")]
    L += ["", f"Tear-sheet: `{TEARSHEET.relative_to(ROOT)}`."]

    snap = {"data_through": str(end.date()), "generated": now_et.isoformat(timespec="minutes"),
            "intraday": intraday,
            "weights": {k: round(float(v), 6) for k, v in w.iloc[-1].items() if abs(v) > 1e-6},
            "nav": float(nav.iloc[-1])}
    return "\n".join(L) + "\n", snap


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-fetch", action="store_true", help="use the cached prices as they are")
    args = ap.parse_args()
    note = "cached, not refreshed" if args.no_fetch else refresh_prices()
    runs = compute_runs()
    export(TEARSHEET, runs)
    text, snap = report(runs, note)
    (OUT / "snapshots").mkdir(parents=True, exist_ok=True)
    path = OUT / f"{snap['data_through']}.md"
    path.write_text(text)
    if not snap["intraday"]:  # an intraday bar is not a baseline to compare against
        (OUT / "snapshots" / f"{snap['data_through']}.json").write_text(json.dumps(snap, indent=1))
    print(text)
    print(f"wrote {path.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
