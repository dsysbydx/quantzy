"""Commodity carry: does the crude oil futures curve tell the book when DBC pays to hold?

The book holds DBC on a fixed 0.09 Sharpe prior plus trend. A futures position also earns
the roll: in backwardation (front above deferred) a long position rolls up the curve and
gains; in contango it loses. Carry forecasts commodity returns in the cross-section and over
time (Gorton and Rouwenhorst 2006; Koijen, Moskowitz, Pedersen and Vrugt, "Carry", 2018).
``core_multiasset`` already notes that futures carry "belongs in a time-varying term, as for
Treasuries". This tests that. **Fixed before any test; nothing is fitted.**

Data: EIA's daily Cushing WTI futures, contracts 1 and 4 (``RCLC1``, ``RCLC4``), 1985 to
2024-04-05, when EIA stopped publishing them. Saved under ``.cache/eia``. Crude is the one
long, clean curve; DBC is ~55% energy (WTI, Brent, heating oil, RBOB, natural gas) and picks
its contracts for roll yield ("optimum yield"), so it captures only part of the front-month
carry.

Carry: ``4 * ln(F1 / F4)``, the annualized roll yield from contract 4 to 1 (three months
apart), positive in backwardation. Known at the close; traded with a one-day lag.

Candidate (one): DBC joins the Treasuries in ``CarrySharpePrior``. Its prior moves half
way from 0.09 to ``carry_DBC / 0.20``, with ``carry_DBC = 0.55 * crude carry`` (DBC's energy
share; the rest assumed zero) and 0.20 DBC's long-run vol. Where the carry is missing (after
2024-04-05) the 0.09 prior stands. Diagnostic only: the carry z-scored over 5 years, capped
at +/-2, as a separate tilt on DBC at the VRP's weight (0.091).

Tests:
1. Time-series rank IC of the carry (level and 5-year z) with the next 1, 21 and 63 days'
   return over 60-day vol, for the S&P GSCI (excess return, 1985-2024), DBC and USO
   (2007-2024); held-out 47-day interleaved folds; Newey-West t; and the GSCI by half
   (before / after 2005, Gorton-Rouwenhorst's era vs since).
2. The saved core book (no overlays), ``PORTFOLIO`` fixed, 2008-09-10 .. 2024-04-05, split
   2017-07-26. Rule: +0.02 Sharpe over the window and in both halves. DBC's average weight
   and its weight against the carry are reported.

**Result (2026-11-18): fails, not adopted.** No forecasting power, and the wrong sign where
there is any. GSCI 1985-2024: 1-day held-out IC +0.001 (t 0.1); 21-day -0.051 (t -1.3);
63-day -0.083 (t -1.3), near zero before 2005 (-0.019) and negative since (-0.151, t -1.8):
backwardation preceded *weaker* commodity returns. DBC and USO 2007-2024: 1-day +0.016 /
+0.030 (t 1.0 / 1.9), nothing at 21-63 days. Book 2008-09-10 .. 2024-04-05: carry prior 1.154
(train 1.243 / test 1.060) against saved 1.165 (1.235 / 1.089); z tilt 1.163; difference t
~0. The book test has little power: the saved book held DBC on 0.2% of NAV on average in
2008-2024 (1.2% with the carry prior), so today's 18% has no precedent on actual prices. Crude
was in backwardation on the last EIA day (+0.125). EIA stopped the series in April 2024, so a
live version would have needed another curve source; not needed.

Usage:
    uv run --with xlrd python research/research_commodity_carry.py [--workers 3]
"""

from __future__ import annotations

import argparse
import sys
import urllib.request
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.config import TRADING_DAYS  # noqa: E402
from quantzy.data import CachedReader, DataBundle, YFinanceReader  # noqa: E402
from quantzy.jobs.daily import latest_complete  # noqa: E402
from quantzy.research import chunk_folds, compare, newey_west_t  # noqa: E402
from quantzy.research.ic import _ts_pairs  # noqa: E402
from quantzy.signals import Identity, PanelScore  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

EIA = ROOT / ".cache" / "eia"
SERIES = ("RCLC1", "RCLC4")
EIA_END = pd.Timestamp("2024-04-05")
SPLIT = pd.Timestamp("2017-07-26")
CHUNK, NW_LAGS, VOL_IC = 47, 21, 60
ENERGY_SHARE, DBC_VOL, CARRY_WEIGHT = 0.55, 0.20, 0.5
K = core.ALPHAS["vrp"][1]
Z_WINDOW = 1260
MODELS = ("saved", "carry prior", "carry z tilt")
CANDIDATE = "carry prior"


def eia(series: str) -> pd.Series:
    path = EIA / f"{series}.xls"
    if not path.exists():
        EIA.mkdir(parents=True, exist_ok=True)
        req = urllib.request.Request(f"https://www.eia.gov/dnav/pet/hist_xls/{series}d.xls",
                                     headers={"User-Agent": "Mozilla/5.0"})
        path.write_bytes(urllib.request.urlopen(req, timeout=60).read())
    d = pd.read_excel(path, sheet_name="Data 1", skiprows=2)
    return d.set_index("Date").iloc[:, 0].astype(float).rename(series)


def crude_carry() -> pd.Series:
    f = pd.concat([eia(s) for s in SERIES], axis=1).dropna()
    f = f[(f > 0).all(axis=1)]
    return (4.0 * np.log(f["RCLC1"] / f["RCLC4"])).rename("carry")


def zscore(x: pd.Series) -> pd.Series:
    r = x.rolling(Z_WINDOW, min_periods=Z_WINDOW // 2)
    return ((x - r.mean()) / r.std()).clip(-2.0, 2.0)


def load() -> DataBundle:
    b = latest_complete(core.load(), core.RISKY)
    c = crude_carry().reindex(b.index).ffill(limit=5)
    c[b.index > EIA_END] = np.nan
    carry = b["carry"].copy()
    carry["DBC"] = ENERGY_SHARE * c
    z = pd.DataFrame(np.nan, index=b.index, columns=b.prices.columns)
    z["DBC"] = zscore(crude_carry()).reindex(b.index).ffill(limit=5)
    z.loc[b.index > EIA_END, "DBC"] = np.nan
    return DataBundle({**b, "carry": carry, "carry_z": z})


def ic_report() -> None:
    c = crude_carry()
    yf = CachedReader(YFinanceReader())
    px = yf.history(["^SPGSCI", "DBC", "USO"], start="1984-01-01")
    targets = {"GSCI": px[["^SPGSCI"]].loc[:EIA_END], "DBC": px[["DBC"]].loc["2007":EIA_END],
               "USO": px[["USO"]].loc["2007":EIA_END]}
    rows = {}

    def fmt(s: pd.Series, lags: int) -> str:
        s = s.dropna()
        return f"{s.mean():+.3f} ({newey_west_t(s, lags):+.1f})" if len(s) > 100 else "—"

    for tname, p in targets.items():
        p = p.dropna()
        idx = p.index
        folds = chunk_folds(idx, CHUNK)
        for sname, sig in (("level", c), ("5y z", zscore(c))):
            score = pd.DataFrame({p.columns[0]: sig.reindex(idx).ffill(limit=5)}).shift(1)

            def ic(h, fit=None, score=score, p=p):
                zx, zy = _ts_pairs(score, p, h, "spearman", VOL_IC, fit=fit)
                return (zx * zy).mean(axis=1)

            held = pd.concat([ic(1, folds == 1)[folds == 0],
                              ic(1, folds == 0)[folds == 1]]).sort_index()
            row = {"1d held-out": fmt(held, NW_LAGS), "21d": fmt(ic(21), 42),
                   "63d": fmt(ic(63), 126)}
            if tname == "GSCI":
                i63 = ic(63)
                row |= {"63d <2005": fmt(i63.loc[:"2004"], 126),
                        "63d 2005+": fmt(i63.loc["2005":], 126)}
            rows[f"{tname} / {sname}"] = row
    print("\n1. TIME-SERIES RANK IC, crude carry vs next return / 60d vol; mean (Newey-West t)")
    print(pd.DataFrame(rows).T.fillna("").to_string())
    print(f"\n   crude carry {c.index[0].date()} .. {c.index[-1].date()}: mean {c.mean():+.3f}, "
          f"backwardated {(c > 0).mean():.0%} of days; since 2008 mean "
          f"{c.loc['2008':].mean():+.3f}, last {c.iloc[-1]:+.3f}")


def strategy(name: str):
    alphas = dict(core.ALPHAS)
    if name == "carry prior":
        prior, k = alphas["prior"]
        alphas["prior"] = (replace(prior, carry_vol={**core.CARRY_VOL, "DBC": DBC_VOL},
                                   carry_weight=CARRY_WEIGHT), k)
    elif name == "carry z tilt":
        alphas["carry_z"] = (PanelScore("carry_z", normalizer=Identity()), K)
    return core.build(alphas=alphas)


def run_one(args):
    name, start = args
    b = load()
    res = WalkForwardBacktester(rebalance_every=1, warmup=start).run(b, strategy(name))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH).loc[:EIA_END]
    return name, r, res.weights.reindex(r.index).fillna(0.0)


def main(workers: int) -> None:
    pd.set_option("display.width", 250)
    ic_report()
    b = load()
    start = core.warmup(b, core.build())
    with ProcessPoolExecutor(max_workers=workers) as pool:
        out = {n: (r, w) for n, r, w in pool.map(run_one, [(n, start) for n in MODELS])}
    runs = {n: v[0] for n, v in out.items()}
    print(f"\n2. CORE BOOK {runs['saved'].index[0].date()} .. {EIA_END.date()}, split "
          f"{SPLIT.date()}, PORTFOLIO fixed; candidate: {CANDIDATE}")
    t = compare(runs, split_date=SPLIT)
    m = pd.DataFrame({"sharpe": t["full"]["sharpe"], "train": t["train"]["sharpe"],
                      "test": t["test"]["sharpe"], "ret": t["full"]["ann_return"],
                      "vol": t["full"]["ann_vol"], "max_dd": t["full"]["max_dd"]})
    m["DBC w"] = [float(out[n][1]["DBC"].mean()) for n in m.index]
    print(m.to_string(float_format="{:.3f}".format))
    ex = pd.DataFrame({n: runs[n] - runs["saved"] for n in MODELS if n != "saved"})
    print("\n   difference from saved, t-stat: " + ", ".join(
        f"{n} {v:+.1f}" for n, v in (ex.mean() / ex.std() * np.sqrt(len(ex))).items()))
    years = len(ex) / TRADING_DAYS
    print("   added return, bp/yr: " + ", ".join(f"{n} {v * 1e4 / years:+.0f}"
                                                for n, v in ex.sum().items()))
    c = b["carry"]["DBC"].reindex(runs["saved"].index)
    w0, w1 = out["saved"][1]["DBC"], out[CANDIDATE][1]["DBC"]
    bins = pd.cut(c, [-np.inf, -0.10, -0.03, 0.0, 0.03, np.inf])
    print("\n   DBC weight by DBC carry bucket (saved vs candidate), share of days:")
    print(pd.DataFrame({"days": bins.value_counts(normalize=True).sort_index(),
                        "saved": w0.groupby(bins, observed=False).mean(),
                        "candidate": w1.groupby(bins, observed=False).mean(),
                        "DBC next 21d": b.prices["DBC"].pct_change(21).shift(-21)
                        .reindex(c.index).groupby(bins, observed=False).mean()})
          .to_string(float_format="{:.3f}".format))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=3)
    main(ap.parse_args().workers)
