"""Add TIPS (TIP) and USD-hedged non-US bonds (BNDX) to the 17: diversifiers with a premium.

Asked 2026-12-20, after reviewing which assets earn a premium in theory. The book's
non-equity, non-Treasury holdings are insurance (gold, the dollar) or a weak, crowded premium
(commodity futures). TIPS and hedged foreign government bonds both earn a term premium, and
neither is spanned by what the book holds: TIPS carry real-rate risk without the inflation
risk premium (daily corr with IEF 0.79 since 2013); BNDX is other curves' term premium
without the currency bet (corr with IEF 0.71). Earlier universe tests (``research_universe_
broad``) found that a new asset rarely enters a long-only book, so its weight is reported.
**Fixed before running (2026-12-20).**

Priors, argued on the same principle as ``CLASS_SR`` (a premium for what loses in bad
times), no carry term (no real or foreign yields are loaded):
  TIP   0.20: the Treasuries' anchor 0.25 less the inflation risk premium a holder gives up
        (TIPS insure inflation, the risk nominal bonds are paid for), plus some of it back as
        a liquidity premium; below nominal, above gold's level on economics
  BNDX  0.25: the same term premium as Treasuries, on the euro, yen, sterling and other
        curves, hedged to USD, so no currency bet
Trend and EWMAC as for every ETF; no VRP. One-way cost 1 bp (TIP), 2 bp (BNDX).

Data. TIP lists 2003-12, so it runs over the saved window (2008-09-10 on, split
2017-07-26). BNDX lists 2013-06, so it and the pair run from the first date BNDX has warmed
up, against the saved book over the same dates (split the same; train is only ~3 years).
PFORX (PIMCO International Bond, USD-hedged, 1995 on) is not a fair proxy: daily corr with
BNDX 0.65 and 4.8% a year since 2008 against BNDX's 2.2% (active management, credit), so a
history spliced on it would flatter. Reported only, not eligible. No proxy-history run (no
TIPS before 1997, no hedged ETF before 2013).

Variants:
  window A (2008-09 on): saved, + TIP, check: + both, BNDX spliced back on PFORX
  window B (BNDX warmed up on): saved, + BNDX, + both, check: + both at priors 0.10

Adoption rule (per addition, on its own window): Sharpe over T-bills at least +0.02 above
saved, train and test each not lower, max drawdown no worse by more than 1.5 points. Average
weight in the new assets reported; a variant whose new asset averages under 2% of NAV is
"not held" whatever its Sharpe.

**Result (2026-12-20, data to 2026-12-17): neither is adopted; both barely enter and change
nothing.** Sharpe over T-bills, core plus overlays.

* + TIP, 2008-09 on: 1.213 against 1.213 (train 1.368 / 1.380, test 1.226 / 1.216), max
  drawdown -15.3% against -15.2%; TIP averages 2.1% of NAV, taken from equities and gold,
  not from IEF / TLT (33.4% either way).
* + BNDX, 2014-12 on: 0.973 against 0.980 (train 0.645 / 0.669, test 1.188 / 1.195), max
  drawdown -13.7% against -13.4%; BNDX averages 4.2%. With both, TIP drops to 0 and the
  pair is 0.967. At priors 0.10 BNDX falls to 0.9% and the book is the saved one (0.976).
* PFORX-spliced history (check): 1.214, BNDX 5.8%, TIP 0.2%: no gain even on the
  flattering proxy.
* Reading: both are the same trade as IEF in another wrapper (daily corr 0.79 / 0.71) at
  lower vol; Treasuries already hold the term premium, with carry telling them when. The
  book's risk is ~90% equities, and a few percent of a second bond fund cannot diversify
  that. In 2022 both fell with Treasuries (rates, not inflation, drove the loss), so TIPS'
  inflation hedge did not show up where it was needed. What would diversify the equity
  risk is other *equity* premia at different valuations (IDEAS idea 11), not more bonds.

Usage:
    uv run python research/research_tips_intl_bonds.py
"""

from __future__ import annotations

import dataclasses
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import tbill_returns, with_overlays  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.data import CachedReader, DataBundle, YFinanceReader  # noqa: E402
from quantzy.data.splice import splice  # noqa: E402
from quantzy.signals import CarrySharpePrior, Identity  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.universe import Asset, Universe  # noqa: E402

NEW = {"TIP": (0.20, 1.0), "BNDX": (0.25, 2.0)}  # ticker -> (Sharpe prior, one-way cost bp)
SPLIT, START = "2017-07-26", "2008-09-10"
VARIANTS = {  # name: (added tickers, prior override or None, splice BNDX on PFORX, window)
    "A saved": ((), None, False, "A"),
    "A + TIP": (("TIP",), None, False, "A"),
    "A + both, PFORX (check)": (("TIP", "BNDX"), None, True, "A"),
    "B saved": ((), None, False, "B"),
    "B + BNDX": (("BNDX",), None, False, "B"),
    "B + both": (("TIP", "BNDX"), None, False, "B"),
    "B + both, priors 0.10 (check)": (("TIP", "BNDX"), 0.10, False, "B"),
}


def load(added, spliced: bool) -> DataBundle:
    """The saved bundle plus only the tickers this run trades: the risk model reads every column."""
    b = core.load()
    extra = CachedReader(YFinanceReader()).history([*NEW, "PFORX"], start="1995-01-01")
    if spliced:
        extra["BNDX"] = splice(extra["BNDX"], extra["PFORX"].pct_change())
    extra = extra[list(added)].reindex(b.index)
    px = pd.concat([b.prices.drop(columns=core.CASH), extra, b.prices[[core.CASH]]], axis=1)
    panels = {}
    for k in b:
        if k == "prices":
            continue
        p = b[k].reindex(columns=px.columns)
        if k in ("vix", "market", "vixy"):
            p[list(added)] = np.repeat(b[k].iloc[:, [0]].to_numpy(), len(added), axis=1)
        panels[k] = p
    return DataBundle.build(px, **panels)


def strategy(added, prior_override):
    sr = dict(core.PRIOR_SR)
    for t in added:
        sr[t] = NEW[t][0] if prior_override is None else prior_override
    prior = CarrySharpePrior(sr, carry_vol=core.CARRY_VOL, carry_weight=0.5,
                             normalizer=Identity())
    pc = dataclasses.replace(core.PORTFOLIO, execution_cost_bps={
        **core.EXECUTION_COST_BPS, **{t: NEW[t][1] for t in added}})
    s = core.build(alphas={**core.ALPHAS, "prior": (prior, 1.0)}, portfolio=pc)
    assets = list(core.UNIVERSE.assets)
    universe = Universe(name=core.NAME, assets=[*assets[:-1], *(Asset(t, t, "etf") for t in added),
                                                assets[-1]])
    return dataclasses.replace(s, universe=universe)


def start_row(b: DataBundle, tickers) -> int:
    """The saved book's warmup, or later if an added ticker needs it (same per-asset rule)."""
    s = core.build()
    per_asset = max([s.risk_model.min_history]
                    + [getattr(x, "asset_history", x.min_history) + x.lag + 1
                       for x in s.signals.values()])
    rows = [core.warmup(b, s)]
    rows += [b.index.get_loc(b.prices[t].first_valid_index()) + per_asset for t in tickers]
    return int(max(rows))


def go(name):
    added, override, spliced, window = VARIANTS[name]
    b = load(added, spliced)
    warm = start_row(b, added)
    if window == "B":  # every run in window B starts when BNDX has warmed up
        warm = start_row(load(("BNDX",), False), ("BNDX",))
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(b, strategy(added, override))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return name, full, tbill_returns(b, full.index), res.weights


def metrics(r, rf, w) -> dict:
    e = r - rf.reindex(r.index).fillna(0.0)
    nav = (1 + r).cumprod()
    dd = nav / nav.cummax() - 1
    cagr = nav.iloc[-1] ** (252 / len(r)) - 1
    sh = lambda a, z: e.loc[a:z].mean() / e.loc[a:z].std() * np.sqrt(252)  # noqa: E731
    w = w.reindex(r.index).fillna(0.0)
    get = lambda cols: w.reindex(columns=cols).fillna(0.0).sum(axis=1).mean()  # noqa: E731
    return {"start": r.index[0].date(), "Sharpe full": sh(None, None),
            "Sharpe train": sh(None, "2017-07-25"), "Sharpe test": sh(SPLIT, "2026-10-30"),
            "Sharpe 2022 on": sh("2022-01-01", None), "CAGR": cagr,
            "vol": r.std() * np.sqrt(252), "max DD": dd.min(), "Calmar": cagr / -dd.min(),
            "2022": (1 + r.loc["2022"]).prod() - 1, "w TIP": get(["TIP"]),
            "w BNDX": get(["BNDX"]), "w IEF+TLT": get(["IEF", "TLT"]),
            "w GLD": get(["GLD"]), "w equity": get(core.EQUITY),
            "gross": get([*core.RISKY, *NEW])}


def main() -> None:
    pd.set_option("display.width", 220)
    with ProcessPoolExecutor(4) as pool:
        out = list(pool.map(go, VARIANTS))
    t = {n: metrics(r, rf, w) for n, r, rf, w in out}
    for win in ("A", "B"):
        df = pd.DataFrame({n: v for n, v in t.items() if VARIANTS[n][3] == win})
        print(f"\n== window {win}")
        print(df.to_string(float_format="{:.3f}".format))
    print("\n== rule")
    for n, (added, _, _, win) in VARIANTS.items():
        if not added:
            continue
        base, v = t[f"{win} saved"], t[n]
        d = {k: v[f"Sharpe {k}"] - base[f"Sharpe {k}"] for k in ("full", "train", "test")}
        held = all(v[f"w {a}"] >= 0.02 for a in added)
        ok = (d["full"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0
              and (v["max DD"] - base["max DD"]) * 100 >= -1.5 and held)
        print(f"{n:32s} dSharpe full {d['full']:+.3f} train {d['train']:+.3f} test {d['test']:+.3f}"
              f" held {held!s:5s} -> {'PASS' if ok else 'fail'}{' (check only)' if 'check' in n else ''}")


if __name__ == "__main__":
    main()
