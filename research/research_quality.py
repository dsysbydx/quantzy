"""Quality: a long-short QMJ sleeve on top of the book, and QUAL as an asset in the optimizer.

``research_factor_exposure`` (2026-12-20) found the book short quality since 2022 (QMJ -0.13
on the equity sleeve) and QMJ the factor most against it (correlation -0.33). Two ways in:

1. **Sleeve.** AQR's Quality Minus Junk (USA, daily, a self-financing long-short return)
   added to the book's returns as an overlay, sized to a fixed vol: notional
   ``k_t = target / vol_t``, ``vol_t`` QMJ's trailing 252-day vol through ``t - 1``, ``k``
   capped at 2. Targets 3% and 5% a year. AQR's factors are paper portfolios, gross of costs:
   charged 1.5% a year per unit of notional (turnover plus the short side's borrow, an
   assumption; gross reported too). Tradable check: QUAL minus beta x SPY (beta from 252 days
   through ``t - 1``), notional 1, 0.2% a year cost, from 2014-08; QUAL loads only 0.15 on QMJ.
2. **Asset.** QUAL (iShares MSCI USA Quality, 2013-07) added to the 17 as an equity index ETF:
   trend, EWMAC and VRP as for the others, 2 bp to trade. Two priors: 0.30, the equity prior
   (expected not held, as SPY in ``research_universe_broad``), and 0.335, factor-derived:
   0.30 + QUAL's QMJ loading 0.15 (2013-2026) x QMJ's 1957-2008 premium 4.1% a year / QUAL's
   vol 17%. Run from the first date QUAL is warm, against the saved book on the same dates.

**Fixed before running (2026-12-20).** QMJ ends 2026-09-30, so the sleeve's window does too:
actual 2008-09-10 .. 2026-09-30 (split 2017-07-26) and proxy history (1995-10 on).

Adoption rule. Sleeve (net of the cost): Sharpe over T-bills at least +0.02 above the saved
book on actual prices, train and test each not lower, proxy full not lower, max drawdown no
worse by more than 1.5 points on either. QUAL: the same against the saved book on its window,
and QUAL held at 2% of NAV or more on average. Reported, not in the rule: the sleeve's own
Sharpe, its correlation with the book, and its return in the book's worst months and since
2022.

**Result (2026-12-20, QMJ to 2026-09-30): the QMJ sleeve at 3% passes on paper; nothing
tradable passes; not adopted.** Sharpe over T-bills, the saved book over the same window
(to 2026-09-30, so 1.258 rather than 1.213).

* QMJ 3%, net of 1.5% a year: 1.405 against 1.258 (train 1.667 / 1.380, test 1.184 /
  1.156), proxy 1.255 against 1.070; max drawdown -13.6% against -15.2% (proxy -17.1%
  against -20.8%), worst 5 days -7.2% against -8.7%. At 5% test is -0.025: fails.
* It works as a hedge, not a return source: the sleeve's own Sharpe is 0.23 net, but its
  correlation with the book is -0.31 daily, and it was up in 9 of the book's 10 worst
  months (2008-10 +3.6% at 5% vol, 2018-10 +2.8%; 2020-02 the exception, -1.3%).
* The gain is in train (+0.29) and fading: test +0.03, since 2022 -0.03; the sleeve lost
  money in 2023, 2024, 2025 and 2026. QMJ was published in 2013, so its earlier history was
  in-sample for its authors.
* Not tradable with ETFs. QUAL minus beta x SPY has a correlation of 0.20 with QMJ, Sharpe
  -0.06, and lowers the book from 1.112 to 1.046 (2014-08 on). The real factor needs a
  long-short stock book (hundreds of names, shorting) or a fund that runs one.
* QUAL as an asset, as expected: at 0.30 never held (weight 0, the book unchanged); at the
  factor-derived 0.335 held 2.0% on average (13% at most) and the book falls, 1.010 against
  1.029 (test 1.148 against 1.172), max drawdown -14.2% against -13.4%.
* (First run had a bug: the sleeve's vol was measured from the book's first day, so it sat
  at zero through 2008-09 .. 2009-03. Fixed; the numbers above are the fixed run.)

Usage:
    uv run python research/research_quality.py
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
sys.path.insert(0, str(ROOT / "research"))

from export import LOADERS, run, tbill_returns, with_overlays  # noqa: E402
from research_factor_exposure import factors  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.data import CachedReader, DataBundle, YFinanceReader  # noqa: E402
from quantzy.signals import CarrySharpePrior, Identity, VarianceRiskPremium  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.universe import Asset, Universe  # noqa: E402

START, END, SPLIT = "2008-09-10", "2026-09-30", "2017-07-26"
TARGETS, COST, K_CAP = (0.03, 0.05), 0.015, 2.0
QUAL_PRIORS = {"+ QUAL 0.30": 0.30, "+ QUAL 0.335": 0.335}


# ---- 1. sleeve -------------------------------------------------------------------------

def sleeve(q: pd.Series, target: float, cost: float) -> pd.Series:
    vol = q.rolling(252, min_periods=126).std().shift(1) * np.sqrt(252)
    k = (target / vol).clip(upper=K_CAP)
    return (k * q - k * cost / 252).fillna(0.0)


def stats(r: pd.Series, rf: pd.Series, start, end=END) -> dict:
    r = r.loc[start:end]
    e = r - rf.reindex(r.index).fillna(0.0)
    sh = lambda a, z: e.loc[a:z].mean() / e.loc[a:z].std() * np.sqrt(252)  # noqa: E731
    nav = (1 + r).cumprod()
    dd = nav / nav.cummax() - 1
    cagr = nav.iloc[-1] ** (252 / len(r)) - 1
    return {"Sharpe full": sh(None, None), "Sharpe train": sh(None, "2017-07-25"),
            "Sharpe test": sh(SPLIT, None), "Sharpe 2022 on": sh("2022-01-01", None),
            "CAGR": cagr, "vol": r.std() * np.sqrt(252), "max DD": dd.min(),
            "worst 5d": ((1 + r).rolling(5).apply(np.prod, raw=True) - 1).min(),
            "Calmar": cagr / -dd.min()}


def sleeve_part(data: str) -> tuple[dict, dict]:
    b = LOADERS[data]()
    r_core, w, *_ = run("strategy", data)
    book = with_overlays(r_core, b, w)
    rf = tbill_returns(b, book.index)
    qf = factors()["QMJ"].dropna()  # sized on QMJ's own history, not from the book's start
    q = qf.reindex(book.index).fillna(0.0)
    start = START if data == "actual" else book.index[0]
    runs = {"saved": book}
    for t in TARGETS:
        runs[f"+ QMJ {t:.0%}"] = book + sleeve(qf, t, COST).reindex(book.index).fillna(0.0)
        runs[f"+ QMJ {t:.0%} gross"] = book + sleeve(qf, t, 0.0).reindex(book.index).fillna(0.0)
    extra = {}
    if data == "actual":
        px = CachedReader(YFinanceReader()).history(["QUAL", "SPY"], start="2013-07-01")
        rr = px.pct_change().reindex(book.index)
        beta = (rr["QUAL"].rolling(252).cov(rr["SPY"]) / rr["SPY"].rolling(252).var()).shift(1)
        spread = (rr["QUAL"] - beta * rr["SPY"] - 0.002 / 252)
        first = spread.first_valid_index()
        extra["spread"] = spread.loc[first:]
        runs["+ QUAL-SPY spread"] = book + spread.fillna(0.0)
        extra["book"], extra["q"], extra["rf"] = book, q, rf
        extra["s5"] = sleeve(qf, 0.05, COST).reindex(book.index).fillna(0.0)
        extra["first"] = first
    table = {n: stats(r, rf, start) for n, r in runs.items()}
    if data == "actual":  # the tradable spread over its own window, against saved there
        a = extra["first"]
        table["saved, spread window"] = stats(book, rf, a)
        table["+ QUAL-SPY spread"] = stats(runs["+ QUAL-SPY spread"], rf, a)
    return table, extra


# ---- 2. QUAL as an asset ---------------------------------------------------------------

def load_qual(with_qual: bool) -> DataBundle:
    b = core.load()
    if not with_qual:
        return b
    extra = CachedReader(YFinanceReader()).history(["QUAL"], start="2013-07-01").reindex(b.index)
    px = pd.concat([b.prices.drop(columns=core.CASH), extra, b.prices[[core.CASH]]], axis=1)
    panels = {}
    for k in b:
        if k == "prices":
            continue
        p = b[k].reindex(columns=px.columns)
        if k in ("vix", "market", "vixy"):
            p["QUAL"] = b[k].iloc[:, 0]
        panels[k] = p
    return DataBundle.build(px, **panels)


def qual_strategy(prior: float):
    sr = {**core.PRIOR_SR, "QUAL": prior}
    alphas = {**core.ALPHAS,
              "prior": (CarrySharpePrior(sr, carry_vol=core.CARRY_VOL, carry_weight=0.5,
                                         normalizer=Identity()), 1.0),
              "vrp": (VarianceRiskPremium((*core.EQUITY, "QUAL"), normalizer=Identity()),
                      core.ALPHAS["vrp"][1])}
    pc = dataclasses.replace(core.PORTFOLIO,
                             execution_cost_bps={**core.EXECUTION_COST_BPS, "QUAL": 2.0})
    s = core.build(alphas=alphas, portfolio=pc)
    assets = list(core.UNIVERSE.assets)
    return dataclasses.replace(s, universe=Universe(
        name=core.NAME, assets=[*assets[:-1], Asset("QUAL", "QUAL", "etf"), assets[-1]]))


def qual_start() -> int:
    b = load_qual(True)
    s = core.build()
    per_asset = max([s.risk_model.min_history]
                    + [getattr(x, "asset_history", x.min_history) + x.lag + 1
                       for x in s.signals.values()])
    return max(core.warmup(b, s), b.index.get_loc(b.prices["QUAL"].first_valid_index()) + per_asset)


def qual_run(name: str):
    warm = qual_start()
    if name == "saved":
        b, s = load_qual(False), core.build()
    else:
        b, s = load_qual(True), qual_strategy(QUAL_PRIORS[name])
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(b, s)
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return name, full, tbill_returns(b, full.index), res.weights


# ---- main ------------------------------------------------------------------------------

def main() -> None:
    pd.set_option("display.width", 250)
    with ProcessPoolExecutor(5) as pool:
        sl = {d: pool.submit(sleeve_part, d) for d in ("actual", "proxy")}
        qj = [pool.submit(qual_run, n) for n in ("saved", *QUAL_PRIORS)]
        sl = {d: f.result() for d, f in sl.items()}
        qr = [f.result() for f in qj]

    for d, (table, _) in sl.items():
        print(f"\n== 1. sleeve, {d}")
        print(pd.DataFrame(table).round(3).to_string())
    ex = sl["actual"][1]
    book, q, rf, spread = ex["book"], ex["q"], ex["rf"], ex["spread"]
    print("\n== the sleeve itself (actual window)")
    s5 = ex["s5"].loc[START:END]
    m = pd.DataFrame({"book": book.loc[START:END], "QMJ 5% net": s5,
                      "QUAL-SPY": spread.reindex(book.loc[START:END].index)})
    print("own Sharpe:", (m.mean() / m.std() * np.sqrt(252)).round(2).to_dict())
    print("corr with book, daily:", m.corr().loc["book"].round(2).to_dict(),
          " monthly:", (1 + m).resample("ME").prod().sub(1).corr().loc["book"].round(2).to_dict())
    print("QUAL-SPY spread corr with QMJ:", round(spread.corr(q.reindex(spread.index)), 2))
    mon = (1 + m).resample("ME").prod().sub(1)
    worst = mon["book"].nsmallest(10)
    print("\nbook's 10 worst months, QMJ 5% sleeve and QUAL-SPY that month:")
    print(mon.loc[worst.index].round(4).to_string())
    print("\nby year, QMJ 5% net:", (1 + s5).resample("YE").prod().sub(1).round(3)
          .rename(lambda d: d.year).to_dict())

    print("\n== 2. QUAL as an asset")
    t = {}
    for name, r, rf_, w in qr:
        st = stats(r, rf_, r.index[0])
        st["start"] = r.index[0].date()
        st["w QUAL"] = w.reindex(columns=["QUAL"]).fillna(0.0)["QUAL"].mean()
        st["w QUAL max"] = w.reindex(columns=["QUAL"]).fillna(0.0)["QUAL"].max()
        st["w equity"] = w.reindex(columns=[*core.EQUITY, "QUAL"]).fillna(0.0).sum(axis=1).mean()
        t[name] = st
    qt = pd.DataFrame(t)
    print(qt.to_string())

    print("\n== rule")
    a, p = pd.DataFrame(sl["actual"][0]), pd.DataFrame(sl["proxy"][0])
    for n in [f"+ QMJ {x:.0%}" for x in TARGETS]:
        d = {k: a.loc[f"Sharpe {k}", n] - a.loc[f"Sharpe {k}", "saved"] for k in ("full", "train", "test")}
        ok = d["full"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0
        ok &= p.loc["Sharpe full", n] >= p.loc["Sharpe full", "saved"]
        ok &= all((x.loc["max DD", n] - x.loc["max DD", "saved"]) * 100 >= -1.5 for x in (a, p))
        print(f"{n:18s} dSharpe full {d['full']:+.3f} train {d['train']:+.3f} test {d['test']:+.3f}"
              f" proxy {p.loc['Sharpe full', n] - p.loc['Sharpe full', 'saved']:+.3f} -> {'PASS' if ok else 'fail'}")
    for n in QUAL_PRIORS:
        d = {k: qt.loc[f"Sharpe {k}", n] - qt.loc[f"Sharpe {k}", "saved"] for k in ("full", "train", "test")}
        held = qt.loc["w QUAL", n] >= 0.02
        ok = d["full"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0 and held
        ok &= (qt.loc["max DD", n] - qt.loc["max DD", "saved"]) * 100 >= -1.5
        print(f"{n:18s} dSharpe full {d['full']:+.3f} train {d['train']:+.3f} test {d['test']:+.3f}"
              f" held {held!s:5s} -> {'PASS' if ok else 'fail'}")


if __name__ == "__main__":
    main()
