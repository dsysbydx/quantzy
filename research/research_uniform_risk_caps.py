"""Uniform risk caps: one rule for every asset, sized from a principle rather than a percentile.

``research_risk_caps`` (2026-12-18) passed one variant, an equity-sleeve vol cap at 12% plus
an XLE + DBC cap at 25% of capital, but its variants were designed from hindsight: the
energy group because it is what the book holds now, the thresholds from the saved book's own
percentiles, the equity sleeve because it dominates risk today. One pass in seven, by 0.2
points over the bar, is what noise looks like. Not adopted. This study asks the question
again with rules that treat every asset alike.

Already settled, so not repeated: shrinking correlations toward zero (``research_shrinkage``,
no gain; it weakens the stock-bond hedge), risk-budget books (``research_risk_budget``,
0.82 / 0.90 against 1.13), class floors (``research_class_floors``).

**Fixed before running (2026-12-19), with no descriptive look at the saved book:**

  P    Per-position risk cap: every ETF's stand-alone ex-ante vol, ``w_i * sigma_i``, at most
       2.5% a year. The principle: no single position carries more than a quarter of the
       book's intended 10% vol (lambda 2 is calibrated to ~10%; ``PORTFOLIO``), i.e. the book
       rests on at least four bets. The same for every asset, so a volatile ETF (XLE, DBC,
       a tech sector) reaches it at a smaller weight than IEF, by its vol, not by its name.
       Convex: ``||F_i * w_i||_2 <= c`` for each ``i``, ``F`` the risk model's factor.
  B    Book vol ceiling: ex-ante vol of the whole book at most 12% a year
       (``constraints.max_vol``). 12% is the top of the 8-12% band ``PORTFOLIO`` names for
       lambda 2. Lambda trades return against risk but never cuts gross (the book sat near
       1.26-1.29x in every vol band); a ceiling de-levers when the risk model's vol rises.
  P+B  Both.

Reported only, not eligible for adoption: P at a third of book vol (3.3%), to see whether
the result hangs on the choice of a quarter.

Sharpe over the T-bill. Data: actual (2008-09-10 on, split 2017-07-26) and proxy history
(1995-10 on). Adoption rule, as in ``research_risk_caps``: (a) Sharpe full, train and test
on actual prices each no more than 0.03 below the saved book, and the proxy run's full Sharpe
too; (b) at least two of max drawdown (>= 1.5 points), worst 5-day loss (>= 1.5 points) and
Calmar (>= 0.05) better on actual or proxy history, and none worse by those margins on
either. Among passing variants, the best proxy Calmar. Reported, not in the rule: Sharpe since
2022, 2026 to date, the 2026-10-29 .. now drawdown, gross on all days and on high-vol days
(the book's trailing 21-day realized vol above 15%), the effective number of positions, and
the share of days each cap binds.

**Result (2026-12-19, data to 2026-12-17): none passes; no uniform cap is adopted.**

* P (position vol <= 2.5%) binds on 60% of weeks and diversifies the book (effective N 9.4
  against 7.1; gross 1.15x, 1.04x on high-vol days) but costs Sharpe: 1.157 against 1.213,
  test 1.089 against 1.216, since 2022 0.58 against 0.66. Tail barely moves (max drawdown
  -14.3% against -15.2%, proxy -20.5% against -20.8%); Calmar worse. At a third of book vol
  (check only) the same pattern, smaller: 1.193, test 1.118.
* B (book vol <= 12%) binds on 4% of weeks, cuts gross on high-vol days to 1.18x, and is the
  cheapest: 1.196 (test 1.184, -0.032, just outside the rule), max drawdown -13.9% against
  -15.2%; proxy max drawdown -20.4% and Calmar 0.62 against 0.65: no tail gain to buy.
* P+B: worst 5 days on proxy -10.0% against -12.0%, but Sharpe 1.163 and Calmar worse.
* Reading: the book's concentration is paid for. Forcing risk across positions removes the
  ones the priors and trend like most, and the tail does not improve, because the deep
  drawdowns (2008, 2020, 2022) hit everything at once. The current drawdown is the exception
  (P: -6.2% against -9.4%), one episode. The lever that remains is the return model
  (IDEAS idea 11), not a constraint.

Usage:
    uv run python research/research_uniform_risk_caps.py
"""

from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import LOADERS, tbill_returns, with_overlays  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.optimize import constraints as C  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

BOOK_VOL = 0.10
VARIANTS = {  # name: (per-position vol cap or None, book vol ceiling or None, eligible)
    "saved": (None, None, True),
    "P": (BOOK_VOL / 4, None, True),
    "B": (None, 0.12, True),
    "P+B": (BOOK_VOL / 4, 0.12, True),
    "P 1/3 (check)": (BOOK_VOL / 3, None, False),
}
SPLIT, START = "2017-07-26", "2008-09-10"
PERIODS = [("full", START, None), ("train", START, "2017-07-25"), ("test", SPLIT, "2026-10-30"),
           ("2022 on", "2022-01-01", None), ("2026", "2026-01-01", None)]


def position_vol_cap(cap: float, exclude=(core.CASH,)):
    """``w_i * sigma_i <= cap`` for every asset not excluded (long-only, so ``w_i >= 0``)."""
    skip = set(exclude)

    def _build(w, ctx):
        F = ctx.inputs.factor
        return [ctx.cp.norm(F[i, :] * w[i], 2) <= cap
                for i, t in enumerate(ctx.tickers) if t not in skip]

    return _build


def strategy(name: str):
    pos, book, _ = VARIANTS[name]
    s = core.build()
    if pos is not None:
        s.optimizer._constraints.append(position_vol_cap(pos))
    if book is not None:
        s.optimizer._constraints.append(C.max_vol(book))
    return s


def go(job):
    name, data = job
    b = LOADERS[data]()
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b, core.build())).run(
        b, strategy(name))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    exante = None
    if data == "actual":  # weekly ex-ante book vol and largest stand-alone position vol
        rm, rows = core.PORTFOLIO.risk_model(), {}
        for d in res.weights.loc[START:].index[::5]:
            S = rm.covariance(b, d).reindex(index=core.RISKY, columns=core.RISKY).fillna(0).values
            x = res.weights.loc[d, core.RISKY].values
            rows[d] = {"book": np.sqrt(x @ S @ x), "max pos": (x * np.sqrt(np.diag(S))).max()}
        exante = pd.DataFrame(rows).T
    return name, data, full, tbill_returns(b, full.index), res.weights, exante


def metrics(r: pd.Series, rf: pd.Series, w: pd.DataFrame, start: str) -> dict:
    r = r.loc[start:]
    e = r - rf.reindex(r.index).fillna(0.0)
    nav = (1 + r).cumprod()
    dd = nav / nav.cummax() - 1
    cagr = nav.iloc[-1] ** (252 / len(r)) - 1
    out = {f"Sharpe {k}": e.loc[a:z].mean() / e.loc[a:z].std() * np.sqrt(252) for k, a, z in PERIODS}
    w = w.reindex(r.index).fillna(0.0)
    gross = w[core.RISKY].sum(axis=1)
    hot = (r.rolling(21).std() * np.sqrt(252)).shift(1) > 0.15
    x = w[core.RISKY].div(gross, axis=0)
    out |= {"CAGR": cagr, "vol": r.std() * np.sqrt(252), "max DD": dd.min(),
            "worst 5d": ((1 + r).rolling(5).apply(np.prod, raw=True) - 1).min(),
            "Calmar": cagr / -dd.min(),
            "2026 YTD": (1 + r.loc["2026"]).prod() - 1,
            "Oct29-now": (1 + r.loc["2026-10-30":]).prod() - 1,
            "gross": gross.mean(), "gross hi-vol": gross[hot].mean(),
            "eff N": (1 / (x ** 2).sum(axis=1)).mean(),
            "equity w": w[core.EQUITY].sum(axis=1).mean()}
    return out


def main() -> None:
    jobs = [(n, d) for d in ("actual", "proxy") for n in VARIANTS]
    with ProcessPoolExecutor(4) as pool:
        out = list(pool.map(go, jobs))
    tables, binds = {}, {}
    for name, data, r, rf, w, exante in out:
        start = START if data == "actual" else r.index[0]
        tables.setdefault(data, {})[name] = metrics(r, rf, w, start)
        if exante is not None:
            pos, book, _ = VARIANTS[name]
            binds[name] = {
                "ex-ante book vol, median": exante["book"].median(),
                "ex-ante book vol, p90": exante["book"].quantile(0.9),
                "largest position vol, median": exante["max pos"].median(),
                "position cap binds": (exante["max pos"] >= pos - 1e-3).mean() if pos else np.nan,
                "book cap binds": (exante["book"] >= book - 1e-3).mean() if book else np.nan}
    for data, t in tables.items():
        print(f"\n== {data}")
        print(pd.DataFrame(t).round(3).to_string())
    print("\n== ex-ante risk, weekly (actual)")
    print(pd.DataFrame(binds).round(3).to_string())

    a, p = pd.DataFrame(tables["actual"]), pd.DataFrame(tables["proxy"])
    print("\n== rule")
    for n, (_, _, eligible) in VARIANTS.items():
        if n == "saved":
            continue
        sharpe_ok = all(a.loc[f"Sharpe {k}", n] >= a.loc[f"Sharpe {k}", "saved"] - 0.03
                        for k in ("full", "train", "test"))
        sharpe_ok &= p.loc["Sharpe full", n] >= p.loc["Sharpe full", "saved"] - 0.03
        better, worse = set(), set()
        for t in (a, p):
            d = {"DD": ((t.loc["max DD", n] - t.loc["max DD", "saved"]) * 100, 1.5),
                 "5d": ((t.loc["worst 5d", n] - t.loc["worst 5d", "saved"]) * 100, 1.5),
                 "Calmar": (t.loc["Calmar", n] - t.loc["Calmar", "saved"], 0.05)}
            better |= {k for k, (v, m) in d.items() if v >= m}
            worse |= {k for k, (v, m) in d.items() if v <= -m}
        ok = sharpe_ok and len(better) >= 2 and not worse
        tag = "PASS" if ok else "fail"
        print(f"{n:14s} Sharpe ok {sharpe_ok!s:5s} better {sorted(better)} worse {sorted(worse)}"
              f" -> {tag}{'' if eligible else ' (check only)'}")


if __name__ == "__main__":
    main()
