"""Tech Sharpe prior, rerun: XLK and QQQ at 0.35 on the current book.

``research_tech_prior`` (2026-11-03) left XLK + QQQ at 0.35 as the candidate, pending the
user's call; 0.40 failed its drawdown rule. Since then the book changed (EFA split into IEV /
EWJ / EPP / EWC, borrowing at T-bill + 1%, the VIX hedge's exposure part) and studies measure
Sharpe over T-bills. The user decided on 2026-12-31 to take the nudge as an explicit bet
ahead of the forward-EPS data, subject to this rerun.

**Fixed before running (2026-12-31).** Variants: saved; XLK + QQQ 0.35 (the candidate);
XLK + QQQ 0.40 (reference). Everything else as saved, overlays included (sized on the book's
equity weight). Periods: history (proxy run, to 2008-09-09), train, test, production.
Reported: Sharpe over T-bills, return, vol, max drawdown, worst day; average and latest
XLK, QQQ and total equity weight; the interleaved check on actual data.

Rule (the original one): a nudge is acceptable if test Sharpe is within 0.05 of the saved
book's and the history max drawdown is no more than 3 points deeper. It is a bet, so no
Sharpe gain is required; the interleaved check is reported, not required.

**Result (2026-12-31, data to 2026-12-29): both pass the rule now; 0.40 only just.**
Sharpe over T-bills, saved / 0.35 / 0.40: history (proxy) 0.71 / 0.69 / 0.66, train 1.37 /
1.44 / 1.48, test 1.21 / 1.28 / 1.37. History max drawdown -22.1% / -23.6% / -25.1% (1.5
and 2.9 points deeper against the 3-point limit; in the first run 0.40 was 3.3+ deeper).
Full actual +0.069 / +0.134; interleaved folds +0.20 / -0.05 (0.35) and +0.34 / -0.05
(0.40): the gain sits in one fold; block t 1.81 / 2.05, win share 62% / 60%, still positive
without the best year (2020). Concentration: average XLK + QQQ in test 15.2% saved, 28.3%
at 0.35, 37.5% at 0.40; the pair's peak 33% / 45% / 52% of capital (52% is both at the 20%
cap at 1.3x). Latest (2026-12-29): XLK 9.7% / 14.6% / 18.6%, QQQ 0 in all three. Production
(2 months) is the same for all. Decision: the user's call, taken as a bet.

Usage:
    uv run python research/research_tech_prior_rerun.py
"""

from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import tbill_returns, with_overlays  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.config import TRADING_DAYS  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402
from quantzy.signals import CarrySharpePrior, Identity  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategies import core_proxies  # noqa: E402

PERIODS = {"history": (None, "2008-09-09"), "train": ("2008-09-10", "2017-07-25"),
           "test": ("2017-07-26", "2026-10-30"), "production": ("2026-11-01", None)}
VARIANTS = {"saved": {}, "XLK+QQQ 0.35": {"XLK": 0.35, "QQQ": 0.35},
            "XLK+QQQ 0.40": {"XLK": 0.40, "QQQ": 0.40}}
LOADERS = {"actual": core.load, "proxy": core_proxies.load}


def alphas(nudge: dict[str, float]) -> dict:
    prior = CarrySharpePrior({**core.PRIOR_SR, **nudge}, carry_vol=core.CARRY_VOL,
                             carry_weight=0.5, normalizer=Identity())
    return {**core.ALPHAS, "prior": (prior, 1.0)}


def run(args):
    variant, data = args
    b = LOADERS[data]()
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b, core.build())).run(
        b, core.build(alphas=alphas(VARIANTS[variant])))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return variant, data, full, tbill_returns(b, full.index), res.weights.reindex(full.index)


def main() -> None:
    pd.set_option("display.width", 200)
    jobs = [(v, d) for v in VARIANTS for d in LOADERS]
    with ProcessPoolExecutor(6) as pool:
        out = {(v, d): (r, rf, w) for v, d, r, rf, w in pool.map(run, jobs)}
    rows = []
    for (v, d), (r, rf, w) in out.items():
        for p, (a, z) in PERIODS.items():
            if (p == "history") != (d == "proxy"):
                continue
            rr, ww = r.loc[a:z], w.loc[a:z]
            if len(rr) < 21:
                continue
            eq = ww.reindex(columns=core.EQUITY).sum(axis=1)
            rows.append({"period": p, "variant": v, "sharpe": sharpe_ratio(rr, rf.loc[a:z]),
                         "ret": rr.mean() * TRADING_DAYS, "vol": rr.std() * np.sqrt(TRADING_DAYS),
                         "max DD": max_drawdown(rr), "worst day": rr.min(),
                         "XLK": ww["XLK"].mean(), "QQQ": ww["QQQ"].mean(),
                         "XLK+QQQ max": (ww["XLK"] + ww["QQQ"]).max(), "equity": eq.mean()})
    t = pd.DataFrame(rows).set_index(["period", "variant"]).loc[list(PERIODS)]
    fmt = {c: "{:.2f}" if c == "sharpe" else "{:.1%}" for c in t.columns}
    print("Book (core + overlays), Sharpe over T-bills; weights are share of capital")
    print(t.apply(lambda c: c.map(fmt[c.name].format)).to_string())

    r0, rf, w0 = out[("saved", "actual")]
    print(f"\nLatest weights {r0.index[-1].date()} (actual data):")
    for v in VARIANTS:
        w = out[(v, "actual")][2].iloc[-1]
        top = w[core.RISKY].sort_values(ascending=False).head(6)
        print(f"   {v:14s} XLK {w['XLK']:.1%}  QQQ {w['QQQ']:.1%}  equity "
              f"{w.reindex(core.EQUITY).sum():.1%}  | top: "
              + ", ".join(f"{k} {x:.0%}" for k, x in top.items()))

    print("\nRule and interleaved check (actual data for test and folds; proxy for history)")
    for v in list(VARIANTS)[1:]:
        r = out[(v, "actual")][0]
        d_test = t.loc[("test", v), "sharpe"] - t.loc[("test", "saved"), "sharpe"]
        d_dd = (t.loc[("history", v), "max DD"] - t.loc[("history", "saved"), "max DD"]) * 100
        fs = fold_sharpe(r, rf) - fold_sharpe(r0, rf)
        pb = paired_blocks(r, r0, rf)
        ok = d_test >= -0.05 and d_dd >= -3.0
        print(f"   {v:14s} test {d_test:+.3f}, history DD {d_dd:+.1f} pts -> "
              f"{'acceptable' if ok else 'fails the rule'} | full "
              f"{sharpe_ratio(r, rf) - sharpe_ratio(r0, rf):+.3f}, folds "
              f"{fs.round(3).tolist()}, block t {pb['t']:+.2f}, win {pb['win_share']:.0%}, "
              f"ex-best-year {pb['ann_diff_ex_best_year']:+.4f} (best {pb['best_year']})")


if __name__ == "__main__":
    main()
