"""Tech Sharpe prior 0.35 against 0.30, under ``adoption_check``, with trend kept.

Asked 2026-12-31. ``research_tech_prior_rerun`` took XLK + QQQ at 0.35 (cd584f9) as a bet,
on a lenient rule (test Sharpe within 0.05, history drawdown no more than 3 points deeper,
no gain required). ``research_ablation`` then found the 0.35 prior crowds out the alphas:
the trend budget's gain fell from +0.140 (t 1.79, a pass) at 0.30 to +0.030 (t 0.46). The
user wants trend kept, so the question is whether 0.35 is worth what it displaces, judged
by today's rule.

**Fixed before running (2026-12-31).** Two books, every alpha (trend included) and overlay as
saved, net of borrowing: XLK + QQQ at 0.35 (saved since cd584f9) and at 0.30 (the class
prior, as before). Sharpe over T-bills.
* Main test: 0.35 as the variant over 0.30, rule ``alpha``, one candidate (t 1.5), logged
  as a trial. A pass means the data support 0.35.
* Bet test: the same, rule ``no_harm``. If only this passes, 0.35 is a bet the data neither
  support nor reject.
* Reported, not judged: history (proxy run, to 2008-09-09) Sharpe and max drawdown;
  production; average XLK + QQQ weight in test; the trend budget's gain at each prior.

**Result (2026-12-31, data to 2026-12-29): 0.35 fails the alpha rule on one criterion and
passes no-harm: a bet the data neither support nor reject. Trend earns its place only at 0.30.**

* 0.35 over 0.30, trend in both: +0.068 (train +0.069, test +0.073), gain +0.068 +/- 0.076,
  block t 1.75 (bar 1.5), positive without the best year; fails the folds: +0.202 / -0.057,
  the gain sits in one fold, as in ``research_tech_prior_rerun`` (+0.20 / -0.05).
* The two substitute: trend's gain is +0.140 (t 1.79, a pass) at 0.30 and +0.030 (t 0.46) at
  0.35. Both are tilts towards tech in the years it led, so each takes most of the other's gain.
* Reported only: history (proxy, to 2008-09) 0.693 vs 0.711, max drawdown -23.6% vs -22.1%;
  XLK + QQQ in test average 28.3% vs 15.2% of capital, peak 45.2% vs 33.0%; production
  (40 days) the same for both (-3.48 vs -3.56, annualized; the Nov-Dec drawdown).
* Decision (the user's, 2026-12-31): keep 0.35 as an explicit bet on tech's moats; the
  concentration is accepted. To be replaced by a rule-based moat prior (IDEAS.md idea 26) or
  the forward-EPS prior (idea 11), whichever comes first.

Usage:
    uv run python research/research_tech_prior_recheck.py
"""

from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import tbill_returns, with_overlays  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.config import EVAL_START, TEST_END, TEST_START  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import adoption_check, format_check  # noqa: E402
from quantzy.signals import CarrySharpePrior, Identity  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategies import core_proxies  # noqa: E402

PRIORS = (0.35, 0.30)
LOADERS = {"actual": core.load, "proxy": core_proxies.load}


def alphas(tech: float, trend: bool = True) -> dict:
    prior = CarrySharpePrior({**core.PRIOR_SR, "XLK": tech, "QQQ": tech},
                             carry_vol=core.CARRY_VOL, carry_weight=0.5,
                             normalizer=Identity())
    out = {**core.ALPHAS, "prior": (prior, 1.0)}
    if not trend:
        out = {k: v for k, v in out.items() if k not in ("trend", "ewmac")}
    return out


def run(args):
    tech, data, trend = args
    b = LOADERS[data]()
    warm = core.warmup(b, core.build())
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(
        b, core.build(alphas=alphas(tech, trend)))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return (tech, data, trend), full, tbill_returns(b, full.index), res.weights


def main() -> None:
    jobs = [(t, d, True) for t in PRIORS for d in LOADERS] + [(t, "actual", False)
                                                            for t in PRIORS]
    with ProcessPoolExecutor(6) as pool:
        out = {k: (r, rf, w) for k, r, rf, w in pool.map(run, jobs)}
    (v, rf, _), (b, _, _) = out[(0.35, "actual", True)], out[(0.30, "actual", True)]

    print(f"Judged {EVAL_START} .. {TEST_END}; 0.35 as the variant over 0.30 (trend in both)")
    c = adoption_check(v, b, rf, study="research_tech_prior_recheck", name="tech 0.35 vs 0.30")
    print(format_check("alpha rule", c))
    print(format_check("no-harm rule", adoption_check(v, b, rf, rule="no_harm")))

    print("\nTrend budget's gain at each prior (book with trend over book without):")
    for t in PRIORS:
        wt, wo = out[(t, "actual", True)][0], out[(t, "actual", False)][0]
        print(format_check(f"trend at tech {t:.2f}", adoption_check(wt, wo, rf)))

    print("\nReported only:")
    for t in PRIORS:
        rp, rfp, _ = out[(t, "proxy", True)]
        h = rp.loc[:"2008-09-09"]
        w = out[(t, "actual", True)][2].loc[TEST_START:TEST_END]
        tech_w = w.reindex(columns=["XLK", "QQQ"]).fillna(0.0).sum(axis=1)
        ra = out[(t, "actual", True)][0]
        print(f"  tech {t:.2f}: history Sharpe {sharpe_ratio(h, rfp.loc[h.index]):.3f} max DD "
              f"{max_drawdown(h):.1%} | full {sharpe_ratio(ra.loc[:TEST_END], rf):.3f} | "
              f"production {sharpe_ratio(ra.loc['2026-11-01':], rf):+.2f} | XLK+QQQ in "
              f"test avg {tech_w.mean():.1%}, max {tech_w.max():.1%}")


if __name__ == "__main__":
    pd.set_option("display.width", 200)
    main()
