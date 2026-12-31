"""Does every adopted part still earn its place in today's book? And the VIX / DXY timing check.

Asked 2026-12-31 (review of the research conventions). Each alpha and overlay was admitted
against the book of its day, under the rule of its day (Sharpe over zero before 2026-12-18,
no interleaved check before 2026-12-20). None has been removed from today's book and
re-judged under today's rule. Two parts.

**A. Leave-one-out.** Today's saved book (``core_multiasset`` with its overlays, net of
borrowing) against the same book without one part:
  alphas   trend (EMA-200), ewmac, trend budget (both), vrp, dollar_value -- weight 0, the
           rest of ``ALPHAS`` and ``PORTFOLIO`` unchanged (risk aversion not re-fitted, so
           a removed alpha also shrinks the book a little; the paired blocks are
           vol-matched, which takes that out);
  overlays treasury_month_end, vix_hedge, pension_rebalance, treasury_auction_10y,
           treasury_auction_30y -- the overlay's return left out (they are additive).
Priors only (every alpha off) is printed for reference.

**B. Input timing.** The engine sizes the book that earns day t from the close of t-1, filled
at that close (16:00). The VIX close prints at 16:15 and DXY's around 17:00, after the fill:
a small look-ahead (``AUDIT`` open item). The conservative bound reads each a day late:
  vrp_vix_lag  VRP reads the VIX one row late (the VIX hedge unchanged);
  all_vix_lag  every VIX reader one row late (VRP and the VIX hedge);
  dxy_lag      the dollar value score one row late;
  all_lag      all of the above.

**Fixed before running (2026-12-31).** All with ``adoption_check`` (Sharpe over T-bills,
2008-09-10 .. 2026-10-30, production reported only), not logged as trials (re-checks of
adopted parts, not candidates).
* A: each part as the variant over the book without it, rule ``alpha`` at one candidate
  (t 1.5). Verdicts: **earns its place** (passes); **positive, unproven** (gain > 0 and
  block t > 0 but fails a criterion); **review** (gain <= 0 or block t <= 0). A "review"
  is a flag for the user, not a removal: removal is its own decision. Also printed: the
  family bar for 10 parts at once (t 2.2).
* B: each lagged variant against the saved book, rule ``no_harm``. VRP's own value with the
  late VIX is ``vrp_vix_lag`` over the book without VRP (part A's ablation), rule ``alpha``;
  VRP stays adopted only if it passes there too.
* The saved book's deflated Sharpe at N = 100 / 350 / 1000 trials and a spread of 0.05 /
  0.10 between variants (no trial log existed before today; 117 studies x ~3 candidates is
  the middle guess).

**Result (2026-12-31, data to 2026-12-29, book as of cd584f9: XLK / QQQ prior 0.35): the
overlays hold up; the alphas no longer earn their place one by one; the VIX look-ahead is
immaterial.** Saved book 1.353 over T-bills (2008-09 .. 2026-10). The same study run an hour
earlier on the book before cd584f9 (tech prior 0.30, book 1.284) is given after each point:
the tech prior took over much of what the alphas did, since tech is the asset trend and VRP
most often overweighted.

* A, overlays (little changed by the prior): pension rebalancing +0.031 (t 2.18) and the 30y
  auction +0.053 (t 2.86) earn their place; month-end +0.085 (t 1.83) fails only on max
  drawdown (it deepens it by more than 1.5 points); VIX hedge +0.049 (t 1.10, train -0.049),
  insurance that does not pay for itself in Sharpe; 10y auction +0.012 (t 1.29).
* A, alphas: **REVIEW** for EMA-200 alone (-0.013, t -0.43) and EWMAC alone (-0.020, t -0.69),
  each worse than nothing given the other; the trend budget (both) +0.030 (t 0.46; before
  +0.140, t 1.79, a pass); VRP +0.033 (t 0.90; before +0.062, t 1.55, a pass); dollar value
  +0.009 (t 0.55; before +0.029, t 2.04, a pass); all four over priors only +0.035 (t 0.53;
  before +0.116, t 1.46). At the 10-part family bar (t 2.46) only the 30y auction passes,
  before and after.
* Power: the minimum detectable gain is 0.02-0.04 for the small overlays and dollar value,
  0.07-0.15 for trend and VRP: those cannot be proven one at a time over 18 years.
* Production (40 days, reported only): the alphas' differences are mostly negative (VRP
  -0.35, trend -0.28, all alphas -0.41): the Nov-Dec 2026 drawdown came through them. Too
  short to judge.
* B: reading the VIX a day late (an upper bound on the 15-minute look-ahead) moves the book
  -0.012 +/- 0.035 (test -0.028, failing no-harm on the test half at -0.02; before -0.004);
  VRP's gain +0.021 late against +0.033 as saved (before +0.059 vs +0.062). Small against
  its error either way. DXY a day late: +0.000.
* C: deflated Sharpe ~1.000 at every N and spread: the book's edge is not a selection
  artifact. The hurdle (best of N skill-less variants) is 0.13-0.33, a fair guess at how
  much of 1.353 is selection.
* Not decided here: whether to drop or re-weight trend, EWMAC or VRP given the 0.35 tech
  prior (and whether the prior, adopted as a bet, should be judged before the alphas are).

Usage:
    uv run python research/research_ablation.py [--workers 8]
"""

from __future__ import annotations

import argparse
import dataclasses
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import tbill_returns  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.config import EVAL_START, TEST_END  # noqa: E402
from quantzy.data.bundle import DataBundle  # noqa: E402
from quantzy.research import (  # noqa: E402
    adoption_check,
    deflated_sharpe,
    format_check,
    t_required,
)
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategies import overlays  # noqa: E402

ALPHA_DROPS = {"trend": ("trend",), "ewmac": ("ewmac",), "trend budget": ("trend", "ewmac"),
               "vrp": ("vrp",), "dollar_value": ("dollar_value",),
               "priors only": ("trend", "ewmac", "vrp", "dollar_value")}
TIMING = ("vrp_vix_lag", "all_vix_lag", "dxy_lag", "all_lag")


def lagged(b: DataBundle, panels: tuple[str, ...]) -> DataBundle:
    """The bundle with ``panels`` read one row late."""
    return DataBundle({k: (b[k].shift(1) if k in panels else b[k]) for k in b})


def run_one(name: str):
    b = core.load()
    alphas = dict(core.ALPHAS)
    if name in ALPHA_DROPS:
        alphas = {k: v for k, v in alphas.items() if k not in ALPHA_DROPS[name]}
    elif name == "vrp_vix_lag":
        b = DataBundle({**{k: b[k] for k in b}, "vix_lag": b["vix"].shift(1)})
        sig, k = core.ALPHAS["vrp"]
        alphas["vrp"] = (dataclasses.replace(sig, vix_panel="vix_lag"), k)
    elif name == "all_vix_lag":
        b = lagged(b, ("vix",))
    elif name == "dxy_lag":
        b = lagged(b, ("dollar_value",))
    elif name == "all_lag":
        b = lagged(b, ("vix", "dollar_value"))
    else:
        assert name == "saved", name
    warm = core.warmup(core.load(), core.build())  # the saved book's start, for every run
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(b, core.build(alphas=alphas))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    equity = res.weights.reindex(columns=core.EQUITY).fillna(0.0).sum(axis=1)
    ov = {}
    for o in overlays(core):
        kw = {"equity": equity} if getattr(o, "USES_EQUITY", False) else {}
        ov[o.NAME] = o.backtest_returns(b, **kw).reindex(r.index).fillna(0.0)
    return name, r, pd.DataFrame(ov)


def verdict(c: dict) -> str:
    if c["passed"]:
        return "earns its place"
    if c["gain"] > 0 and c["block_t"] > 0:
        return "positive, unproven"
    return "REVIEW"


def main(workers: int) -> None:
    pd.set_option("display.width", 250)
    names = ["saved", *ALPHA_DROPS, *TIMING]
    with ProcessPoolExecutor(workers) as pool:
        out = {n: (r, ov) for n, r, ov in pool.map(run_one, names)}
    b = core.load()
    book = {n: r + ov.sum(axis=1) for n, (r, ov) in out.items()}
    saved = book["saved"]
    rf = tbill_returns(b, saved.index)
    print(f"Saved book {saved.index[0].date()} .. {saved.index[-1].date()}; judged "
          f"{EVAL_START} .. {TEST_END}. Family bar for 10 parts: t {t_required(1.5, 10):.2f}")

    print("\nA. Leave-one-out: each part over the book without it (rule alpha, 1 candidate)")
    rows = []
    for n in ALPHA_DROPS:
        c = adoption_check(saved, book[n], rf)
        rows.append((f"alpha {n}", c))
    r_saved, ov_saved = out["saved"]
    for o in ov_saved.columns:
        without = r_saved + ov_saved.drop(columns=o).sum(axis=1)
        rows.append((f"overlay {o}", adoption_check(saved, without, rf)))
    for label, c in rows:
        print(f"{format_check(label, c)}  [{verdict(c)}]")

    print("\nB. Input timing: lagged inputs against the saved book (rule no_harm)")
    for n in TIMING:
        print(format_check(n, adoption_check(book[n], saved, rf, rule="no_harm")))
    c = adoption_check(book["vrp_vix_lag"], book["vrp"], rf)
    print("VRP with the late VIX, over the book without VRP (rule alpha):")
    print(f"{format_check('vrp (late VIX)', c)}  [{verdict(c)}]")
    c0 = adoption_check(saved, book["vrp"], rf)
    print(f"{format_check('vrp (as saved)', c0)}  [{verdict(c0)}]")

    print("\nC. Deflated Sharpe of the saved book (2008-09-10 .. 2026-10-30, over T-bills)")
    s = saved.loc[EVAL_START:TEST_END]
    for sd in (0.05, 0.10):
        for n in (100, 350, 1000):
            d = deflated_sharpe(s, rf, n_trials=n, sr_std=sd)
            print(f"  N {n:5d} spread {sd:.2f}: Sharpe {d['sharpe']:.3f} hurdle {d['sr0']:.3f}"
                  f" DSR {d['dsr']:.3f} (PSR {d['psr']:.4f}; skew {d['skew']:+.2f}, "
                  f"kurt {d['kurtosis']:.1f})")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=8)
    main(ap.parse_args().workers)
