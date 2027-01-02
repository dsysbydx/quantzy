"""What would a "less US" bet cost? Non-US equity priors at 0.30 (saved), 0.35 and 0.40.

Asked 2027-01-01, from ``research_macro_exposure`` (non-US minus US exposure ~0: the book
holds essentially no non-US-specific risk) and the regional discussion: each region's
non-US part has earned a negative Sharpe since 2008 (-0.26 Japan to -0.64 Europe), and at
equal 0.30 priors it expects only +0.08 to +0.12, so the optimizer holds 7% of NAV outside
the US. This prices the bet of expecting more from non-US equity; it is not an alpha claim.

**Fixed before running (2027-01-01).** The five non-US equity ETFs (EEM, IEV, EWJ, EPP, EWC)
at Sharpe prior 0.35 and 0.40 (and 0.30, the saved equity prior); everything else as saved
(XLK and QQQ 0.35, alphas, overlays, ``PORTFOLIO``). Actual prices and the proxy run.
* Reported: non-US share of the equity book (average, test, latest) and of NAV; Sharpe over
  T-bills by period, history (proxy, 1997-09 .. 2008-09) and 2000-07 (when non-US led);
  max drawdown, actual and proxy.
* ``adoption_check`` against the saved book, rule ``no_harm`` (a structural choice), n
  variants 2, logged; the alpha rule printed for reference. The choice is the user's.

**Result (2027-01-01, data to 2026-12-29): an expensive bet. Each +0.05 on the non-US prior
costs ~0.15 Sharpe since 2008 and buys little even when non-US led.**

  prior  non-US / equity          Sharpe 2008-26            history  2000-07  max DD (proxy)
         (2008-26 / test / now)   (train / test)            1997-2008
  0.30   9% / 6% / 0%             1.353 (1.442 / 1.283)     0.693    0.604    -14.5% (-23.6%)
  0.35   29% / 23% / 0%           1.205 (1.309 / 1.118)     0.708    0.657    -15.3% (-25.3%)
  0.40   55% / 44% / 14%          1.038 (1.084 / 0.996)     0.675    0.670    -16.7% (-28.0%)

* 0.35: -0.147 +/- 0.064 (block t -4.45, both folds and both halves lower); fails no-harm.
  0.40: -0.315 (t -4.62), also the drawdown limit. Neither is close.
* The history check does not rescue it: +0.015 (0.35) and -0.018 (0.40) over 1997-2008, and
  +0.05 to +0.07 in 2000-07, the years non-US led, against -0.15 to -0.32 since 2008; the
  proxy drawdown is deeper too (-25.3% / -28.0% vs -23.6%).
* The weights are very sensitive: +0.05 triples the non-US share (9% -> 29% of equity), as
  ``research_prior_sensitivity`` found for sector priors. With the regions 0.75-0.87
  correlated with the US, a small expected edge moves a lot of weight.
* Not adopted. More non-US, if wanted, is a diversification choice with a measured price
  (~0.15 Sharpe in-sample per +0.05), not a return bet the data support.

Usage:
    uv run python research/research_nonus_prior.py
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
from quantzy.config import TEST_END, TEST_START  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import adoption_check, format_check  # noqa: E402
from quantzy.signals import CarrySharpePrior, Identity  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategies import core_proxies  # noqa: E402

NONUS = ["EEM", "IEV", "EWJ", "EPP", "EWC"]
PRIORS = (0.30, 0.35, 0.40)


def alphas(p: float) -> dict:
    prior = CarrySharpePrior({**core.PRIOR_SR, **{t: p for t in NONUS}},
                             carry_vol=core.CARRY_VOL, carry_weight=0.5, normalizer=Identity())
    return {**core.ALPHAS, "prior": (prior, 1.0)}


def run_one(args):
    p, data = args
    b = (core.load if data == "actual" else core_proxies.load)()
    warm = core.warmup(b, core.build())
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(b, core.build(alphas=alphas(p)))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return (p, data), full, tbill_returns(b, full.index), res.weights


def main() -> None:
    pd.set_option("display.width", 220)
    jobs = [(p, d) for p in PRIORS for d in ("actual", "proxy")]
    with ProcessPoolExecutor(6) as pool:
        out = {k: v for k, *v in pool.map(run_one, jobs)}
    rows = {}
    for p in PRIORS:
        r, rf, w = out[(p, "actual")]
        hr, hrf, hw = out[(p, "proxy")]
        eq = w[core.EQUITY].sum(axis=1)
        share = w[NONUS].sum(axis=1) / eq
        sh = lambda x, f, a=None, z=None: sharpe_ratio(x.loc[a:z], f.loc[a:z])  # noqa: E731
        rows[f"non-US {p:.2f}"] = {
            "non-US / equity": share.loc[:TEST_END].mean(),
            "test": share.loc[TEST_START:TEST_END].mean(), "latest": share.iloc[-1],
            "non-US / NAV": w[NONUS].sum(axis=1).loc[:TEST_END].mean(),
            "Sharpe 08-26": sh(r, rf, None, TEST_END), "train": sh(r, rf, None, "2017-07-25"),
            "test Sh": sh(r, rf, TEST_START, TEST_END),
            "history": sh(hr, hrf, None, "2008-09-09"), "2000-07": sh(hr, hrf, "2000-01-01",
                                                                   "2007-12-31"),
            "max DD": max_drawdown(r.loc[:TEST_END]), "max DD proxy": max_drawdown(hr),
            "hist non-US/eq": (hw[NONUS].sum(axis=1) / hw[core.EQUITY].sum(axis=1))
            .loc[:"2008-09-09"].mean(),
        }
    pct = "{:.1%}".format
    print(pd.DataFrame(rows).T.to_string(formatters={
        **{c: pct for c in ("non-US / equity", "test", "latest", "non-US / NAV", "max DD",
                            "max DD proxy", "hist non-US/eq")},
        **{c: "{:.3f}".format for c in ("Sharpe 08-26", "train", "test Sh", "history",
                                        "2000-07")}}))
    base, rf, _ = out[(0.30, "actual")]
    print("\nAgainst the saved book (0.30):")
    for p in PRIORS[1:]:
        v = out[(p, "actual")][0]
        nh = adoption_check(v, base, rf, rule="no_harm", n_variants=2,
                            study="research_nonus_prior", name=f"non-US {p:.2f}")
        al = adoption_check(v, base, rf, n_variants=2)
        print(format_check(f"no-harm, non-US {p:.2f}", nh))
        print("   " + format_check(f"alpha, non-US {p:.2f}", al))


if __name__ == "__main__":
    main()
