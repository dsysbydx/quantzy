"""Sizing the pre-holiday overlay: Sharpe, drawdown and margin as the size k varies.

Asked 2027-01-02, after the user adopted ``pre_holiday`` (0.5x SPY on days -3 .. -1) as a
bet and asked whether the weight can be tuned. Choosing k at the full-period peak would fit
it to the sample that gave t 1.74, so this shows the shape and checks the size out of
sample. **Fixed before running (2027-01-02).**
* k in 0, 0.125, 0.25, 0.375, 0.5, 0.75, 1.0, 1.5; the saved book (core plus the other
  overlays) plus k x the overlay's unit return (``pre_holiday.backtest_returns`` at SIZE 1).
* Per k: Sharpe over T-bills 2008-09-10 .. 2026-10-30, train (to 2017-07-25), test (from
  2017-07-26); max drawdown; the largest gross exposure on window days, estimated as the
  core's gross plus k plus the month-end Treasury (0.5x) and pension (0.25x, its cap)
  overlays where their windows coincide, against the daily job's 1.95x scale-back line.
* Out of sample: the k with the best train Sharpe, then its test Sharpe against 0.25x and 0.5x.
* The mean-variance size implied by the overlay's own edge: ``k* = (mu_o - beta mu_b) /
  (lambda_b var_resid)``-style shares are not used (daily mean-variance on a 27-day rule
  gives many times NAV); reported instead is the Sharpe-maximizing k in closed form for
  adding a return stream to the book: ``k* = (mu_o / s_o - rho mu_b / s_b) / (s_o (mu_b /
  s_b - rho mu_o / s_o) / s_b)`` scaled to the book's vol, from train data.
A diagnostic of an adopted bet: not logged.

**Result (2027-01-02): keep 0.5x.** Sharpe 1.353 / 1.412 / 1.449 / 1.468 / 1.471 / 1.448 at
k 0 / 0.25 / 0.5 / 0.75 / 1.0 / 1.5 (max DD -14.5% / -14.9% / -15.2% / -15.6% / -16.9% /
-21.1%). Sharpe-maximizing k: train grid 0.70, closed form 0.71 train / 0.94 full / 1.24
test; the train curve is within 0.01 of its peak for k 0.50 .. 0.95. The train-picked 0.70
scores 1.401 on test against 1.380 at 0.5. Window days over the 1.95x margin line: ~86-96
for k <= 0.5 (mostly month-end days the job already scales back), 439 at 0.75: the core's
~1.26-1.3x gross caps k near 0.6. Rule: half the estimated optimum (half-Kelly, for an edge
at t 1.74, best of four windows), inside the flat top and under the margin cap: 0.5x.

Usage:
    uv run python research/research_pre_holiday_size.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import excess_sharpe, run, tbill_returns, with_overlays  # noqa: E402

from quantzy.config import TEST_END, TEST_START, TRAIN_END  # noqa: E402
from quantzy.metrics import max_drawdown  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategies import pension_rebalance as pr  # noqa: E402
from quantzy.strategies import pre_holiday as ph  # noqa: E402
from quantzy.strategies import treasury_month_end as tme  # noqa: E402

KS = (0.0, 0.125, 0.25, 0.375, 0.5, 0.75, 1.0, 1.5)
LIMIT = 1.95


def main() -> None:
    pd.set_option("display.width", 200)
    b = core.load()
    r_core, w, *_ = run("strategy")
    full = with_overlays(r_core, b, w)
    rf = tbill_returns(b, full.index)
    unit = ph.backtest_returns(b).reindex(full.index).fillna(0.0) / ph.SIZE
    base = full - ph.SIZE * unit  # the book without the pre-holiday overlay
    base, unit, rf = base.loc[:TEST_END], unit.loc[:TEST_END], rf.loc[:TEST_END]
    win = ph.in_window(base.index)
    me = tme.in_window(base.index)
    gross = w.drop(columns=core.CASH).abs().sum(axis=1).reindex(base.index).ffill()

    rows = {}
    for k in KS:
        v = base + k * unit
        g = (gross + k + (tme.SIZE + pr.SIZE) * me)[win]
        rows[k] = {"Sharpe": excess_sharpe(v, rf), "train": excess_sharpe(v.loc[:TRAIN_END], rf),
                   "test": excess_sharpe(v.loc[TEST_START:], rf), "max DD": max_drawdown(v),
                   "max gross in window": g.max(),
                   "window days over 1.95x": int((g > LIMIT).sum())}
    t = pd.DataFrame(rows).T
    t.index.name = "k"
    print(t.to_string(formatters={"Sharpe": "{:.3f}".format, "train": "{:.3f}".format,
                                  "test": "{:.3f}".format, "max DD": "{:.1%}".format,
                                  "max gross in window": "{:.2f}x".format}))

    fine = np.round(np.arange(0, 2.01, 0.05), 2)
    tr = pd.Series({k: excess_sharpe((base + k * unit).loc[:TRAIN_END], rf) for k in fine})
    kt = float(tr.idxmax())
    te = {k: excess_sharpe((base + k * unit).loc[TEST_START:], rf) for k in (kt, 0.25, 0.5)}
    print(f"\nbest k on train (grid 0..2 by 0.05): {kt:.2f} (train Sharpe {tr.max():.3f}); "
          f"test Sharpe at it {te[kt]:.3f}, at 0.25 {te[0.25]:.3f}, at 0.5 {te[0.5]:.3f}")

    def closed_form(a, z) -> float:
        e_b = (base - rf).loc[a:z]
        e_o = unit.loc[a:z]  # already over cash
        mb, sb, mo, so = e_b.mean(), e_b.std(), e_o.mean(), e_o.std()
        rho = e_b.corr(e_o)
        # weights on (book, overlay) maximizing Sharpe: Sigma^-1 mu, book's weight set to 1
        cov = np.array([[sb**2, rho * sb * so], [rho * sb * so, so**2]])
        x = np.linalg.solve(cov, np.array([mb, mo]))
        return x[1] / x[0]

    print("Sharpe-maximizing k in closed form: train "
          f"{closed_form(None, TRAIN_END):.2f}, test {closed_form(TEST_START, None):.2f}, "
          f"full {closed_form(None, None):.2f}")
    f = tr.reindex(fine)
    flat = f[f >= f.max() - 0.01].index
    print(f"train Sharpe within 0.01 of its peak for k {flat.min():.2f} .. {flat.max():.2f}")


if __name__ == "__main__":
    main()
