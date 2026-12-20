"""Expected return and vol: mu proportional to sqrt(vol) instead of vol.

Every alpha in the book is a Sharpe view times the asset's 60-day vol, so ``mu`` rises one
for one with vol, and mean-variance weights fall as ``1 / vol``. The user's objection
(2026-12-20): higher vol does not always bring higher expected return. The book's own data
say returns rise with vol but less than in proportion (``research_vix_buy``: forward 63-day
SPY +6.5% at VIX 30-40 against +1.9% below 15, Sharpe lower), and Moreira and Muir (2017)
find that cutting exposure as ``1 / variance`` beats ``1 / vol``. Across assets, the low-
volatility anomaly says high-vol assets do not earn their vol either.

**Fixed before running (2026-12-20).** Each alpha's output (prior, trend, EWMAC, VRP, dollar
value) is multiplied by ``(vol_lr / vol_60) ** (1 - a)``, ``vol_60`` the 60-day realized vol
the alphas use, ``vol_lr`` the trailing 10-year mean of it (2520 rows, from 504; until then
the factor is 1), both through ``t``:
  a = 1     saved (mu ~ vol)
  a = 0.5   the candidate: mu ~ sqrt(vol x vol_lr), weights fall as vol ** -1.5
  a = 0     check only: mu ~ vol_lr, constant expected return, weights ~ 1 / variance
So an asset at its long-run vol keeps its ``mu``; at twice that, the candidate gives it
1.41x, not 2x. Long-run vol differs across assets, so the cross-section keeps its order.
``PORTFOLIO`` is held fixed (risk aversion is not recalibrated): the book's vol may change,
and ``paired_blocks`` compares vol-matched.

Data: actual prices (2008-09-10 on, split 2017-07-26); proxy history reported only. Rule:
Sharpe over T-bills full at least +0.02, train and test not lower, the interleaved check
passed (both folds up, block t >= 1.5 or 55% of blocks, positive without the best block),
max drawdown no worse by more than 1.5 points. Reported: equity weight at the 2020 and 2022
lows and 63 days after (re-entry), gross in high-vol days.

**Result (2026-12-20, data to 2026-12-18): fails clearly; mu ~ vol stays.**

* a = 0.5: Sharpe over T-bills 1.140 against 1.217; train up (1.420 / 1.380), test down
  hard (1.022 / 1.216), since 2022 0.631 / 0.675; both interleaved folds lower (-0.073,
  -0.080), block t -1.38, -93 bp a year without the best block. Max drawdown shallower
  (-13.9% / -15.2%), vol a little lower (9.5% / 9.8%).
* a = 0 (check): 1.001, test 0.863, block t -2.26: monotone, the further from mu ~ vol the
  worse.
* Why: it is re-entry. The cost is in the months after crashes, when vol is still high and
  returns are best: equity weight 63 days after the 2020 low 46% saved, 28% at a = 0.5, 17%
  at a = 0; after the 2022 low 59% / 47% / 45%. Returns do rise less than vol in the VIX
  buckets, but mean-variance already cuts weights as 1 / vol; cutting harder (the Moreira-
  Muir 1 / variance) sells the rebounds, which VRP buys. Consistent with the out-of-sample
  critiques of volatility-managed portfolios (Cederburg, O'Doherty, Wang and Yan, 2020).

Usage:
    uv run python research/research_mu_vol_exponent.py
"""

from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import LOADERS, tbill_returns, with_overlays  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.data.bundle import DataBundle  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402
from quantzy.signals import Identity  # noqa: E402
from quantzy.signals.base import Signal  # noqa: E402
from quantzy.signals.indicators import realized_vol  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

SPLIT, START, TRAIN_END, TEST_END = "2017-07-26", "2008-09-10", "2017-07-25", "2026-10-30"
VARIANTS = {"saved (a=1)": None, "a=0.5": 0.5, "a=0 (check)": 0.0}
LOWS = {"2020 low": "2020-03-23", "2022 low": "2022-10-12"}


@dataclass(kw_only=True)
class VolExponent(Signal):
    """``inner.raw * (vol_lr / vol_60) ** (1 - a)``: an alpha whose ``mu`` grows as vol ** a."""

    name: ClassVar[str] = "vol_exponent"
    inner: Signal | None = None
    a: float = 0.5

    def raw(self, data: DataBundle) -> pd.DataFrame:
        out = self.inner.raw(data)
        vol = realized_vol(data.prices, 60, annualize=True)
        lr = vol.rolling(2520, min_periods=504).mean()
        g = (lr / vol.where(vol > 0)) ** (1 - self.a)
        return out * g.reindex_like(out).fillna(1.0)

    @property
    def min_history(self) -> int:
        return self.inner.min_history

    @property
    def asset_history(self) -> int:
        return getattr(self.inner, "asset_history", self.inner.min_history)


def strategy(a):
    if a is None:
        return core.build()
    alphas = {n: (VolExponent(inner=s, a=a, normalizer=Identity(), lag=s.lag), k)
              for n, (s, k) in core.ALPHAS.items()}
    return core.build(alphas=alphas)


def go(job):
    name, data = job
    b = LOADERS[data]()
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b, core.build())).run(
        b, strategy(VARIANTS[name]))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return name, data, full, tbill_returns(b, full.index), res.weights


def stats(r, rf, w) -> dict:
    sh = lambda a=None, z=None: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
    w = w.reindex(r.index).fillna(0.0)
    eq = w[core.EQUITY].sum(axis=1)
    gross = w[core.RISKY].sum(axis=1)
    hot = (r.rolling(21).std() * np.sqrt(252)).shift(1) > 0.15
    out = {"Sharpe full": sh(), "Sharpe train": sh(None, TRAIN_END),
           "Sharpe test": sh(SPLIT, TEST_END), "Sharpe 2022 on": sh("2022-01-01"),
           "CAGR": (1 + r).prod() ** (252 / len(r)) - 1, "vol": r.std() * np.sqrt(252),
           "max DD": max_drawdown(r), "gross": gross.mean(), "gross hi-vol": gross[hot].mean(),
           "equity w": eq.mean()}
    for k, d in LOWS.items():
        if d in eq.index:
            i = eq.index.get_loc(d)
            out[f"eq w {k}"] = eq.iloc[i]
            out[f"eq w {k} +63d"] = eq.iloc[min(i + 63, len(eq) - 1)]
    return out


def main() -> None:
    pd.set_option("display.width", 220)
    jobs = [(n, d) for d in ("actual", "proxy") for n in VARIANTS]
    with ProcessPoolExecutor(4) as pool:
        out = {(n, d): (r, rf, w) for n, d, r, rf, w in pool.map(go, jobs)}
    for d in ("actual", "proxy"):
        print(f"\n== {d}")
        print(pd.DataFrame({n: stats(*out[(n, d)]) for n in VARIANTS}).round(3).to_string())
    r0, rf, _ = out[("saved (a=1)", "actual")]
    print("\n== rule (actual)")
    for n in list(VARIANTS)[1:]:
        r1 = out[(n, "actual")][0]
        sh = lambda r, a=None, z=None: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
        dd = {k: sh(r1, a, z) - sh(r0, a, z) for k, a, z in
              (("full", None, None), ("train", None, TRAIN_END), ("test", SPLIT, TEST_END))}
        fs = fold_sharpe(r1, rf) - fold_sharpe(r0, rf)
        pb = paired_blocks(r1, r0, rf)
        robust = (fs > 0).all() and (pb["t"] >= 1.5 or pb["win_share"] >= 0.55) \
            and pb["ann_diff_ex_best_block"] > 0
        ok = dd["full"] >= 0.02 and dd["train"] >= 0 and dd["test"] >= 0 and robust \
            and (max_drawdown(r1) - max_drawdown(r0)) * 100 >= -1.5
        print(f"{n:12s} d full {dd['full']:+.3f} train {dd['train']:+.3f} test {dd['test']:+.3f}"
              f" | folds {fs.round(3).tolist()} block t {pb['t']:+.2f} win {pb['win_share']:.0%}"
              f" ex-best {pb['ann_diff_ex_best_block'] * 1e4:+.0f} bp"
              f" -> {'PASS' if ok else 'fail'}{' (check only)' if 'check' in n else ''}")


if __name__ == "__main__":
    main()
