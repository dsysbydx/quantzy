"""Drawdown bounce: more expected return the deeper an asset sits below its 1-year high.

The user's idea (2026-12-20): score 0.5 when an asset's drawdown is at least ``A`` long-term
vols, 1 at ``2A``, 2 at ``4A``, else 0. No confirmation: ``research_rebound`` found that
buying inside a drawdown before any sign of a turn paid better than waiting for one, and VRP
(at its most bullish near lows) already works; this asks whether the depth itself, per asset
and in every class, carries a premium the book lacks.

Definitions (causal, close through ``t``, traded at ``t + 1`` by the signal's lag):
  drawdown   ``1 - close / max(close over the last 252 days)``; the 1-year high, so a decade
             under water (EEM since 2007, DBC since 2008) does not read as a standing bargain
  LT vol     realized vol of daily returns over 1260 days (504 minimum), annualized
  depth      drawdown / LT vol
  score      0.5 if depth >= A, 1 if >= 2A, 2 if >= 4A, else 0; in Sharpe units, added to
             ``mu`` through ``PanelScore`` at weight ``k`` (so +0.5k / +k / +2k of Sharpe)

**Fixed before any return was looked at (2026-12-20)**, after a look at the score alone
(2008-09 on, 17 ETFs): depth's pooled 50 / 90 / 99th percentiles are 0.25 / 1.05 / 2.05
LT vols. Only A = 0.5 uses all three tiers (0 / 0.5 / 1 / 2 on 70 / 19 / 10 / 1% of
asset-days); at A = 0.75 or 1 the top tier never fires. A = 0.5 is 0.5, 1 and 2 annual
vols: for SPY about 8%, 16% and 32%, a correction, a bear market, a crash. The score is
never negative, so it is partly a standing tilt: mean 0.21, highest for DBC 0.43, UUP 0.37,
TLT 0.36, IEF 0.32 (low-drift assets sit below their high more often), sectors 0.12-0.16.
Weight by the house rule, the trend budget's train-window dispersion in Sharpe units
(0.067): k = 0.16 at A = 0.5.

Variants (everything else saved, overlays as saved):
  all k.16      A 0.5, k 0.16, every ETF but cash (the candidate)
  all k.08      half weight
  equity k.16   the 12 equity ETFs only (where ``research_rebound`` and VRP point)
  check A.75    A 0.75 at its matched k 0.24, all ETFs; reported only, not eligible

Step 1, the score's IC: pooled time-series IC (Pearson), forward 1 / 21 / 63-day returns
over 60-day vol, ``ic_summary`` with the horizon's overlap correction, full / train / test;
and the mean forward 63-day return in LT vols by tier, equities and the rest.

Adoption rule: (1) 21-day IC > 0 with t >= 2 on actual data, positive in train and in test;
(2) in the book, Sharpe over T-bills full at least +0.02 above saved on actual prices,
neither train nor test lower, proxy full not lower, and max drawdown no worse by more than
1.5 points on either. Among passing variants the higher full Sharpe.

**Result (2026-12-20, data to 2026-12-17): fails at both steps; not adopted.**

* IC (A 0.5, all ETFs): none at any horizon. 21-day IC -0.006 (t -0.15), train -0.031, test
  +0.019; 1-day +0.003 (t 0.3), 63-day +0.002 (t 0.04).
* The bounce is there in raw returns for equities but not per unit of risk. Forward 63-day
  return in LT vols rises with the tier (0.13 at 0, 0.21 / 0.28 / 0.26 at 0.5 / 1 / 2;
  the 2-tier's test 1.87 is 2020 alone), but the IC divides by the current 60-day vol, which
  is high exactly when the drawdown is deep: more return, and more risk with it, as in
  ``research_vix_buy``. Outside equities the tiers predict nothing (other: 0.12 at 0, 0.06 /
  0.08 / -0.01).
* Book: every variant lower in both halves and on proxy history. Sharpe over T-bills 1.088
  (k 0.16), 1.140 (k 0.08), 1.126 (equities only), 1.068 (A 0.75) against 1.213; max
  drawdown -17% to -21% against -15.2%, proxy -22% to -26% against -20.8%. The damage is
  in crashes: 2020 +6.8% / +11.7% / +9.2% against +18.1%, 2022 negative for every variant.
  It raises equity ``mu`` while the drawdown is still deepening, against trend and against
  the risk model's rising vol, so the book catches the knife in Feb-Mar 2020; for bonds,
  DBC and UUP it is a standing tilt toward low-drift assets that sit below their highs.
* With ``research_rebound`` (confirmation comes too late) and ``research_vix_buy`` (the
  premium comes with more risk), this closes drawdown-conditioned equity timing: VRP already
  holds the part that works.

Usage:
    uv run python research/research_drawdown_bounce.py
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
from quantzy.data import DataBundle  # noqa: E402
from quantzy.research import ic_summary, pooled_time_series_ic  # noqa: E402
from quantzy.signals import Identity, PanelScore  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

VARIANTS = {  # name: (A, k, assets, eligible)
    "saved": (None, 0.0, (), True),
    "all k.16": (0.5, 0.16, tuple(core.RISKY), True),
    "all k.08": (0.5, 0.08, tuple(core.RISKY), True),
    "equity k.16": (0.5, 0.16, tuple(core.EQUITY), True),
    "check A.75": (0.75, 0.24, tuple(core.RISKY), False),
}
SPLIT, START = "2017-07-26", "2008-09-10"
PERIODS = [("full", START, None), ("train", START, "2017-07-25"), ("test", SPLIT, "2026-10-30"),
           ("2022 on", "2022-01-01", None)]


def depth(prices: pd.DataFrame) -> pd.DataFrame:
    dd = 1 - prices / prices.rolling(252, min_periods=252).max()
    ltv = prices.pct_change().rolling(1260, min_periods=504).std() * np.sqrt(252)
    return dd / ltv


def score(prices: pd.DataFrame, a: float, assets) -> pd.DataFrame:
    d = depth(prices)
    s = pd.DataFrame(0.0, index=d.index, columns=d.columns)
    s[d >= a] = 0.5
    s[d >= 2 * a] = 1.0
    s[d >= 4 * a] = 2.0
    s = s.where(d.notna())
    s[[c for c in s.columns if c not in assets]] = np.nan
    return s


def ic_step(b) -> None:
    px = b.prices[core.RISKY]
    s = score(px, 0.5, core.RISKY).shift(1)  # the signal's lag
    print("== step 1: pooled time-series IC of the score (A 0.5, all ETFs), actual data")
    rows = {}
    for h in (1, 21, 63):
        ic = pooled_time_series_ic(s, px, horizon=h, method="pearson", vol_window=60)
        for k, a, z in PERIODS:
            sm = ic_summary(ic.loc[a:z], horizon=h)
            rows[(h, k)] = {"IC": sm.mean_ic, "t": sm.t_stat, "n": sm.n_obs}
    print(pd.DataFrame(rows).T.round(4).to_string())

    ltv = px.pct_change().rolling(1260, min_periods=504).std() * np.sqrt(252)
    fwd = (px.shift(-63) / px - 1) / ltv  # forward 63-day return in LT vols, from t
    tier = score(px, 0.5, core.RISKY)
    out = {}
    for grp, cols in (("equity", core.EQUITY), ("other", [t for t in core.RISKY if t not in core.EQUITY])):
        for k, a, z in PERIODS[:3]:
            t_ = tier.loc[a:z, cols].stack()
            f_ = fwd.loc[a:z, cols].stack().reindex(t_.index)
            out[(grp, k)] = f_.groupby(t_).mean()
    print("\n== mean forward 63-day return in LT vols, by tier (actual)")
    print(pd.DataFrame(out).round(3).to_string())


def go(job):
    name, data = job
    a, k, assets, _ = VARIANTS[name]
    b = LOADERS[data]()
    warm = core.warmup(b, core.build())
    alphas = dict(core.ALPHAS)
    if a is not None:
        b = DataBundle({**b, "bounce": score(b.prices, a, assets)})
        alphas["bounce"] = (PanelScore("bounce", normalizer=Identity()), k)
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(b, core.build(alphas=alphas))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return name, data, full, tbill_returns(b, full.index), res.weights


def metrics(r, rf, w, start) -> dict:
    r = r.loc[start:]
    e = r - rf.reindex(r.index).fillna(0.0)
    nav = (1 + r).cumprod()
    dd = nav / nav.cummax() - 1
    cagr = nav.iloc[-1] ** (252 / len(r)) - 1
    out = {f"Sharpe {k}": e.loc[a:z].mean() / e.loc[a:z].std() * np.sqrt(252) for k, a, z in PERIODS}
    w = w.reindex(r.index).fillna(0.0)
    out |= {"CAGR": cagr, "vol": r.std() * np.sqrt(252), "max DD": dd.min(),
            "worst 5d": ((1 + r).rolling(5).apply(np.prod, raw=True) - 1).min(),
            "Calmar": cagr / -dd.min(), "2026 YTD": (1 + r.loc["2026"]).prod() - 1,
            "Oct29-now": (1 + r.loc["2026-10-30":]).prod() - 1,
            "equity w": w[core.EQUITY].sum(axis=1).mean(),
            "bonds w": w[["IEF", "TLT"]].sum(axis=1).mean(),
            "DBC+UUP w": w[["DBC", "UUP"]].sum(axis=1).mean(),
            "gross": w[core.RISKY].sum(axis=1).mean()}
    for yr in ("2008", "2009", "2020", "2022"):
        rr = r.loc[yr]
        if len(rr):
            out[f"{yr}"] = (1 + rr).prod() - 1
    return out


def main() -> None:
    ic_step(LOADERS["actual"]())
    jobs = [(n, d) for d in ("actual", "proxy") for n in VARIANTS]
    with ProcessPoolExecutor(4) as pool:
        out = list(pool.map(go, jobs))
    tables = {}
    for name, data, r, rf, w in out:
        start = START if data == "actual" else r.index[0]
        tables.setdefault(data, {})[name] = metrics(r, rf, w, start)
    for data, t in tables.items():
        print(f"\n== {data}")
        print(pd.DataFrame(t).round(3).to_string())
    a, p = pd.DataFrame(tables["actual"]), pd.DataFrame(tables["proxy"])
    print("\n== book rule (step 1 judged by eye from its table)")
    for n, (_, _, _, eligible) in VARIANTS.items():
        if n == "saved":
            continue
        d = {k: a.loc[f"Sharpe {k}", n] - a.loc[f"Sharpe {k}", "saved"] for k in ("full", "train", "test")}
        ok = d["full"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0
        ok &= p.loc["Sharpe full", n] >= p.loc["Sharpe full", "saved"]
        ok &= all((t.loc["max DD", n] - t.loc["max DD", "saved"]) * 100 >= -1.5 for t in (a, p))
        print(f"{n:12s} dSharpe full {d['full']:+.3f} train {d['train']:+.3f} test {d['test']:+.3f}"
              f" proxy {p.loc['Sharpe full', n] - p.loc['Sharpe full', 'saved']:+.3f}"
              f" -> {'PASS' if ok else 'fail'}{'' if eligible else ' (check only)'}")


if __name__ == "__main__":
    main()
