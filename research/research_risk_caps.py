"""Risk caps after the Nov-Dec 2026 drawdown: an equity-sleeve vol cap and an energy theme cap.

Through the 2026-10-29 .. 12-15 drawdown (-10.8%) the book stayed at the 1.3x leverage cap
while its realized vol ran ~16% against ~10% long-run, with 37% of capital in energy (XLE plus
DBC, a record for the book; 39% of ex-ante risk). The 2026-11-06 study
(``research_exposure_controls``) capped equity *weight*; it bound only in 2026 on actual prices.
This one caps *risk*, which binds whenever vol is high, and the energy theme across two classes.

**Fixed before running (2026-12-18), after a descriptive look at the saved book's ex-ante risk
(weekly, 2008-09 on, no returns): equity-sleeve vol median 9.0%, 75th pct 10.6%, 90th 12.2%,
now 11.8%; XLE + DBC weight median 6%, 90th pct 21.6%, 99th 31.9%, now 36.9%.**

Not tested, and why: a cap on equities' *share* of book risk. Equities carry ~90% of the
book's ex-ante risk at the median since 2008 (0.55-0.66 only in 2008-09), so a 70% share cap
binds nearly always and turns the book into a risk-budget portfolio, which
``research_risk_budget`` rejected (0.82 / 0.90 against 1.13). A share cap is also not convex.

Variants (everything else saved; the overlays as saved):
  V10       ex-ante vol of the 12 equity ETFs' combined position <= 10% a year:
            ``||F[eq].T w[eq]||_2 <= 0.10``, ``F`` the risk model's covariance factor
  V12       the same at 12%
  E25       XLE + DBC <= 25% of capital (``GroupCap``)
  E20       XLE + DBC <= 20% of capital
  V10+E25, V12+E25   both

Sharpe is over the T-bill (the convention from 2026-12-18). Data: actual (2008-09-10 on, split
2017-07-26) and proxy history (1995-10 on; VIXY from 2011).

Adoption rule: a variant passes if (a) Sharpe full, train and test on actual prices are each
no more than 0.03 below the saved book, and the proxy run's full Sharpe too; and (b) it
improves at least two of max drawdown (>= 1.5 points), worst 5-day loss (>= 1.5 points) and
Calmar (>= 0.05), on actual or on proxy history, and worsens none of them by those margins on
either. Among those that pass, the best proxy Calmar. Reported, not in the rule: Sharpe since
2022, 2026 to date, the 2026-10-29 .. 12-17 drawdown, average equity and energy weight, and
the share of days each cap binds. Risk controls, judged on Sharpe against tail loss, not as
alphas; a portfolio decision either way.

**Result (2026-12-18, data to 2026-12-17): V12+E25 passes, narrowly; the rest fail.**

* V12+E25 (equity-sleeve vol <= 12%, XLE + DBC <= 25% of capital): Sharpe over T-bills 1.218
  against 1.213 (train 1.386 / 1.380, test 1.195 / 1.216, proxy full 1.219 / 1.208); max
  drawdown -13.5% against -15.2% and Calmar 0.98 against 0.90 on actual prices; on proxy
  history max drawdown -20.0% against -20.8%, worst 5 days -10.8% against -12.0%, Calmar
  flat (0.645 / 0.647). In the current regime it helps: since 2022 0.69 against 0.66, 2026 to
  date +14.7% against +11.6%, 2026-10-29 .. 12-17 -7.4% against -9.4%. The vol cap binds on
  6% of days, the energy cap on 4%.
* The equity vol cap does not de-lever: gross stays ~1.26x and capital moves from equities
  (71% -> 66-70%) to the other classes inside the 1.3x cap. It cuts the tail (V10: proxy max
  drawdown -17.0% against -20.8%, worst 5 days -9.6% against -12.0%) but costs Sharpe in the
  test half (V10 1.144, V12 1.186 against 1.216) and since 2022 (0.60 against 0.66), and
  deepened the current drawdown (-10.5% / -10.8% against -9.4%): what it moved into fell too.
* The energy cap is near free (+0.01 Sharpe) and helps 2021-26 (2026 +3.3 / +3.7 points, the
  current drawdown -7.2% / -6.1% for E25 / E20), but no tail metric moves: none of the book's
  historical drawdowns were energy-led. It fails part (b) for that reason, as the equity
  weight caps did in ``research_exposure_controls``.
* Reading: V12+E25 passes because each part covers the other's gap (the energy cap pays for
  the vol cap's test-half cost; the vol cap brings the tail gain). The margins are small:
  actual max drawdown 1.7 points (rule 1.5), test Sharpe -0.021 (rule -0.03).

**Not adopted (2026-12-19).** The rule guards against picking the best variant afterwards, not
against variants designed from hindsight: the energy group is what the book holds now, the
thresholds are the saved book's own percentiles, the equity sleeve is singled out because it
dominates risk today. One pass in seven by 0.2 points is what noise looks like. Retested with
rules that treat every asset alike in ``research_uniform_risk_caps``.

Usage:
    uv run python research/research_risk_caps.py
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

from export import LOADERS, tbill_returns, with_overlays  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.portfolio import GroupCap  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

ENERGY = ("XLE", "DBC")
VARIANTS = {  # name: (equity sleeve vol cap or None, energy weight cap or None)
    "saved": (None, None),
    "V10": (0.10, None),
    "V12": (0.12, None),
    "E25": (None, 0.25),
    "E20": (None, 0.20),
    "V10+E25": (0.10, 0.25),
    "V12+E25": (0.12, 0.25),
}
SPLIT, START = "2017-07-26", "2008-09-10"
PERIODS = [("full", START, None), ("train", START, "2017-07-25"), ("test", SPLIT, "2026-10-30"),
           ("2022 on", "2022-01-01", None), ("2026", "2026-01-01", None)]


def group_vol_cap(tickers, target: float):
    """``sqrt(w_g' Sigma_gg w_g) <= target``: a second-order cone on the covariance factor."""
    group = set(tickers)

    def _build(w, ctx):
        idx = [i for i, t in enumerate(ctx.tickers) if t in group]
        return [ctx.cp.norm(ctx.inputs.factor[idx, :].T @ w[idx], 2) <= target]

    return _build


def strategy(name: str):
    vol, energy = VARIANTS[name]
    pc = core.PORTFOLIO
    if energy is not None:
        pc = dataclasses.replace(pc, group_caps=(GroupCap(ENERGY, energy),))
    s = core.build(portfolio=pc)
    if vol is not None:
        s.optimizer._constraints.append(group_vol_cap(core.EQUITY, vol))
    return s


def go(job):
    name, data = job
    b = LOADERS[data]()
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b, core.build())).run(
        b, strategy(name))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    sigma = None
    if name != "saved":  # how often the equity vol cap binds, weekly, from the model's Sigma
        rm, eq = core.PORTFOLIO.risk_model(), np.isin(core.RISKY, core.EQUITY)
        vols = {}
        for d in res.weights.loc[START:].index[::5]:
            S = rm.covariance(b, d).reindex(index=core.RISKY, columns=core.RISKY).fillna(0).values
            x = res.weights.loc[d, core.RISKY].values * eq
            vols[d] = np.sqrt(x @ S @ x)
        sigma = pd.Series(vols)
    return name, data, full, tbill_returns(b, full.index), res.weights, sigma


def metrics(r: pd.Series, rf: pd.Series, w: pd.DataFrame, start: str) -> dict:
    r = r.loc[start:]
    e = r - rf.reindex(r.index).fillna(0.0)
    nav = (1 + r).cumprod()
    dd = nav / nav.cummax() - 1
    cagr = nav.iloc[-1] ** (252 / len(r)) - 1
    out = {f"Sharpe {k}": e.loc[a:z].mean() / e.loc[a:z].std() * np.sqrt(252) for k, a, z in PERIODS}
    w = w.reindex(r.index).fillna(0.0)
    out |= {"CAGR": cagr, "vol": r.std() * np.sqrt(252), "max DD": dd.min(),
            "worst 5d": ((1 + r).rolling(5).apply(np.prod, raw=True) - 1).min(),
            "Calmar": cagr / -dd.min(),
            "2026 YTD": (1 + r.loc["2026"]).prod() - 1,
            "Oct29-now": (1 + r.loc["2026-10-30":]).prod() - 1,
            "equity w": w[core.EQUITY].sum(axis=1).mean(),
            "energy w": w[list(ENERGY)].sum(axis=1).mean(),
            "gross": w[core.RISKY].sum(axis=1).mean()}
    return out


def main() -> None:
    jobs = [(n, d) for d in ("actual", "proxy") for n in VARIANTS]
    with ProcessPoolExecutor(4) as pool:
        out = list(pool.map(go, jobs))
    tables, binds = {}, {}
    for name, data, r, rf, w, eqvol in out:
        start = START if data == "actual" else r.index[0]
        tables.setdefault(data, {})[name] = metrics(r, rf, w, start)
        if data == "actual" and eqvol is not None:
            vol, energy = VARIANTS[name]
            ew = w.loc[START:, list(ENERGY)].sum(axis=1)
            binds[name] = {"eq vol cap binds": (eqvol >= vol - 1e-3).mean() if vol else np.nan,
                           "energy cap binds": (ew >= energy - 1e-3).mean() if energy else np.nan}
    for data, t in tables.items():
        df = pd.DataFrame(t)
        print(f"\n== {data}")
        print(df.round(3).to_string())
    print("\n== share of days a cap binds (actual)")
    print(pd.DataFrame(binds).round(3).to_string())

    # the adoption rule
    a, p = pd.DataFrame(tables["actual"]), pd.DataFrame(tables["proxy"])
    print("\n== rule")
    for n in VARIANTS:
        if n == "saved":
            continue
        sharpe_ok = all(a.loc[f"Sharpe {k}", n] >= a.loc[f"Sharpe {k}", "saved"] - 0.03
                        for k in ("full", "train", "test"))
        sharpe_ok &= p.loc["Sharpe full", n] >= p.loc["Sharpe full", "saved"] - 0.03
        better, worse = set(), set()
        for t in (a, p):
            d_dd = (t.loc["max DD", n] - t.loc["max DD", "saved"]) * 100
            d_5d = (t.loc["worst 5d", n] - t.loc["worst 5d", "saved"]) * 100
            d_c = t.loc["Calmar", n] - t.loc["Calmar", "saved"]
            better |= {k for k, v, m in (("DD", d_dd, 1.5), ("5d", d_5d, 1.5), ("Calmar", d_c, 0.05)) if v >= m}
            worse |= {k for k, v, m in (("DD", d_dd, 1.5), ("5d", d_5d, 1.5), ("Calmar", d_c, 0.05)) if v <= -m}
        ok = sharpe_ok and len(better) >= 2 and not worse
        print(f"{n:8s} Sharpe ok {sharpe_ok!s:5s} better {sorted(better)} worse {sorted(worse)}"
              f" -> {'PASS' if ok else 'fail'}")


if __name__ == "__main__":
    main()
