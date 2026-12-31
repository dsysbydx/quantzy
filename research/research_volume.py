"""Volume as a market-wide equity signal: capitulation, Amihud illiquidity, turnover.

The user's question (2026-12-22): the book has never used volume. Of the ideas from the
literature, three fit a book whose best alpha is one market-wide number (VRP):

1. **Capitulation.** Heavy volume on down days marks forced, liquidity-driven selling,
   which reverses (Campbell, Grossman and Wang 1993). Aimed at the book's known weakness:
   VRP keeps it out after V-shaped lows.
2. **Amihud illiquidity** (2002): rising market illiquidity, |return| / dollar volume,
   predicts higher future excess returns.
3. **Turnover as sentiment** (Baker and Stein 2004): unusually high volume predicts lower
   returns.

**Fixed before running (2026-12-22).** ^GSPC close and volume (Yahoo, 1950 on); every input
through the close of day t.
* ``zvol``: log volume against its trailing 252 days (mean and sd through t-1).
* S1 capitulation: EWM (half-life 10 days) of ``max(0, zvol) x 1[return < 0]``; in the book
  ``clip(S1, 0, 2)``, +0.05 Sharpe per unit on the equity ETFs (expected sign +).
* S2 illiquidity: log of the 21-day mean of ``|r| / (price x volume)``, z-scored against its
  trailing 1260 days, clipped +/-2; +0.05 per z (expected +).
* S3 turnover: log(21-day mean volume / 252-day mean volume), z-scored over 1260 days,
  clipped +/-2; -0.05 per z (expected -).

Tests:
(a) Predictive regressions of the S&P's next 5, 21 and 63 days (return over T-bills, over
    trailing 21-day vol times sqrt(h)), Newey-West with h lags, controls the last 21 days'
    return (vol-scaled) and 21-day realized vol (z over 1260 days); 1957-1989 (an
    out-of-sample era, no VIX) and 1990-2026 with VRP (VIX^2 minus realized variance, z
    over 1260 days) as a control too. A signal counts only if t >= 2 with the expected sign
    in 1990-2026 with VRP in the controls, and the same sign in 1957-89.
(b) Events: days with zvol >= 2 and return <= -2%, against down days of -2% or worse with
    normal volume (zvol < 1): the next 21 and 63 days. Tells volume apart from the drop.
(c) The book, each signal as an alpha on the 15 equity ETFs (actual prices, 2008-09-10 on):
    the alpha bar (+0.02 Sharpe over T-bills, train and test not lower, the interleaved
    check, max drawdown no worse by more than 1.5 points), run whatever (a) says. Reported:
    equity weight 21 and 63 days after the 2020 and 2022 lows.

**Result (2026-12-22, data to 2026-12-21 intraday): all three fail in the book.**

* (a) Only illiquidity at 63 days clears the signal bar: +0.173 per z (t 2.4) since 1990
  with VRP in the controls, same sign in 1957-89 (+0.098, t 0.7). Capitulation t 0.5-1.0 at
  every horizon and era; turnover has the wrong sign for Baker-Stein (+, t 0.3-1.1).
* (b) After -2% days since 1990, heavy-volume drops (n 60) returned +6.4% over the next 63
  days against +3.9% after normal-volume drops (n 170) and +1.9% unconditionally; but the
  21-day figures are the same (+2.0%), the events cluster in 2008 and 2020, and before 1990
  the 21-day sign flips (-0.8%, n 19). With the drop and vol controlled, capitulation adds
  nothing: big drops in high vol rebound, whatever the volume (capitulation correlates
  0.48 with realized vol, 0.77 with turnover).
* (c) Book, saved 1.205: capitulation 1.192 (test -0.022, folds both lower); illiquidity
  1.202 (folds split, max DD -16.1% against -15.1%); turnover 1.198. Re-entry after the
  2020 low barely moves (equity 63 days on 49% against 48%).

Usage:
    uv run python research/research_volume.py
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
from research_factor_exposure import nw_ols  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.data import CachedReader, DataBundle, YFinanceReader  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402
from quantzy.signals import Identity, PanelScore  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

SPLIT, TRAIN_END, TEST_END = "2017-07-26", "2017-07-25", "2026-10-30"
SIGNALS = {"S1 capitulation": ("cap", +1, 0.05), "S2 illiquidity": ("illiq", +1, 0.05),
           "S3 turnover": ("turn", -1, 0.05)}
LOWS = {"2020 low": "2020-03-23", "2022 low": "2022-10-12"}


def zscore(x: pd.Series, n: int, minp: int | None = None) -> pd.Series:
    r = x.rolling(n, min_periods=minp or n // 2)
    return (x - r.mean()) / r.std()


def market() -> pd.DataFrame:
    rd = CachedReader(YFinanceReader())
    px = rd.history(["^GSPC", "^VIX", "^IRX"], start="1950-01-01")
    vol = rd.history(["^GSPC"], start="1950-01-01", field="volume")["^GSPC"]
    df = pd.DataFrame({"p": px["^GSPC"], "v": vol}).dropna()
    df = df[df.v > 0]
    df["r"] = df.p.pct_change()
    irx = px["^IRX"].reindex(df.index).ffill().fillna(0.0) / 100
    df["rf"] = ((1 + irx) ** (1 / 252) - 1).shift(1).fillna(0.0)
    lv = np.log(df.v)
    roll = lv.rolling(252, min_periods=126)
    df["zvol"] = (lv - roll.mean().shift(1)) / roll.std().shift(1)
    df["cap"] = (df.zvol.clip(lower=0) * (df.r < 0)).ewm(halflife=10).mean()
    illiq = (df.r.abs() / (df.p * df.v)).rolling(21).mean()
    df["illiq"] = zscore(np.log(illiq.where(illiq > 0)), 1260).clip(-2, 2)
    turn = np.log(df.v.rolling(21).mean() / df.v.rolling(252).mean())
    df["turn"] = zscore(turn, 1260).clip(-2, 2)
    rv = df.r.rolling(21).std() * np.sqrt(252)
    df["rv21"] = rv
    df["rv_z"] = zscore(np.log(rv), 1260)
    df["past21"] = df.r.rolling(21).sum() / (rv / np.sqrt(252) * np.sqrt(21))
    vix = px["^VIX"].reindex(df.index)
    df["vrp_z"] = zscore((vix / 100) ** 2 - rv ** 2, 1260)
    return df


def regressions(df: pd.DataFrame) -> pd.DataFrame:
    ex = df.r - df.rf
    rows = {}
    for h in (5, 21, 63):
        fwd = ex[::-1].rolling(h).sum()[::-1].shift(-1)  # days t+1 .. t+h
        y = fwd / (df.rv21 / np.sqrt(252) * np.sqrt(h))
        for era, a, z, ctrl in (("1957-89", "1957-01-01", "1989-12-31", ["past21", "rv_z"]),
                                ("1990-2026", "1990-01-01", None, ["past21", "rv_z", "vrp_z"])):
            for name, (col, _, _) in SIGNALS.items():
                d = pd.concat([y.rename("y"), df[[col, *ctrl]]], axis=1).loc[a:z].dropna()
                fit = nw_ols(d.y, d[[col, *ctrl]], lags=h)
                c, t = fit.loc[col, "coef"], fit.loc[col, "t"]
                rows[(name, era, f"{h}d")] = f"{c:+.3f} (t {t:+.1f})"
    return pd.Series(rows).unstack([1, 2])


def events(df: pd.DataFrame) -> pd.DataFrame:
    ex = df.r - df.rf
    out = {}
    for lab, a, z in (("1957-89", "1957-01-01", "1989-12-31"), ("1990-2026", "1990-01-01", None)):
        d = df.loc[a:z]
        for h in (21, 63):
            fwd = ex[::-1].rolling(h).sum()[::-1].shift(-1).reindex(d.index)
            for name, mask in (("heavy-volume drop", (d.zvol >= 2) & (d.r <= -0.02)),
                               ("normal-volume drop", (d.zvol < 1) & (d.r <= -0.02)),
                               ("all days", d.r.notna())):
                x = fwd[mask].dropna()
                out[(lab, name, f"{h}d")] = f"{x.mean():+.2%} (n {len(x)})"
    return pd.Series(out).unstack(2)


def bundle(df: pd.DataFrame) -> DataBundle:
    b = core.load()
    panels = {k: b[k] for k in b if k != "prices"}
    for col, sign, _ in SIGNALS.values():
        s = sign * df[col].reindex(b.index).ffill()
        if col == "cap":
            s = s.clip(0, 2)
        p = pd.DataFrame(index=b.index, columns=b.prices.columns, dtype=float)
        for t in core.EQUITY:
            p[t] = s
        panels[col] = p
    return DataBundle.build(b.prices, **panels)


def go(name):
    df = market()
    b = bundle(df)
    alphas = dict(core.ALPHAS)
    if name in SIGNALS:
        col, _, k = SIGNALS[name]
        alphas[col] = (PanelScore(col, normalizer=Identity()), k)
    res = WalkForwardBacktester(rebalance_every=1, warmup=core.warmup(b, core.build())).run(
        b, core.build(alphas=alphas))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return name, full, tbill_returns(b, full.index), res.weights


def main() -> None:
    pd.set_option("display.width", 240)
    df = market()
    print(f"^GSPC volume {df.index[0].date()} .. {df.index[-1].date()}")
    print("\n(a) predictive regressions: coefficient on the signal per unit (t, Newey-West)")
    print(regressions(df).to_string())
    print("\n(b) next-period S&P return over T-bills after -2% days")
    print(events(df).to_string())
    print("\nsignal correlations, 1990 on:")
    cols = ["cap", "illiq", "turn", "vrp_z", "rv_z", "past21"]
    print(df.loc["1990":, cols].corr().round(2).to_string())

    with ProcessPoolExecutor(4) as pool:
        out = {n: (r, rf, w) for n, r, rf, w in pool.map(go, ["saved", *SIGNALS])}
    r0, rf, w0 = out["saved"]
    rows = {}
    for n, (r, _, w) in out.items():
        sh = lambda a=None, z=None, r=r: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
        eq = w.reindex(columns=core.EQUITY).fillna(0.0).sum(axis=1)
        row = {"Sharpe full": sh(), "train": sh(None, TRAIN_END), "test": sh(SPLIT, TEST_END),
               "2022 on": sh("2022-01-01"), "vol": r.std() * np.sqrt(252),
               "max DD": max_drawdown(r), "equity w": eq.mean()}
        for k, d in LOWS.items():
            i = eq.index.get_loc(d)
            row[f"eq {k} +21d"] = eq.iloc[i + 21]
            row[f"eq {k} +63d"] = eq.iloc[i + 63]
        rows[n] = row
    print("\n(c) the book")
    print(pd.DataFrame(rows).round(3).to_string())
    for n in SIGNALS:
        r1 = out[n][0]
        d = {k: rows[n][k] - rows["saved"][k] for k in ("Sharpe full", "train", "test")}
        fs = fold_sharpe(r1, rf) - fold_sharpe(r0, rf)
        pb = paired_blocks(r1, r0, rf)
        robust = (fs > 0).all() and (pb["t"] >= 1.5 or pb["win_share"] >= 0.55) \
            and pb["ann_diff_ex_best_block"] > 0
        ok = d["Sharpe full"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0 and robust \
            and (rows[n]["max DD"] - rows["saved"]["max DD"]) * 100 >= -1.5
        print(f"{n:16s} d full {d['Sharpe full']:+.3f} train {d['train']:+.3f}"
              f" test {d['test']:+.3f} | folds {fs.round(3).tolist()} block t {pb['t']:+.2f}"
              f" win {pb['win_share']:.0%} -> {'PASS' if ok else 'fail'}")


if __name__ == "__main__":
    main()
