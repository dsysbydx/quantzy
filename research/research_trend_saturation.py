"""Trend saturation and acceleration: do strong, parabolic run-ups give back?

Asked 2026-12-31. The user's intuition: assets that run up too fast stretch their valuation and
should bounce back, while trend keeps them long. Price-only reversal has failed here before
(``research_ma_band_reversion``, ``research_value``, ``research_rsi``), and acceleration as a
directional alpha had no IC (``research_ewmac_accel``). This asks a narrower question: given a
strong uptrend, does it matter whether it is still accelerating (parabolic)? If so, the use
is a damper on trend, not a bet against it.

Measures, all causal (row ``t`` from prices through ``t``, then a one-day lag):

* **Trend strength** ``f``: the EWMAC 64/256 forecast before its +/-2 cap (Carver units / 10).
* **Curvature** over N = 126 days (63 and 252 as checks): fit ``log P = a + b x + c x^2``
  with ``x`` evenly spaced on [-1, 1] over the window; ``c / (sigma_d sqrt(N))`` with
  ``sigma_d`` the window's daily log-return std, divided by its standard deviation under a
  driftless Gaussian random walk (simulated), so ``curv z`` is in null units and not fitted.
  A linear drift does not move ``c``. ``curv z > 1``: the price is bending upward.
* **PSY explosive flag** (Phillips, Shi and Yu 2015): the backward sup ADF statistic,
  ``BSADF_t = max_L ADF_t(L)`` over windows ending at ``t`` of L = 42, 63, ..., 504 days
  (ADF with a constant and one lag, on log price). Flag when it exceeds the 95th percentile
  of the same statistic on simulated random walks. Explosive either way, so read with
  ``f > 0`` for an up move.

**Fixed before running (2026-12-31).**

1. *Saturation* (descriptive): next 21 / 63 day excess return over trailing 60-day vol (vol
   units, annualized) by bucket of uncapped ``f``: <-2, -2..-1, -1..0, 0..1, 1..2, >2. The
   question is whether the top bucket earns less than 1..2 (the existing cap at 2 would then
   be too loose).
2. *Acceleration within strong uptrends*: among cells with ``f > 1``, ``curv z > 1``
   ("parabolic") against ``curv z <= 1`` ("steady"); among cells with ``f > 0``, PSY flag on
   against off. Pooled over assets, the contrast's t-stat Driscoll-Kraay (clustered by date,
   Newey-West over h lags). Passes when the h = 63 contrast is negative with t <= -2 on the
   ETFs (actual data, all dates), and negative in train, test, proxy history before
   2008-09-10, and the S&P 500 1950-2007.
3. *Book* (run for both, a diagnostic if step 2 fails): when the flag is on in an uptrend,
   cut the trend view (both trend alphas, in Sharpe units) by half, as a ``PanelScore``.
   ``PORTFOLIO`` fixed. Pass: +0.02 Sharpe over T-bills, train and test not lower, the
   interleaved check (both folds up, block t >= 1.5 or win share >= 55%, positive without
   the best block); proxy history reported beside it.

**Result (2026-12-31, data to 2026-12-29): fails; not adopted.** Strong, accelerating
uptrends do not give back in a way that holds across samples, and neither damper helps.

* Saturation: at 63 days the top bucket (f > 2) earns as much as 1..2 (ETFs +0.50 vs +0.47;
  train +0.69 / +0.60; proxy history +0.84 / +0.56; test +0.23 / +0.28). At 21 days it is
  lower (+0.17 vs +0.50; test +0.01 vs +0.27): extreme trends pause for a month and then go
  on. The existing +/-2 cap already flattens that region; no case for a tighter cap.
* Curvature: uncorrelated with f (+0.00), as designed. Within f > 1, parabolic vs steady at
  63 days -0.04 (t -0.16) on ETFs, train +0.39 (t 1.71), test -0.61 (t -1.44), proxy history
  +0.28 (t 1.08), S&P 1950-2007 -0.10 (t -0.21). The sign changes across samples; the
  63 / 252-day windows say the same.
* PSY: flags 4.4% of ETF cells (5.3% proxy, 5% under the null). Within f > 1 it is the one
  pattern on the ETFs: -0.55 at 63 days (t -2.81; train t -1.84, test t -2.35). But proxy
  history before 2008 is -0.26 (t -1.04) and the S&P 1950-2007 has the *opposite* sign: up
  moves flagged explosive earned more, +1.41 (t +5.12, f > 0). An explosive flag marked
  continuation in the long S&P history and reversal on post-1998 ETFs; the pass rule needs
  both, and it fails.
* Book (actual, Sharpe over T-bills, saved 1.212, train 1.372 / test 1.210): curvature
  damper 1.182 (-0.030, train -0.014, test -0.046, block t -3.16); PSY damper 1.206 (-0.006,
  both folds lower). Proxy history: 0.977 and 0.992 against 0.997; PSY's 2000-02 +2.2% vs
  +1.3% is the one place it helped.
* Follow-up, the repo's target (next-day return over 60-day vol, pooled Pearson IC, score
  lagged a day, 47-day held-out folds; bar held-out t >= 2): nothing passes. Held-out t,
  ETFs all / train / test / proxy history / S&P 1950-2007: the PSY damper's book panel
  +1.67 / +2.21 / -0.01 / +1.69 / +0.46 (gone in the test half); the curvature damper
  -0.08 / +0.04 / +0.62 / -0.49 / +1.41; a saturation score -(f - 2)+ +1.92 / +2.04 /
  +1.30 / +0.54 / +0.51 (next day after f > 2: -0.20 vs +0.50 for 1..2 on ETFs, but +0.60
  vs +0.54 in proxy history). For scale, the capped EWMAC f itself is +0.63 at one day.
  Horizons 5 / 10 days were also looked at after the fact (PSY within f > 1 negative on
  ETFs and proxy history, t -2.1 to -2.6; S&P 1950-2007 positive); not a pre-registered test.
* Saturation checked further: counted by date (Driscoll-Kraay), f > 2 vs 1..2 next day is
  -0.70 (t -1.34); not the 5-day reversal (corr +0.03, gap -0.66 with it as a control); by
  five-year block it favours fading in 3 of 6 (2005-09 -1.15, 2020-24 -1.01) and not in
  2015-19 or 2025-26, nor in proxy 1990-2004. The +/-2 cap stays. (The held-out IC of a
  score that is zero on 96% of cells is inflated by fold-to-fold standardization; read t.)

Usage:
    uv run python research/research_trend_saturation.py
"""

from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
from numpy.lib.stride_tricks import sliding_window_view

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import tbill_returns, with_overlays  # noqa: E402

from quantzy.backtest import WalkForwardBacktester  # noqa: E402
from quantzy.data import CachedReader, DataBundle, YFinanceReader  # noqa: E402
from quantzy.metrics import max_drawdown, sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402
from quantzy.signals import Identity, PanelScore  # noqa: E402
from quantzy.signals.indicators import ema, realized_vol  # noqa: E402
from quantzy.signals.trend import EwmacTrend  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402
from quantzy.strategies import core_proxies  # noqa: E402

SPLIT, TRAIN_END, TEST_END = "2017-07-26", "2017-07-25", "2026-10-30"
HISTORY_END = "2008-09-09"
CURV_N, CURV_CHECKS = 126, (63, 252)
PSY_LENGTHS = tuple(range(42, 505, 21))
F_BINS = [-np.inf, -2, -1, 0, 1, 2, np.inf]
F_LABELS = ["<-2", "-2..-1", "-1..0", "0..1", "1..2", ">2"]
HORIZONS = (21, 63)
N_SIM, SEED = 4000, 20261231
DAMP = 0.5


# --- measures --------------------------------------------------------------------------------

def quad_weights(n: int) -> np.ndarray:
    """Rows of (X'X)^-1 X' for [1, x, x^2], x evenly spaced on [-1, 1]: coefficient filters."""
    x = np.linspace(-1.0, 1.0, n)
    X = np.column_stack([np.ones(n), x, x * x])
    return np.linalg.solve(X.T @ X, X.T)


def curvature_raw(logp: np.ndarray, n: int) -> np.ndarray:
    """``c / (sigma_d sqrt(n))`` per window ending at each row; ``logp`` is (T, K)."""
    T, K = logp.shape
    out = np.full((T, K), np.nan)
    if T < n:
        return out
    w = quad_weights(n)[2]
    win = sliding_window_view(logp, n, axis=0)  # (T - n + 1, K, n)
    c = win @ w
    sd = np.diff(win, axis=2).std(axis=2, ddof=1)
    with np.errstate(invalid="ignore", divide="ignore"):
        out[n - 1:] = c / (sd * np.sqrt(n))
    return out


def bsadf(logp: np.ndarray, lengths=PSY_LENGTHS, last_only: bool = False) -> np.ndarray:
    """Backward sup ADF (constant, one lag) over windows of ``lengths`` ending at each row.

    Regression rows ``dy_t = a + b y_{t-1} + g dy_{t-1}``; window sums of the cross products
    come from cumulative sums, so every (end row, length) pair is one 3x3 solve.
    """
    T, K = logp.shape
    y = logp
    dy = np.diff(y, axis=0, prepend=np.nan)
    z, x1, x2 = dy, np.roll(y, 1, axis=0), np.roll(dy, 1, axis=0)
    x1[0], x2[0] = np.nan, np.nan
    ok = np.isfinite(z) & np.isfinite(x1) & np.isfinite(x2)
    z, x1, x2 = (np.where(ok, a, 0.0) for a in (z, x1, x2))
    # Centre the level regressor on each column's first value to limit cancellation.
    centre = np.nanmean(logp, axis=0)
    x1 = np.where(ok, x1 - centre, 0.0)
    prods = {"n": ok.astype(float), "1": x1, "2": x2, "11": x1 * x1, "22": x2 * x2,
             "12": x1 * x2, "z": z, "z1": z * x1, "z2": z * x2, "zz": z * z}
    cs = {k: np.vstack([np.zeros((1, K)), np.cumsum(v, axis=0)]) for k, v in prods.items()}
    rows = np.array([T - 1]) if last_only else np.arange(T)
    best = np.full((len(rows), K), -np.inf)
    for L in lengths:
        r = rows[rows >= L]
        if not len(r):
            continue
        s = {k: v[r + 1] - v[r + 1 - L] for k, v in cs.items()}
        full = s["n"] == L
        A = np.stack([np.stack([s["n"], s["1"], s["2"]], -1),
                      np.stack([s["1"], s["11"], s["12"]], -1),
                      np.stack([s["2"], s["12"], s["22"]], -1)], -2)
        rhs = np.stack([s["z"], s["z1"], s["z2"]], -1)
        A = np.where(full[..., None, None], A, np.eye(3))
        inv = np.linalg.inv(A)
        beta = (inv @ rhs[..., None])[..., 0]
        ssr = s["zz"] - (beta * rhs).sum(-1)
        with np.errstate(invalid="ignore"):
            se = np.sqrt(np.maximum(ssr, 0) / (L - 3) * inv[..., 1, 1])
        with np.errstate(invalid="ignore", divide="ignore"):
            t = np.where(full & (se > 0), beta[..., 1] / se, -np.inf)
        idx = np.searchsorted(rows, r)
        best[idx] = np.maximum(best[idx], t)
    out = np.where(np.isfinite(best), best, np.nan)
    if last_only:
        return out[0]
    return out


def null_calibration() -> dict:
    """Random-walk null: curvature sd per window and the BSADF 95th percentile."""
    rng = np.random.default_rng(SEED)
    T = max(PSY_LENGTHS) + 2
    walks = np.cumsum(rng.standard_normal((T, N_SIM)) * 0.01, axis=0)
    out = {"psy_cv95": float(np.quantile(bsadf(walks, last_only=True), 0.95))}
    for n in (CURV_N, *CURV_CHECKS):
        out[n] = float(np.nanstd(curvature_raw(walks[-n:], n)[-1]))
    return out


def measures(px: pd.DataFrame, cal: dict) -> dict[str, pd.DataFrame]:
    """Uncapped EWMAC f, curvature z (each N), BSADF and the flag, on ``px``'s columns."""
    vol = realized_vol(px, 60)
    ew = EwmacTrend(64, ewm_tol=core.EWM_TOL)
    gap = ema(px, 64) - ema(px, 256)
    f = gap / (px * vol).where(px * vol > 0) * ew.forecast_scalar / 10.0
    f = f.where(px.notna())
    # Warmup as the book's EWMAC: NaN until the slow EMA is trusted.
    f = f.where(px.notna().cumsum() >= ew.min_history)
    logp = np.log(px.to_numpy(dtype=float))
    out = {"f": f}
    for n in (CURV_N, *CURV_CHECKS):
        out[f"curv{n}"] = pd.DataFrame(curvature_raw(logp, n) / cal[n], px.index, px.columns)
    out["bsadf"] = pd.DataFrame(bsadf(logp), px.index, px.columns)
    out["psy"] = (out["bsadf"] > cal["psy_cv95"]).astype(float).where(out["bsadf"].notna())
    return out


# --- statistics ------------------------------------------------------------------------------

def fwd_vol_units(px: pd.DataFrame, cash: pd.Series, h: int) -> pd.DataFrame:
    """Excess return from t+1 to t+1+h (a one-day lag) over trailing 60-day vol x sqrt(h)."""
    r = px.pct_change(fill_method=None)
    ex = r.sub(cash.reindex(r.index).fillna(0.0), axis=0)
    cum = np.log1p(ex).rolling(h).sum().shift(-(h + 1))
    vol = r.rolling(60, min_periods=60).std() * np.sqrt(h)
    return cum / vol.where(vol > 0)


def dk_contrast(y: pd.DataFrame, a: pd.DataFrame, b: pd.DataFrame, h: int,
                lags: int | None = None) -> dict:
    """Pooled mean of y on cells in ``a`` minus cells in ``b``; Driscoll-Kraay t, h lags.

    Regress y on [1, in_a] over cells in a or b; the moment per date is the sum over that
    date's cells, so assets moving together on one date count once.
    """
    m = (a | b) & y.notna()
    st = y.where(m).stack().dropna()
    d = a.stack().reindex(st.index).astype(float)
    X = np.column_stack([np.ones(len(st)), d.to_numpy()])
    yy = st.to_numpy()
    beta, *_ = np.linalg.lstsq(X, yy, rcond=None)
    g = pd.DataFrame(X * (yy - X @ beta)[:, None], index=st.index).groupby(level=0).sum()
    g = g.to_numpy()
    S = g.T @ g
    lags = max(h, 10) if lags is None else lags
    for k in range(1, lags + 1):
        c = g[k:].T @ g[:-k]
        S += (1 - k / (lags + 1)) * (c + c.T)
    inv = np.linalg.inv(X.T @ X)
    t = beta[1] / np.sqrt((inv @ S @ inv)[1, 1])
    ann = np.sqrt(252 / h)
    return {"on": (beta[0] + beta[1]) * ann, "off": beta[0] * ann, "diff": beta[1] * ann,
            "t": float(t), "cells on": int(d.sum()), "share on": float(d.mean())}


def bucket_table(f: pd.DataFrame, y: pd.DataFrame, h: int) -> pd.DataFrame:
    b = pd.DataFrame(pd.cut(f.stack(), F_BINS, labels=F_LABELS))
    b["y"] = y.stack()
    b = b.dropna()
    ann = np.sqrt(252 / h)
    g = b.groupby(b.columns[0], observed=True)["y"]
    return pd.DataFrame({"mean (ann, vol units)": g.mean() * ann, "share": g.size() / len(b)})


def slices(index: pd.DatetimeIndex, proxy: bool) -> dict[str, slice]:
    if proxy:
        return {"history (proxy, to 2008-09-09)": slice(None, HISTORY_END)}
    return {"all": slice(None), "train": slice(None, TRAIN_END), "test": slice(SPLIT, None)}


def report_panel(label: str, px: pd.DataFrame, cash: pd.Series, cal: dict,
                 proxy: bool = False) -> None:
    m = measures(px, cal)
    f, curv, psy = m["f"], m[f"curv{CURV_N}"], m["psy"]
    print(f"\n=== {label}: {px.index[0].date()} .. {px.index[-1].date()}, "
          f"{px.shape[1]} series")
    both = pd.concat([f.stack(), curv.stack()], axis=1).dropna()
    print(f"corr(f, curv z {CURV_N}) {both.corr().iloc[0, 1]:+.2f}; curv z > 1 on "
          f"{(curv > 1).sum().sum() / curv.notna().sum().sum():.1%} of cells "
          f"(null: 15.9%); PSY flag on {psy.sum().sum() / psy.notna().sum().sum():.1%} "
          f"(null: 5%)")
    for h in HORIZONS:
        y = fwd_vol_units(px, cash, h)
        for per, sl in slices(px.index, proxy).items():
            ys, fs = y.loc[sl], f.loc[sl]
            print(f"\n-- h = {h}, {per}: 1. saturation, forward excess return by f bucket")
            print(bucket_table(fs, ys, h).T.to_string(float_format="{:+.3f}".format))
            rows = {}
            up, strong = fs > 0, fs > 1
            for n in (CURV_N, *CURV_CHECKS):
                c = m[f"curv{n}"].loc[sl]
                tag = "" if n == CURV_N else " (check)"
                rows[f"f>1: curv{n} z>1 vs <=1{tag}"] = dk_contrast(
                    ys, strong & (c > 1), strong & (c <= 1), h)
            pon, poff = psy.loc[sl] == 1, psy.loc[sl] == 0
            rows["f>0: PSY on vs off"] = dk_contrast(ys, up & pon, up & poff, h)
            rows["f>1: PSY on vs off"] = dk_contrast(ys, strong & pon, strong & poff, h)
            print("   2. contrasts (annualized, vol units), Driscoll-Kraay t")
            print(pd.DataFrame(rows).T.to_string(float_format="{:+.3f}".format))


def spx_history(cal: dict) -> None:
    raw = CachedReader(YFinanceReader()).history(["^GSPC", "^IRX"], start="1950-01-01")
    spx = raw[["^GSPC"]].dropna()
    cash = (raw["^IRX"].ffill() / 100 / 252).reindex(spx.index).ffill().fillna(0.04 / 252)
    for lab, a, z in (("S&P 500 1950-2007", None, "2007-12-31"),
                      ("S&P 500 2008-", "2008-01-01", None)):
        report = _slice_report(spx, cash, cal, a, z)  # measures on all, then cut
        print(f"\n=== {lab}")
        print(report.to_string(float_format="{:+.3f}".format))


def _slice_report(px, cash, cal, a, z) -> pd.DataFrame:
    m = measures(px, cal)
    rows = {}
    for h in HORIZONS:
        y = fwd_vol_units(px, cash, h).loc[a:z]
        f, c, p = m["f"].loc[a:z], m[f"curv{CURV_N}"].loc[a:z], m["psy"].loc[a:z]
        pon, poff = p == 1, p == 0
        rows[(h, f"f>1: curv{CURV_N} z>1 vs <=1")] = dk_contrast(
            y, (f > 1) & (c > 1), (f > 1) & (c <= 1), h)
        rows[(h, "f>0: PSY on vs off")] = dk_contrast(y, (f > 0) & pon, (f > 0) & poff, h)
        bt = bucket_table(f, y, h)["mean (ann, vol units)"]
        rows[(h, "bucket 1..2 vs >2 (means)")] = {"on": bt.get(">2"), "off": bt.get("1..2")}
    return pd.DataFrame(rows).T


# --- 3. book ---------------------------------------------------------------------------------

def damper_panel(b: DataBundle, kind: str, cal: dict) -> pd.DataFrame:
    """Minus DAMP x the book's trend view (Sharpe units) where the flag is on, else 0."""
    px = b.prices[core.RISKY]
    m = measures(px, cal)
    trend_sig, k_trend = core.ALPHAS["trend"]
    ew_sig, k_ew = core.ALPHAS["ewmac"]
    vol = realized_vol(px, 60, annualize=True)
    pb = DataBundle.build(px)
    view = (k_trend * trend_sig.raw(pb) + k_ew * ew_sig.raw(pb))[core.RISKY] / vol.where(vol > 0)
    if kind == "curvature":
        flag = (m["f"] > 1) & (m[f"curv{CURV_N}"] > 1)
    else:
        flag = (m["f"] > 0) & (m["psy"] == 1)
    panel = (-DAMP * view).where(flag, 0.0).where(view.notna())
    return panel.reindex(columns=b.prices.columns)


def go(args):
    data, kind, cal = args
    b = (core.load if data == "actual" else core_proxies.load)()
    warm = core.warmup(b, core.build())
    alphas = dict(core.ALPHAS)
    if kind != "saved":
        extra = {x: b[x] for x in b if x != "prices"}
        b = DataBundle.build(b.prices, **extra, damp=damper_panel(b, kind, cal))
        alphas["damp"] = (PanelScore("damp", normalizer=Identity()), 1.0)
    res = WalkForwardBacktester(rebalance_every=1, warmup=warm).run(b, core.build(alphas=alphas))
    r = core.PORTFOLIO.net_of_borrowing(res.returns, res.weights, core.CASH)
    full = with_overlays(r, b, res.weights)
    return data, kind, full, tbill_returns(b, full.index)


def book_report(cal: dict) -> None:
    kinds = ("saved", "curvature", "psy")
    jobs = [(d, k, cal) for d in ("actual", "proxy") for k in kinds]
    with ProcessPoolExecutor(6) as pool:
        out = {(d, k): (r, rf) for d, k, r, rf in pool.map(go, jobs)}
    for data in ("actual", "proxy"):
        r0, rf = out[(data, "saved")]
        rows = {}
        for k in kinds:
            r = out[(data, k)][0]
            sh = lambda a=None, z=None, r=r, rf=rf: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
            rows[k] = {"Sharpe": sh(), "train": sh(None, TRAIN_END), "test": sh(SPLIT, TEST_END),
                       "history": sh(None, HISTORY_END) if data == "proxy" else np.nan,
                       "vol": r.std() * np.sqrt(252), "max DD": max_drawdown(r),
                       "2000-02": (1 + r.loc["2000":"2002"]).prod() - 1 if data == "proxy"
                       else np.nan}
        t = pd.DataFrame(rows).T
        print(f"\n=== 3. book with overlays, {data}, {r0.index[0].date()} .. "
              f"{r0.index[-1].date()}; trend view cut by {DAMP:.0%} when flagged")
        print(t.to_string(float_format="{:.3f}".format))
        if data != "actual":
            continue
        for k in kinds[1:]:
            r = out[(data, k)][0]
            d = t.loc[k] - t.loc["saved"]
            fs = fold_sharpe(r, rf) - fold_sharpe(r0, rf)
            pb = paired_blocks(r, r0, rf)
            robust = ((fs > 0).all() and (pb["t"] >= 1.5 or pb["win_share"] >= 0.55)
                      and pb["ann_diff_ex_best_block"] > 0)
            ok = d["Sharpe"] >= 0.02 and d["train"] >= 0 and d["test"] >= 0 and robust
            print(f"   {k:10s} d full {d['Sharpe']:+.3f} train {d['train']:+.3f} test "
                  f"{d['test']:+.3f} | folds {fs.round(3).tolist()} block t {pb['t']:+.2f} "
                  f"win {pb['win_share']:.0%} ex-best {pb['ann_diff_ex_best_block']:+.4f} "
                  f"-> {'PASS' if ok else 'fail'}")


def main() -> None:
    pd.set_option("display.width", 240)
    cal = null_calibration()
    print(f"random-walk null: PSY BSADF 95th pct {cal['psy_cv95']:.2f}; curvature sd "
          + ", ".join(f"N={n} {cal[n]:.4f}" for n in (CURV_N, *CURV_CHECKS)))
    b = core.load()
    cash = tbill_returns(b, b.index)
    report_panel("ETFs, actual data", b.prices[core.RISKY], cash, cal)
    bp = core_proxies.load()
    report_panel("ETFs, proxy history", bp.prices[core.RISKY], tbill_returns(bp, bp.index),
                 cal, proxy=True)
    spx_history(cal)
    book_report(cal)


if __name__ == "__main__":
    main()
