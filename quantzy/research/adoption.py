"""The adoption rule, in one place: is a variant of the saved book worth adopting?

Studies used to hand-code the rule (thresholds, windows, the risk-free series) in each
script, and the copies drifted: the test half stopped at the end of the test period, but the
full-window Sharpe, the folds and the paired blocks ran on to the latest data, so production
days entered adoption decisions. :func:`adoption_check` computes every statistic over one
window that ends at :data:`~quantzy.config.TEST_END`, reports production separately, and
returns each criterion with the verdict.

Three things it adds over the hand-coded rule:

* **The block t alone** decides the interleaved check (t >= 1.5 at one candidate). The old
  "t >= 1.5 *or* win share >= 55%" let the looser test decide: with ~98 blocks the win share
  has a standard error of ~0.05 under no effect, so 55% is only z ~ 1.0. Win share is
  reported, not used.
* **Multiple candidates raise the bar.** A study that pre-specifies several candidates gets
  several draws at the rule; ``n_variants`` raises the t needed (Sidak) so the family keeps
  the one-candidate false-positive rate. Diagnostics and sensitivities printed "not as a
  choice" do not count as candidates.
* **Without the best year**, not just the best block: one block of 98 barely moves the
  mean, while one year (2008, 2020, 2022, the 2026 drawdown) is the event worth excluding.

It also reports the Sharpe gain's standard error, a 95% interval and the minimum detectable
effect, so a "fail" with an interval spanning +0.1 reads as inconclusive, not as evidence of
no effect.

With ``study`` given, each check is appended to the trial log (:data:`TRIALS`), so the
number of things tried is known when the saved book's own Sharpe is judged
(:func:`deflated_sharpe`).
"""

from __future__ import annotations

import csv
import datetime as dt
import math
import subprocess
from pathlib import Path

import pandas as pd
from scipy.stats import norm

from quantzy.config import EVAL_START, TEST_END, TEST_START, TRADING_DAYS, TRAIN_END
from quantzy.metrics import max_drawdown, sharpe_ratio
from quantzy.research.compare import fold_sharpe, paired_blocks

#: The trial log: one row per candidate checked, appended by :func:`adoption_check`.
TRIALS = Path(__file__).resolve().parents[2] / "research" / "trials.csv"
TRIAL_FIELDS = ["date", "commit", "study", "variant", "rule", "n_variants", "start", "end",
                "sharpe_variant", "sharpe_base", "d_full", "d_train", "d_test", "gain",
                "se_gain", "block_t", "t_required", "passed"]
#: One-sided z for 80% power, in the minimum detectable effect.
_Z_POWER = norm.ppf(0.80)
EULER_GAMMA = 0.5772156649015329


def t_required(t_bar: float = 1.5, n_variants: int = 1) -> float:
    """The block t a candidate needs when ``n_variants`` candidates are tried at once.

    Sidak: keeps the one-sided false-positive rate of a single test at ``t_bar`` for the whole
    family. One candidate needs 1.5; three need 2.0; twelve need 2.5.
    """
    if n_variants < 1:
        raise ValueError(f"n_variants must be >= 1, got {n_variants}")
    p_family = norm.sf(t_bar)
    p_each = 1.0 - (1.0 - p_family) ** (1.0 / n_variants)
    return float(norm.isf(p_each))


def adoption_check(
    variant: pd.Series,
    base: pd.Series,
    rf: pd.Series | float,
    *,
    rule: str = "alpha",
    n_variants: int = 1,
    start: str | pd.Timestamp = EVAL_START,
    train_end: str | pd.Timestamp = TRAIN_END,
    test_start: str | pd.Timestamp = TEST_START,
    test_end: str | pd.Timestamp = TEST_END,
    min_gain: float = 0.02,
    t_bar: float = 1.5,
    max_dd_slack: float = 0.015,
    chunk: int = 47,
    study: str | None = None,
    name: str | None = None,
    log_path: Path | None = None,
) -> dict:
    """Judge ``variant`` against ``base`` (daily returns of the book, after all costs).

    Every statistic is measured on the dates both share between ``start`` and ``test_end``;
    days after ``test_end`` (production) are reported as ``d_production`` and never judged.

    Args:
        variant, base: Daily returns, overlays and borrowing included.
        rf: The T-bill sleeve's daily return (``tbill_returns``), or a constant.
        rule: ``"alpha"`` (the variant must add Sharpe) or ``"no_harm"`` (a change argued
            from principle, such as a universe split, which must only not hurt). Choose it
            before the run, in the study's "fixed before running" paragraph.
        n_variants: Candidates pre-specified in the study; raises the block t needed.
        min_gain: Full-window Sharpe gain the alpha rule needs (and the most the no-harm rule
            lets either half lose).
        t_bar: Block t one candidate needs.
        max_dd_slack: How much worse (in return, 0.015 = 1.5 points) the max drawdown may be.
        study, name: With ``study``, the check is appended to the trial log as ``name``.
        log_path: The trial log to append to; default :data:`TRIALS`.

    Returns:
        A dict of statistics, ``checks`` (criterion -> bool) and ``passed``. Sharpe values are
        over ``rf``. ``gain`` is the vol-matched Sharpe gain from the paired blocks, with
        ``se_gain``, ``ci95`` and ``mde`` (the true gain the rule would catch 80% of the time).
    """
    if rule not in ("alpha", "no_harm"):
        raise ValueError(f"rule must be 'alpha' or 'no_harm', got {rule!r}")
    start, test_end = pd.Timestamp(start), pd.Timestamp(test_end)
    train_end, test_start = pd.Timestamp(train_end), pd.Timestamp(test_start)
    common = variant.dropna().index.intersection(base.dropna().index)
    if isinstance(rf, pd.Series):
        rf = rf.reindex(common).fillna(0.0)
    v_all, b_all = variant.loc[common], base.loc[common]
    win = (common >= start) & (common <= test_end)
    v, b = v_all[win], b_all[win]
    rfw = rf[win] if isinstance(rf, pd.Series) else rf
    if len(v) < 2 * chunk:
        raise ValueError(f"only {len(v)} shared days in {start.date()} .. {test_end.date()}")

    def sh(x: pd.Series, lo=None, hi=None) -> float:
        return sharpe_ratio(x.loc[lo:hi], rfw if not isinstance(rfw, pd.Series)
                            else rfw.loc[lo:hi])

    out: dict = {
        "start": str(v.index[0].date()), "end": str(v.index[-1].date()), "rule": rule,
        "sharpe_variant": sh(v), "sharpe_base": sh(b),
    }
    out["d_full"] = out["sharpe_variant"] - out["sharpe_base"]
    out["d_train"] = sh(v, None, train_end) - sh(b, None, train_end)
    out["d_test"] = sh(v, test_start, None) - sh(b, test_start, None)
    folds = fold_sharpe(v, rfw, chunk=chunk) - fold_sharpe(b, rfw, chunk=chunk)
    out["d_folds"] = folds.round(4).tolist()
    pb = paired_blocks(v, b, rfw, chunk=chunk)
    out.update({k: pb[k] for k in ("t", "win_share", "n_blocks", "ann_diff_ex_best_block",
                                   "best_year", "ann_diff_ex_best_year")})
    out["block_t"] = out.pop("t")
    if not math.isfinite(out["block_t"]) and abs(pb["ann_diff"]) < 1e-12:
        out["block_t"] = 0.0  # no difference at all: no evidence either way
    vol = pb["base_vol"]
    out["gain"] = pb["ann_diff"] / vol if vol > 0 else float("nan")
    out["se_gain"] = pb["se_ann_diff"] / vol if vol > 0 else float("nan")
    out["ci95"] = (out["gain"] - 1.96 * out["se_gain"], out["gain"] + 1.96 * out["se_gain"])
    t_req = t_required(t_bar, n_variants)
    out["n_variants"], out["t_required"] = n_variants, t_req
    out["mde"] = (t_req + _Z_POWER) * out["se_gain"]
    out["d_max_dd"] = max_drawdown(v) - max_drawdown(b)

    prod = common > test_end
    if prod.any():
        rfp = rf[prod] if isinstance(rf, pd.Series) else rf
        out["d_production"] = (sharpe_ratio(v_all[prod], rfp) - sharpe_ratio(b_all[prod], rfp)
                               if prod.sum() > 1 else float("nan"))
        out["production_days"] = int(prod.sum())

    dd_ok = out["d_max_dd"] >= -max_dd_slack
    if rule == "alpha":
        checks = {
            "gain": out["d_full"] >= min_gain,
            "train": out["d_train"] >= 0,
            "test": out["d_test"] >= 0,
            "folds": bool((folds > 0).all()),
            "block_t": out["block_t"] >= t_req,
            "ex_best_block": out["ann_diff_ex_best_block"] > 0,
            "ex_best_year": out["ann_diff_ex_best_year"] > 0,
            "max_dd": dd_ok,
        }
    else:
        checks = {
            "block_t": out["block_t"] >= -1.0,
            "train": out["d_train"] >= -min_gain,
            "test": out["d_test"] >= -min_gain,
            "max_dd": dd_ok,
        }
    out["checks"] = checks
    out["passed"] = all(checks.values())
    if study is not None:
        log_trial(out, study=study, name=name or "variant", path=log_path)
    return out


def format_check(name: str, c: dict) -> str:
    """One line for a study's output: the gain, its interval, the checks failed."""
    failed = [k for k, ok in c["checks"].items() if not ok]
    prod = (f" | prod {c['d_production']:+.3f} ({c['production_days']}d)"
            if "d_production" in c else "")
    return (f"{name:34s} d {c['d_full']:+.3f} (train {c['d_train']:+.3f} test "
            f"{c['d_test']:+.3f}) | gain {c['gain']:+.3f} +/- {1.96 * c['se_gain']:.3f}, "
            f"mde {c['mde']:.3f} | t {c['block_t']:+.2f} / {c['t_required']:.2f} | folds "
            f"{c['d_folds']} | ex-yr {c['ann_diff_ex_best_year']:+.4f}{prod} -> "
            + ("PASS" if c["passed"] else "fail: " + ", ".join(failed)))


def _commit() -> str:
    try:
        return subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True,
                              text=True, check=True, cwd=TRIALS.parent).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return ""


def log_trial(check: dict, *, study: str, name: str, path: Path | None = None) -> None:
    """Append one :func:`adoption_check` result to the trial log."""
    path = TRIALS if path is None else Path(path)
    new = not path.exists()
    row = {**{k: check.get(k) for k in TRIAL_FIELDS}, "date": dt.date.today().isoformat(),
           "commit": _commit(), "study": study, "variant": name}
    for k, val in row.items():
        if isinstance(val, float):
            row[k] = f"{val:.5g}"
    with path.open("a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=TRIAL_FIELDS)
        if new:
            w.writeheader()
        w.writerow(row)


def load_trials(path: Path | None = None) -> pd.DataFrame:
    """The trial log as a frame (empty if nothing has been logged)."""
    path = TRIALS if path is None else Path(path)
    if not path.exists():
        return pd.DataFrame(columns=TRIAL_FIELDS)
    return pd.read_csv(path)


def expected_max_sharpe(n_trials: int, sr_std: float) -> float:
    """Expected best Sharpe of ``n_trials`` skill-less trials whose Sharpes spread ``sr_std``.

    Bailey and Lopez de Prado (2014): the benchmark a selected strategy's Sharpe must beat.
    Units follow ``sr_std`` (annual in, annual out).
    """
    if n_trials <= 1:
        return 0.0
    return float(sr_std * ((1 - EULER_GAMMA) * norm.ppf(1 - 1 / n_trials)
                           + EULER_GAMMA * norm.ppf(1 - 1 / (n_trials * math.e))))


def deflated_sharpe(returns: pd.Series, rf: pd.Series | float, *, n_trials: int,
                    sr_std: float) -> dict[str, float]:
    """The deflated Sharpe ratio: the probability the true Sharpe beats the best of the trials.

    Bailey and Lopez de Prado (2014). ``n_trials`` is how many configurations were tried on
    the same data before this one was chosen; ``sr_std`` the annualized spread of their
    Sharpes. For the saved book, the trials are its candidate variants (the trial log plus the
    studies before it); for variants of one book the spread is small (~0.05-0.1), which
    keeps the hurdle low even at hundreds of trials. Skew and fat tails widen the error.

    Returns:
        ``sharpe`` (annual, over ``rf``), ``sr0`` (the hurdle, annual), ``psr`` (probability
        the true Sharpe > 0), ``dsr`` (probability it beats ``sr0``) and ``n``.
    """
    r = returns.dropna()
    if isinstance(rf, pd.Series):
        rf = rf.reindex(r.index).fillna(0.0)
    e = (r - rf).to_numpy(dtype=float)
    n = len(e)
    sr = e.mean() / e.std(ddof=1)
    skew = float(pd.Series(e).skew())
    kurt = float(pd.Series(e).kurt()) + 3.0
    denom = math.sqrt(max(1 - skew * sr + (kurt - 1) / 4 * sr**2, 1e-12))
    sr0 = expected_max_sharpe(n_trials, sr_std) / math.sqrt(TRADING_DAYS)

    def prob(h: float) -> float:
        return float(norm.cdf((sr - h) * math.sqrt(n - 1) / denom))

    return {"sharpe": float(sr * math.sqrt(TRADING_DAYS)),
            "sr0": float(sr0 * math.sqrt(TRADING_DAYS)), "psr": prob(0.0), "dsr": prob(sr0),
            "n": float(n), "skew": skew, "kurtosis": kurt}


__all__ = ["adoption_check", "format_check", "t_required", "log_trial", "load_trials",
           "deflated_sharpe", "expected_max_sharpe", "TRIALS"]
