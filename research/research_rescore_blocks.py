"""Re-score recent candidates with interleaved folds and paired blocks, beside the
chronological split.

The convention from 2026-12-20 (``research/README.md``): the chronological train / test
split stays (it shows decay and regime change); added are ``fold_sharpe`` (47-day blocks
dealt to two folds, so every fold has every regime) and ``paired_blocks`` (variant minus
saved, vol-matched, in 47-day blocks). The robustness check passes when:
  (1) the Sharpe gain is positive in both interleaved folds,
  (2) the paired block t >= 1.5, or the variant wins >= 55% of the blocks that differ,
  (3) the gain stays positive without the single best block,
  (4) and, chronologically, the test half is not lower.

Candidates (actual prices, 2008-09-10 on, each against the saved book on the same dates;
the QMJ sleeve to 2026-09-30, where the factor data ends): the risk caps' V12, E25 and
V12+E25; the uniform caps' P and B; + TIP; the QMJ sleeve at 3% and 5%.

**Result (2026-12-20, data to 2026-12-18):** one verdict changes, against adoption.

* V12+E25, which passed the old rule narrowly, fails: the gain is in one fold (fold 0
  -0.053, fold 1 +0.061), block t 0.20, negative without its best block (-6 bp a year) and
  without its best year, 2026 (-13 bp): the energy cap in the current drawdown. The
  hindsight concern, now in numbers.
* E25 alone: +14 bp a year and 74% of the blocks that differ, but the cap binds rarely and
  the gain is 2026's (+1 bp without its best block, -3 bp without 2026).
* QMJ 3% is the one robust pass: both folds up (+0.075, +0.218), block t 1.57, 58% of
  blocks, +109 bp a year without its best block and +99 bp without its best year (2011). The
  gain is broad across regimes, yet the chronological split shows it fading (test +0.03,
  since 2022 negative): the two splits answer different questions. Still not tradable.
* V12, P, B, + TIP, QMJ 5%: fail both ways.
* The saved book's own folds are 1.10 and 1.33 against train 1.38 / test 1.22: fold Sharpes
  carry ~0.2 of noise, so only differences between runs over the same dates are judged.

Usage:
    uv run python research/research_rescore_blocks.py
"""

from __future__ import annotations

import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT.parent / "tools" / "tearsheet"))

import research_quality as rq  # noqa: E402
import research_risk_caps as rc  # noqa: E402
import research_tips_intl_bonds as rt  # noqa: E402
import research_uniform_risk_caps as ru  # noqa: E402
from export import LOADERS, run, tbill_returns, with_overlays  # noqa: E402

from quantzy.metrics import sharpe_ratio  # noqa: E402
from quantzy.research import fold_sharpe, paired_blocks  # noqa: E402

START, SPLIT, TRAIN_END, TEST_END = "2008-09-10", "2017-07-26", "2017-07-25", "2026-10-30"
OLD_VERDICT = {"V12": "fail", "E25": "fail", "V12+E25": "PASS (not adopted)", "P": "fail",
               "B": "fail", "+ TIP": "fail", "QMJ 3%": "PASS (not adopted)", "QMJ 5%": "fail"}


def job(name: str):
    if name in ("saved", "V12", "E25", "V12+E25"):
        _, _, r, rf, *_ = rc.go((name, "actual"))
    elif name in ("P", "B"):
        _, _, r, rf, *_ = ru.go((name, "actual"))
    elif name == "+ TIP":
        _, r, rf, _ = rt.go("A + TIP")
    else:  # the QMJ sleeves, on the saved book
        b = LOADERS["actual"]()
        r_core, w, *_ = run("strategy", "actual")
        book = with_overlays(r_core, b, w)
        rf = tbill_returns(b, book.index)
        qf = rq.factors()["QMJ"].dropna()
        t = 0.03 if name == "QMJ 3%" else 0.05
        r = book + rq.sleeve(qf, t, rq.COST).reindex(book.index).fillna(0.0)
        r = r.loc[: "2026-09-30"]
    return name, r.loc[START:], rf


def score(v: pd.Series, s: pd.Series, rf: pd.Series) -> dict:
    idx = v.index.intersection(s.index)
    v, s = v.loc[idx], s.loc[idx]
    sh = lambda r, a=None, z=None: sharpe_ratio(r.loc[a:z], rf)  # noqa: E731
    fv, fs = fold_sharpe(v, rf), fold_sharpe(s, rf)
    pb = paired_blocks(v, s, rf)
    out = {"end": idx[-1].date(),
           "d full": sh(v) - sh(s), "d train": sh(v, None, TRAIN_END) - sh(s, None, TRAIN_END),
           "d test": sh(v, SPLIT, TEST_END) - sh(s, SPLIT, TEST_END),
           "d fold 0": fv[0] - fs[0], "d fold 1": fv[1] - fs[1],
           "block t": pb["t"], "win share": pb["win_share"],
           "gain bp/yr": pb["ann_diff"] * 1e4,
           "ex best block": pb["ann_diff_ex_best_block"] * 1e4,
           "best year": int(pb["best_year"]), "ex best year": pb["ann_diff_ex_best_year"] * 1e4}
    checks = {"folds": out["d fold 0"] > 0 and out["d fold 1"] > 0,
              "blocks": out["block t"] >= 1.5 or out["win share"] >= 0.55,
              "ex best": out["ex best block"] > 0, "test": out["d test"] >= 0}
    out["fails"] = ", ".join(k for k, ok in checks.items() if not ok) or "-"
    out["robust"] = "PASS" if all(checks.values()) else "fail"
    return out


def main() -> None:
    pd.set_option("display.width", 250)
    names = ["saved", "V12", "E25", "V12+E25", "P", "B", "+ TIP", "QMJ 3%", "QMJ 5%"]
    with ProcessPoolExecutor(4) as pool:
        res = {n: (r, rf) for n, r, rf in pool.map(job, names)}
    saved, rf = res["saved"]
    rows = {}
    for n in names[1:]:
        r, _ = res[n]
        rows[n] = score(r, saved, rf) | {"old rule": OLD_VERDICT[n]}
    df = pd.DataFrame(rows)
    sharpe_rows = ("d full", "d train", "d test", "d fold 0", "d fold 1")
    fmt = {k: (lambda x: f"{x:+.3f}") for k in sharpe_rows}
    fmt |= {"block t": lambda x: f"{x:+.2f}",
            "win share": lambda x: f"{x:.0%}" if pd.notna(x) else "-",
            "gain bp/yr": lambda x: f"{x:+.0f}", "ex best block": lambda x: f"{x:+.0f}",
            "ex best year": lambda x: f"{x:+.0f}"}
    shown = df.apply(lambda row: row.map(fmt[row.name]) if row.name in fmt else row, axis=1)
    print(shown.to_string())
    print("\nSaved book, chronological vs interleaved Sharpe over T-bills:")
    print(f"  train {sharpe_ratio(saved.loc[:TRAIN_END], rf):.3f}  test "
          f"{sharpe_ratio(saved.loc[SPLIT:TEST_END], rf):.3f}  | folds "
          f"{fold_sharpe(saved, rf).round(3).tolist()}")


if __name__ == "__main__":
    main()
