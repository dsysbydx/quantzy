"""Side-by-side performance of several runs over one common window.

Comparing two backtests is only meaningful over the same dates. A slow-EMA variant that
starts trading two years after a fast one has skipped -- or been spared -- whatever happened
in those two years, and its Sharpe says as much about the calendar as about the parameters.
:func:`compare` therefore trims every run to the dates they all share before measuring.
"""

from __future__ import annotations

from collections.abc import Mapping

import numpy as np
import pandas as pd

from quantzy.backtest.engine import BacktestResult
from quantzy.config import TRADING_DAYS
from quantzy.metrics import annualized_return, annualized_vol, max_drawdown, sharpe_ratio

Run = BacktestResult | pd.Series


def summarize(returns: pd.Series, result: BacktestResult | None = None, *,
              rf: float | pd.Series) -> dict[str, float]:
    """Headline metrics for one return series.

    Args:
        returns: Per-period returns over the window to measure.
        result: The run they came from, if any. Supplies turnover, which is counted from
            the decisions traded inside the window -- not from the held weights, whose
            day-to-day drift is not trading.
        rf: Per-period risk-free return for the Sharpe ratio, a constant or a series such
            as the T-bill sleeve's daily return. Required (no default): since 2026-12-18
            reports measure Sharpe over the T-bill, and a forgotten ``rf`` silently gave the
            old return-over-vol convention. Pass ``rf=0.0`` only to reproduce an old study.
    """
    ann_ret = annualized_return(returns)
    mdd = max_drawdown(returns)
    out = {
        "ann_return": ann_ret,
        "ann_vol": annualized_vol(returns),
        "sharpe": sharpe_ratio(returns, rf),
        "max_dd": mdd,
        "calmar": ann_ret / -mdd if mdd < 0 else float("nan"),
        "turnover": float("nan"),
    }
    if result is not None and len(returns):
        start, end = returns.index[0], returns.index[-1]
        traded = sum(d.turnover for d in result.decisions if start <= d.asof <= end)
        years = len(returns) / TRADING_DAYS
        out["turnover"] = traded / years if years else float("nan")
    return out


def _aligned_returns(runs: Mapping[str, Run], align: bool) -> dict[str, pd.Series]:
    if not runs:
        raise ValueError("no runs to compare")
    series = {k: (v.returns if isinstance(v, BacktestResult) else v).dropna()
              for k, v in runs.items()}
    if align:
        common = None
        for s in series.values():
            common = s.index if common is None else common.intersection(s.index)
        if common is None or common.empty:
            raise ValueError("the runs share no dates; pass align=False to compare as-is")
        series = {k: s.loc[common] for k, s in series.items()}
    return series


def yearly(runs: Mapping[str, Run], *, rf: float | pd.Series,
           align: bool = True) -> pd.DataFrame:
    """Calendar-year metrics for each run, over the dates they share.

    Returns:
        A frame indexed by year with ``(metric, run)`` columns, so ``out["return"]`` is a
        years x runs table. ``return`` is the compounded return within the year -- not
        annualized, so a partial first or last year reads as year-to-date. ``vol`` and
        ``sharpe`` are annualized from that year's days; ``max_dd`` is the worst drawdown
        within the year. ``days`` counts the trading days, flagging partial years. ``rf`` is
        the risk-free return for ``sharpe``, as in :func:`summarize`.
    """
    series = _aligned_returns(runs, align)
    tables: dict[str, pd.DataFrame] = {}
    for label, s in series.items():
        g = s.groupby(s.index.year)
        tables[label] = pd.DataFrame(
            {
                "return": g.apply(lambda r: float((1.0 + r).prod() - 1.0)),
                "vol": g.apply(annualized_vol),
                "sharpe": g.apply(lambda r: sharpe_ratio(r, rf)),
                "max_dd": g.apply(max_drawdown),
                "days": g.size(),
            }
        )
    out = pd.concat(tables, axis=1).swaplevel(axis=1).sort_index(axis=1, level=0)
    out.index.name = "year"
    # Keep runs in the order given, not alphabetical.
    order = list(series)
    return out.reindex(columns=pd.MultiIndex.from_product(
        [["return", "vol", "sharpe", "max_dd", "days"], order]))


def compare(
    runs: Mapping[str, Run],
    split_date: pd.Timestamp | str | None = None,
    *,
    rf: float | pd.Series,
    align: bool = True,
) -> pd.DataFrame:
    """One row per run, one column per metric -- optionally split into train and test.

    Args:
        runs: Mapping of label -> :class:`BacktestResult`, or a bare return series for a
            benchmark that is not a strategy (turnover is then NaN).
        split_date: If given, report metrics separately for the slices before and from this
            date, under a ``(period, metric)`` column MultiIndex with periods ``full``,
            ``train`` and ``test``.
        align: Trim every run to the dates all of them share. Leave on unless you mean to
            compare different windows.
        rf: Risk-free return for ``sharpe``, as in :func:`summarize`.

    Returns:
        A frame indexed by label. ``turnover`` is annualized one-way turnover (1.0 = the
        whole book replaced once a year); ``calmar`` is annual return over max drawdown.
    """
    series = _aligned_returns(runs, align)

    def table(window: slice) -> pd.DataFrame:
        rows = {
            label: summarize(
                s.loc[window],
                runs[label] if isinstance(runs[label], BacktestResult) else None,
                rf=rf,
            )
            for label, s in series.items()
        }
        return pd.DataFrame(rows).T

    if split_date is None:
        return table(slice(None))
    split = pd.Timestamp(split_date)
    before = slice(None, split - pd.Timedelta(np.timedelta64(1, "ns")))
    return pd.concat(
        {"full": table(slice(None)), "train": table(before), "test": table(slice(split, None))},
        axis=1,
    )


def fold_sharpe(returns: pd.Series, rf: float | pd.Series, *, chunk: int = 47,
                n_folds: int = 2) -> pd.Series:
    """Sharpe ratio in each interleaved fold: blocks of ``chunk`` days dealt to folds in turn.

    The robustness half of the evaluation. A chronological split asks whether an edge
    survives a new regime (and shows decay); interleaved folds give every fold every regime,
    so a result cannot rest on one event (2008, 2020, 2022) landing in one half. Both are
    reported. A prime ``chunk`` keeps blocks from lining up with month-ends, auction cycles
    or quarters, which the overlays trade. Judge the folds of two runs over the same dates:
    folds are dealt from the first row of ``returns``.

    Returns:
        Sharpe over ``rf`` per fold, indexed ``0 .. n_folds - 1``.
    """
    from quantzy.research.ic import chunk_folds

    r = returns.dropna()
    folds = chunk_folds(r.index, chunk, n_folds)
    return pd.Series({f: sharpe_ratio(r[folds == f], rf) for f in range(n_folds)}, name="sharpe")


def paired_blocks(variant: pd.Series, base: pd.Series, rf: float | pd.Series, *,
                  chunk: int = 47, vol_match: bool = True) -> dict[str, float]:
    """Is a variant's gain over a base broad, or one event? Block statistics of the difference.

    The daily difference of excess returns (variant minus base, over their common dates) is
    cut into consecutive blocks of ``chunk`` days, ~independent at a prime length well past
    the book's autocorrelation. With ``vol_match`` the variant's excess return is first scaled
    to the base's full-window vol, so the difference measures Sharpe, not size: a variant
    that only de-risks is not penalized for earning less. (The scale uses the whole window's
    vol, a comparison convention, not a tradable rule.)

    Returns:
        ``ann_diff``: annualized mean difference (Sharpe gain x base vol when vol-matched);
        ``t``: t-stat of the block sums; ``win_share``: share of blocks the variant wins,
        among blocks that differ (``n_blocks`` counts all); ``ann_diff_ex_best_block`` and
        ``t_ex_best_block``: the same without the single best block; ``best_year`` and
        ``ann_diff_ex_best_year``: without the calendar year that contributed most;
        ``se_ann_diff``: the standard error of ``ann_diff`` from the spread of the block sums;
        ``base_vol``: the base's annualized excess-return vol, so ``ann_diff / base_vol`` is
        the Sharpe gain and ``se_ann_diff / base_vol`` its standard error.
    """
    common = variant.dropna().index.intersection(base.dropna().index)
    v, b = variant.loc[common], base.loc[common]
    rf_s = rf.reindex(common).fillna(0.0) if isinstance(rf, pd.Series) else pd.Series(rf, common)
    ev, eb = v - rf_s, b - rf_s
    if vol_match and ev.std() > 0:
        ev = ev * (eb.std() / ev.std())
    d = ev - eb
    blocks = d.groupby(np.arange(len(d)) // chunk).sum()

    def t_of(x: pd.Series) -> float:
        if len(x) < 2 or not x.std() > 0:
            return float("nan")
        return float(x.mean() / (x.std(ddof=1) / np.sqrt(len(x))))

    differ = blocks[blocks.abs() > 1e-12]
    best = blocks.idxmax()
    ex_best = d[(np.arange(len(d)) // chunk) != best]
    by_year = d.groupby(d.index.year).sum()
    best_year = int(by_year.idxmax())
    ex_year = d[d.index.year != best_year]
    return {
        "ann_diff": float(d.mean() * TRADING_DAYS),
        "t": t_of(blocks),
        "win_share": float((differ > 0).mean()) if len(differ) else float("nan"),
        "n_blocks": float(len(blocks)),
        "ann_diff_ex_best_block": float(ex_best.mean() * TRADING_DAYS),
        "t_ex_best_block": t_of(blocks.drop(best)),
        "best_year": float(best_year),
        "ann_diff_ex_best_year": float(ex_year.mean() * TRADING_DAYS),
        "se_ann_diff": (float(blocks.std(ddof=1) / np.sqrt(len(blocks)) / chunk * TRADING_DAYS)
                        if len(blocks) > 1 else float("nan")),
        "base_vol": float(eb.std(ddof=1) * np.sqrt(TRADING_DAYS)),
    }
