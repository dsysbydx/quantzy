"""Run-comparison tests."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from quantzy.backtest import WalkForwardBacktester
from quantzy.metrics import max_drawdown, sharpe_ratio
from quantzy.research import compare, fold_sharpe, paired_blocks, summarize, yearly
from quantzy.signals import Momentum


@pytest.fixture
def runs(bundle, make_strategy):
    bt = WalkForwardBacktester(rebalance_every=42)
    fast = bt.run(bundle, make_strategy(signals=[Momentum(lookback=60, skip=5)]))
    slow = bt.run(bundle, make_strategy(signals=[Momentum(lookback=252, skip=21)]))
    return {"fast": fast, "slow": slow}


class TestCompare:
    def test_aligns_runs_to_their_common_dates(self, runs):
        """The fast run starts earlier; it is measured only where the slow one also trades."""
        assert runs["fast"].returns.index[0] < runs["slow"].returns.index[0]
        table = compare(runs, rf=0.0)
        common = runs["slow"].returns
        assert table.loc["fast", "sharpe"] == pytest.approx(
            sharpe_ratio(runs["fast"].returns.loc[common.index])
        )
        assert table.loc["slow", "max_dd"] == pytest.approx(max_drawdown(common))

    def test_unaligned_measures_each_run_whole(self, runs):
        table = compare(runs, rf=0.0, align=False)
        assert table.loc["fast", "sharpe"] == pytest.approx(sharpe_ratio(runs["fast"].returns))

    def test_accepts_a_bare_series_benchmark(self, runs, panel):
        bench = panel.pct_change().mean(axis=1).dropna()
        table = compare({**runs, "ew": bench}, rf=0.0)
        assert np.isnan(table.loc["ew", "turnover"])
        assert table.loc["fast", "turnover"] > 0

    def test_split_reports_full_train_and_test(self, runs):
        split = runs["slow"].returns.index[300]
        table = compare(runs, split, rf=0.0)
        assert set(table.columns.get_level_values(0)) == {"full", "train", "test"}
        test = runs["slow"].returns.loc[split:]
        assert table.loc["slow", ("test", "sharpe")] == pytest.approx(sharpe_ratio(test))
        train = runs["slow"].returns.loc[: split].iloc[:-1]
        assert table.loc["slow", ("train", "sharpe")] == pytest.approx(sharpe_ratio(train))

    def test_rejects_disjoint_runs(self):
        a = pd.Series(0.01, index=pd.bdate_range("2020-01-01", periods=10))
        b = pd.Series(0.01, index=pd.bdate_range("2021-01-01", periods=10))
        with pytest.raises(ValueError, match="share no dates"):
            compare({"a": a, "b": b}, rf=0.0)


class TestSummarize:
    def test_turnover_counts_decisions_not_drift(self, runs):
        res = runs["slow"]
        out = summarize(res.returns, res, rf=0.0)
        years = len(res.returns) / 252
        assert out["turnover"] == pytest.approx(sum(d.turnover for d in res.decisions) / years)

    def test_calmar_is_return_over_drawdown(self, runs):
        out = summarize(runs["slow"].returns, rf=0.0)
        assert out["calmar"] == pytest.approx(out["ann_return"] / -out["max_dd"])


class TestYearly:
    def test_one_row_per_shared_calendar_year(self, runs):
        out = yearly(runs, rf=0.0)
        common = runs["slow"].returns.index
        assert list(out.index) == sorted(set(common.year))
        assert list(out["return"].columns) == ["fast", "slow"]
        assert out["days"].sum().tolist() == [len(common), len(common)]

    def test_year_metrics_match_the_slice(self, runs):
        out = yearly(runs, rf=0.0)
        year = out.index[1]
        r = runs["slow"].returns
        r = r[r.index.year == year]
        assert out.loc[year, ("return", "slow")] == pytest.approx((1 + r).prod() - 1)
        assert out.loc[year, ("sharpe", "slow")] == pytest.approx(sharpe_ratio(r))
        assert out.loc[year, ("max_dd", "slow")] == pytest.approx(max_drawdown(r))


class TestFoldSharpe:
    def test_folds_are_interleaved_blocks(self):
        """Blocks of 3 days alternate folds; each fold's Sharpe is over its own days only."""
        idx = pd.bdate_range("2020-01-01", periods=60)
        x = np.tile([0.01, 0.012, 0.008, -0.01, -0.012, -0.008], 10)
        r = pd.Series(x, idx)
        out = fold_sharpe(r, 0.0, chunk=3)
        assert out[0] > 0 > out[1]
        fold0 = r[(np.arange(60) // 3) % 2 == 0]
        assert out[0] == pytest.approx(sharpe_ratio(fold0))

    def test_rf_series_is_deducted(self):
        idx = pd.bdate_range("2020-01-01", periods=94)
        rng = np.random.default_rng(0)
        r = pd.Series(0.001 + rng.normal(0, 0.01, 94), idx)
        rf = pd.Series(0.001, idx)
        assert (fold_sharpe(r, rf) < fold_sharpe(r, 0.0)).all()


class TestPairedBlocks:
    @pytest.fixture
    def base(self):
        idx = pd.bdate_range("2015-01-01", periods=47 * 20)
        return pd.Series(np.random.default_rng(1).normal(0.0004, 0.01, len(idx)), idx)

    def test_broad_gain_wins_most_blocks(self, base):
        noise = np.random.default_rng(2).normal(0, 0.0005, len(base))
        out = paired_blocks(base + 0.0002 + noise, base, 0.0, vol_match=False)
        assert out["ann_diff"] == pytest.approx(0.0002 * 252, rel=0.2)
        assert out["win_share"] > 0.9 and out["t"] > 5
        assert out["ann_diff_ex_best_block"] > 0

    def test_one_event_gain_vanishes_without_its_block(self, base):
        v = base.copy()
        v.iloc[300] += 0.05  # a single lucky day
        out = paired_blocks(v, base, 0.0, vol_match=False)
        assert out["ann_diff"] > 0.01
        assert out["ann_diff_ex_best_block"] == pytest.approx(0.0, abs=1e-12)
        assert out["win_share"] == 1.0 and out["n_blocks"] == 20  # only one block differs
        assert np.isnan(out["t_ex_best_block"])

    def test_vol_match_does_not_reward_leverage(self, base):
        """Twice the base has twice its excess return but the same Sharpe: no gain matched."""
        out = paired_blocks(2 * base, base, 0.0)
        assert out["ann_diff"] == pytest.approx(0.0, abs=1e-12)
        raw = paired_blocks(2 * base, base, 0.0, vol_match=False)["ann_diff"]
        assert raw == pytest.approx(base.mean() * 252)  # unmatched: the extra excess return

    def test_identical_runs(self, base):
        out = paired_blocks(base, base, 0.0)
        assert out["ann_diff"] == 0.0 and np.isnan(out["win_share"])
