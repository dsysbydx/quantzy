"""Adoption-rule tests."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from quantzy.research import (
    adoption_check,
    deflated_sharpe,
    expected_max_sharpe,
    format_check,
    load_trials,
    t_required,
)

WINDOW = dict(start="2010-01-01", train_end="2014-12-31", test_start="2015-01-01",
              test_end="2019-12-31")


@pytest.fixture
def base():
    idx = pd.bdate_range("2010-01-01", "2020-06-30")
    return pd.Series(np.random.default_rng(1).normal(0.0004, 0.01, len(idx)), idx)


def test_t_required_grows_with_candidates():
    assert t_required(1.5, 1) == pytest.approx(1.5)
    assert 1.95 < t_required(1.5, 3) < 2.05
    assert t_required(1.5, 12) > t_required(1.5, 3)
    with pytest.raises(ValueError):
        t_required(1.5, 0)


def test_broad_gain_passes(base):
    v = base + 0.0003 + np.random.default_rng(2).normal(0, 0.001, len(base))
    c = adoption_check(v, base, 0.0, **WINDOW)
    assert c["passed"], c["checks"]
    assert c["ci95"][0] > 0 and c["mde"] > 0
    assert "PASS" in format_check("v", c)


def test_production_days_are_reported_not_judged(base):
    """A gain only after test_end does not count; it shows as d_production."""
    v = base.copy()
    v.loc["2020-01-01":] += 0.003
    c = adoption_check(v, base, 0.0, **WINDOW)
    assert c["end"] <= "2019-12-31"
    assert abs(c["d_full"]) < 1e-12 and not c["passed"]
    assert c["d_production"] > 1 and c["production_days"] > 100


def test_one_year_gain_fails_ex_best_year(base):
    v = base.copy()
    v.loc["2013"] += 0.002
    c = adoption_check(v, base, 0.0, **WINDOW)
    assert not c["checks"]["ex_best_year"] and c["best_year"] == 2013
    assert not c["passed"]


def test_more_candidates_need_more_t(base):
    v = base + 0.00012 + np.random.default_rng(3).normal(0, 0.004, len(base))  # t ~2
    one = adoption_check(v, base, 0.0, **WINDOW)
    many = adoption_check(v, base, 0.0, n_variants=50, **WINDOW)
    assert one["block_t"] == pytest.approx(many["block_t"])
    assert many["t_required"] > one["t_required"]
    assert one["checks"]["block_t"] and not many["checks"]["block_t"]


def test_no_harm_rule(base):
    c = adoption_check(base * 1.0, base, 0.0, rule="no_harm", **WINDOW)
    assert c["passed"] and set(c["checks"]) == {"block_t", "train", "test", "max_dd"}
    with pytest.raises(ValueError):
        adoption_check(base, base, 0.0, rule="maybe", **WINDOW)


def test_trials_are_logged(base, tmp_path):
    log = tmp_path / "trials.csv"
    adoption_check(base + 0.0001, base, 0.0, study="s", name="a", log_path=log, **WINDOW)
    adoption_check(base - 0.0001, base, 0.0, study="s", name="b", log_path=log, **WINDOW)
    t = load_trials(log)
    assert list(t["variant"]) == ["a", "b"] and list(t["passed"]) == [True, False]
    assert load_trials(tmp_path / "none.csv").empty


def test_deflated_sharpe_falls_with_trials(base):
    assert expected_max_sharpe(1, 0.1) == 0.0
    assert expected_max_sharpe(100, 0.1) > expected_max_sharpe(10, 0.1) > 0
    one = deflated_sharpe(base, 0.0, n_trials=1, sr_std=0.1)
    many = deflated_sharpe(base, 0.0, n_trials=500, sr_std=0.1)
    assert one["dsr"] == pytest.approx(one["psr"])
    assert many["dsr"] < one["dsr"] and many["sr0"] > 0.2
