import numpy as np
import pandas as pd
import pytest

from quantzy.strategies import pre_holiday as ph
from quantzy.strategies import treasury_month_end as tme


def _days(start, end):
    return tme.trading_days(start, end)


def test_window_is_the_three_days_before_each_holiday():
    w = ph.in_window(_days("2025-11-01", "2025-12-31"))
    got = list(w[w].index.strftime("%Y-%m-%d"))
    # Thanksgiving (Thu Nov 27) and Christmas (Thu Dec 25); none before New Year inside Dec
    # 31's data, as Jan 1 2026 is a holiday after it: Dec 29-31 count
    assert got == ["2025-11-24", "2025-11-25", "2025-11-26", "2025-12-22", "2025-12-23",
                   "2025-12-24", "2025-12-29", "2025-12-30", "2025-12-31"]


def test_monday_holiday_flags_the_week_before():
    w = ph.in_window(_days("2025-01-01", "2025-01-31"))
    assert list(w[w].index.strftime("%Y-%m-%d")) == ["2025-01-15", "2025-01-16", "2025-01-17"]


def test_target_after_close():
    assert ph.target_after_close("2027-01-12") == ph.SIZE  # Jan 13-15 before MLK Day
    assert ph.target_after_close("2027-01-14") == ph.SIZE
    assert ph.target_after_close("2027-01-15") == 0.0      # last close before the holiday
    assert ph.target_after_close("2027-01-20") == 0.0


def test_backtest_returns_earn_spy_over_cash_in_the_window():
    from quantzy.data.bundle import DataBundle

    idx = _days("2025-01-02", "2025-02-28")
    spy = pd.DataFrame({"TBILL": 100 * 1.001 ** np.arange(len(idx))}, index=idx)
    px = pd.DataFrame({"TBILL": 1.0}, index=idx)
    b = DataBundle.build(px, market=spy)
    r = ph.backtest_returns(b)
    w = ph.in_window(idx)
    inside = r[w].iloc[1:]  # not the entry day's cost
    assert inside.max() == pytest.approx(ph.SIZE * 0.001)
    assert (r[~w & ~w.shift(1, fill_value=False)] == 0).all()
    assert r[w].iloc[0] == pytest.approx(ph.SIZE * 0.001 - ph.SIZE * ph.COST_BPS / 1e4)
