"""Global constants."""

from __future__ import annotations

#: Number of trading days assumed per year (for annualizing returns/vol).
TRADING_DAYS = 252

#: The evaluation periods every study judges on (see ``research/README.md``). Settings are
#: chosen on train, confirmed on test; production (live trading) is reported, never judged on.
#: History (proxy data before ``EVAL_START``) is a sanity check only.
EVAL_START = "2008-09-10"
TRAIN_END = "2017-07-25"
TEST_START = "2017-07-26"
TEST_END = "2026-10-30"
PRODUCTION_START = "2026-11-01"
