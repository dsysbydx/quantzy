"""Saved strategies: the ones a production job may run.

The library (signals, risk, optimizers, research tools) is generic. A *saved strategy* is
one concrete, frozen choice made from it, in one module that defines:

* ``UNIVERSE`` and ``load()`` -- what it trades and the data it needs;
* ``PORTFOLIO`` -- a :class:`~quantzy.portfolio.PortfolioConfig`, the book-level settings;
* ``ALPHAS`` -- ``{name: (signal, weight)}``, the forecasts blended into ``mu``;
* ``build(alphas=None, portfolio=None)`` -- the :class:`~quantzy.strategy.Strategy`.

Lifecycle of an idea:

1. **Explore** in ``research/research_*.py``: IC with interleaved folds, then a backtest.
2. **Test against a saved strategy.** Call ``build(alphas={**ALPHAS, "new": (sig, w)})``
   with ``PORTFOLIO`` unchanged, and judge the incremental Sharpe over ``build()``, not the
   book's total. Portfolio settings never move to make one alpha look better.
3. **Promote** by editing ``ALPHAS`` in the strategy module, in its own commit, and update
   the snapshot in its docstring. Retire an alpha the same way.

``REGISTRY`` maps a strategy's name to its module, for jobs that pick one by name.

An *overlay* is a rule-based position added on top of a saved strategy (no optimizer), such
as :mod:`treasury_month_end`, :mod:`vix_hedge`, :mod:`pension_rebalance`, the Treasury
auction overlays (:mod:`treasury_auction`) and :mod:`pre_holiday`. A strategy lists the
overlays it runs with in ``OVERLAYS``; ``OVERLAY_REGISTRY`` maps their names to modules,
each defining

* ``NAME``, ``ASSET`` (which may be outside the strategy's universe) and ``SIZE``;
* ``asset_prices(bundle)`` -- the asset's closes, from the strategy's data;
* ``target_after_close(day, bundle, current)`` -- the weight to hold from ``day``'s close,
  given the data and the overlay's current holding (negative for a short);
* ``backtest_returns(bundle)`` -- its return over cash on the bundle's dates, after costs.

An overlay that sizes on the core book's equity weight sets ``USES_EQUITY = True`` and takes
an extra ``equity`` argument in both functions: a float (the weight held now) in
``target_after_close`` and a daily Series in ``backtest_returns``. The daily job and the
tear-sheet pass it; :mod:`vix_hedge` is the one that does.
"""

from __future__ import annotations

from types import ModuleType

from quantzy.strategies import (
    core_multiasset,
    pension_rebalance,
    pre_holiday,
    treasury_auction_10y,
    treasury_auction_30y,
    treasury_month_end,
    vix_hedge,
)

REGISTRY: dict[str, ModuleType] = {
    core_multiasset.NAME: core_multiasset,
}


OVERLAY_REGISTRY: dict[str, ModuleType] = {
    treasury_month_end.NAME: treasury_month_end,
    vix_hedge.NAME: vix_hedge,
    pension_rebalance.NAME: pension_rebalance,
    treasury_auction_10y.NAME: treasury_auction_10y,
    treasury_auction_30y.NAME: treasury_auction_30y,
    pre_holiday.NAME: pre_holiday,
}


def get(name: str) -> ModuleType:
    """The saved strategy module called ``name``."""
    try:
        return REGISTRY[name]
    except KeyError:
        raise KeyError(f"no saved strategy {name!r}; have {sorted(REGISTRY)}") from None


def overlays(strategy: ModuleType) -> list[ModuleType]:
    """The overlay modules a saved strategy runs with."""
    return [OVERLAY_REGISTRY[n] for n in getattr(strategy, "OVERLAYS", ())]


__all__ = ["REGISTRY", "OVERLAY_REGISTRY", "get", "overlays", "core_multiasset",
           "treasury_month_end", "vix_hedge", "pension_rebalance",
           "treasury_auction_10y", "treasury_auction_30y", "pre_holiday"]
