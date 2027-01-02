"""Core multi-asset book: 20 ETFs, class Sharpe priors, slow-trend and VRP tilts.

What it is
    Long-only mean-variance on 20 liquid ETFs and a T-bill sleeve, rebalanced daily, up to
    1.3x gross. ``mu_i = vol_i * (SR_class + 0.05 * trend_i + 0.037 * ewmac_i + 0.091 *
    vrp)``: a judgment-set Sharpe prior per asset class (for IEF and TLT, half way to the
    term spread over long-run vol); two slow trend scores in Sharpe units,
    price against its 200-day EMA and the 64/256 EMA crossover, splitting one trend budget;
    and, on the 15 equity ETFs only, the variance risk premium (VIX^2 minus SPY's realized
    variance, a 5-year z-score), one market-wide number.

Evidence (``research/research_trend_*.py``)
    * Risk model: the 5/20/60 EWMA blend forecast vol best (QLIKE); trend-scaled vol made it
      worse, so the risk model carries no alpha.
    * Trend IC vs next-day return / trailing vol, 47-day interleaved folds, Newey-West t:
      +0.008 (t 1.2) on these 17 ETFs, +0.012 (t 1.9) on 45. Positive in 8 of 9 asset
      groups, strongest in commodities and currencies, mostly from before 2010.
    * k = 0.1 matches the IC (Grinold) and beat 0, 0.2 and 0.3 in both train and test.
    * EWMAC 64/256 (``research_ewmac_slow.py``): IC +0.018 (t 2.7) on the same cells where
      EMA-200 has +0.006 (t 0.9), on a plateau from 48/192 to 128/512, positive in every
      five-year period. In the book it is no better than EMA-200 (Sharpe 1.14 vs 1.13 from
      2010), so it shares the trend budget rather than replacing it. Faster crossovers and
      acceleration had no IC (``research_ewmac_accel.py``).
    * VRP (``research_reentry.py``, ``research_vrp.py``): 1-day IC on SPY +0.023 (t 2.3,
      held-out folds, 1993-2026), weaker before 2008 (t 1.1). Neither implied nor realized
      variance predicts alone. Uncorrelated with trend (-0.01). Book Sharpe 1.06 -> 1.09,
      flat for weights 0.5x-2x; most of the gain is 2008 and 2021, and it does not fix the
      slow re-entry after a V-shaped crash (VRP was at -2 at the March 2020 low).
    * Treasury carry (``research_fast_valuation.py``, ``research_term_spread_prior.py``): the
      term spread forecasts Treasury excess returns since 1962 (1-month rank IC +0.15, t 3.9;
      positive out of sample). As half the prior it cut bonds in the flat and inverted curve
      of 2018-19 and 2022-24 (18% -> 8% of capital) and lifted test Sharpe 1.07 -> 1.14.
    * Kept at 0.30: the equity prior. 100 years of sector data say 0.38-0.51, but 0.35-0.40
      added risk without Sharpe (``research_prior_check.py``, ``research_equity_prior.py``).
      CAPE-type valuation forecasts only at 5-10 years (``research_shiller_valuation.py``).
    * Trading (``research_execution_cost.py``): the optimizer's 5 bp x 48 penalty, charged on
      cash too, is a smoothing band, not a cost estimate. Trading closer to the daily target
      lowered Sharpe at every looser setting (frictionless: 0.96 at 24x turnover). Costs
      charged to returns use per-ETF estimates instead.
    * Dollar value (``research_value.py``): minus log(DXY / its 5-year mean), z-scored; a
      purchasing-power proxy, 252-day IC +0.43 (t 2.9), +0.02 Sharpe. Equity value (CAPE
      ERP, regional and sector reversal) lowered Sharpe at these horizons.
    * Rejected: long-run vol in the risk model, VIX level, relative sector momentum (IC
      t 4.8 but no gain in a long-only book), an expanding-history Sharpe prior (wrong sign).
    * Shorting the trend did not pay on ETFs (short leg Sharpe -0.15), so long-only.
    * Adding EMB/LQD (credit, prior 0.25) or 28 more ETFs did not improve the book.

Where the Sharpe comes from
    About +0.33 over equal weight from risk-based weighting and correlations, ~0 from the
    class priors, about +0.1 from trend. A higher leverage cap adds return, not Sharpe; a
    higher lambda has raised it, by moving the book out of sectors (``research_size_grid.py``).
    Much of the diversification came from bonds hedging equities (2008-2021), which has not
    held since 2022; expect a forward Sharpe nearer 0.5-0.7 than the backtest's ~1.

Snapshot (2008-09-10 .. 2026-10-16, trades charged 1-5 bp by ETF, borrow at T-bill + 50 bp)
    return 12.9%, vol 11.2% (train 9.8% / test 12.5%), Sharpe 1.13 (train 1.14 / test 1.14,
    split 2017-07-26), max drawdown -15.9% (Mar-Sep 2022), turnover ~1.0x a year, cost
    ~0.04% a year, gross ~1.28x. Charged a flat 5 bp, as before: Sharpe 1.13 (1.126 against
    1.132), cost 0.10% a year. With a fixed Treasury prior: Sharpe 1.09 (test 1.07). Without
    VRP as well: Sharpe 1.06, drawdown -18.2% (Sep-Oct 2008), turnover 0.7x. The 64/256
    crossover needs history to 2008-09; the EMA-200-only book over the same dates had Sharpe
    1.07 and max drawdown -16.6%, and from 2008-05 Sharpe 0.99, drawdown -25.3%.
    With the dollar value tilt (``dollar_value``): Sharpe 1.15 (train 1.17 / test 1.14), max
    drawdown -16.1%. With the Treasury month-end overlay as well (``OVERLAYS``, 0.5x TLT over
    the last two trading days of each month): Sharpe 1.23 (train 1.31 / test 1.18), max
    drawdown -17.2%. With the VIX hedge overlay too (``vix_hedge``, 0.05x VIXY while the VIX
    regime is calm, from 2011): Sharpe 1.27 (train 1.25 / test 1.29), CAGR 14.3% against
    14.6%, vol 11.0% against 11.6%, max drawdown -17.2% (Sep 2022, unchanged), Calmar 0.83
    against 0.85; 2020 -5.7% against -8.4%. Adopted as insurance, not as an alpha: it missed
    the research bar (``research_vixy_hedge.py``). These three were added after the
    snapshot above.
    Risk aversion 2 instead of 1.5 (2026-10-27, a portfolio decision, ``research_size_grid.py``;
    leverage cap kept at 1.3x): Sharpe 1.33 (train 1.32 / test 1.35) against 1.27, return
    13.4% against 14.3%, vol 9.8% against 11.0%, max drawdown -15.5% against -17.2%, Calmar
    0.87 against 0.83; sectors 65% of NAV against 71%, gross ~1.26x. All with both overlays.
    Refreshed 2026-10-31, the saved book as above on data to 2026-10-30: Sharpe 1.34 (train
    1.32 / test 1.36), return 13.4%, vol 9.8%, max drawdown -15.5% (Mar-Sep 2022), Calmar
    0.87, turnover ~1.0x a year, cost ~0.04% a year, gross ~1.26x, sectors 65% of NAV;
    without the overlays Sharpe 1.21. 2026 to date +24.7%.
    With the pension rebalancing overlay as well (2026-10-31, ``pension_rebalance``,
    ``-0.25 x clip(z / 2)`` of SPY over the last two trading days, ``z`` the month-to-date
    SPY - IEF deviation; ``research_month_end_followups.py``): Sharpe 1.37 (train 1.37 / test
    1.38) against 1.34, return 13.9% against 13.4%, vol 9.8%, max drawdown -15.3% (Apr-Sep
    2022) against -15.5%, Calmar 0.90 against 0.87. Sized at half the tested 0.5x: lumpy and
    fading since publication. It shorts SPY in about 61% of months.
    With the Treasury auction overlays as well (2026-11-01, ``treasury_auction_10y`` and
    ``_30y``, -0.125x IEF / TLT over the 5 trading days into each 10- / 30-year auction;
    ``research_auction_preshort.py``): Sharpe 1.44 (train 1.41 / test 1.47) against 1.37,
    return 14.1% against 13.5%, vol 9.8%, max drawdown -15.2% (Dec 2008 - Mar 2009), Calmar
    0.96 against 0.90. Half the tested 0.25x: chosen after a failed full-cycle test, t at the
    bar, 2002-08 the other way; revisit the size from live Sharpe.
    The VIX hedge sized on equity exposure as well (2026-11-07, ``vix_hedge``, "H2" in
    ``research_exposure_controls.py``; prices to 2026-11-05): Sharpe 1.408 (train 1.412 /
    test 1.409) against 1.399, return 14.2%, vol 9.7%, max drawdown -15.1% (unchanged);
    2026-11-05 -3.2% against -4.4%, 2026 to date +17.5% against +18.1%, drawdown -5.3%
    against -6.4%. Adopted after the book lost 4.4% on 2026-11-05 at 125% of capital in
    equities. An equity class cap (``PortfolioConfig.group_caps``) was tested at 70-100% and
    not adopted (user's call): free over 30 years, but it cost 2026's return.
    DBC's prior 0.15 -> 0.09 (2026-11-10, ``research_dbc_prior.py``; a judgment call, the
    backtest cannot tell them apart): Sharpe train 1.412 / test 1.476 against 1.402 / 1.475,
    history 1.192 against 1.224; DBC averaged 0.4% of NAV in test against 1.2%. It mattered
    on 2026-11-09, after the cut in XLK: DBC 10.4% against 14.8%.
    Borrowing at T-bill + 1% instead of + 0.5% (2026-12-18, IBKR Pro's tiers blended at
    ~$0.8M borrowed, ``research_implementation_cost``), and Sharpe measured over the T-bill
    from here on (data to 2026-12-17, core plus overlays): Sharpe over T-bills 1.21 (train
    1.38 / test 1.22, 2022 on 0.66) against 1.23 at + 0.5%; return 13.3% (11.9% over
    T-bills), vol 9.8%, max drawdown -15.2% (Dec 2008 - Mar 2009), Calmar 0.87; core only
    0.98. The same book as return over vol, the convention above, is 1.36. The spread costs
    0.13% a year (the core borrows ~26% of NAV; the overlays' financing is not charged).
    Sharpe figures above this paragraph are return over vol with no cash deduction; that
    flattered variants holding more cash or borrowing less, most since 2022: over T-bills,
    risk aversion 1.5 / 2 / 3 / 4 gives 1.18 / 1.23 / 1.27 / 1.31 (as recorded 1.31 / 1.37 /
    1.44 / 1.52), flat since 2022 (0.66 / 0.67 / 0.63 / 0.70), and 2 against 1.5 at matched
    vol is +0.41% a year, t 1.2. Risk aversion 2 stands, for its vol and drawdown.
    EFA (developed ex-US) split into Europe (IEV), Japan (EWJ), Pacific ex-Japan (EPP) and
    Canada (EWC, new), at the equity prior (2026-12-20, ``research_regional_split``; data to
    2026-12-18). Equal per-asset priors favour narrow assets, so one broad EFA lost to nine
    US sectors and was held on 2% of days. A structural correction, judged on doing no harm
    and being held: Sharpe over T-bills 1.212 (train 1.372 / test 1.210) against 1.217, max
    drawdown -15.1%, paired blocks t -0.26; the four average 6.9% of NAV (Japan 9-16% in
    2013-18), non-US 12% of equity against 4%. Sharpe figures above this paragraph are for
    the 17 ETFs with EFA.
    The pre-holiday overlay (2027-01-02, ``pre_holiday``, +0.5x SPY over the last three
    trading days before each NYSE holiday, ~27 days a year; ``research_pre_holiday_window``):
    Sharpe over T-bills 1.353 -> 1.449 to 2026-10-30 (train 1.442 -> 1.536, test 1.283 ->
    1.380), return 15.1% -> 17.1%, vol 10.1% -> 10.9%, max drawdown -14.5% -> -15.2%. A bet,
    adopted by the user: block t 1.74 against the family bar of 2.12 (it passes no-harm).
    Judge it on live results.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from quantzy.config import TRADING_DAYS
from quantzy.data import CachedReader, DataBundle, DataReader, YFinanceReader
from quantzy.portfolio import PortfolioConfig
from quantzy.signals import (
    CarrySharpePrior,
    EwmacTrend,
    Identity,
    PanelScore,
    VarianceRiskPremium,
    VolScaledTrend,
)
from quantzy.signals.base import Signal
from quantzy.strategy import Strategy
from quantzy.universe import Asset, Universe

NAME = "core_multiasset"
CASH = "TBILL"
CLASSES = {
    "US sectors": ["XLB", "XLE", "XLF", "XLI", "XLK", "XLP", "XLU", "XLV", "XLY"],
    # Developed ex-US is cut by region as the US is by sector (``research_regional_split``).
    "equity index": ["QQQ", "EEM", "IEV", "EWJ", "EPP", "EWC"],
    "Treasuries": ["IEF", "TLT"],
    "gold & commodities": ["GLD", "DBC"],
    "US dollar": ["UUP"],
}
RISKY = [t for ts in CLASSES.values() for t in ts]
EQUITY = [*CLASSES["US sectors"], *CLASSES["equity index"]]
UNIVERSE = Universe(
    name=NAME,
    assets=[Asset(t, t, "etf") for t in RISKY]
    + [Asset(CASH, "Synthetic 13-week T-bill (^IRX)", "cash_equivalent")],
)
START = "1998-12-22"  # the sector SPDRs' first day

# Long-run Sharpe priors over T-bills, set by judgment rather than fitted. The principle: a
# premium is paid for holding what loses in bad times; what pays off in bad times is insurance
# and earns little or nothing. Order matters more than level (``research_prior_sensitivity``:
# flat priors ~ saved, inverted -0.41), so each class's place in the order is argued here.
#
# * Equities 0.30: the equity premium (cash flows and prices collapse in recessions). World
#   equities ~0.25-0.30 over bills since 1900 (Dimson-Marsh-Staunton); the US 0.38-0.51, a
#   survivor (``research_prior_check``). Equal across sectors: CAPM would scale with beta, the
#   low-vol anomaly the other way; equal Sharpe is the compromise.
# * Treasuries 0.25 (plus carry, below): the term premium for inflation and rate risk. Era-
#   dependent: a premium when inflation drives risk and bonds fall with stocks (1970s, 2022),
#   ~0 or less when bonds hedge crashes (2000-2020). 0.20-0.24 since 1962/1977, but -0.21 in
#   1960-79 and +0.38 in 1980-99 (falling yields, a one-off). 0.25 is the top of a defensible
#   0.15-0.25; the carry half lets the curve say when the premium is there.
# * Gold 0.20: no cash flow, no growth; it roughly keeps purchasing power, so ~0 over bills in
#   the long run, and as crisis insurance, if anything below. The record is start-date driven:
#   ~0.2-0.25 from the 1971 peg (a one-time repricing), ~0 since 1980, 0.60 since 2000 (real
#   price from near its low to near its high). The weakest prior in the set: defensible at
#   0-0.10 on economics. But the book needs it: at 0.10, Sharpe train 1.31 / test 1.39
#   against 1.41 / 1.48, and the covariance alone does not keep gold in (13% -> 6% of NAV);
#   history (from gold's 1995-2001 bear market) is level (``research_gold_prior.py``). Kept,
#   knowing train and test are gold's best era.
# * DBC 0.09: hedging pressure and rebalancing return against roll yield and the insurance
#   argument; strong before ~2004 (Gorton-Rouwenhorst), weak since; the S&P GSCI's excess
#   Sharpe since 1984 (``research_dbc_prior.py``). Futures carry is a time-varying signal, not
#   a reason to raise the prior.
# * US dollar 0.00: no compensated risk for a US investor (it rises in global crises); DXY
#   roughly flat since 1971 and its rate differential changes sign over cycles. Carry, if
#   wanted, belongs in a time-varying term, as for Treasuries (anchor 0.25 + carry).
# * XLK and QQQ 0.35: a conviction bet, not a fix (the user's call, 2026-12-31), that tech's
#   earnings growth earns it more than the other sectors. The data do not require it: no prior
#   is off by 2 SE (``research_tech_prior``). On the current book (``research_tech_prior_
#   rerun``) it lifts Sharpe train 1.37 -> 1.44 and test 1.21 -> 1.28, the years tech led, but
#   lowers history (proxy, 1995-2008) 0.71 -> 0.69 and deepens its drawdown -22.1% -> -23.6%;
#   XLK + QQQ average 28% of capital in test (15% saved), up to 45%. 0.40 failed the drawdown
#   rule in the first study and passed by 0.1 points in the rerun. Revisit when forward-EPS
#   data arrives: a growth-aware prior should replace this hand nudge.
CLASS_SR = {"US sectors": 0.3, "equity index": 0.3, "Treasuries": 0.25,
            "gold & commodities": 0.2, "US dollar": 0.0}
TECH_SR = {"XLK": 0.35, "QQQ": 0.35}
PRIOR_SR = {t: CLASS_SR[c] for c, ts in CLASSES.items() for t in ts} | {"DBC": 0.09} | TECH_SR

#: Treasuries' prior moves half way from 0.25 to carry over long-run vol, where carry is the
#: long yield minus the 3-month bill (``research_term_spread_prior.py``).
CARRY_YIELDS = {"IEF": "^TNX", "TLT": "^TYX"}
CARRY_VOL = {"IEF": 0.07, "TLT": 0.14}

#: Seed influence an EMA may keep at its first trusted row; 0.05 needs ~300 rows of history.
EWM_TOL = 0.05

#: One-way cost charged per trade (commission plus half-spread, IBKR-like), in bp. An estimate
#: to check against real fills. The T-bill sleeve is not traded, so it is free.
EXECUTION_COST_BPS = {**{t: 2.0 for t in [*CLASSES["US sectors"], "EEM", "EWJ", "EWC"]},
                      **{t: 1.0 for t in ("QQQ", "GLD", "IEF", "TLT")}, "IEV": 3.0, "EPP": 3.0,
                      "DBC": 5.0, "UUP": 5.0}

PORTFOLIO = PortfolioConfig(
    risk_aversion=2.0,  # ~10% vol with these alphas; watch the 8-12% band as alphas change
    max_leverage=1.3,
    max_position=0.2,
    position_cap_of="book",
    cost_bps=5.0,
    # cost_bps x cost_aversion is a smoothing penalty, not the cost charged: trading closer to
    # the noisy daily target lowered Sharpe at every looser setting tried.
    cost_aversion=48.0,
    execution_cost_bps=EXECUTION_COST_BPS,
    # Margin at IBKR Pro: benchmark + 1.5% to $100k, + 1% to $1M, + 0.75% to $50M. 1% is the
    # blend at ~$0.8M borrowed (``research_implementation_cost``); 0.5% until 2026-12-18.
    borrow_spread_bps=100.0,
    risk_halflives=(5, 20, 60),
)

#: The dollar's value score: minus log(DXY / its 5-year mean), z-scored against its trailing
#: 10 years, capped at +/-2 (``research/research_value.py``). A purchasing-power proxy.
DOLLAR_INDEX = "DX-Y.NYB"
VALUE_WINDOW, VALUE_Z_WINDOW = 1260, 2520

#: Rule-based positions run on top of this book (``quantzy.strategies.OVERLAY_REGISTRY``).
OVERLAYS = ("treasury_month_end", "vix_hedge", "pension_rebalance", "treasury_auction_10y",
            "treasury_auction_30y", "pre_holiday")
#: The VIX hedge overlay's asset, loaded as a panel (it is not in the optimizer's universe).
HEDGE = "VIXY"

ALPHAS: dict[str, tuple[Signal, float]] = {
    "prior": (CarrySharpePrior(PRIOR_SR, carry_vol=CARRY_VOL, carry_weight=0.5,
                               normalizer=Identity()), 1.0),
    # The trend budget (k = 0.1 for EMA-200 alone) is split in half between price against its
    # 200-day EMA and the slow 64/256 crossover. The EWMAC weight is half of 0.074, which gives
    # its score the same train-window dispersion as EMA-200's at 0.1.
    "trend": (VolScaledTrend(200, exclude=(CASH,), ma="ema", ewm_tol=EWM_TOL,
                             normalizer=Identity()), 0.05),
    "ewmac": (EwmacTrend(64, exclude=(CASH,), ewm_tol=EWM_TOL, normalizer=Identity()), 0.037),
    # The variance risk premium on the equity ETFs; its weight gives the score the same
    # train-window dispersion as the whole trend budget (``research_vrp.py``).
    "vrp": (VarianceRiskPremium(tuple(EQUITY), normalizer=Identity()), 0.091),
    # The dollar's value: 0.10 of Sharpe per z. Currencies drift back toward purchasing-power
    # parity over years (half-life ~3-5); its 252-day IC was +0.43 (t 2.9).
    "dollar_value": (PanelScore("dollar_value", normalizer=Identity()), 0.10),
}


def etf_trading_days(raw: pd.DataFrame, tickers: list[str]) -> pd.DataFrame:
    """Keep only the days on which at least one of ``tickers`` traded.

    Index and yield series (^IRX, ^VIX) can print on US exchange holidays. A row with no ETF
    price makes every ETF's return on it NaN, and a 60-day rolling vol that sees one NaN is
    NaN for the next 60 days, which zeroes every alpha's ``mu`` for three months.
    """
    return raw[raw[tickers].notna().any(axis=1)]


def load(start: str = START, reader: DataReader | None = None) -> DataBundle:
    """Prices for the 20 ETFs plus a T-bill sleeve compounded from the ^IRX yield; the VIX and
    SPY closes the variance risk premium reads (panels, the same in every column); and a
    ``carry`` panel, long Treasury yield minus the 3-month bill for IEF and TLT; and a
    ``dollar_value`` panel for UUP.

    ``reader`` defaults to a cached Yahoo reader, which never refreshes a request without an
    end date: right for research, wrong for a daily job, which passes a fresh reader.
    """
    reader = CachedReader(YFinanceReader()) if reader is None else reader
    raw = reader.history(
        [*RISKY, "^IRX", "^VIX", "SPY", *CARRY_YIELDS.values(), DOLLAR_INDEX, HEDGE],
        start=start)
    raw = etf_trading_days(raw, RISKY)
    yld = raw["^IRX"].ffill() / 100.0
    cash_ret = ((1.0 + yld) ** (1.0 / TRADING_DAYS) - 1.0).shift(1).fillna(0.0)
    prices = raw[RISKY].copy()
    prices[CASH] = (1.0 + cash_ret).cumprod()

    def broadcast(s: pd.Series) -> pd.DataFrame:
        return pd.DataFrame({t: s for t in prices.columns}, index=prices.index)

    carry = pd.DataFrame(index=prices.index, columns=prices.columns, dtype=float)
    for t, y in CARRY_YIELDS.items():
        carry[t] = (raw[y].ffill() - raw["^IRX"].ffill()) / 100.0
    dollar_value = pd.DataFrame(index=prices.index, columns=prices.columns, dtype=float)
    dollar_value["UUP"] = dollar_value_score(raw[DOLLAR_INDEX])
    return DataBundle.build(prices, vix=broadcast(raw["^VIX"]), market=broadcast(raw["SPY"]),
                            carry=carry, dollar_value=dollar_value, vixy=broadcast(raw[HEDGE]))


def dollar_value_score(dxy: pd.Series) -> pd.Series:
    """Minus log(DXY / its 5-year mean), z-scored against the trailing 10 years, capped."""
    dxy = dxy.ffill()
    x = -np.log(dxy / dxy.rolling(VALUE_WINDOW, min_periods=VALUE_WINDOW).mean())
    r = x.rolling(VALUE_Z_WINDOW, min_periods=VALUE_WINDOW)
    return ((x - r.mean()) / r.std()).clip(-2.0, 2.0)


def build(alphas: dict[str, tuple[Signal, float]] | None = None,
          portfolio: PortfolioConfig | None = None) -> Strategy:
    """The saved strategy, or a variant of it.

    Args:
        alphas: ``{name: (signal, weight)}`` to use instead of :data:`ALPHAS`. To test a new
            alpha against this book, pass ``{**ALPHAS, "new": (signal, weight)}``.
        portfolio: Settings to use instead of :data:`PORTFOLIO`. Leave it alone when testing
            an alpha.
    """
    alphas = ALPHAS if alphas is None else alphas
    portfolio = PORTFOLIO if portfolio is None else portfolio
    active = {n: (s, w) for n, (s, w) in alphas.items() if w}
    return Strategy(
        universe=UNIVERSE,
        signals={n: s for n, (s, _) in active.items()},
        weights={n: w for n, (_, w) in active.items()},
        risk_model=portfolio.risk_model(),
        optimizer=portfolio.optimizer(CASH),
        name=NAME,
    )


def warmup(bundle: DataBundle, strategy: Strategy | None = None) -> int:
    """First row at which every ETF has history enough for the signals and the risk model.

    Each ETF enters at its own inception, so this is the latest inception plus warmup.
    """
    strategy = strategy or build()
    first = bundle.prices[RISKY].apply(lambda s: bundle.index.get_loc(s.first_valid_index()))
    # Market-wide inputs (VIX, SPY) start with the bundle, not with the youngest ETF, so a
    # signal reading them only needs its per-asset history after that ETF's inception.
    per_asset = max([strategy.risk_model.min_history]
                    + [getattr(s, "asset_history", s.min_history) + s.lag + 1
                       for s in strategy.signals.values()])
    return int(max(first.max() + per_asset, strategy.min_history))
