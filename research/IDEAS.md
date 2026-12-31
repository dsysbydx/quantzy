# Ideas backlog

Ideas not yet tested, or tested only in part, with the reasoning behind them. When one is
run it becomes a study in [README.md](README.md) and leaves this file (its row's commit
links the two). Order within a section is priority. Designs here are drafts: the version
fixed before a test goes in that study's docstring.

What the book is now (2026-11-01): long-only mean-variance on 17 ETFs, Sharpe 1.44 (train
1.41 / test 1.47) with its overlays. Its Sharpe comes mostly from risk weighting across
classes: the core is 0.80 correlated with the prior's own portfolio. On top of that sit trend
(EMA-200 and EWMAC, 0.74-0.80 correlated, so one bet), VRP and dollar value (each 0.1-0.26
against everything), and four overlay rules: Treasury month-end (about 0 against
everything), pension rebalancing (+0.04 against the book), the Treasury auction shorts
(-0.11) and the VIX hedge (-0.44 against the book).

Periods (2026-11-03): history (proxy data, 1995-10 .. 2008-09, a sanity check only, never an
adoption rule), train 2008-09-10 .. 2017-07-25, test 2017-07-26 .. 2026-10-30, production
from 2026-11-01. On proxy history the book earns 1.20 before 2008-09 but is flat through the
2000-02 bear market (`research_proxy_history`).

## Next up

Ranked 2026-11-01 by expected gain (rows 19-21 from [SYNTHESIS.md](SYNTHESIS.md), 2026-11-02, since closed or deprioritized) x odds x cost, after this run's lessons: a new mechanism
or a real cost saving has paid; refining the existing tilts, more covariance work, new
long-only assets and trend breadth have not. Numbers are stable ids, not ranks.

| Rank | # | Idea | Why this rank |
|---|---|---|---|
| — | 19 | Multi-sleeve harness (deprioritized) | No sleeve to carry yet: the cross-sectional inputs failed the factor-return re-screen (`research_ic_rescreen`). Revisit when a sleeve passes. |
| — | 20 | Combined cross-sectional sleeve (deprioritized) | Its inputs are an artifact (12-1 momentum) or decayed (5-day reversal). |
| — | 21 | ~~Fast sleeves~~ (failed; momentum's IC an artifact: screen on payoff-weighted IC) |
| 1 | 1 | Futures hybrid, step 2 | Cost, not alpha: ~50 bp/yr, ~+0.05 Sharpe, high odds. Blocked on the data choice (IBKR ~2y, or Databento 15y+). Also unlocks sizing the month-end overlays on margin. |
| — | 14 | ~~FX month-end hedge rebalancing~~ (closed: wrong sign at daily closes) | New flow, the pension overlay's family: foreign holders reset dollar hedges at the month-end fix, sized by the month's US vs foreign equity move (Melvin and Prins 2015); free data. Must add beyond pension. |
| — | 13 | ~~Forced-flow effects~~ (closed 2026-12-20: auctions 10y/30y adopted; other tenors, Russell reconstitution and vol-control deleveraging failed) | |
| 4 | 11 | Forward valuation tilt, widened to a growth-aware return model for every equity market, countries included (2026-12-16) | Different information (analysts' expectations, not price). Waiting on the user's daily sector forward-EPS data (annual Damodaran judged too coarse, 2026-11-03); the hand tech nudge (0.35, 2026-12-31) is interim until it; XLC waits on it. Modest prior: price-based value failed and sector priors are sensitive. Step 0 (return split into yield, EPS growth, re-rating, FX) decides whether to build it. |
| — | 15 | ~~Options-expiration week~~ (closed: decayed) | Dealer gamma hedging around the third Friday; free daily data, untested here. Medium. |
| 6 | 7 | Commodity carry, long/short | A different, well-documented premium, independent of the book. Needs futures curves: buy with #1's data. |
| 7 | 16 | Commodity index roll ("Goldman roll") | Index funds roll on business days 5-9 each month; front-run the calendar spread (Mou 2011). Needs front and second-month futures: buy with #1 / #7's data. |
| — | 6 | ~~Cross-sectional seasonality~~ (country step failed) | A calendar mechanism, free, independent of momentum in the literature. Low-medium odds. |
| 9 | 5 | Relative momentum, long/short | Weaker now: trend's breadth paid ~0 since 2017 (#12) and relative momentum failed inside the book. |
| 10 | 12 | Breadth trend sleeve, step 2 (futures) | Step 1 failed (Sharpe 0.13, ~0 since 2017). Only alongside #1 and #7 on the same data. |
| 11 | 9 | Tail hedge on real options | Insurance, not alpha; paid options data. |
| 12 | 10 | Low-beta vs high-beta sectors | Low: overlaps the book's risk weighting; the book already loads on BAB (+0.10 train, +0.16 since 2022, `research_factor_exposure`). |
| — | 24 | Quality (QMJ) sleeve, parked 2026-12-20 | Passes on paper and is the one candidate robust in interleaved blocks, but has no tradable vehicle: needs a long-short stock book or a fund whose own returns pass. |

### 1. Futures hybrid, step 2: tracking on real futures data
- **Why:** `research_implementation_cost.py` (branch `implementation-cost`) puts a futures
  hybrid at ~50 bp/yr over US ETFs at IBKR for a Thai or Singapore holder (+0.05 Sharpe),
  from withholding, borrowing and fees; a cost, not an alpha, so the odds are high.
- **Draft:** per contract, excess return over T-bills against the ETF's: tracking error,
  implied financing spread, DV01 ratio for ZN/IEF and ZB/TLT. Then re-run step 1 with the
  measured spreads.
- **Needs:** data. IBKR API (~2 years; exchange subscriptions needed to trade anyway) or
  Databento (15+ years of CME, CBOT, COMEX; free credit likely covers it).

### 13. Other forced-flow effects: Treasury auction cycle, index reconstitution
- **Why:** the one lasting gain in the 2026-10/11 run came from a new *mechanism*, a
  forced flow (pension rebalancing), on top of the earlier one (Treasury month-end). Others
  are documented and run on free daily data. The Treasury auction cycle: dealers absorb new
  supply, so Treasuries cheapen in the days before an auction and recover after (Lou, Yan
  and Zhang, 2013); auction dates are public (TreasuryDirect). Russell reconstitution: index
  funds trade on the last Friday of June, with predictable pressure on small caps (IWM).
- **Draft:** event windows around 10- and 30-year auctions in IEF / TLT (short before, long
  after, or flat-then-long), and around reconstitution day in IWM; overlay-style, like the
  month-end overlays; effect by period first (publication decay), then the book.
- **Watch:** decay since publication; overlap with the month-end windows (auctions cluster
  mid-month, so probably little).
- **Auction cycle tested 2026-11-01** (`research_auction_cycle.py`): fails. The recovery
  after auctions is not reliable; the book falls to 1.361 at much higher vol. The
  *concession before* auctions is significant since 2017 (IEF t -2.8, TLT t -2.4).
- **Short-only follow-up passes** (`research_auction_preshort.py`): book 1.371 -> 1.489, overlay
  t 2.02, timing confirmed by a placebo; caveats: wrong sign in 2002-08, post-hoc, t at the
  bar. **Adopted 2026-11-01** as `treasury_auction_10y` / `_30y` at 0.125x (book 1.37 -> 1.44).
- **Other tenors tested 2026-11-03** (`research_auction_more.py`): fails. The 2-, 5-, 7- and
  20-year auctions show no concession in test (candidate t -0.11, book +0.003), so the 10- /
  30-year effect is not a general supply effect: specific to those auctions, or noise.
- **Closed 2026-12-20** (`research_forced_flows.py`): Russell reconstitution (26 June
  events) shows nothing since 2013 (reconstitution-day IWM - SPY t 1.8 in 2000-12, -0.2
  after); vol-control deleveraging flow does not predict the S&P's next day (t 0.8 since
  2008, placebo 1957-92 as large) and the overlay lowers the book (1.205 vs 1.217).

### 14. FX month-end hedge rebalancing -- closed 2026-11-01
- `research_fx_hedge_rebalance.py`: fails. At daily closes the dollar *strengthened* into
  month-end after US equities led, before 2017 (t +1.6, +1.4); the overlay lost (t -2.1).
  The effect lives in minutes around the 4 pm fix, which daily data cannot isolate.

### 15. Options-expiration week -- closed 2026-11-02
- `research_opex_week.py`: positive before 2000 (t 1.5), flat in 2000-12, below other days
  since 2013 (t -1.0) as weekly and 0DTE options spread hedging; the overlay hurts the book.

### 16. Commodity index roll front-running ("Goldman roll")
- **Why:** the large commodity indexes roll from the front contract to the next on business
  days 5-9 each month, a predictable flow that cheapens the front against the next (Mou
  2011). Sell the spread ahead of the roll window.
- **Needs:** front- and second-month futures prices (with ideas 1 and 7's data).

### Lower priority flow ideas (2026-11-01)
- Leveraged-ETF rebalancing into the close (needs intraday data; the daily reversal is the
  known short-term reversal); vol-target and risk-parity deleveraging after vol spikes (hard
  to separate from crash and rebound dynamics); turn of the year in small caps (decayed).

### 11. Forward valuation tilt across sectors and regions (needs data)
- **Why (the user's idea, 2026-11-01):** tilt toward cheap expected earnings with limited
  downside, the way a fundamental investor does: forward earnings yield (1 / forward P/E)
  and PEG, relative across the sectors and between US, developed ex-US (EFA) and emerging
  (EEM). Forward measures use analysts' expectations, unlike what failed before.
- **Prior evidence:** price-based value lowered Sharpe (`research_value`: CAPE ERP, sector
  and regional reversal); CAPE forecasts only at 5-10 years (`research_shiller_valuation`);
  the implied ERP lowered the book (`research_implied_erp`). And the sector priors are
  sensitive: random errors of 0.10 cost a median -0.21 (`research_prior_sensitivity`), so a
  noisy tilt does real damage. Modest prior.
- **Data, point in time (the binding constraint):** Damodaran's annual industry and regional
  datasets (free; forward P/E, PEG, margins; each January; US from the late 1990s, global
  regions from ~2007) -- the first test, annual tilt. Yardeni's weekly sector and MSCI-country
  forward P/E (free, PDFs to scrape). Proper point-in-time I/B/E/S or MSCI (paid).
- **Data check (2026-11-01):** Damodaran's archive (`pc/archives/pedataYY.xls`, US;
  `peEuropeYY.xls` etc., regions) has a forward P/E column for the US every January
  2004-2025 (22 snapshots; PEG 1999 and 2012-2025) and for Europe, Japan, emerging and global
  2012-2025 (14). About 95-101 Damodaran industries, renamed around 2014, to map by hand
  onto the nine SPDR sectors; its forward P/E is a simple average across firms (outliers:
  Advertising 2025 73.7 against an aggregate P/E of 34.7), so a sector P/E needs industry
  market caps from another of his files. Roughly point in time (published early January).
  Enough for a coarse, low-power first test (~21 annual sector cross-sections); only a
  clear result would justify Yardeni's weekly series or paid I/B/E/S.
- **Draft:** sector prior ``SR_i = 0.30 + k * z_i``, ``z`` the cross-sectional z-score of
  forward earnings yield relative to each sector's own trailing 10-year mean (cheap against
  its own history, not just against peers), capped +/-2; PEG and a downside penalty (downside
  beta, or analysts' earnings dispersion) as variants. IC on 12-month sector excess returns
  first, then the book at a ``k`` set from the IC (Grinold), ``PORTFOLIO`` fixed.
- **Watch:** analyst optimism differs by sector; GICS changes (2018) shift sector P/Es with
  no change in value; restated or back-filled estimates leak the future.
- **Update 2026-11-03: waiting on daily data.** The user judged annual snapshots too coarse
  and is sourcing daily next-12-month forward EPS (or forward P/E), ideally with LTG and ROE,
  point in time, for the 12 equity ETFs' indexes (nine S&P 500 sectors, Nasdaq-100, MSCI
  EAFE, MSCI EM; the S&P 500 as a reference), from 1995 (2008 at minimum), as
  `date, ticker, fwd_eps[, ltg, roe]`. Revised draft: implied expected return per index from
  a two-stage model (forward EPS, analysts' growth fading to GDP growth, payout
  1 - g / ROE), as a Sharpe view ``(implied - T-bill) / vol`` blended half with the 0.30
  class prior through `CarrySharpePrior`'s carry panel, capped about +/-0.10. Chosen on
  train, confirmed on test; history's 2000-01 is the check that it cuts tech when expensive.
- **Tied to it:** the tech prior nudge (`research_tech_prior`: no prior off by 2 SE; XLK+QQQ
  0.35 is the candidate, raises train / test but lowers history and deepens the 2000-01
  drawdown) and adding XLC (2018; 0.85 correlated with QQQ, ~82% explained by the 17 ETFs).
  The user wants tech's edge encoded from fundamentals; on 2026-12-31 they adopted XLK+QQQ
  0.35 by hand as an interim bet (`research_tech_prior_rerun`), to be replaced by this prior.
  XLC still waits on the data.
- **Widened 2026-12-16: a growth-aware return model for every equity market, countries
  included** (the user's idea, after the Nov-Dec 2026 drawdown).
  - **Why:** fixed class priors rate every equity market equally attractive at all times, so
    only vol, correlation and trend separate them; the book ends up in whatever led and looks
    diversified (US sectors). Since 2022 that has meant 84% of the book's risk in US sectors,
    43% in energy (XLE + DBC), effective N 4.8, beta 0.57 against 0.29 in 2008-21, and
    equities above 100% of NAV on 14% of days (none before 2022). A return model that says
    when another market is priced to return more is the way to hold more of them.
  - **Why the earlier value tests are not the answer:** they had no growth in them.
    `research_valuation_priors` used dividend yield plus a *fixed* growth (5.5% US, 4.5%
    elsewhere); `research_value` used CAPE for the US and minus the 5-year relative price for
    EFA / EEM. Equal growth everywhere makes "cheap" mean "higher return" by construction:
    the value trap (EFA / EEM yields rose as they kept lagging). The user's diagnosis: cheap
    markets are often cheap because the market expects slow growth.
  - **Pitfalls in adding growth:** GDP growth is not per-share growth (dilution ~2%/yr,
    Bernstein-Arnott 2003; more in EM, e.g. China); analysts' long-term growth is optimistic
    and its top end underperforms (La Porta 1996; Bordalo, Gennaioli, La Porta, Shleifer
    2019); with consensus growth the IRR is the market's implied cost of capital, which pays
    only if premium differences persist (Lee, Ng, Swaminathan 2009; Li, Ng, Swaminathan
    2013: to verify on our data).
  - **Step 0, the return split (cheap, decides whether to build):** split each index's USD
    return since 2008 (S&P 500 sectors, Nasdaq-100, MSCI EAFE, MSCI EM, ~20 MSCI countries)
    into dividend yield, per-share EPS growth, re-rating (P/E change) and currency. If EM's
    and EAFE's lag is mostly EPS growth, a growth-aware model could have seen it: build it.
    If it is mostly de-rating or the dollar, no growth model would have: diversifying is then
    insurance against a US lost decade, not alpha, and is judged as such (like the VIX hedge).
  - **Model draft (fixed after step 0, before any book test):** per market, monthly,
    1. *Level:* implied return = forward earnings yield x payout + sustainable per-share
       growth, fading to long-run nominal growth over ~10 years, plus an FX term (real-rate
       gap / PPP) for non-US, minus the T-bill: a Sharpe view over long-run vol.
    2. *Growth from fundamentals:* ROE x (1 - payout) - net share issuance, not GDP and not
       analysts' LTG (LTG only as a variant, capped).
    3. *Change in expectations:* forward-EPS revisions (direction and breadth, 1-3 months);
       downgrades are what a value trap looks like. Price trend stays as the second guard
       (value and momentum, Asness, Moskowitz, Pedersen 2013).
    Blended with the 0.30 class prior at 25-50% (random prior errors of 0.10 cost a median
    -0.21, `research_prior_sensitivity`), capped about +/-0.10, through `CarrySharpePrior`'s
    carry panel. Countries in regional blocks with group caps (`research_broad_universe`:
    equal priors turned 11 EM ETFs into a 21-34% bet).
  - **Bar, fixed in advance (2008-26 is one US-led regime, so it cannot be the only judge):**
    (a) cross-country IC of the implied return on the next 1-5 years' USD excess returns,
    20+ markets, as far back as the data go; (b) book Sharpe on 2008-26 within -0.05 of the
    saved book, both halves; (c) better on proxy history (2000-02, 2003-07 when ex-US led),
    with a lower equity and US risk share and a higher effective N.
  - **Caveat:** this diversifies regime risk (a US lost decade), not crash risk: country
    equities are 0.7-0.9 correlated with the US in selloffs. The missing hedge for stocks
    and bonds falling together is a separate question.
  - **Data (extends the user's request above):** point in time, monthly or better, from the
    1990s (2008 at minimum): forward and trailing EPS, dividend yield or payout, ROE, share
    count or net issuance, and forward-EPS revisions (or the estimate history to build them),
    for the 12 ETFs' indexes plus ~20-40 MSCI country indices, in USD and local currency.
    Candidates: MSCI, Datastream / Refinitiv, I/B/E/S (paid); Yardeni's MSCI forward P/E
    PDFs and Damodaran's annual country files (free, coarse); Siblis / Barclays country CAPE.

### 7. Commodity carry (futures-curve basis), long/short
- **Why:** strong evidence (Gorton-Rouwenhorst; Koijen et al. 2018) and independent of the
  book; our commodity tests used ETFs and trend, not carry.
- **Needs:** futures curves. Pairs with buying futures data for idea 1.

### 6. Cross-sectional seasonality -- country step closed 2026-11-01
- `research_country_seasonality.py`: generic same-calendar-month seasonality across 28 country
  ETFs has IC -0.023 (t -1.6) and a losing sleeve (-0.82 Sharpe, heavy turnover). Sectors not
  run; the country result makes them unlikely.

### 17. Dividend-calendar effect across countries -- tested 2026-11-01
- `research_dividend_calendar.py`: the run-up is real pooled (+52 bp a month, t 2.2, 12 of 16
  markets; Japan t 2.8, Thailand t 1.4) but faded since 2008 and not tradeable as a sleeve
  after costs (Sharpe +0.03). Usable only to time contributions or rebalancing at no extra
  cost. Thai tax-fund buying (Nov-Dec) not visible relative to other markets.

### 18. Seasonal equity tilt (Halloween) -- closed 2026-11-02
- The effect is real across countries (`research_halloween.py`: 27 of 28 markets, +134 bp a
  month) but neither a SPY overlay (1.305) nor a seasonal equity prior
  (`research_seasonal_prior.py`: 1.406, t -0.07) beats the saved book (1.443): the book's
  equity is mostly US, where it has faded, and the long-only caps absorb the summer cut.

### 19. A multi-sleeve harness (from [SYNTHESIS.md](SYNTHESIS.md), 2026-11-02)
- **Why:** every gain since the first week came from overlays outside the optimizer; the
  single long-only, capped, slow book cannot use fast, relative or short signals, or assets
  without a long premium. Build the standard structure: core book plus independent sleeves,
  each with its own horizon, cost model, turnover control and hedge leg, combined by risk
  budget.
- **Draft:** a backtest harness that takes the core's returns, the overlays and N sleeve
  return streams, sizes sleeves to fixed risk budgets (causal vol), and reports the combined
  book; a sleeve interface (signals -> target weights -> buffered trades -> net returns).

### 20. Combined cross-sectional country / sector sleeve (needs 19)
- **Why:** signals that failed alone may pass together: independent IRs add, trades partly
  net. Relative sector momentum (1-day IC t 4.7), country 21-day reversal (net Sharpe 0.34),
  the dividend calendar (pooled t 2.2) and country Halloween timing (27 of 28 markets).
- **Draft:** equal-risk combination fixed in advance; short leg as one liquid hedge
  (EFA / EEM / ACWI) rather than thin ETFs; trade buffer. One candidate, strict bar (each
  signal has been seen): t >= 2 on the sleeve and +0.02 to the book in both halves.

### 21. Fast sleeves -- tested 2026-11-02
- `research_fast_sleeves.py`: relative momentum, sector reversal and commodity short-term
  momentum as separate sleeves all fail (Sharpe -0.06 to +0.08 since 2008). Relative
  momentum's IC is an equal-weighting artifact (payoff t 0.6); vol-managing it does not help.
- **New screening rule:** payoff-weighted IC, not the mean of daily ICs. Idea 20 (combined
  sleeve) should first re-check each input that way.

### 5. Sector and country relative momentum, long/short
- **Why:** relative sector momentum had the strongest IC we found (t 4.8) but could not be
  used long-only; the gain is in shorting the losers. Industry and country momentum is
  well documented (Moskowitz-Grinblatt 1999; Asness, Moskowitz and Pedersen 2013) and,
  beta-hedged, should be close to independent of the book.
- **Doubt:** `research_long_short` found relative momentum failing in every structure inside
  the book; a separate beta-hedged sleeve at its own vol is a different test, but the prior
  is weaker than the IC suggests.
- **Draft:** 12-1 month return (also 6-1), ranked within sectors (9 SPDRs) and within ~15
  country ETFs; long top third, short bottom third, beta-neutral to SPY on 1-year betas,
  5% vol, monthly; 2 bp a trade plus 0.5%/yr borrow on shorts. Long check: 12 Fama-French
  industries from 1927.
- **Watch:** momentum crashes (2009, Nov 2020); overlap with the trend portfolio.
- **Bar:** sleeve Sharpe > 0.3 since 2008; +0.02 to the book's full and test-half Sharpe.

### 12. Breadth trend sleeve, long/short (the user's push for breadth, 2026-11-01)
- **Why:** IR ~ IC x sqrt(breadth) applies to a strategy whose risk the signal drives, not to
  a small tilt (k ~0.05) in a long-only, prior-dominated book; adding assets there barely
  moved it (`research_trend_global`, `research_broad_universe`). The literature's breadth is
  long/short trend across many *uncorrelated* markets at equal risk (Moskowitz, Ooi and
  Pedersen 2012; Hurst, Ooi and Pedersen 2017) -- a sleeve, combined at the book level.
  Expect a modest post-2009 Sharpe (trend's lost decade; `research_kmlm`: KMLM earned ~0
  outside 2022, yet +0.03 to the book at a fixed 20% share).
- **Step 1 (free):** ~40 ETFs across country equity, bonds, commodities, currencies and
  real estate; EMA-200 and EWMAC 64/256 as in the book; vol-targeted per market, equal risk
  per class, long/short, weekly; costs, short borrow, financing. Standalone Sharpe by period,
  correlation with the book (also in its worst months), and the book plus the sleeve at
  fixed risk shares.
- **Step 1 done 2026-11-01** (`research_breadth_sleeve.py`): fails. Sharpe 0.13 since 2008-09
  (-0.06 since 2017), net long and +0.32 correlated with the book, lowers it at every share;
  ~1.5%/yr of ETF costs and financing. Trend's IC across these markets is ~0 since 2017.
- **Step 2 (data):** the same on ~60-100 futures markets back to 1980 (Norgate, ~$30/month).
  Futures cut most of the drag and add pre-2009 history, but the recent decade is the
  question, and step 1 says it is ~0; worth running only alongside ideas 1 and 7, on the
  same data, not on its own.

### 9. Tail hedge on real option prices
- **Why:** `research_tail_hedge.py` priced SPX puts off the VIX and found the regime rule
  within pricing error; real end-of-day option prices would settle it.
- **Needs:** Cboe DataShop or ORATS.

### 10. Low-beta versus high-beta sectors, beta-neutral
- **Why:** betting against beta (Frazzini-Pedersen 2014). **Doubt:** it partly overlaps the
  risk weighting the book already does.

### 26. Moat prior: sector Sharpe prior tilted by persistent return on capital (2026-12-31)
- **Why (the user's view):** tech's moats should earn it more than other sectors; held for now
  as a hand-set bet (XLK + QQQ prior 0.35, cd584f9; ``research_tech_prior_recheck``: +0.068
  over 0.30, block t 1.75, but one fold -0.057, so a no-harm pass, not an alpha pass). Measure
  what a moat *does* instead: returns on capital that stay above the cost of capital.
- **Candidate:** prior = 0.30 + k x z(ROIC - WACC) across the 11 sector ETFs, capped +/-0.05
  (about 0.35 for tech today), so the tilt shrinks by itself if tech's returns on capital
  erode. A margin-stability term (low 5-10 year variance of operating margin) as a second
  candidate, not both at once.
- **Data:** Damodaran's annual US industry files (EVA: ROC, WACC; margins), from ~2000, mapped
  to the GICS sectors; point in time at each January's publication. Same download pattern as
  the cached ``pedata`` files.
- **Test:** IC across 11 sectors x ~25 years is too thin to prove anything, so the rule is
  ``no_harm`` against the 0.35 bet (and reported against 0.30); history (2000-08, when moats
  were real but prices too high) as the check that it does not hold tech into a bubble. A
  moat says nothing about price: the valuation-aware prior of idea 11 is where it belongs
  once forward EPS arrives (moat = slower fade of excess growth).
- **Retires:** the 0.35 bet, if it passes.

### 24. Quality (QMJ) sleeve -- parked 2026-12-20: no vehicle
- **Why:** the book is short quality since 2022 (QMJ -0.13 on the equity sleeve) and QMJ is
  the factor most against it (correlation -0.33; `research_factor_exposure`). On paper, AQR's
  USA QMJ at 3% vol on top of the book, net of an assumed 1.5% a year, lifts Sharpe over
  T-bills 1.258 -> 1.405 (to 2026-09), proxy 1.070 -> 1.255, max drawdown -15.2% -> -13.6%
  (`research_quality`), and it is the one recent candidate that passes the interleaved
  check: both folds up, block t 1.57, +109 bp a year without its best block
  (`research_rescore_blocks`). It is a hedge more than a return source: up in 9 of the
  book's 10 worst months, +2.9% a month on average in the market's worst 10% of months
  since 1957, ~0 in the rest.
- **Not decayed, as first read.** Raw Sharpe 0.64 before 2013, 0.26 after, -0.06 since
  2022, but QMJ is net short market beta (-0.19 on average, -0.43 since 2022), which cost
  ~3 points a year in the 2013-26 bull market. Net of beta: +5.3% a year (Sharpe 0.93) before
  2013, +5.8% (0.61) after, +2.8% (0.26) since 2022, when junk ran hardest. Long-only, the
  most profitable fifth of stocks earned the market plus ~1 point a year at the same risk
  (French OP portfolios): the premium lives in the spread, which is why it looks small.
- **Why parked:** nothing tradable carries it. QUAL loads 0.15 on QMJ at a market beta of
  0.98; QUAL minus beta x SPY correlates 0.20 with QMJ and lowered the book; QUAL as an asset
  is never held at the equity prior and hurts at a factor-derived 0.335. The 1.5% cost is a
  guess, and it lost money 2023-26.
- **Revisit when:** (a) a tradable vehicle (a market-neutral quality or multi-factor fund,
  or a futures/swap product) whose *own* net returns pass the chronological and interleaved
  tests on top of the book; or (b) stock-level fundamentals and prices, the same data idea
  11 needs, to run a long-short quality book. Test then both the raw sleeve (net short beta,
  more hedge) and a beta-neutral one (better standalone Sharpe, less hedge).
- **Data:** AQR "Quality Minus Junk: Factors, Daily" (free, monthly updates, gross of costs);
  Ken French's daily portfolios on operating profitability; cached under `.cache/factors`.

## Tested and closed (2026-10/11)

### 2. Implied vol in the risk model -- closed 2026-10-31
- Sigma only (`research_implied_vol_risk.py`): better forecasts, worse book (1.16 vs 1.21).
  Sigma and `mu` consistently (`research_implied_vol_mu.py`): 1.15. Implied-vol sizing cuts
  exposure after selloffs, selling the premium the `vrp` alpha buys.

### 3. VRP on more assets -- closed 2026-10-31
- `research_vrp_multi.py`: Treasuries (MOVE), gold (GVZ) and oil (OVX) have no usable IC
  (gold the wrong sign); the book falls to 1.16 against 1.21. VXEEM has no history on Yahoo.

### 4. More calendar flows, and overlay sizing -- tested 2026-10-31
- `research_month_end_flows.py`: IEF month-end passes but duplicates the TLT overlay
  (corr 0.92); LQD fails the test half; quarter-ends are not special. Pension rebalancing:
  the sign rule's gain needs the same-close signal (gone one day earlier), but the
  month-to-date deviation predicts the window (t -4.0, every period).
- Pension by magnitude (`research_month_end_followups.py`): passes (1.396 vs 1.340, overlay
  t 2.96, robust to the signal's timing). **Adopted 2026-10-31** as the `pension_rebalance`
  overlay at 0.25x (half the tested size: lumpy, fading), shorting SPY in the ETF account;
  book 1.34 -> 1.37.
- TLT / IEF split at the same risk: +0.003, no change; revisit IEF with futures.
- Still open: the TLT overlay's size once futures margin replaces Reg T.

### 8. Universe: drop QQQ, or complete the sector set -- closed 2026-11-01
- `research_universe_qqq.py`: no change. Without QQQ 1.208 vs 1.211; with XLC and XLRE in
  2019-26, 1.062 vs 1.078. QQQ stays (free, and the MNQ futures leg).
- XLC raised again 2026-11-03: deferred to idea 11 (its valuation would be the reason to hold
  it; on prices alone it is mostly QQQ, 0.85 correlated).

### 22. Dollar value: keep, drop, or recast as carry (2026-11-03)
- **Why:** `research_dollar_value_long` found the saved score predicting DXY the wrong way
  on 1981-2007 (21-day IC t -2.4) and ~0 on DXY since 2007; it predicts only UUP, which
  adds the US-minus-foreign rate gap. Its book gain may be carry in disguise.
- **Draft:** a dollar carry score (US 3-month bill minus a foreign short-rate basket, if a
  free daily series exists) against the value score on UUP since 2007, and the book with
  value removed, carry instead, and both. Stakes are small (UUP 5-8% of capital; the
  weight x1-x3 moved proxy-history Sharpe 1.201 -> 1.214).

### 23. Breadth: exchange new highs vs new lows (the user's Pine script, 2026-11-05; needs data)
- **Rule (the user's):** ``hli = highs / (highs + lows) * 100`` from daily new 52-week highs
  and lows (TradingView HIGN/LOWN, HIGQ/LOWQ, HIGA/LOWA averaged, or MAHN/MALN etc. per
  exchange); ``com = mean(EMA16, EMA32, EMA64)(hli)``; forecast ``(com - 50) / 50 * 40``,
  capped at +/-20, sign flipped for gold. A market-wide equity tilt, like VRP.
- **Prior evidence:** weak to modest. The closest academic result is aggregate nearness to
  the 52-week high (Li and Yu 2012: the Dow near its 52-week high predicts *higher* market
  returns, near its all-time high lower). Advance/decline and new highs/lows were among
  the sentiment measures in Brown and Cliff (2004), which found little short-horizon
  predictive power. Breadth thrusts (Zweig) are practitioner lore with a handful of events.
  Our own test of sector breadth vs SPY (`research_credit_breadth`) found it was trend.
- **Test:** IC on SPY / the equity ETFs at 1, 21 and 63 days; correlation with EWMAC and VRP
  (the main risk is that it is trend again); then the book at a weight matched to VRP's
  dispersion. A nearness-to-52-week-high score on SPY (Li and Yu) is the free control: if
  breadth adds nothing beyond it, the paid data is not needed.
- **Needs:** daily history of the six series, ideally from before 2008, as CSV.

## Needs data first

- **Put/call ratio** (a Fear & Greed component). Check Cboe data access first; the other two
  F&G parts we tested (credit, breadth) did not add to trend and VRP.
- **Daily gold before 2000-08** (LBMA PM fix): would replace the hedged gold-miner proxy
  (0.57 correlated) in the history period. Optional; history is a sanity check only.
- Ideas 1, 7, 9, 11, 12 (step 2), 23 and 24 above also need data (24: a tradable vehicle, or
  stock-level data).

## Portfolio decisions (not alphas)

- **Target vol 15% / leverage cap.** Answered 2026-10-27 (`research_size_grid.py`): a higher
  cap adds return but not Sharpe, deepens drawdowns and, with the month-end overlay, passes
  Reg T's 2x; the cap stays at 1.3x and risk aversion moved 1.5 -> 2 (vol ~10%). A 15% vol
  target would need the higher cap. Stress vol under long-run correlations is ~20% against
  8.8% under the model. Portfolio settings are global, not tuned to an alpha.
- **Target vol by scaling** (answered 2026-10-27, `research_vol_scaling.py`): risk aversion 3
  or 4 levered back to ~10% vol gives 1.34-1.36 against 1.33 at 2, at 1.5-1.6x gross and
  6% of days above Reg T's 2x. The higher-lambda Sharpe was mostly holding and borrowing
  less. 11-12% vol would need lambda ~1.5-1.75 and a smaller month-end overlay.
- **Tech Sharpe prior** (adopted 2026-12-31 at 0.35, `research_tech_prior_rerun.py`): a
  conviction bet, not a correction; 0.40 passed the drawdown rule by 0.1 points and was not
  taken. To be replaced by idea 11's growth-aware prior when the data arrive.
- **Book leverage 1.25x** (`research_book_scale.py`): fails under Reg T; revisit under
  portfolio margin.

## Parked (user's call, 2026-10)

- ~~Backtest before 2000~~: done 2026-11-03 on proxy data from 1995 (`research_proxy_history`),
  as the history period, a sanity check rather than a period to choose settings on.
- Futures / FX direction trading ("not asking for futures/FX direction yet"); FX premia since
  tested as a sleeve (`research_fx_sleeve.py`, decayed since 2008).
- IBIT / Bitcoin (prior Sharpe 0 if added; "leave IBIT for now").
- Realized-vol drift outside 8-12% ("leave it for now").

- Rebound detection after drawdowns ("let's park this idea", 2026-11-05): price triggers
  (`research_rebound`) and yield-curve inversion (`research_curve_inversion`) both failed;
  the one thing that has helped at lows is VRP. Revisit with breadth (23); insider buying tested and failed (`research_insider`).

## Monitoring

- **Treasury auction overlays review** (adopted 2026-11-01 at 0.125x, half the tested size;
  the other tenors showed no concession, 2026-11-03, so weigh live results accordingly):
  revisit the size from live Sharpe; retire if the trailing three years turn negative or if
  the tentative schedule stops being published. Refresh: the job refetches it weekly.
- **Pension rebalancing review** (adopted 2026-10-31 at 0.25x): its Sharpe has fallen by
  period (0.91 / 0.77 / 0.35) since publication; retire it if the trailing three years turn
  negative.
- **VIX hedge exposure part** (adopted 2026-11-07, ``research_exposure_controls``): watch the
  equity share. If the book runs above ~110% of capital in equities for months again,
  revisit a class cap (C3 at 70% of the book had the 1995-2008 evidence; 80-90% are circuit
  breakers). The hedge alone does not stop concentration building.
- **VIX hedge review** (adopted 2026-10-19 as insurance by choice): revisit if over about
  three years it costs more than 1.5% of NAV a year without paying off in a spike.

## Lessons so far

- Adding assets to the long-only book rarely helps: new assets barely enter (broad universe,
  FX ETFs, commodities, Bitcoin), and long-only trend on more assets is 0.6-0.7 correlated
  with the core. A new source of return needs its own sleeve.
- A signal that is mostly relative (cross-sectional) cannot be used long-only; test it
  long/short.
- Managed futures (KMLM) is uncorrelated with the book but earned about nothing outside
  2022 (2020-26): in the optimizer at a fixed prior its weight swings with the short
  covariance; at a fixed share it is 2022 insurance (`research_kmlm.py`, closed).
- Classic cheap premia have decayed since 2008 (G10 currency carry, value and momentum:
  Sharpe 1.07 before, 0.08 after), and published anomalies weaken (Treasury month-end).
- Check a score's mean before using it as a tilt: an off-centre score is a standing
  position, not timing (credit momentum C3).
- Check a score's tails before trusting its IC, and compare tail treatments by Pearson IC
  (rank IC cannot see them). Uncapped, the VRP z-score is noise; capped at +/-2 it is a
  signal (`research_tail_treatment.py`). A cap that clips a thin-tailed score often (the
  dollar, 9% of days) costs a little, but not enough to matter in the book.
- A high condition number is not proof of estimation noise: on these 17 ETFs it is overlap
  (QQQ vs XLK/XLY, TLT vs IEF), present on 17 years of data too. Check the smallest
  eigenvectors on a long sample before cleaning a covariance (`research_corr_factor.py`).
- A better vol forecast is not a better book. Implied vol forecast crash months better but
  sized the book worse: it de-risks after selloffs, when forward returns are high
  (`research_implied_vol_risk.py`, `research_implied_vol_mu.py`).
- IC on next-day returns misses crash timing. Skipping the last month raised the trend
  alphas' equity IC (t 0.6 -> 2.8) and lowered the book (1.24 -> 1.18-1.23): the tilt pays
  in exits from fast selloffs, a few days the IC barely weights (`research_trend_skip.py`).
- But a regime gate would not have rescued it: a perfect hindsight crash gate adds +0.004
  (`research_crash_split.py`). An IC gain of ~0.015 on a tilt of k ~0.05 is worth a few bp a
  year. Refining existing tilts has run out; new Sharpe needs a return source of its own.
- The 1-day IC can fail both ways: the equity VRP's is ~0 since 2017, yet it added +0.048
  Sharpe (t 2.1) there; its edge is at weeks. Judge a tilt on the horizon it is held for
  and on the book (`research_vrp_review.py`).
- Screen signals on the payoff-weighted IC (the implied portfolio's return), not the mean of
  daily ICs: relative sector momentum's daily IC t 4.7 was mostly calm days, payoff t 0.6
  (`research_fast_sleeves.py`).
- No crowd pushes through the 200-day line: SMA crosses follow big moves and reverse, and
  the drop-off "peek" is ~0.1% a day (`research_sma_frontrun.py`).
- Per-asset Sharpe priors make diversification look like alpha: an index (SPY, ACWI) is never
  held next to its constituents, QQQ only ~3%, and the book leans to the sectors
  (`research_universe_broad.py`). An equilibrium class prior fixes that but not the book's
  concentration (eff N 4.3 either way) and loses in the test half (`research_class_prior.py`).
- Lagged market-state signals (credit, breadth, VIX exits) help in slow bear markets, which
  trend already covers, and hurt in fast V-shaped reversals.
- A backtest from 2008 never saw a slow, multi-year equity bear market. On proxy data the
  book was flat through 2000-02 (Sharpe 0.03, the tilts carrying it against -0.63 for the
  priors alone); any equity tilt, like a tech prior nudge, deepens that drawdown
  (`research_proxy_history`, `research_tech_prior`).

### 25. Volume and positioning -- closed 2026-12-22; ETF flows parked
- `research_volume.py` (capitulation, Amihud illiquidity, turnover on S&P volume from 1950)
  and `research_cot_hedging.py` (CFTC hedging pressure from 1986) all fail in the book.
  Capitulation adds nothing beyond the size of the drop and the vol; hedging pressure is
  trend restated. Only illiquidity at 63 days has a t above 2 (2.4 since 1990).
- **Parked: ETF flows** (creations and redemptions; Ben-David, Franzoni and Moussawi 2018;
  Brown, Davies and Ringgenberg 2021): non-fundamental demand that reverses over weeks.
  Needs a daily history of each ETF's shares outstanding, which Yahoo does not keep. Revisit
  with a paid source, or record shares outstanding daily from now on.
- Not run, low prior at ETF level: the high-volume return premium across the 20 ETFs,
  volume-conditioned momentum or reversal, on-balance volume; volume in the risk model
  (a faster vol forecast, not an alpha).
