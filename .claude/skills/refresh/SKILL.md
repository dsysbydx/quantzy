---
name: refresh
description: Refresh prices, rebuild the core_multiasset tear-sheet and report recent performance and positioning with commentary — returns by window, drawdown, what the book added and cut, what drove P&L and why the weights moved. Use when the user asks to update the data, refresh, or how the strategy has been doing lately.
---

# /refresh: update data and comment on core_multiasset

## 1. Run the report

```bash
uv run python tools/refresh/report.py 2>&1 | grep -v Warning
```

It takes about a minute (timeout 600000). It backs up `.cache/prices` (one `prices.bak-YYYYMMDD`
a day), refetches, reruns the saved strategy, rebuilds `.cache/tearsheet/core_multiasset.html`,
prints a markdown report of the numbers (windows, monthly returns with MTD and YTD, a
5-year calendar, positions, attribution), saves it to `.cache/refresh/<data-through>.md` and
snapshots the weights for the next run's "since last refresh" comparison. With `--no-fetch` it
uses the cached prices (only if the user asks, or a fetch just failed).

If the script fails, report the error and stop; do not write commentary from stale numbers.

## 2. Write the commentary

Read the printed report and write commentary in the terminal. Lead with the answer, then
the evidence. Use the report's numbers; do not recompute them unless something looks wrong
(then check, and say what you found). Sections, each short:

1. **Headline** (2-3 sentences): data through which date; how the book did since the last
   refresh (or the last week if none) and over the month, against the baseline, equal weight
   and QQQ; where it stands in the drawdown. Flag the intraday warning if present.
2. **Performance table**: the windows that matter (since last refresh, 1 week, 1 month, YTD,
   production), strategy against the benchmarks. Trim; do not paste the whole report.
3. **Monthly and YTD performance**: always show this year's monthly table as the report prints
   it (strategy, baseline, equal weight, QQQ; Jan .. current month MTD, then YTD), and the
   strategy's 5-year calendar (months, year, baseline and QQQ for the year). Below them, one or
   two lines: best and worst months this year, how many months were up, and how this year
   compares with the previous ones.
4. **What drove P&L**: the top contributors and detractors by asset and class, and the
   overlays (the VIX hedge especially). Single days that dominate (more than ~1%) by name.
   Show the report's month-to-date decomposition (trimmed to the rows that matter, with the
   rest summed into one "other" line so the column still adds up to the total): each asset's
   average weight x its return, the timing part, and the contribution, ending in the book's
   MTD return. Contributions are in NAV terms and add up exactly to the window return.
5. **How the portfolio changed**: a table of the positions now against last refresh / 1 week /
   1 month for the assets that moved; then in words what was **loaded up** and what was
   **reduced**, and the class mix (equities, gold & commodities, Treasuries, dollar, leverage).
6. **Why it moved**: from the "big movers" table, the signal behind each move — prior (fixed),
   trend / EWMAC (slow), VRP (market-wide, equities only), dollar value — and the vol change.
   Say plainly when a move is a vol / risk-model effect rather than a change of view, and when
   capital freed from one asset had to go somewhere because the book sits at the 1.3x cap.
7. **What to watch** (only real points, at most 3): concentration (e.g. XLE + DBC together),
   leverage through a drawdown, a prior doing most of the work, a signal flip. Suggest a
   study only if it is clearly warranted; do not start one.

Rules:
- These are backtest returns over the live period, not broker fills; say so once.
- Periods: train 2008-09-10 .. 2017-07-25, test 2017-07-26 .. 2026-10-30, production from
  2026-11-01. Production is a few weeks old: do not draw conclusions from its Sharpe.
- Weights are % of NAV; the T-bill line is borrowing when negative.
- Plain language for the user: name assets by ticker plus what they are the first time an
  unfamiliar one appears (e.g. DBC, the commodity futures fund).
- Do not change the strategy or commit anything.

## 3. Publish the tear-sheet

Only after step 1 succeeded with fresh prices (not after a failed run, and not with
`--no-fetch` unless the user asked for it), update the shared artifact so it does not go stale:

1. Check the rebuilt file before publishing it: `<title>`, external scripts and links
   (cdnjs Chart.js and Google Fonts only), no credentials or personal details, and a short
   look at the text. It should be the strategy's tear-sheet and nothing else.
2. If this conversation has not yet read or published the artifact, read it first
   (`Artifact` action `read`, url `https://claude.ai/artifact/KagCis5282eJCN3qJmnim9`).
3. Publish both files to that artifact, to keep the link people already have:
   `.cache/tearsheet/core_multiasset.html` as `index.html` and `.cache/tearsheet/signals.js`
   as `signals.js` (the Signals tab loads it; without it the tab shows a load error). No
   `icon`, no `force`. Never publish without the artifact's slug or `url`; that would create a
   second artifact. On a conflict, report it and stop; do not overwrite.
4. End the commentary with one line: published, with the link and the data-through date.
   If the publish was refused or failed, say so instead.

See "Sharing the tear-sheet" in the README.
