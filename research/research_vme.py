"""Value and momentum everywhere (Asness, Moskowitz and Pedersen 2013), standalone first.

Asked 2027-01-02. AMP rank assets within each class on value and on 12-1 momentum, hold
dollar-neutral rank-weighted long-short portfolios, and find both premia in every class,
negatively correlated with each other, so the 50/50 combination beats either. Pieces were
tested before: currency value and momentum (``research_fx_sleeve``: Sharpe 1.07 before 2008,
0.08 since) and country 12-1 momentum (``research_ic_rescreen``: factor t 0.5-0.7). This
looks at the whole design, standalone, before any book test.

**Fixed before running (2027-01-02).**
1. *AQR's published factors* (``Value and Momentum Everywhere: Factors, Monthly``, downloaded
   2027-01-02 to ``.cache/aqr``; AMP's definitions, rebuilt by AQR; paper portfolios, gross):
   VAL, MOM and COMBO (0.5 VAL + 0.5 MOM) for the 4 stock-selection markets (US, UK, Europe,
   Japan; to 2026-10) and the 4 asset-allocation classes (country indices, currencies, bonds,
   commodities; to 2025-01). Sharpe by era: 1972-2007 (AMP's sample, about), 2008-09 on,
   2017-07 on; the VAL-MOM correlation by era; EVERYWHERE from AQR's column (to 2025-01).
2. *Our replication* for the two classes buildable from free data, monthly:
   - Country indices: 18 developed markets as iShares MSCI ETFs (SPY for the US; EDEN, NORW,
     ENZL join when their signals exist), total return in USD, month-end closes. Value: the
     5-year reversal ``log(P_t-60 / P_t)`` (AMP use MSCI book-to-market, not free; AMP report
     the 5-year reversal as the alternative value measure). Momentum: ``log(P_t-1 / P_t-12)``.
     Costs: 10 bp per unit of turnover, and 0.5% a year to borrow the short side.
   - Government bonds: AMP's 10 markets (US, Germany, UK, Japan, Canada, Australia,
     Switzerland, Sweden, Norway, Denmark). OECD 10-year yields and 3-month rates via FRED
     (call money for Japan before 2002-04, Switzerland before 1999-07). Monthly excess return,
     local (as if currency-hedged): a 10-year par bond bought at last month's yield, repriced
     at this month's, plus its coupon accrual, minus the 3-month rate. OECD yields are monthly
     *averages*, so both signals skip one more month than AMP: value ``y_t-1 - y_t-61`` (5-year
     rise in yield = cheap), momentum the summed excess return over months t-12 .. t-2.
     Costs: 2 bp per unit of turnover (futures).
   - Weights: rank minus mean rank, scaled to $1 long and $1 short, at each month-end,
     earning the next month; at least 8 assets with the signal. COMBO: each factor scaled to
     10% vol on its trailing 36 months (at least 24) through t-1, averaged, rescaled the same
     way. Our everywhere: the two class COMBOs scaled and averaged; "plus AQR" adds AQR's FX
     and commodity COMBOs the same way (to 2025-01).
   - Fidelity: monthly correlation with AQR's EQ and FI factors.
3. *Against the book* (the saved strategy, core plus overlays, 2008-09 .. 2026-10, monthly,
   over T-bills): correlation and the factor's average return in the book's 10 worst months.

Go to a book test only if our everywhere COMBO, net of costs, has Sharpe >= 0.3 since
2008-09 (the bar ``research_fx_sleeve`` set). Not logged: no book candidate here.

**Result (2027-01-02): the premium was real to 2007 and has mostly gone since 2008 in the
asset-allocation classes; it survives only in stock selection outside the US, which an ETF
book cannot hold. Gate fails (ours -0.34 net): no book test.**

* AQR's own factors, Sharpe 1972-2007 -> 2008-09 on (gross, paper): EVERYWHERE COMBO 1.33 ->
  0.18 (to 2025-01; t 0.72); country indices 1.10 -> -0.14; currencies 0.76 -> 0.00 (as
  ``research_fx_sleeve``); bonds 0.30 -> -0.24; commodities 0.82 -> 0.34 (value +0.48, t 1.9,
  momentum -0.17). Stock selection held up best: UK 1.17 -> 0.41, Europe 1.10 -> 0.38, Japan
  0.90 -> 0.32 (t 1.4-1.8), US 0.93 -> 0.10 (value -0.05).
* The diversification did survive: VAL-MOM correlation -0.38 to -0.70 in every class and
  era (EVERYWHERE -0.65 since 2008). The combination works; the legs' premia went.
* Our replication (fidelity with AQR: countries 0.48 value, as the 5-year reversal is not
  book-to-market, 0.72 momentum; bonds 0.61 / 0.48) is weaker still: country COMBO -0.18
  gross since 2008-09, -0.48 net; bonds -0.07 / -0.16 (bond value +0.17 net, the one positive
  leg, momentum -0.35). Everywhere (countries + bonds) -0.08 gross, -0.34 net (t -1.4); with
  AQR's FX and commodities added, -0.08.
* Against the book: correlation ~0 (-0.17 to +0.08); AQR's UK, Europe and Japan stock
  COMBOs rose in 8-9 of the book's 10 worst months (+0.9% to +1.0% there) and ours
  countries in 8 (+1.5%), but the countries leg loses 0.48 a year on average to get it.
* Where a live VME premium remains (non-US stock selection, commodity value) it needs a
  stock-level long-short book or a futures curve panel; neither is in this repo's data.

Usage:
    uv run --with openpyxl python research/research_vme.py
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd
from pandas.tseries.offsets import MonthEnd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools" / "tearsheet"))

from export import run, tbill_returns, with_overlays  # noqa: E402

from quantzy.config import TEST_END  # noqa: E402
from quantzy.data import CachedReader, YFinanceReader  # noqa: E402
from quantzy.strategies import core_multiasset as core  # noqa: E402

AQR = ROOT / ".cache" / "aqr" / "vme_factors_monthly.xlsx"
FRED = ROOT / ".cache" / "fred"
ERAS = {"1972-2007": (None, "2007-12-31"), "2008-09 on": ("2008-09-01", None),
        "2017-07 on": ("2017-07-01", None)}
AQR_CLASSES = {"US stocks": "US90", "UK stocks": "UK90", "Europe stocks": "ROE90",
               "Japan stocks": "JP90", "country indices": "EQ", "currencies": "FX",
               "bonds": "FI", "commodities": "COM"}
COUNTRIES = ["SPY", "EWA", "EWO", "EWK", "EWC", "EDEN", "EWQ", "EWG", "EWH", "EWI", "EWJ",
             "EWN", "ENZL", "NORW", "EWS", "EWP", "EWD", "EWL", "EWU"]
BONDS = ["US", "DE", "GB", "JP", "CA", "AU", "CH", "SE", "NO", "DK"]
CALL = {"JP": "IRSTCI01JPM156N", "CH": "IRSTCI01CHM156N"}
MIN_N, VOL, VOL_WIN = 8, 0.10, 36


# ---- data -----------------------------------------------------------------------------

def aqr() -> pd.DataFrame:
    d = pd.read_excel(AQR, "VME Factors", header=None)
    x = d.iloc[22:].copy()
    x.columns = d.iloc[21].tolist()
    x = x.set_index("DATE")
    x.index = pd.to_datetime(x.index) + MonthEnd(0)
    x = x.apply(pd.to_numeric, errors="coerce")
    out = {}
    for k, s in AQR_CLASSES.items():
        out[(k, "VAL")], out[(k, "MOM")] = x[f"VALLS_VME_{s}"], x[f"MOMLS_VME_{s}"]
        out[(k, "COMBO")] = 0.5 * out[(k, "VAL")] + 0.5 * out[(k, "MOM")]
    out[("EVERYWHERE", "VAL")], out[("EVERYWHERE", "MOM")] = x["VAL"], x["MOM"]
    out[("EVERYWHERE", "COMBO")] = 0.5 * x["VAL"] + 0.5 * x["MOM"]
    f = pd.DataFrame(out)
    f.loc["2025-02-01":, "EVERYWHERE"] = np.nan  # its asset-allocation half ends 2025-01
    return f


def fred(series: str) -> pd.Series:
    d = pd.read_csv(FRED / f"{series}.csv", index_col=0, parse_dates=True)
    s = pd.to_numeric(d.iloc[:, 0], errors="coerce").dropna() / 100
    s.index = s.index + MonthEnd(0)  # a month's average, known at its end
    return s


# ---- factor construction ----------------------------------------------------------------

def rank_weights(sig: pd.DataFrame) -> pd.DataFrame:
    rk = sig.rank(axis=1)
    dev = rk.sub(rk.mean(axis=1), axis=0)
    w = dev.div(dev.abs().sum(axis=1) / 2, axis=0)
    return w.where(sig.notna().sum(axis=1) >= MIN_N, axis=0).fillna(0.0)


def factor(sig: pd.DataFrame, r: pd.DataFrame, tc: float, borrow: float = 0.0) -> pd.DataFrame:
    """Gross and net monthly return of the rank portfolio formed at t, earning t+1."""
    w = rank_weights(sig)
    gross = (w * r.shift(-1).fillna(0.0)).sum(axis=1).shift(1)
    turn = w.diff().abs().sum(axis=1).shift(1)
    net = gross - tc * turn - borrow / 12 * (w.clip(upper=0).abs().sum(axis=1).shift(1))
    live = w.abs().sum(axis=1).shift(1) > 0
    return pd.DataFrame({"gross": gross, "net": net}).where(live).dropna()


def scaled(x: pd.Series) -> pd.Series:
    vol = x.rolling(VOL_WIN, min_periods=24).std().shift(1) * np.sqrt(12)
    return (x * VOL / vol).dropna()


def combo(*legs: pd.Series) -> pd.Series:
    s = pd.concat([scaled(x) for x in legs], axis=1).dropna()
    return scaled(s.mean(axis=1))


def countries() -> dict[str, pd.DataFrame]:
    px = CachedReader(YFinanceReader()).history(COUNTRIES, start="1995-01-01")
    m = px.resample("ME").last()
    r = m.pct_change(fill_method=None)
    lp = np.log(m)
    val, mom = lp.shift(60) - lp, lp.shift(1) - lp.shift(12)
    return {"VAL": factor(val, r, 0.0010, 0.005), "MOM": factor(mom, r, 0.0010, 0.005)}


def bond_returns() -> tuple[pd.DataFrame, pd.DataFrame]:
    y = pd.DataFrame({c: fred(f"IRLTLT01{c}M156N") for c in BONDS})
    i = {}
    for c in BONDS:
        s = fred(f"IR3TIB01{c}M156N")
        i[c] = s.combine_first(fred(CALL[c])) if c in CALL else s
    i = pd.DataFrame(i).reindex(y.index).ffill(limit=12)
    c, yn = y.shift(1), y  # coupon = last month's par yield, repriced at this month's
    h = yn / 2
    price = c / 2 * (1 - (1 + h) ** -20) / h + (1 + h) ** -20
    ex = price - 1 + c / 12 - i.shift(1) / 12
    return ex, y


def bonds() -> dict[str, pd.DataFrame]:
    ex, y = bond_returns()
    val = y.shift(1) - y.shift(61)
    mom = ex.rolling(11).sum().shift(2)
    return {"VAL": factor(val, ex, 0.0002), "MOM": factor(mom, ex, 0.0002)}


# ---- stats ---------------------------------------------------------------------------

def sr(x: pd.Series, a=None, z=None) -> float:
    x = x.loc[a:z].dropna()
    return x.mean() / x.std() * np.sqrt(12) if len(x) > 24 else np.nan


def era_row(x: pd.Series) -> dict:
    x = x.dropna()
    row = {"from": f"{x.index[0]:%Y-%m}", "to": f"{x.index[-1]:%Y-%m}", "Sharpe all": sr(x)}
    for k, (a, z) in ERAS.items():
        row[k] = sr(x, a, z)
    yrs = len(x.loc["2008-09-01":]) / 12
    row["t 2008-09 on"] = row["2008-09 on"] * np.sqrt(yrs) if yrs > 2 else np.nan
    return row


def corr_row(v: pd.Series, m: pd.Series) -> dict:
    d = pd.concat([v, m], axis=1).dropna()
    return {k: d.loc[a:z].corr().iloc[0, 1] for k, (a, z) in ERAS.items()}


def main() -> None:
    pd.set_option("display.width", 220)
    f2 = "{:+.2f}".format
    A = aqr()

    print("1. AQR's published factors (paper, gross): Sharpe by era")
    rows = {f"{k} {leg}": era_row(A[(k, leg)]) for k in [*AQR_CLASSES, "EVERYWHERE"]
            for leg in ("VAL", "MOM", "COMBO")}
    print(pd.DataFrame(rows).T.to_string(formatters={c: f2 for c in
          ["Sharpe all", *ERAS, "t 2008-09 on"]}, na_rep=""))
    print("\n   VAL-MOM correlation by era")
    print(pd.DataFrame({k: corr_row(A[(k, "VAL")], A[(k, "MOM")])
                        for k in [*AQR_CLASSES, "EVERYWHERE"]}).T.to_string(
        formatters={c: f2 for c in ERAS}, na_rep=""))

    print("\n2. Our replication, monthly")
    C, B = countries(), bonds()
    ours = {}
    for name, legs, ref in (("country indices", C, "country indices"), ("bonds", B, "bonds")):
        for kind in ("gross", "net"):
            v, m = legs["VAL"][kind], legs["MOM"][kind]
            ours[(name, kind)] = combo(v, m)
            for leg, x in (("VAL", v), ("MOM", m), ("COMBO", ours[(name, kind)])):
                rows[f"ours {name} {leg} {kind}"] = era_row(x)
        for leg in ("VAL", "MOM"):
            a = A[(ref, leg)]
            d = pd.concat([legs[leg]["gross"], a], axis=1).dropna()
            print(f"   fidelity {name} {leg}: corr with AQR {d.corr().iloc[0, 1]:+.2f} "
                  f"({d.index[0]:%Y-%m} .. {d.index[-1]:%Y-%m}); ours VAL-MOM corr "
                  f"{legs['VAL']['gross'].corr(legs['MOM']['gross']):+.2f}")
    for kind in ("gross", "net"):
        e = combo(ours[("country indices", kind)], ours[("bonds", kind)])
        ours[("everywhere", kind)] = e
        rows[f"ours everywhere (countries + bonds) {kind}"] = era_row(e)
    plus = combo(ours[("country indices", "net")], ours[("bonds", "net")],
                 A[("currencies", "COMBO")].loc[:"2025-01-31"],
                 A[("commodities", "COMBO")].loc[:"2025-01-31"])
    rows["ours net + AQR FX and commodities"] = era_row(plus)
    keys = [k for k in rows if k.startswith("ours")]
    print(pd.DataFrame({k: rows[k] for k in keys}).T.to_string(formatters={c: f2 for c in
          ["Sharpe all", *ERAS, "t 2008-09 on"]}, na_rep=""))

    print("\n3. Against the book, monthly, 2008-09 .. 2026-10")
    b = core.load()
    r_core, w, *_ = run("strategy")
    book = with_overlays(r_core, b, w)
    ex = (book - tbill_returns(b, book.index)).loc[:TEST_END]
    mb = ((1 + ex).resample("ME").prod() - 1).loc["2008-09-01":]
    worst = mb.nsmallest(10).index
    series = {"AQR EVERYWHERE COMBO": A[("EVERYWHERE", "COMBO")],
              **{f"AQR {k} COMBO": A[(k, "COMBO")] for k in AQR_CLASSES},
              "ours countries COMBO net": ours[("country indices", "net")],
              "ours bonds COMBO net": ours[("bonds", "net")],
              "ours everywhere net": ours[("everywhere", "net")],
              "ours + AQR FX, CM": plus}
    out = {}
    for k, x in series.items():
        d = pd.concat([x.rename("f"), mb.rename("b")], axis=1).dropna()
        wd = d.index.intersection(worst)
        out[k] = {"months": len(d), "corr book": d.f.corr(d.b),
                  "in worst 10 (n)": len(wd), "avg in worst": d.f.loc[wd].mean(),
                  "up in worst": int((d.f.loc[wd] > 0).sum())}
    print(pd.DataFrame(out).T.to_string(formatters={"corr book": f2,
          "avg in worst": "{:+.2%}".format}))
    e = ours[("everywhere", "net")]
    bar = sr(e, "2008-09-01")
    print(f"\nGate: our everywhere COMBO net Sharpe since 2008-09 {bar:+.2f} (bar 0.30) -> "
          f"{'book test next' if bar >= 0.3 else 'stop: no book test'}")


if __name__ == "__main__":
    main()
