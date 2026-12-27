"""Contains preprocessing functionalities for stock and ETF data."""

import logging

import numpy as np
import pandas as pd

from utils.datacleaning import convert_columns_to_timestamp, strip_vals


logger = logging.getLogger(__name__)


PORTFOLIO_REQUIRED_COLUMNS = {
    "index",
    "date",
    "type",
    "price",
    "amount",
    "cost",
    "depot",
    "comment",
    "name",
    "isin",
    "note",
}
SELLS_REQUIRED_COLUMNS = {
    "index",
    "date",
    "type",
    "price",
    "amount",
    "cost",
    "depot",
    "shares",
    "name",
    "isin",
    "_checkSharesEqualAmountDivPrice",
}
MERGERS_REQUIRED_COLUMNS = {
    "isin_old",
    "isin_new",
    "name_old",
    "name_new",
    "type",
    "stocks_old",
    "stocks_new",
    "date",
}
DIVIDENDS_REQUIRED_COLUMNS = {
    "Datum",
    "Betrag",
    "Name",
    "ISIN",
}
INTEREST_REQUIRED_COLUMNS = {
    "Datum",
    "Betrag",
    "ISIN",
    "Anbieter",
}
RIESTER_REQUIRED_COLUMNS = {
    "Datum",
    "Art",
    "Betrag",
}
# The interest account ISIN prefix tells the two deposit kinds apart: ``ZT``
# accounts are instant-access deposits (Tagesgeld), ``ZF`` accounts are
# fixed-term deposits (Festgeld).
INTEREST_ISIN_PREFIX_CATEGORY = {
    "ZT": "Tagesgeld",
    "ZF": "Festgeld",
}
# Optional column of the ``Zinsen`` sheet: tax withheld from an interest
# payment entered before tax (Abgeltungsteuer + Soli + Kirchensteuer), a
# positive amount; it is subtracted so every payment counts after tax, like
# those entered after tax already (empty or missing column: nothing withheld).
INTEREST_TAX_COLUMN = "Steuer"
# Display names of the interest providers (``Anbieter``, matched lowercase); an
# unknown provider is shown capitalised. Together with the deposit kind they
# name the account, e.g. ``DKB Tagesgeld``.
INTEREST_PROVIDER_LABELS = {
    "traderepublic": "Trade Republic",
    "weltsparen": "WeltSparen",
    "dkb": "DKB",
}
STOCK_TRADES_REQUIRED_COLUMNS = {
    "Datum",
    "Art",
    "Kurs",
    "Betrag",
    "Kosten",
    "Anbieter",
    "Name",
}
SPLITS_REQUIRED_COLUMNS = {
    "name",
    "date",
    "split_from",
    "split_to",
}
REBALANCING_REQUIRED_COLUMNS = {
    "date",
    "type",
    "price",
    "amount",
    "cost",
    "depot",
    "shares",
    "name",
    "isin",
}
MASTER_DATA_REQUIRED_COLUMNS = {
    "isin",
    "name",
    "symbol",
    "type",
    "currency",
    "distribution",
    "replication",
    "ter",
    "region",
    "etf_type",
    "comment",
}


def _validate_columns(data: pd.DataFrame, required: set, table_name: str) -> None:
    missing = required - set(data.columns)
    assert not missing, f"Columns missing in `{table_name}`: {missing}"


def preprocess_buys(data: pd.DataFrame) -> pd.DataFrame:
    _validate_columns(data, PORTFOLIO_REQUIRED_COLUMNS, "portfolio")

    if not pd.api.types.is_datetime64_any_dtype(data["date"]):
        data = convert_columns_to_timestamp(data, column_formats={"date": "%d.%m.%Y"})

    float_cols = ["price", "amount", "cost"]
    data[float_cols] = data[float_cols].apply(pd.to_numeric, errors="coerce")

    str_cols = [
        "depot",
        "comment",
        "name",
        "isin",
        "note",
        "type",
    ]
    data = strip_vals(data, str_cols)

    data["amount"] *= -1  # Amount is a cost and is negative
    data["cost"] *= -1
    data["shares"] = data["amount"] / data["price"]
    data["trade_type"] = "buy"
    data = data.rename(columns={"amount": "total_investment"}).drop("price", axis=1)
    return data


def preprocess_sells(data: pd.DataFrame) -> pd.DataFrame:
    """Normalises the Sells sheet such that it can be concatenated with Buys before
    aggregation: shares and amount are negated so cumulative sums reduce holdings.
    """
    _validate_columns(data, SELLS_REQUIRED_COLUMNS, "sells")
    if not pd.api.types.is_datetime64_any_dtype(data["date"]):
        data = convert_columns_to_timestamp(data, column_formats={"date": "%d.%m.%Y"})

    # When sold the number of shares and the total amount invested decreases
    data["shares"] = -data["shares"]
    data["amount"] = -data["amount"]
    data["trade_type"] = "sell"
    data = data.rename(columns={"amount": "total_investment"}).drop("price", axis=1)
    return data


def preprocess_rebalancing(data: pd.DataFrame) -> pd.DataFrame:
    """Normalises the ``Rebalancing`` sheet into the ETF portfolio schema.

    The Rebalancing sheet holds the buys and sells done purely to rebalance the
    portfolio, kept apart from the regular Buys/Sells so their gross amounts do
    not inflate the monthly investment cashflow: rebalancing sells fund the
    rebalancing buys, so only the monthly *net* is booked as an expense/income
    (see `aggregate_monthly_rebalancing`). The share movements are real, though,
    and still feed the portfolio holdings.

    Layout mirrors the Sells sheet. Buys and sells are distinguished by the sign
    of ``amount`` as recorded at the bank: a negative ``amount`` is money spent
    on a buy (no explicit share count, so it is derived from ``amount / price``),
    a positive ``amount`` is proceeds from a sell (with an explicit ``shares``
    count). The output uses the same sign convention as the preprocessed
    Buys/Sells: ``shares`` and ``total_investment`` are positive for buys and
    negative for sells (so a cumulative sum reduces holdings on a sell), and
    ``cost`` (order fees) is positive for both."""
    _validate_columns(data, REBALANCING_REQUIRED_COLUMNS, "rebalancing")
    if not pd.api.types.is_datetime64_any_dtype(data["date"]):
        data = convert_columns_to_timestamp(data, column_formats={"date": "%d.%m.%Y"})

    float_cols = ["price", "amount", "cost", "shares"]
    data[float_cols] = data[float_cols].apply(pd.to_numeric, errors="coerce")
    data = strip_vals(data, ["name", "isin", "type", "depot"])

    is_buy = data["amount"] < 0
    data["trade_type"] = is_buy.map({True: "buy", False: "sell"})
    # Buys: money spent (negative amount) has no explicit share count, so derive
    # it from amount / price and make both the share count and invested amount
    # positive. Sells: negate the explicit share count and proceeds so they
    # reduce holdings and the net invested amount.
    data.loc[is_buy, "shares"] = -data.loc[is_buy, "amount"] / data.loc[is_buy, "price"]
    data.loc[~is_buy, "shares"] = -data.loc[~is_buy, "shares"]
    data["total_investment"] = -data["amount"]  # buys: +spent, sells: -proceeds
    # Order fees are recorded as a negative amount in the sheet; flip to positive
    # to match the preprocessed Buys/Sells convention (positive order costs).
    data["cost"] = -data["cost"]
    return data[
        [
            "date",
            "isin",
            "name",
            "type",
            "total_investment",
            "cost",
            "shares",
            "trade_type",
            "depot",
        ]
    ]


def preprocess_mergers(data: pd.DataFrame) -> pd.DataFrame:
    _validate_columns(data, MERGERS_REQUIRED_COLUMNS, "mergers")
    if not pd.api.types.is_datetime64_any_dtype(data["date"]):
        data = convert_columns_to_timestamp(data, column_formats={"date": "%d.%m.%Y"})

    str_cols = [
        "isin_new",
        "isin_old",
        "name_old",
        "name_new",
        "type",
    ]
    data = strip_vals(data, str_cols)

    for col in ["stocks_old", "stocks_new"]:
        data[col] = pd.to_numeric(
            data[col].astype(str).str.strip().str.replace(",", ".", regex=False)
        )
    return data


def preprocess_stock_trades(data: pd.DataFrame, is_buy: bool) -> pd.DataFrame:
    """Normalises an individual-stock ``Buys``/``Sells`` sheet.

    The stock trade sheets use German headers and, unlike the ETF sheets, carry
    no ISIN (securities are identified by name) and no explicit ``shares`` column
    on the Sells sheet. To reuse the ISIN-keyed portfolio aggregation unchanged,
    the security `name` is used as the `isin` identifier.

    Sign convention (matching the ETF portfolio after preprocessing): `shares`
    and `total_investment` are positive for buys and negative for sells, so a
    cumulative sum reduces holdings on a sell; `cost` (order fees) stays positive
    for both. The original trade kind (``Art``, e.g. ``Aktien``/``Put Option``)
    is kept in the `type` column so non-stock rows can be filtered out later.
    """
    _validate_columns(data, STOCK_TRADES_REQUIRED_COLUMNS, "stock_trades")
    data = data.rename(
        columns={
            "Datum": "date",
            "Art": "type",
            "Kurs": "price",
            "Betrag": "amount",
            "Kosten": "cost",
            "Anbieter": "depot",
            "Name": "name",
        }
    )

    if not pd.api.types.is_datetime64_any_dtype(data["date"]):
        data = convert_columns_to_timestamp(data, column_formats={"date": "%d.%m.%Y"})

    float_cols = ["price", "amount", "cost"]
    data[float_cols] = data[float_cols].apply(pd.to_numeric, errors="coerce")
    data = strip_vals(data, ["name", "type", "depot"])

    # Stocks carry no ISIN; use the name as the security identifier.
    data["isin"] = data["name"]
    # Stocks are only traded in whole shares; the raw amount/price ratio only
    # deviates from an integer because of price rounding, so round to full shares.
    data["shares"] = (data["amount"] / data["price"]).round()
    if is_buy:
        data["trade_type"] = "buy"
    else:
        # Sells reduce holdings and the net invested amount.
        data["shares"] = -data["shares"]
        data["amount"] = -data["amount"]
        data["trade_type"] = "sell"
    data = data.rename(columns={"amount": "total_investment"}).drop("price", axis=1)
    return data[
        [
            "date",
            "isin",
            "name",
            "type",
            "total_investment",
            "cost",
            "shares",
            "trade_type",
            "depot",
        ]
    ]


def preprocess_dividends(data: pd.DataFrame) -> pd.DataFrame:
    """Normalises a Dividends sheet (received ETF distributions or stock dividends).

    The sheet uses German column headers, so the relevant columns are renamed to
    the datahub's English convention and reduced to [date, isin, name, dividend].
    `dividend` (``Betrag``) is the distribution amount received and is positive.
    Individual stocks carry no ISIN; the missing ISIN is normalised to an empty
    string so those securities are identified by `name` alone.
    """
    _validate_columns(data, DIVIDENDS_REQUIRED_COLUMNS, "dividends")
    data = data.rename(
        columns={
            "Datum": "date",
            "Betrag": "dividend",
            "Name": "name",
            "ISIN": "isin",
        }
    )[["date", "isin", "name", "dividend"]]

    if not pd.api.types.is_datetime64_any_dtype(data["date"]):
        data = convert_columns_to_timestamp(data, column_formats={"date": "%d.%m.%Y"})

    data["dividend"] = pd.to_numeric(data["dividend"], errors="coerce")
    # ISIN is absent for individual stocks (a fully empty float column); represent
    # it as a stripped string ("" when missing) so it stays a valid group key.
    data["isin"] = data["isin"].fillna("").astype(str).str.strip()
    data = strip_vals(data, ["name"])
    return data


def aggregate_monthly_dividends(dividends: pd.DataFrame) -> pd.DataFrame:
    """Aggregates received dividends (ETF distributions and stock dividends) per
    security by month.

    Returns a long-format table with one row per (month, security) holding the
    summed `dividend` amount, where a security is identified by [isin, name]
    (ISIN is empty for individual stocks). Dates are the month-end (last day of
    the month). Months without any distribution for a security are not included."""
    dividends = dividends.copy()
    monthly = (
        dividends.groupby([pd.Grouper(key="date", freq="ME"), "isin", "name"])[
            "dividend"
        ]
        .sum()
        .reset_index()
    )
    monthly = monthly[monthly["dividend"] != 0.0]
    monthly["date"] = monthly["date"].dt.strftime("%Y-%m-%d")
    return monthly[["date", "isin", "name", "dividend"]]


def preprocess_interest(data: pd.DataFrame) -> pd.DataFrame:
    """Normalises the ``Zinsen`` sheet (received interest on cash deposits).

    The sheet uses German column headers and mixes two kinds of interest, told
    apart by the account ISIN prefix (see ``INTEREST_ISIN_PREFIX_CATEGORY``):
    ``ZT`` accounts are instant-access deposits (``Tagesgeld``, e.g. the trade
    republic cash interest and the weltsparen / DKB Tagesgeld accounts) and
    ``ZF`` accounts are fixed-term deposits (``Festgeld``). The relevant columns
    are reduced to [date, category, isin, account, interest], where `category`
    is ``Tagesgeld``/``Festgeld``, `isin` the account id, `account` its display
    name (provider and deposit kind, e.g. ``DKB Tagesgeld``) and `interest`
    the amount received after tax: ``Betrag`` minus the optional ``Steuer``
    (see ``INTEREST_TAX_COLUMN``).
    """
    _validate_columns(data, INTEREST_REQUIRED_COLUMNS, "interest")
    tax = (
        pd.to_numeric(data[INTEREST_TAX_COLUMN], errors="coerce").fillna(0.0)
        if INTEREST_TAX_COLUMN in data.columns
        else 0.0
    )
    data = data.rename(
        columns={
            "Datum": "date",
            "Betrag": "interest",
            "ISIN": "isin",
            "Anbieter": "provider",
        }
    )[["date", "isin", "provider", "interest"]]

    if not pd.api.types.is_datetime64_any_dtype(data["date"]):
        data = convert_columns_to_timestamp(data, column_formats={"date": "%d.%m.%Y"})

    data["interest"] = pd.to_numeric(data["interest"], errors="coerce") - tax
    data = strip_vals(data, ["isin"])
    data["category"] = data["isin"].str[:2].map(INTEREST_ISIN_PREFIX_CATEGORY)
    unmapped = sorted(data.loc[data["category"].isna(), "isin"].unique())
    assert not unmapped, (
        f"Interest rows with an unknown account ISIN prefix (expected one of "
        f"{sorted(INTEREST_ISIN_PREFIX_CATEGORY)}): {unmapped}"
    )
    provider = data["provider"].fillna("").astype(str).str.strip()
    data["account"] = (
        provider.str.lower()
        .map(INTEREST_PROVIDER_LABELS)
        .fillna(provider.str.capitalize())
        + " "
        + data["category"]
    ).str.strip()
    return data[["date", "category", "isin", "account", "interest"]]


def aggregate_monthly_interest(interest: pd.DataFrame) -> pd.DataFrame:
    """Aggregates received interest per category (``Tagesgeld``/``Festgeld``) by
    month.

    Returns a long-format table with one row per (month, category) holding the
    summed `interest` amount. Dates are the month-end (last day of the month).
    Months without any interest for a category are not included."""
    interest = interest.copy()
    monthly = (
        interest.groupby([pd.Grouper(key="date", freq="ME"), "category"])["interest"]
        .sum()
        .reset_index()
    )
    monthly = monthly[monthly["interest"] != 0.0]
    monthly["date"] = monthly["date"].dt.strftime("%Y-%m-%d")
    return monthly[["date", "category", "interest"]]


def preprocess_riester(data: pd.DataFrame) -> pd.DataFrame:
    """Normalises the ``Riester Buy`` sheet (contributions paid into the Riester
    pension).

    The sheet uses German column headers and lists every contribution (monthly
    ``Riester Monatsbeitrag`` and one-off ``Riester Einmalzahlung``), told apart
    by the ``Art`` column, with ``Betrag`` the positive amount paid in. Both kinds
    are contributions and are treated the same, so the columns are reduced to
    [date, amount] where `amount` (``Betrag``) is the positive amount paid.
    """
    _validate_columns(data, RIESTER_REQUIRED_COLUMNS, "riester")
    data = data.rename(
        columns={
            "Datum": "date",
            "Betrag": "amount",
        }
    )[["date", "amount"]]

    if not pd.api.types.is_datetime64_any_dtype(data["date"]):
        data = convert_columns_to_timestamp(data, column_formats={"date": "%d.%m.%Y"})

    data["amount"] = pd.to_numeric(data["amount"], errors="coerce")
    return data[["date", "amount"]]


def aggregate_monthly_riester(riester: pd.DataFrame) -> pd.DataFrame:
    """Aggregates the Riester contributions to a single monthly total.

    Returns a long-format table with one row per month holding the summed
    `riester` amount paid (a positive magnitude). Dates are the month-end (last
    day of the month). Months without any contribution are not included."""
    riester = riester.copy()
    monthly = (
        riester.groupby(pd.Grouper(key="date", freq="ME"))["amount"]
        .sum()
        .reset_index()
        .rename(columns={"amount": "riester"})
    )
    monthly = monthly[monthly["riester"] != 0.0]
    monthly["date"] = monthly["date"].dt.strftime("%Y-%m-%d")
    return monthly[["date", "riester"]]


def preprocess_splits(data: pd.DataFrame) -> pd.DataFrame:
    """Normalises the stock splits table (keyed by security name).

    Each row describes a split for one security: `split_from` shares became
    `split_to` shares on `date` (e.g. a 1-to-3 split has split_from=1,
    split_to=3)."""
    _validate_columns(data, SPLITS_REQUIRED_COLUMNS, "splits")
    if not pd.api.types.is_datetime64_any_dtype(data["date"]):
        data = convert_columns_to_timestamp(data, column_formats={"date": "%d.%m.%Y"})

    for col in ["split_from", "split_to"]:
        data[col] = pd.to_numeric(data[col])
    data = strip_vals(data, ["name"])
    return data


def apply_splits(portfolio: pd.DataFrame, splits: pd.DataFrame) -> pd.DataFrame:
    """Adjusts the share counts of trades that happened *before* a split date by
    the split ratio ``split_to / split_from``.

    Only shares acquired before the split are re-based into post-split units;
    trades on or after the split date are already quoted in post-split shares and
    are left unchanged. The invested amount and order costs are not touched."""
    result = portfolio.copy()
    for _, split in splits.iterrows():
        ratio = split["split_to"] / split["split_from"]
        mask = (result["name"] == split["name"]) & (result["date"] < split["date"])
        if not mask.any():
            continue
        result.loc[mask, "shares"] = result.loc[mask, "shares"] * ratio
    return result


def warn_unmatched_splits(splits: pd.DataFrame, trades: pd.DataFrame) -> None:
    """Warns about splits whose name matches no trade (e.g. a typo), since they
    change nothing."""
    for name in splits.loc[~splits["name"].isin(trades["name"]), "name"]:
        logger.warning(f"Split of '{name}' is ignored: no trade has this name!")


# Below this ratio (or above its inverse) a normal monthly price change can look
# like a split, so re-based prices should be checked by hand
SMALL_SPLIT_RATIO = 1.5


def rebase_prices_for_splits(
    prices: pd.DataFrame, splits: pd.DataFrame, trades: pd.DataFrame
) -> pd.DataFrame:
    """Re-bases monthly prices from before a split into post-split units, to
    match the share counts of :func:`apply_splits`.

    Yahoo adjusts its history for splits, but not always completely: months
    before a split can still hold the old price. So going back in time from the
    month of the split, a price is divided by the split ratio only if that
    brings it closer to the price of the following month.

    prices: [date, isin, price]; trades: supplies the ISINs of the split names."""
    result = prices.copy()
    months = _to_month(result["date"])
    for _, split in splits.iterrows():
        ratio = split["split_to"] / split["split_from"]
        isins = trades.loc[trades["name"] == split["name"], "isin"].unique()
        for isin in isins:
            history = months[result["isin"] == isin].sort_values(ascending=False)
            following = None
            rebased = []
            for idx, month in history.items():
                price = result.at[idx, "price"]
                if following is not None and month < split["date"].to_period("M"):
                    jump = np.log(price / following)
                    if abs(jump - np.log(ratio)) < abs(jump):
                        price = price / ratio
                        result.at[idx, "price"] = price
                        rebased.append(month)
                following = price
            if not rebased:
                continue
            message = (
                f"{len(rebased)} monthly prices of '{split['name']}' ({isin}) from "
                f"{min(rebased)} to {max(rebased)} were not adjusted for the split "
                f"{split['split_from']:g}:{split['split_to']:g}, divided them by "
                f"{ratio:g}"
            )
            if 1 / SMALL_SPLIT_RATIO < ratio < SMALL_SPLIT_RATIO:
                logger.warning(
                    f"{message}. The ratio is small, so this can be a normal price "
                    "change: please check!"
                )
            else:
                logger.info(message)
    return result


def preprocess_master_data(data: pd.DataFrame) -> pd.DataFrame:
    _validate_columns(data, MASTER_DATA_REQUIRED_COLUMNS, "master_data")

    #     Do not strip columns that have no string data
    all_cols = list(
        MASTER_DATA_REQUIRED_COLUMNS.difference(
            {"ter", "replication", "etf_type", "comment"}
        )
    )
    data = strip_vals(data, all_cols)
    return data


def apply_mergers(portfolio: pd.DataFrame, mergers: pd.DataFrame) -> pd.DataFrame:
    """Replaces old (merged) ETF ISINs in the portfolio with their successor ISINs
    and adjusts share counts by the conversion ratio stocks_new / stocks_old."""
    result = portfolio.copy()
    for _, merger in mergers.iterrows():
        mask = result["isin"] == merger["isin_old"]
        if not mask.any():
            continue
        ratio = merger["stocks_new"] / merger["stocks_old"]
        result.loc[mask, "isin"] = merger["isin_new"]
        result.loc[mask, "shares"] = result.loc[mask, "shares"] * ratio
    return result


SAVINGS_PLAN_COLUMNS = [
    "index",
    "date",
    "isin",
    "name",
    "depot",
    "amount",
    "cost",
    "shares",
    "price",
    "ter",
    "region",
    "distribution",
    "replication",
    "etf_type",
]


def latest_savings_plan(buys: pd.DataFrame, master_data: pd.DataFrame) -> pd.DataFrame:
    """The latest savings plan execution: every buy with the highest ``index``
    of the Buys sheet (one execution of the monthly plan, its buys can fall on
    different days), one row per ETF.

    ``amount`` is the money invested (positive), ``cost`` the order fees,
    ``price`` = amount / shares; ``name`` and the classification (``ter``,
    ``region``, ``distribution``, ``replication``, ``etf_type``) come from
    the master data (the trade's name if the ISIN has no master row).
    Expects the output of :func:`preprocess_buys`."""
    if buys.empty:
        return pd.DataFrame(columns=SAVINGS_PLAN_COLUMNS)
    latest = buys[buys["index"] == buys["index"].max()]
    plan = latest.groupby("isin", as_index=False).agg(
        index=("index", "first"),
        date=("date", "max"),
        trade_name=("name", "first"),
        depot=("depot", lambda s: ", ".join(sorted(set(s.dropna())))),
        amount=("total_investment", "sum"),
        cost=("cost", "sum"),
        shares=("shares", "sum"),
    )
    plan["price"] = plan["amount"] / plan["shares"]
    master = master_data.drop_duplicates("isin").reindex(
        columns=["isin", "name", *POSITION_ATTRIBUTE_COLUMNS]
    )
    master["ter"] = pd.to_numeric(master["ter"], errors="coerce")
    plan = plan.merge(master, on="isin", how="left")
    plan["name"] = plan["name"].fillna(plan["trade_name"])
    return plan.sort_values("amount", ascending=False).reset_index(drop=True)[
        SAVINGS_PLAN_COLUMNS
    ]


def aggregate_monthly_shares(portfolio: pd.DataFrame) -> pd.DataFrame:
    """Aggregates shares per ISIN by month and computes cumulative holdings over time."""
    portfolio = portfolio.copy()
    monthly = (
        portfolio.groupby([pd.Grouper(key="date", freq="ME"), "isin"])["shares"]
        .sum()
        .unstack(fill_value=0)
    )
    full_range = pd.date_range(monthly.index.min(), monthly.index.max(), freq="ME")
    monthly = monthly.reindex(full_range, fill_value=0)
    monthly.index.name = "date"
    result = monthly.cumsum().stack().reset_index()
    result.columns = ["date", "isin", "cumulative_shares"]
    result = result[result["cumulative_shares"] > 0]
    return result


def aggregate_monthly_investments(portfolio: pd.DataFrame) -> pd.DataFrame:
    """Aggregates monthly buy expenses, sell income and order costs per month.

    `total_investment` is positive for buys and negative for sells, so buys map
    to `expense_investment` (money invested) and sells to `income_investment`
    (proceeds, reported as a positive amount). `cost` holds the order fees
    (positive for both buys and sells) and is summed into `order_costs`. Dates
    are the month-end (last day of the month)."""
    portfolio = portfolio.copy()
    is_buy = portfolio["trade_type"] == "buy"
    portfolio["expense_investment"] = portfolio["total_investment"].where(is_buy, 0.0)
    portfolio["income_investment"] = (-portfolio["total_investment"]).where(
        ~is_buy, 0.0
    )
    monthly = (
        portfolio.groupby(pd.Grouper(key="date", freq="ME"))[
            ["expense_investment", "income_investment", "cost"]
        ]
        .sum()
        .reset_index()
        .rename(columns={"cost": "order_costs"})
    )
    monthly["date"] = monthly["date"].dt.strftime("%Y-%m-%d")
    return monthly[["date", "expense_investment", "income_investment", "order_costs"]]


def aggregate_monthly_rebalancing(rebalancing: pd.DataFrame) -> pd.DataFrame:
    """Aggregates the rebalancing trades to a single monthly *net* cashflow.

    Rebalancing sells fund the rebalancing buys, so only the net cash that
    actually left (or entered) the account is booked, not the gross buy amount.
    Per month the net is ``sell proceeds - buy spend - order fees``: a negative
    net is an expense, a positive net an income. Returns [date,
    expense_rebalancing, income_rebalancing] with month-end dates and at most one
    of the two amounts non-zero per month (both reported as positive magnitudes),
    mirroring the buy/sell split of `aggregate_monthly_investments`."""
    rebalancing = rebalancing.copy()
    is_buy = rebalancing["trade_type"] == "buy"
    # buy spend and sell proceeds as positive magnitudes
    rebalancing["buy_spend"] = rebalancing["total_investment"].where(is_buy, 0.0)
    rebalancing["sell_proceeds"] = (-rebalancing["total_investment"]).where(
        ~is_buy, 0.0
    )
    monthly = (
        rebalancing.groupby(pd.Grouper(key="date", freq="ME"))[
            ["buy_spend", "sell_proceeds", "cost"]
        ]
        .sum()
        .reset_index()
    )
    net = monthly["sell_proceeds"] - monthly["buy_spend"] - monthly["cost"]
    monthly["expense_rebalancing"] = (-net).where(net < 0, 0.0)
    monthly["income_rebalancing"] = net.where(net > 0, 0.0)
    monthly["date"] = monthly["date"].dt.strftime("%Y-%m-%d")
    return monthly[["date", "expense_rebalancing", "income_rebalancing"]]


def dividend_security_keys(
    dividends: pd.DataFrame, trade_keys, mergers: pd.DataFrame
) -> pd.Series:
    """Security key (the trades' `isin` column) each dividend belongs to.

    Stock dividends carry no ISIN and stocks are keyed by name, whose spelling
    can differ in case between the sheets (e.g. Nvidia / NVIDIA), so the name is
    matched case-insensitively. Dividends of a merged ETF move onto its
    successor ISIN. Keys matching no trade are returned unchanged."""
    key_by_lower = {key.lower(): key for key in trade_keys}
    successor = dict(zip(mergers["isin_old"], mergers["isin_new"]))
    return (
        dividends["isin"]
        .where(dividends["isin"] != "", dividends["name"])
        .replace(successor)
        .map(lambda key: key_by_lower.get(key.lower(), key))
    )


def build_portfolio_cashflows(
    trades: pd.DataFrame,
    dividends: pd.DataFrame,
    portfolio_value: pd.DataFrame,
    mergers: pd.DataFrame,
    valuation_date: pd.Timestamp,
) -> pd.DataFrame:
    """Lists every cashflow of every ETF and stock from the investor's view, so
    money-weighted (XIRR) returns can be computed downstream.

    Parameters
    ----------
    trades: preprocessed buys, sells and rebalancing trades (after mergers) with
        [date, isin, total_investment, cost, trade_type, security_type]
    dividends: preprocessed dividends [date, isin, name, dividend]
    portfolio_value: combined portfolio value (`combine_portfolio_values`)
    mergers: preprocessed mergers, to move dividends of a merged ETF onto its
        successor ISIN
    valuation_date: date of the current prices in `portfolio_value`

    Returns [date, isin, security_type, type, amount] where `type` is buy, sell,
    dividend or value. `amount` is negative for money paid in (buy spend and
    order fees) and positive for money received (sell proceeds net of fees,
    dividends); the `value` rows hold the current value of every held position
    as if it were sold on `valuation_date`.
    """
    trade_flows = pd.DataFrame(
        {
            "date": trades["date"],
            "isin": trades["isin"],
            "security_type": trades["security_type"],
            "type": trades["trade_type"],
            # total_investment: +spent on buys, -proceeds on sells
            "amount": -(trades["total_investment"] + trades["cost"].fillna(0.0)),
        }
    )

    security_types = trades.groupby("isin")["security_type"].first()
    dividend_key = dividend_security_keys(dividends, security_types.index, mergers)
    unknown = sorted(set(dividend_key) - set(security_types.index))
    if unknown:
        logger.warning(f"Dividends without any trade are left out: {unknown}")
    known = dividend_key.isin(security_types.index)
    dividend_flows = pd.DataFrame(
        {
            "date": dividends.loc[known, "date"],
            "isin": dividend_key[known],
            "security_type": dividend_key[known].map(security_types),
            "type": "dividend",
            "amount": dividends.loc[known, "dividend"],
        }
    )

    value_flows = pd.DataFrame(
        {
            "date": valuation_date,
            "isin": portfolio_value["isin"],
            "security_type": portfolio_value["security_type"],
            "type": "value",
            "amount": portfolio_value["value"],
        }
    )

    cashflows = pd.concat(
        [trade_flows, dividend_flows, value_flows], ignore_index=True
    ).dropna(subset=["amount"])
    cashflows["date"] = pd.to_datetime(cashflows["date"]).dt.strftime("%Y-%m-%d")
    return cashflows.sort_values(["date", "isin"]).reset_index(drop=True)


def combine_portfolio_values(
    etf_value: pd.DataFrame, stock_value: pd.DataFrame
) -> pd.DataFrame:
    """Concatenates the ETF and individual-stock portfolio value tables into a
    single table, tagging each row with a `security_type` of ``ETF`` or
    ``Aktie`` so both asset classes can be reported together."""
    etf = etf_value.copy()
    stock = stock_value.copy()
    etf["security_type"] = "ETF"
    stock["security_type"] = "Aktie"
    return pd.concat([etf, stock], ignore_index=True)


def current_depots(portfolio: pd.DataFrame) -> pd.DataFrame:
    """Depot (broker) holding each position, from the trades' `depot` column.

    Shares bought and sold are netted per ISIN and depot. A depot counts if it
    holds more than 1 % of the position, so rounding leftovers of a fully sold
    depot don't show up; a position held in several depots lists all of them,
    largest first and comma-separated. Returns [isin, depot]."""
    shares = portfolio.groupby(["isin", "depot"])["shares"].sum().reset_index()
    shares["share"] = shares["shares"] / shares.groupby("isin")["shares"].transform(
        "sum"
    )
    held = shares[shares["share"] > 0.01].sort_values(
        ["isin", "shares"], ascending=[True, False]
    )
    return held.groupby("isin", as_index=False)["depot"].agg(", ".join)


# Master-data attributes passed on per position: the TER (% p.a.) and how the
# fund is classified (region, accumulating / distributing, physical / synthetic
# replication, ETF type). Missing in a master table (e.g. individual stocks
# have no replication) -> left empty.
POSITION_ATTRIBUTE_COLUMNS = [
    "ter",
    "region",
    "distribution",
    "replication",
    "etf_type",
]


def _to_month(dates: pd.Series) -> pd.Series:
    """Calendar month of (possibly timezone-aware) timestamps, as Period[M].

    Monthly Yahoo prices are labelled with the first day of the month in the
    exchange's timezone, so they are read in local time, not UTC."""
    stamps = pd.to_datetime(dates, utc=True).dt.tz_convert("Europe/Berlin")
    return stamps.dt.tz_localize(None).dt.to_period("M")


def calculate_ter_costs(
    shares: pd.DataFrame,
    historic_prices: pd.DataFrame,
    current_prices: pd.DataFrame,
    master_data: pd.DataFrame,
) -> pd.DataFrame:
    """Estimated ongoing costs (TER) each position has cost so far.

    The TER is not charged as a booking but taken out of the fund's assets day
    by day, so it is estimated: for every month a position was held, the value
    at the end of that month (cumulative shares x monthly closing price) times
    TER / 12. Months without a historic price use the closest known one (or the
    current price if there is no history at all). Positions without a TER cost
    nothing. Returns [isin, ter_cost_to_date]."""
    held = shares[["date", "isin", "cumulative_shares"]].copy()
    held["month"] = pd.to_datetime(held["date"]).dt.to_period("M")
    prices = historic_prices[["date", "isin", "price"]].copy()
    prices["month"] = _to_month(prices["date"])
    prices = prices.groupby(["isin", "month"], as_index=False)["price"].last()
    held = held.merge(prices, on=["isin", "month"], how="left")
    held = held.sort_values(["isin", "month"])
    held["price"] = held.groupby("isin")["price"].transform(lambda s: s.ffill().bfill())
    current = current_prices.set_index("isin")["price"]
    held["price"] = held["price"].fillna(held["isin"].map(current))

    ter = pd.to_numeric(
        master_data.drop_duplicates("isin").set_index("isin")["ter"], errors="coerce"
    )
    held["ter"] = held["isin"].map(ter).fillna(0.0)
    held["ter_cost"] = (
        held["cumulative_shares"] * held["price"] * held["ter"] / 100 / 12
    )
    return (
        held.groupby("isin", as_index=False)["ter_cost"]
        .sum(min_count=1)
        .rename(columns={"ter_cost": "ter_cost_to_date"})
    )


def _take_oldest(lots: list[list[float]], shares: float) -> float:
    """Removes up to `shares` from the oldest `lots` ([shares, amount, cost]) in
    place, each lot giving up its amount and cost pro rata. Returns the shares
    the lots could not cover."""
    while lots and shares > 0:
        lot = lots[0]
        if lot[0] <= shares:
            shares -= lot[0]
            lots.pop(0)
        else:
            kept = 1 - shares / lot[0]
            lots[0] = [value * kept for value in lot]
            shares = 0.0
    return shares


def calculate_fifo_cost_basis(trades: pd.DataFrame) -> pd.DataFrame:
    """What the shares still held were bought for, per security (first in, first
    out): every sell uses up the oldest shares, so gains and losses realised by
    earlier sells don't end up in the cost basis of the rest.

    Trades of one day are taken sells first, so a sell-and-rebuy sells the old
    shares. Only what a sell takes beyond the shares held before that day comes
    out of the buys of the same day.

    `trades` are all trades after mergers and splits [date, isin, shares,
    total_investment, cost], with `shares` negative for sells. Returns
    [isin, total_investment, total_cost]: the buy amounts and the order fees of
    the shares held."""
    rows = []
    for isin, own in trades.groupby("isin"):
        lots: list[list[float]] = []
        # Fractional shares never add up exactly, so only report real gaps
        rounding = 0.01 * own["shares"].clip(lower=0).sum()
        for date, day in own.groupby(own["date"].dt.normalize()):
            bought = day[day["shares"] > 0]
            new_lots = [
                list(lot)
                for lot in zip(
                    bought["shares"],
                    bought["total_investment"],
                    bought["cost"].fillna(0.0),
                )
            ]
            sold = -day.loc[day["shares"] < 0, "shares"].sum()
            missing = _take_oldest(new_lots, _take_oldest(lots, sold))
            if missing > rounding:
                logger.warning(
                    f"{isin}: {missing:.4f} of {sold:.4f} shares sold on "
                    f"{date:%Y-%m-%d} were never bought"
                )
            lots += new_lots
        rows.append(
            {
                "isin": isin,
                "total_investment": sum(lot[1] for lot in lots),
                "total_cost": sum(lot[2] for lot in lots),
            }
        )
    return pd.DataFrame(rows, columns=["isin", "total_investment", "total_cost"])


def calculate_portfolio_value(
    shares: pd.DataFrame,
    prices: pd.DataFrame,
    master_data: pd.DataFrame,
    portfolio: pd.DataFrame,
    ter_costs: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Joins the latest cumulative holdings with current prices and master data,
    and computes the unrealised gain/loss of the shares held against their FIFO
    cost basis and buy fees (see :func:`calculate_fifo_cost_basis`).

    The master-data attributes (``POSITION_ATTRIBUTE_COLUMNS``) are passed on,
    and ``ter_costs`` (see :func:`calculate_ter_costs`) adds the estimated
    ongoing costs so far as ``ter_cost_to_date`` (0 without it)."""
    latest_date = shares["date"].max()
    current_holdings = shares[shares["date"] == latest_date].copy()
    cost_basis = calculate_fifo_cost_basis(portfolio)
    master = master_data.reindex(
        columns=[
            "isin",
            "name",
            "symbol",
            "type",
            "currency",
            *POSITION_ATTRIBUTE_COLUMNS,
        ]
    )
    master["ter"] = pd.to_numeric(master["ter"], errors="coerce")
    result = current_holdings.merge(master, on="isin", how="left")
    result = result.merge(prices[["isin", "price"]], on="isin", how="left")
    result = result.merge(cost_basis, on="isin", how="left")
    result = result.merge(current_depots(portfolio), on="isin", how="left")
    if ter_costs is not None:
        result = result.merge(ter_costs, on="isin", how="left")
        result["ter_cost_to_date"] = result["ter_cost_to_date"].fillna(0.0)
    else:
        result["ter_cost_to_date"] = 0.0
    result["value"] = result["cumulative_shares"] * result["price"]
    result["value_gained"] = (
        result["value"] - result["total_investment"] - result["total_cost"]
    )
    result["value_gained_pct"] = (
        result["value_gained"] / result["total_investment"]
    ) * 100

    total_value = result["value"].sum()
    invested = result["total_investment"].sum()
    total_costs = result["total_cost"].sum()
    gained = total_value - invested - total_costs
    gained_pct = (gained / invested) * 100 if invested else 0.0
    logger.info(
        f"Portfolio value: {total_value:,.2f} EUR "
        f"(invested: {invested:,.2f} EUR, "
        f"gained: {gained:,.2f} EUR, {gained_pct:.1f}%)"
    )

    return result[
        [
            "date",
            "isin",
            "name",
            "cumulative_shares",
            "price",
            "value",
            "total_cost",
            "total_investment",
            "value_gained",
            "value_gained_pct",
            "symbol",
            "type",
            "currency",
            "depot",
            *POSITION_ATTRIBUTE_COLUMNS,
            "ter_cost_to_date",
        ]
    ]
