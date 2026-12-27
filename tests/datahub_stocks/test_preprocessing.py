import logging

import pandas as pd
import pytest

from src.datahub_stocks.transform.preprocessing import (
    apply_mergers,
    aggregate_monthly_shares,
    aggregate_monthly_investments,
    aggregate_monthly_rebalancing,
    preprocess_dividends,
    aggregate_monthly_dividends,
    preprocess_interest,
    aggregate_monthly_interest,
    preprocess_riester,
    aggregate_monthly_riester,
    preprocess_stock_trades,
    preprocess_rebalancing,
    combine_portfolio_values,
    apply_splits,
    rebase_prices_for_splits,
    warn_unmatched_splits,
    build_portfolio_cashflows,
    current_depots,
    calculate_fifo_cost_basis,
    calculate_portfolio_value,
    calculate_ter_costs,
    latest_savings_plan,
)


@pytest.fixture
def portfolio():
    return pd.DataFrame(
        {
            "Datum": pd.to_datetime(
                ["2024-01-15", "2024-02-10", "2024-03-20", "2024-01-05"]
            ),
            "isin": ["OLD1", "OLD1", "NEW1", "KEEP"],
            "shares": [10.0, 5.0, 20.0, 8.0],
        }
    )


@pytest.fixture
def mergers():
    return pd.DataFrame(
        {
            "isin_old": ["OLD1"],
            "isin_new": ["MERGED1"],
            "stocks_old": [2.0],
            "stocks_new": [1.0],
        }
    )


@pytest.mark.ut
def test_apply_mergers_replaces_isin(portfolio, mergers):
    result = apply_mergers(portfolio, mergers)
    assert "OLD1" not in result["isin"].values
    assert (result["isin"] == "MERGED1").sum() == 2


@pytest.mark.ut
def test_apply_mergers_adjusts_shares(portfolio, mergers):
    result = apply_mergers(portfolio, mergers)
    merged_rows = result[result["isin"] == "MERGED1"]
    assert merged_rows["shares"].tolist() == [5.0, 2.5]


@pytest.mark.ut
def test_apply_mergers_keeps_unaffected_rows(portfolio, mergers):
    result = apply_mergers(portfolio, mergers)
    keep_row = result[result["isin"] == "KEEP"]
    assert keep_row["shares"].iloc[0] == 8.0
    new_row = result[result["isin"] == "NEW1"]
    assert new_row["shares"].iloc[0] == 20.0


@pytest.mark.ut
def test_apply_mergers_no_matching_isin(portfolio):
    empty_mergers = pd.DataFrame(
        {
            "isin_old": ["NONEXISTENT"],
            "isin_new": ["WHATEVER"],
            "stocks_old": [1.0],
            "stocks_new": [1.0],
        }
    )
    result = apply_mergers(portfolio, empty_mergers)
    pd.testing.assert_frame_equal(result, portfolio)


@pytest.mark.ut
def test_aggregate_monthly_shares_cumulates():
    portfolio = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-15", "2024-01-20", "2024-03-10"]),
            "isin": ["A", "A", "A"],
            "shares": [10.0, 5.0, 3.0],
        }
    )
    result = aggregate_monthly_shares(portfolio)
    a_rows = result[result["isin"] == "A"].sort_values("date")
    cumulative = a_rows["cumulative_shares"].tolist()
    assert cumulative[0] == 15.0
    assert cumulative[-1] == 18.0


@pytest.mark.ut
def test_aggregate_monthly_shares_fills_gaps():
    portfolio = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-15", "2024-03-10"]),
            "isin": ["A", "A"],
            "shares": [10.0, 5.0],
        }
    )
    result = aggregate_monthly_shares(portfolio)
    a_rows = result[result["isin"] == "A"].sort_values("date")
    assert len(a_rows) == 3
    assert a_rows["cumulative_shares"].tolist() == [10.0, 10.0, 15.0]


@pytest.mark.ut
def test_aggregate_monthly_investments_sums_per_month():
    portfolio = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-15", "2024-01-20", "2024-03-10"]),
            "trade_type": ["buy", "buy", "buy"],
            "total_investment": [100.0, 50.0, 200.0],
            "cost": [1.0, 0.5, 2.0],
        }
    )
    result = aggregate_monthly_investments(portfolio)
    assert result.columns.tolist() == [
        "date",
        "expense_investment",
        "income_investment",
        "order_costs",
    ]
    jan = result[result["date"] == "2024-01-31"].iloc[0]
    assert jan["expense_investment"] == 150.0
    assert jan["income_investment"] == 0.0
    assert jan["order_costs"] == 1.5
    mar = result[result["date"] == "2024-03-31"].iloc[0]
    assert mar["expense_investment"] == 200.0
    assert mar["order_costs"] == 2.0


@pytest.mark.ut
def test_aggregate_monthly_investments_splits_buys_and_sells():
    portfolio = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-02-05", "2024-02-25"]),
            "trade_type": ["buy", "sell"],
            # buys are positive, sells negative in total_investment
            "total_investment": [300.0, -100.0],
            "cost": [1.0, 2.0],
        }
    )
    result = aggregate_monthly_investments(portfolio)
    feb = result[result["date"] == "2024-02-29"].iloc[0]
    assert feb["expense_investment"] == 300.0  # only the buy
    assert feb["income_investment"] == 100.0  # sell proceeds, positive
    assert feb["order_costs"] == 3.0  # order costs of both


@pytest.fixture
def dividends_raw():
    # mirrors the German-headed Dividends sheet layout
    return pd.DataFrame(
        {
            "Datum": ["15.1.2024", "20.1.2024", "10.3.2024"],
            "Betrag": [1.5, 2.5, 4.0],
            "Name": ["ETF A", "ETF B", "ETF A"],
            "ISIN": ["A", "B", "A"],
        }
    )


@pytest.mark.ut
def test_preprocess_dividends_renames_and_types(dividends_raw):
    result = preprocess_dividends(dividends_raw)
    assert result.columns.tolist() == ["date", "isin", "name", "dividend"]
    assert pd.api.types.is_datetime64_any_dtype(result["date"])
    assert result["dividend"].sum() == 8.0


@pytest.mark.ut
def test_aggregate_monthly_dividends_sums_per_month_and_isin(dividends_raw):
    result = aggregate_monthly_dividends(preprocess_dividends(dividends_raw))
    assert result.columns.tolist() == ["date", "isin", "name", "dividend"]
    jan_a = result[(result["date"] == "2024-01-31") & (result["isin"] == "A")].iloc[0]
    assert jan_a["dividend"] == 1.5
    jan_b = result[(result["date"] == "2024-01-31") & (result["isin"] == "B")].iloc[0]
    assert jan_b["dividend"] == 2.5
    mar_a = result[(result["date"] == "2024-03-31") & (result["isin"] == "A")].iloc[0]
    assert mar_a["dividend"] == 4.0
    # one row per (month, isin); no all-zero rows
    assert len(result) == 3


@pytest.fixture
def stock_dividends_raw():
    # individual stock dividends: same layout, but no ISIN (empty column)
    return pd.DataFrame(
        {
            "Datum": ["2.4.2021", "1.7.2021", "5.7.2021"],
            "Betrag": [1.51, 1.49, 0.03],
            "Name": ["Coca Cola", "Coca Cola", "Nvidia"],
            "ISIN": [float("nan"), float("nan"), float("nan")],
        }
    )


@pytest.mark.ut
def test_preprocess_dividends_handles_missing_isin(stock_dividends_raw):
    result = preprocess_dividends(stock_dividends_raw)
    # missing ISIN becomes an empty string, securities keep their name
    assert (result["isin"] == "").all()
    assert result["name"].tolist() == ["Coca Cola", "Coca Cola", "Nvidia"]


@pytest.mark.ut
def test_aggregate_monthly_dividends_groups_stocks_by_name(stock_dividends_raw):
    result = aggregate_monthly_dividends(preprocess_dividends(stock_dividends_raw))
    # July: Coca Cola and Nvidia stay separate rows despite the shared empty ISIN
    jul = result[result["date"] == "2021-07-31"].set_index("name")["dividend"]
    assert jul["Coca Cola"] == 1.49
    assert jul["Nvidia"] == 0.03


@pytest.mark.ut
def test_aggregate_monthly_dividends_combines_etf_and_stocks(
    dividends_raw, stock_dividends_raw
):
    combined = pd.concat(
        [
            preprocess_dividends(dividends_raw),
            preprocess_dividends(stock_dividends_raw),
        ],
        ignore_index=True,
    )
    result = aggregate_monthly_dividends(combined)
    # ETF rows (with ISIN) and stock rows (empty ISIN) coexist in one table
    assert (result["isin"] == "").any()
    assert (result["isin"] != "").any()
    assert round(result["dividend"].sum(), 2) == round(
        dividends_raw["Betrag"].sum() + stock_dividends_raw["Betrag"].sum(), 2
    )


@pytest.fixture
def interest_raw():
    # mirrors the German-headed Zinsen sheet layout; Tagesgeld accounts carry a
    # ``ZT`` ISIN prefix, Festgeld accounts a ``ZF`` prefix
    return pd.DataFrame(
        {
            "Datum": ["1.2.2023", "1.2.2023", "13.12.2023"],
            "Betrag": [3.19, 2.66, 80.40],
            "Anbieter": ["traderepublic", "weltsparen", "weltsparen"],
            "Kommentar": ["Zinsen", "Zinsen", "Festgeld"],
            "Name": ["Zinsen", "Zinsen WS Tagesgeld", "Zinsen WS Festgeld"],
            "ISIN": ["ZT0000", "ZT0001", "ZF0101"],
        }
    )


@pytest.mark.ut
def test_preprocess_interest_renames_and_categorizes(interest_raw):
    result = preprocess_interest(interest_raw)
    assert result.columns.tolist() == [
        "date",
        "category",
        "isin",
        "account",
        "interest",
    ]
    assert pd.api.types.is_datetime64_any_dtype(result["date"])
    # ISIN prefix maps to the deposit kind
    assert result["category"].tolist() == ["Tagesgeld", "Tagesgeld", "Festgeld"]
    # the account is named by its provider and deposit kind
    assert result["account"].tolist() == [
        "Trade Republic Tagesgeld",
        "WeltSparen Tagesgeld",
        "WeltSparen Festgeld",
    ]
    assert result["interest"].sum() == pytest.approx(86.25)


@pytest.mark.ut
def test_preprocess_interest_subtracts_the_tax_withheld(interest_raw):
    raw = interest_raw.copy()
    raw["Steuer"] = [None, None, 20.96]
    result = preprocess_interest(raw)
    # an empty cell means the amount is already after tax
    assert result["interest"].tolist() == pytest.approx([3.19, 2.66, 59.44])


@pytest.mark.ut
def test_preprocess_interest_capitalises_unknown_provider(interest_raw):
    raw = interest_raw.copy()
    raw.loc[0, "Anbieter"] = "consorsbank"
    result = preprocess_interest(raw)
    assert result.loc[0, "account"] == "Consorsbank Tagesgeld"


@pytest.mark.ut
def test_preprocess_interest_rejects_unknown_isin_prefix(interest_raw):
    bad = interest_raw.copy()
    bad.loc[0, "ISIN"] = "XX9999"
    with pytest.raises(AssertionError, match="unknown account ISIN prefix"):
        preprocess_interest(bad)


@pytest.mark.ut
def test_aggregate_monthly_interest_sums_per_month_and_category(interest_raw):
    result = aggregate_monthly_interest(preprocess_interest(interest_raw))
    assert result.columns.tolist() == ["date", "category", "interest"]
    # Feb 2023: both Tagesgeld rows collapse into a single category total
    feb = result[result["date"] == "2023-02-28"].set_index("category")["interest"]
    assert feb["Tagesgeld"] == pytest.approx(3.19 + 2.66)
    dec = result[result["date"] == "2023-12-31"].set_index("category")["interest"]
    assert dec["Festgeld"] == pytest.approx(80.40)
    # one row per (month, category); no all-zero rows
    assert len(result) == 2


@pytest.fixture
def riester_raw():
    # mirrors the German-headed `Riester Buy` sheet layout; both the monthly
    # contribution and the one-off payment are contributions (an expense)
    return pd.DataFrame(
        {
            "Datum": ["18.11.2019", "22.11.2019", "2.12.2019"],
            "Art": [
                "Riester Monatsbeitrag",
                "Riester Einmalzahlung",
                "Riester Monatsbeitrag",
            ],
            "Betrag": [165.0, 1607.9, 160.0],
            "Kommentar": [None, "7.9 EUR Spesen", None],
        }
    )


@pytest.mark.ut
def test_preprocess_riester_renames_and_parses(riester_raw):
    result = preprocess_riester(riester_raw)
    assert result.columns.tolist() == ["date", "amount"]
    assert pd.api.types.is_datetime64_any_dtype(result["date"])
    # both contribution kinds are kept, amounts stay positive
    assert result["amount"].tolist() == [165.0, 1607.9, 160.0]


@pytest.mark.ut
def test_aggregate_monthly_riester_sums_per_month(riester_raw):
    result = aggregate_monthly_riester(preprocess_riester(riester_raw))
    assert result.columns.tolist() == ["date", "riester"]
    # Nov 2019 sums the monthly contribution and the one-off payment
    nov = result[result["date"] == "2019-11-30"]["riester"]
    assert nov.iloc[0] == pytest.approx(165.0 + 1607.9)
    dec = result[result["date"] == "2019-12-31"]["riester"]
    assert dec.iloc[0] == pytest.approx(160.0)
    # one row per month; no all-zero rows
    assert len(result) == 2


@pytest.fixture
def stock_trades_raw():
    # German-headed stock Buys/Sells layout: no ISIN, no explicit shares column
    return pd.DataFrame(
        {
            "Datum": ["7.1.2020", "6.6.2022"],
            "Art": ["Aktien", "Put Option"],
            "Kurs": [40.65, 3.25],
            "Betrag": [203.25, 227.50],
            "Kosten": [1.0, 6.4],
            "Anbieter": ["traderepublic", "comdirect"],
            "Name": ["Coca Cola", "S&P500 Put"],
            "ISIN": [float("nan"), float("nan")],
        }
    )


@pytest.mark.ut
def test_preprocess_stock_trades_buy_signs(stock_trades_raw):
    result = preprocess_stock_trades(stock_trades_raw, is_buy=True)
    # the security name is used as the ISIN identifier
    assert result["isin"].tolist() == ["Coca Cola", "S&P500 Put"]
    # buys keep the trade kind for later filtering
    assert result["type"].tolist() == ["Aktien", "Put Option"]
    coke = result[result["name"] == "Coca Cola"].iloc[0]
    assert coke["shares"] == pytest.approx(203.25 / 40.65)  # 5 shares
    assert coke["total_investment"] == 203.25  # positive money invested
    assert coke["cost"] == 1.0  # order fees stay positive
    assert coke["trade_type"] == "buy"


@pytest.mark.ut
def test_preprocess_stock_trades_sell_signs(stock_trades_raw):
    result = preprocess_stock_trades(stock_trades_raw, is_buy=False)
    coke = result[result["name"] == "Coca Cola"].iloc[0]
    # sells reduce holdings and the net invested amount
    assert coke["shares"] == pytest.approx(-203.25 / 40.65)
    assert coke["total_investment"] == -203.25
    assert coke["cost"] == 1.0
    assert coke["trade_type"] == "sell"


@pytest.mark.ut
def test_preprocess_stock_trades_feeds_shares_and_investments(stock_trades_raw):
    # the output plugs straight into the ISIN-keyed aggregations
    portfolio = preprocess_stock_trades(stock_trades_raw, is_buy=True)
    portfolio = portfolio[portfolio["type"] == "Aktien"]
    shares = aggregate_monthly_shares(portfolio)
    assert shares[shares["isin"] == "Coca Cola"]["cumulative_shares"].iloc[
        0
    ] == pytest.approx(5.0)

    put = preprocess_stock_trades(stock_trades_raw, is_buy=True)
    put = put[put["type"] == "Put Option"]
    investments = aggregate_monthly_investments(put)
    jun = investments[investments["expense_investment"] != 0].iloc[0]
    assert jun["expense_investment"] == 227.50
    assert jun["order_costs"] == 6.4


@pytest.mark.ut
def test_combine_portfolio_values_tags_security_type():
    etf = pd.DataFrame({"isin": ["IE1"], "name": ["ETF A"], "value": [100.0]})
    stock = pd.DataFrame(
        {"isin": ["Coca Cola"], "name": ["Coca Cola"], "value": [50.0]}
    )
    result = combine_portfolio_values(etf, stock)
    assert result["security_type"].tolist() == ["ETF", "Aktie"]
    assert len(result) == 2


@pytest.mark.ut
def test_preprocess_stock_trades_rounds_shares_to_integers():
    # 2.0129 shares (amount/price) must round to a whole share
    raw = pd.DataFrame(
        {
            "Datum": ["8.3.2021"],
            "Art": ["Aktien"],
            "Kurs": [77.50],
            "Betrag": [156.0],
            "Kosten": [1.0],
            "Anbieter": ["traderepublic"],
            "Name": ["BioNTech"],
            "ISIN": [float("nan")],
        }
    )
    result = preprocess_stock_trades(raw, is_buy=True)
    assert result["shares"].iloc[0] == 2.0


@pytest.fixture
def tesla_portfolio():
    # mirrors the real Tesla trades around the 1-to-3 split on 25.8.2022
    return pd.DataFrame(
        {
            "date": pd.to_datetime(["2022-06-06", "2022-12-06", "2022-12-12"]),
            "name": ["Tesla", "Tesla", "Tesla"],
            "isin": ["Tesla", "Tesla", "Tesla"],
            "shares": [1.0, -3.0, 3.0],  # buy pre-split, sell, buy (post-split)
        }
    )


@pytest.fixture
def tesla_split():
    return pd.DataFrame(
        {
            "name": ["Tesla"],
            "date": pd.to_datetime(["2022-08-25"]),
            "split_from": [1.0],
            "split_to": [3.0],
        }
    )


@pytest.mark.ut
def test_apply_splits_rebases_only_pre_split_shares(tesla_portfolio, tesla_split):
    result = apply_splits(tesla_portfolio, tesla_split)
    shares_by_date = result.set_index("date")["shares"]
    # pre-split buy is multiplied by 3, post-split trades stay unchanged
    assert shares_by_date[pd.Timestamp("2022-06-06")] == 3.0
    assert shares_by_date[pd.Timestamp("2022-12-06")] == -3.0
    assert shares_by_date[pd.Timestamp("2022-12-12")] == 3.0
    # net current holding after the split is 3 shares
    assert result["shares"].sum() == 3.0


@pytest.mark.ut
@pytest.mark.parametrize(
    "yahoo_prices",
    [
        [240.0, 300.0, 5.0, 4.0],  # history before the split not adjusted
        [240.0, 5.0, 5.0, 4.0],  # adjusted only for the last month before it
        [4.0, 5.0, 5.0, 4.0],  # completely adjusted
    ],
)
def test_rebase_prices_for_splits_only_changes_unadjusted_prices(yahoo_prices):
    dates = ["2026-09-01", "2026-10-01", "2026-11-01", "2026-12-01"]
    prices = pd.DataFrame(
        {
            "date": pd.to_datetime(dates * 2),
            "isin": ["SPLIT"] * 4 + ["OTHER"] * 4,
            "price": yahoo_prices + [300.0, 300.0, 5.0, 5.0],
        }
    )
    splits = pd.DataFrame(
        {
            "name": ["ETF A"],
            "date": pd.to_datetime(["2026-11-23"]),
            "split_from": [1],
            "split_to": [60],
        }
    )
    trades = pd.DataFrame({"name": ["ETF A", "ETF B"], "isin": ["SPLIT", "OTHER"]})
    result = rebase_prices_for_splits(prices, splits, trades)
    assert result.loc[result["isin"] == "SPLIT", "price"].tolist() == pytest.approx(
        [4.0, 5.0, 5.0, 4.0]
    )
    assert result.loc[result["isin"] == "OTHER", "price"].tolist() == [300, 300, 5, 5]


@pytest.mark.ut
@pytest.mark.parametrize(
    "split_to, old_price, expected_levels",
    [
        (60, 300.0, [logging.INFO]),
        (1.1, 5.5, [logging.WARNING]),  # could be a normal price change
        (60, 5.0, []),  # already adjusted
    ],
)
def test_rebase_prices_for_splits_logs_changes(
    caplog, split_to, old_price, expected_levels
):
    prices = pd.DataFrame(
        {
            "date": pd.to_datetime(["2026-10-01", "2026-11-01"]),
            "isin": ["SPLIT", "SPLIT"],
            "price": [old_price, 5.0],
        }
    )
    splits = pd.DataFrame(
        {
            "name": ["ETF A"],
            "date": pd.to_datetime(["2026-11-23"]),
            "split_from": [1],
            "split_to": [split_to],
        }
    )
    trades = pd.DataFrame({"name": ["ETF A"], "isin": ["SPLIT"]})
    with caplog.at_level(logging.INFO):
        rebase_prices_for_splits(prices, splits, trades)
    assert [record.levelno for record in caplog.records] == expected_levels


@pytest.mark.ut
def test_warn_unmatched_splits(caplog, tesla_portfolio, tesla_split):
    warn_unmatched_splits(tesla_split, tesla_portfolio)
    assert not caplog.records
    warn_unmatched_splits(tesla_split.assign(name="Telsa"), tesla_portfolio)
    assert "Telsa" in caplog.text


@pytest.fixture
def rebalancing_raw():
    # mirrors the Rebalancing sheet layout (same as Sells): buys have a negative
    # amount and no explicit share count, sells a positive amount with shares.
    return pd.DataFrame(
        {
            "index": [float("nan")] * 3,
            "date": ["16.12.2022", "12.12.2022", "12.12.2022"],
            "type": ["ETF Sparplan"] * 3,
            "price": [40.0, 39.83, 37.305],
            # buy of 800 EUR, sell of 6810.93 (171 shares), sell of 3208.23 (86)
            "amount": [-800.0, 6810.93, 3208.23],
            "cost": [0.0, -1.0, -1.0],
            "depot": ["traderepublic"] * 3,
            "shares": [float("nan"), 171.0, 86.0],
            "name": ["ETF A", "ETF B", "ETF C"],
            "isin": ["A", "B", "C"],
            "_checkSharesEqualAmountDivPrice": [float("nan")] * 3,
        }
    )


@pytest.mark.ut
def test_preprocess_rebalancing_buy_and_sell_signs(rebalancing_raw):
    result = preprocess_rebalancing(rebalancing_raw)
    assert result.columns.tolist() == [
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
    buy = result[result["isin"] == "A"].iloc[0]
    assert buy["trade_type"] == "buy"
    # buy: derived positive shares (800 / 40) and positive invested amount
    assert buy["shares"] == pytest.approx(20.0)
    assert buy["total_investment"] == pytest.approx(800.0)
    assert buy["cost"] == 0.0

    sell = result[result["isin"] == "B"].iloc[0]
    assert sell["trade_type"] == "sell"
    # sell: shares and invested amount negated so a cumulative sum reduces both
    assert sell["shares"] == pytest.approx(-171.0)
    assert sell["total_investment"] == pytest.approx(-6810.93)
    # order fee flipped to positive, matching the Buys/Sells convention
    assert sell["cost"] == pytest.approx(1.0)


@pytest.mark.ut
def test_preprocess_rebalancing_feeds_shares(rebalancing_raw):
    # buys add and sells remove real shares from the holdings
    portfolio = preprocess_rebalancing(rebalancing_raw)
    shares = aggregate_monthly_shares(portfolio)
    a = shares[shares["isin"] == "A"]["cumulative_shares"]
    assert a.iloc[0] == pytest.approx(20.0)
    # B was only sold (goes negative), so it drops out of the positive holdings
    assert (shares["isin"] == "B").sum() == 0


@pytest.mark.ut
def test_aggregate_monthly_rebalancing_nets_to_expense(rebalancing_raw):
    result = aggregate_monthly_rebalancing(preprocess_rebalancing(rebalancing_raw))
    assert result.columns.tolist() == [
        "date",
        "expense_rebalancing",
        "income_rebalancing",
    ]
    dec = result[result["date"] == "2022-12-31"].iloc[0]
    # net = sell proceeds (6810.93 + 3208.23) - buy spend (800) - fees (2.0)
    #     = 9217.16 -> a net income
    assert dec["income_rebalancing"] == pytest.approx(9217.16)
    assert dec["expense_rebalancing"] == 0.0


@pytest.mark.ut
def test_aggregate_monthly_rebalancing_expense_when_buys_dominate():
    portfolio = preprocess_rebalancing(
        pd.DataFrame(
            {
                "date": ["16.12.2022", "12.12.2022"],
                "type": ["ETF Sparplan"] * 2,
                "price": [40.0, 39.83],
                "amount": [-5000.0, 1000.0],  # big buy, small sell
                "cost": [0.0, -1.0],
                "shares": [float("nan"), 25.11],
                "name": ["ETF A", "ETF B"],
                "isin": ["A", "B"],
                "depot": ["traderepublic"] * 2,
            }
        )
    )
    result = aggregate_monthly_rebalancing(portfolio)
    dec = result[result["date"] == "2022-12-31"].iloc[0]
    # net = 1000 - 5000 - 1 = -4001 -> a net expense, reported as +4001
    assert dec["expense_rebalancing"] == pytest.approx(4001.0)
    assert dec["income_rebalancing"] == 0.0


@pytest.mark.ut
def test_apply_splits_ignores_other_securities(tesla_split):
    portfolio = pd.DataFrame(
        {
            "date": pd.to_datetime(["2022-06-06"]),
            "name": ["Coca Cola"],
            "isin": ["Coca Cola"],
            "shares": [5.0],
        }
    )
    result = apply_splits(portfolio, tesla_split)
    assert result["shares"].iloc[0] == 5.0


@pytest.mark.ut
def test_build_portfolio_cashflows_signs_dividends_and_value():
    trades = pd.DataFrame(
        {
            "date": pd.to_datetime(["2023-01-10", "2024-03-05", "2023-02-01"]),
            "isin": ["IE1", "IE1", "NVIDIA"],
            "total_investment": [1000.0, -400.0, 300.0],  # buy, sell, buy
            "cost": [1.0, 1.0, float("nan")],
            "trade_type": ["buy", "sell", "buy"],
            "security_type": ["ETF", "ETF", "Aktie"],
        }
    )
    dividends = pd.DataFrame(
        {
            "date": pd.to_datetime(["2023-06-30", "2023-07-31", "2023-08-31"]),
            "isin": ["OLD1", "", ""],
            "name": ["Old ETF", "Nvidia", "Mercedes Benz"],
            "dividend": [5.0, 2.0, 3.0],
        }
    )
    value = pd.DataFrame(
        {
            "isin": ["IE1", "NVIDIA"],
            "value": [900.0, 500.0],
            "security_type": ["ETF", "Aktie"],
        }
    )
    mergers = pd.DataFrame({"isin_old": ["OLD1"], "isin_new": ["IE1"]})

    result = build_portfolio_cashflows(
        trades, dividends, value, mergers, pd.Timestamp("2026-10-25")
    )

    flows = result.groupby(["isin", "type"])["amount"].sum()
    assert flows["IE1", "buy"] == pytest.approx(-1001.0)  # spend + fee
    assert flows["IE1", "sell"] == pytest.approx(399.0)  # proceeds - fee
    assert flows["IE1", "dividend"] == pytest.approx(5.0)  # merged ISIN
    assert flows["NVIDIA", "dividend"] == pytest.approx(2.0)  # name, any case
    assert flows["NVIDIA", "value"] == pytest.approx(500.0)
    assert "Mercedes Benz" not in result["isin"].values  # no trades
    assert (result.loc[result["type"] == "value", "date"] == "2026-10-25").all()


@pytest.mark.ut
def test_current_depots_nets_trades_and_lists_split_positions():
    trades = pd.DataFrame(
        {
            "isin": ["A", "A", "B", "B", "B", "C"],
            "depot": [
                "comdirect",
                "comdirect",  # fully sold up to a rounding leftover
                "traderepublic",
                "comdirect",
                "flatex",
                "traderepublic",
            ],
            "shares": [10.0, -9.9999, 1.0, 3.0, 2.0, 5.0],
        }
    )
    trades.loc[len(trades)] = {"isin": "A", "depot": "traderepublic", "shares": 4.0}
    result = current_depots(trades).set_index("isin")["depot"]
    assert result["A"] == "traderepublic"
    assert result["B"] == "comdirect, flatex, traderepublic"
    assert result["C"] == "traderepublic"


@pytest.mark.ut
def test_calculate_ter_costs_values_each_held_month():
    shares = pd.DataFrame(
        {
            "date": pd.to_datetime(
                ["2024-01-31", "2024-02-29", "2024-03-31", "2024-03-31"]
            ),
            "isin": ["A", "A", "A", "S"],
            "cumulative_shares": [10.0, 10.0, 20.0, 5.0],
        }
    )
    historic = pd.DataFrame(
        {
            # Yahoo labels monthly bars with the month start in exchange time
            "date": pd.to_datetime(
                ["2024-01-01 00:00:00+01:00", "2024-03-01 00:00:00+01:00"]
            ),
            "isin": ["A", "A"],
            "price": [100.0, 120.0],
        }
    )
    current = pd.DataFrame({"isin": ["A", "S"], "price": [130.0, 50.0]})
    master = pd.DataFrame({"isin": ["A", "S"], "ter": [1.2, None]})
    result = calculate_ter_costs(shares, historic, current, master).set_index("isin")
    # Jan 10 x 100, Feb no price -> Jan's 100, Mar 20 x 120; each x 1.2 % / 12
    expected = (10 * 100 + 10 * 100 + 20 * 120) * 0.012 / 12
    assert result.loc["A", "ter_cost_to_date"] == pytest.approx(expected)
    assert result.loc["S", "ter_cost_to_date"] == 0.0  # no TER


def _fifo_trades(rows):
    """rows: (date, shares, total_investment, cost) of one security"""
    trades = pd.DataFrame(rows, columns=["date", "shares", "total_investment", "cost"])
    return trades.assign(date=pd.to_datetime(trades["date"]), isin="A")


@pytest.mark.ut
@pytest.mark.parametrize(
    "rows, invested, cost",
    [
        pytest.param(
            [
                ("2024-03-01", -15.0, -300.0, 1.0),  # unsorted on purpose
                ("2024-01-01", 10.0, 100.0, 1.0),
                ("2024-02-01", 10.0, 200.0, 2.0),
            ],
            100.0,
            1.0,
            id="partial sell uses up the oldest shares",
        ),
        pytest.param(
            [
                ("2024-01-01", 10.0, 200.0, 1.0),
                ("2024-02-01", 10.0, 100.0, 2.0),
                ("2024-02-01", -10.0, -100.0, 1.0),
            ],
            100.0,
            2.0,
            id="same-day rebuy leaves the realised loss out",
        ),
        pytest.param(
            [
                ("2024-01-01", 10.0, 200.0, float("nan")),
                ("2024-02-01", 4.0, 40.0, 0.0),
                ("2024-02-01", -14.0, -140.0, 1.0),
                ("2024-02-02", 5.0, 50.0, 1.0),
            ],
            50.0,
            1.0,
            id="sell beyond the holding takes the buys of the same day",
        ),
    ],
)
def test_calculate_fifo_cost_basis(rows, invested, cost, caplog):
    result = calculate_fifo_cost_basis(_fifo_trades(rows)).set_index("isin")
    assert result.loc["A", "total_investment"] == pytest.approx(invested)
    assert result.loc["A", "total_cost"] == pytest.approx(cost)
    assert not caplog.records


@pytest.mark.ut
def test_calculate_fifo_cost_basis_warns_about_shares_never_bought(caplog):
    trades = _fifo_trades(
        [("2024-01-01", 5.0, 50.0, 0.0), ("2024-02-01", -8.0, -80.0, 0.0)]
    )
    with caplog.at_level(logging.WARNING):
        result = calculate_fifo_cost_basis(trades)
    assert result["total_investment"].tolist() == [0.0]
    assert "never bought" in caplog.text


@pytest.mark.ut
def test_calculate_portfolio_value_gain_excludes_realised_losses():
    # Sold at a loss of 100 and rebought: only the rebuy counts
    trades = _fifo_trades(
        [
            ("2024-01-01", 10.0, 200.0, 1.0),
            ("2024-02-01", -10.0, -100.0, 1.0),
            ("2024-02-01", 10.0, 100.0, 1.0),
        ]
    ).assign(depot="traderepublic")
    shares = pd.DataFrame(
        {"date": [pd.Timestamp("2024-02-29")], "isin": ["A"], "cumulative_shares": 10.0}
    )
    prices = pd.DataFrame({"isin": ["A"], "price": [12.0]})
    master = pd.DataFrame({"isin": ["A"], "name": ["Fund A"]})
    row = calculate_portfolio_value(shares, prices, master, trades).iloc[0]
    assert row["total_investment"] == pytest.approx(100.0)
    assert row["total_cost"] == pytest.approx(1.0)
    assert row["value_gained"] == pytest.approx(19.0)
    assert row["value_gained_pct"] == pytest.approx(19.0)


@pytest.mark.ut
def test_calculate_portfolio_value_passes_attributes_and_ter_costs():
    shares = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-03-31", "2024-03-31"]),
            "isin": ["A", "B"],
            "cumulative_shares": [2.0, 4.0],
        }
    )
    prices = pd.DataFrame({"isin": ["A", "B"], "price": [10.0, 5.0]})
    # B's master table lacks replication / etf_type (like individual stocks)
    master = pd.DataFrame(
        {
            "isin": ["A", "B"],
            "name": ["Fund A", "Stock B"],
            "symbol": ["A", "B"],
            "type": ["ETF", "EQUITY"],
            "currency": ["EUR", "USD"],
            "ter": [0.2, None],
            "region": ["world", "usa"],
            "distribution": ["accumulating", None],
        }
    )
    trades = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-01-02", "2024-01-02"]),
            "isin": ["A", "B"],
            "cost": [1.0, 1.0],
            "total_investment": [15.0, 18.0],
            "depot": ["traderepublic", "comdirect"],
            "shares": [2.0, 4.0],
        }
    )
    ter_costs = pd.DataFrame({"isin": ["A"], "ter_cost_to_date": [0.5]})
    result = calculate_portfolio_value(
        shares, prices, master, trades, ter_costs
    ).set_index("isin")
    assert result.loc["A", "ter"] == 0.2
    assert result.loc["A", "region"] == "world"
    assert result.loc["A", "distribution"] == "accumulating"
    assert pd.isna(result.loc["B", "replication"])
    assert result.loc["A", "ter_cost_to_date"] == 0.5
    assert result.loc["B", "ter_cost_to_date"] == 0.0


@pytest.mark.ut
def test_latest_savings_plan_takes_the_highest_index():
    buys = pd.DataFrame(
        {
            "index": [1, 2, 2, 2],
            "date": pd.to_datetime(
                ["2026-10-02", "2026-11-02", "2026-11-06", "2026-11-06"]
            ),
            "isin": ["A", "A", "B", "C"],
            "name": ["Fund A", "Fund A", "Fund B (trade)", "Fund C"],
            "depot": ["traderepublic"] * 4,
            "total_investment": [100.0, 160.0, 30.0, 75.0],
            "cost": [0.0, 0.0, 1.0, 0.0],
            "shares": [1.0, 2.0, 3.0, 1.5],
        }
    )
    master = pd.DataFrame(
        {
            "isin": ["A", "B"],
            "name": ["Fund A master", "Fund B master"],
            "ter": [0.07, 0.19],
            "region": ["usa", "commodities"],
            "distribution": ["accumulating", "accumulating"],
            "replication": ["physical", "synthetic"],
            "etf_type": ["index", "commodity"],
        }
    )
    plan = latest_savings_plan(buys, master)
    assert plan["isin"].tolist() == ["A", "C", "B"]  # largest amount first
    a = plan.set_index("isin").loc["A"]
    assert a["amount"] == 160.0 and a["price"] == 80.0
    assert a["name"] == "Fund A master" and a["region"] == "usa"
    assert a["date"] == pd.Timestamp("2026-11-02")
    c = plan.set_index("isin").loc["C"]
    assert c["name"] == "Fund C"  # no master row: the trade's name
    assert pd.isna(c["region"])
    assert (plan["index"] == 2).all()
