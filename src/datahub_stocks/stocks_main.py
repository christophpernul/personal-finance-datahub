import logging

import pandas as pd

from utils.file_io import save_data, load_data
from datahub_stocks.transform.preprocessing import (
    preprocess_buys,
    preprocess_sells,
    preprocess_mergers,
    preprocess_master_data,
    preprocess_dividends,
    preprocess_interest,
    preprocess_riester,
    preprocess_stock_trades,
    preprocess_splits,
    preprocess_rebalancing,
    apply_mergers,
    apply_splits,
    rebase_prices_for_splits,
    warn_unmatched_splits,
    aggregate_monthly_shares,
    aggregate_monthly_investments,
    aggregate_monthly_rebalancing,
    aggregate_monthly_dividends,
    aggregate_monthly_interest,
    aggregate_monthly_riester,
    calculate_portfolio_value,
    calculate_ter_costs,
    latest_savings_plan,
    combine_portfolio_values,
    build_portfolio_cashflows,
)
from datahub_stocks.transform.riester import (
    RIESTER_ID,
    preprocess_riester_fees,
    preprocess_riester_values,
    calculate_riester_value,
    build_riester_cashflows,
)
from datahub_stocks.transform.earnings import build_earnings
from datahub_cash.transform.balance_sheet import preprocess_term_deposits
from datahub_stocks.extract.extract_master_data import (
    extract_current_etf_prices,
    extract_historic_etf_prices,
    initialize_market_snapshot,
)

from constants import (
    CATEGORY_INVESTMENT,
    CATEGORY_STOCK_INVESTMENT,
    PATH_STOCKS_TRADES,
    PATH_SINGLE_STOCKS_TRADES,
    PATH_STOCKS_MASTER_DATA,
    PATH_STOCK_MERGERS,
    PATH_STOCK_SPLITS,
    PATH_ETF_MASTER_DATA,
    PATH_ETF_MARKET_SNAPSHOT,
    PATH_ETF_PRICE_CURRENT,
    PATH_ETF_PRICE_HISTORIC,
    PATH_ETF_SHARES_MONTHLY,
    PATH_ETF_SAVINGS_PLAN,
    PATH_ETF_MONTHLY_INVESTMENTS,
    PATH_ETF_MONTHLY_REBALANCING,
    PATH_ETF_MONTHLY_DIVIDENDS,
    PATH_MONTHLY_INTEREST,
    PATH_MONTHLY_RIESTER,
    PATH_ETF_PORTFOLIO_VALUE,
    PATH_STOCKS_SHARES_MONTHLY,
    PATH_STOCKS_PORTFOLIO_VALUE,
    PATH_PORTFOLIO_VALUE_COMBINED,
    PATH_PORTFOLIO_CASHFLOWS,
    PATH_PORTFOLIO_EARNINGS,
    PATH_CASH_BALANCE_SHEET,
    CASH_SHEET_TERM_DEPOSITS,
    PATH_RIESTER_FEES,
    PATH_RIESTER_VALUE,
    RIESTER_VALUE_SHEET,
)


logger = logging.getLogger(__name__)


def run_stocks():
    # Load source-data
    etf_buys = load_data(
        PATH_STOCKS_TRADES,
        file_type="excel",
        sheet_name="Buys",
    )

    etf_buys = preprocess_buys(etf_buys)
    etf_sells = load_data(
        PATH_STOCKS_TRADES,
        file_type="excel",
        sheet_name="Sells",
    )
    etf_sells = preprocess_sells(etf_sells)
    etf_portfolio = pd.concat([etf_buys, etf_sells], ignore_index=True)

    # Rebalancing trades (buys and sells done purely to rebalance the portfolio)
    # are kept in a separate sheet: the share movements are real and feed the
    # holdings, but only their monthly *net* is booked as cashflow, so they are
    # kept out of the gross monthly investments below.
    etf_rebalancing = preprocess_rebalancing(
        load_data(PATH_STOCKS_TRADES, file_type="excel", sheet_name="Rebalancing")
    )
    logger.info("Rebalancing trades loaded!")

    # Individual stock trades (same file/layout as the ETF trades, but German
    # headers, no ISIN and no explicit shares column on the Sells sheet).
    stock_buys = preprocess_stock_trades(
        load_data(PATH_SINGLE_STOCKS_TRADES, file_type="excel", sheet_name="Buys"),
        is_buy=True,
    )
    stock_sells = preprocess_stock_trades(
        load_data(PATH_SINGLE_STOCKS_TRADES, file_type="excel", sheet_name="Sells"),
        is_buy=False,
    )
    stock_trades = pd.concat([stock_buys, stock_sells], ignore_index=True)
    # Only actual stock positions (``Aktien``) form the portfolio; other trade
    # kinds such as an expired ``Put Option`` are treated as a pure investment
    # expense (added to the cashflow below) rather than a holding.
    stock_portfolio = stock_trades[stock_trades["type"] == "Aktien"].copy()
    stock_non_portfolio = stock_trades[stock_trades["type"] != "Aktien"].copy()
    logger.info("Individual stock trades loaded!")

    # Stock and ETF splits (e.g. Tesla 1-to-3 on 25.8.2022): shares bought before
    # the split date are re-based into post-split units.
    stock_splits = preprocess_splits(load_data(PATH_STOCK_SPLITS, file_type="excel"))
    warn_unmatched_splits(
        stock_splits,
        pd.concat([etf_portfolio, etf_rebalancing, stock_portfolio], ignore_index=True),
    )
    logger.info("Stock splits loaded!")

    # Received dividends: ETF distributions and individual stock dividends,
    # combined into a single table (both sheets share the same layout).
    etf_dividends = load_data(
        PATH_STOCKS_TRADES,
        file_type="excel",
        sheet_name="Dividends",
    )
    etf_dividends = preprocess_dividends(etf_dividends)
    stock_dividends = load_data(
        PATH_SINGLE_STOCKS_TRADES,
        file_type="excel",
        sheet_name="Dividends",
    )
    stock_dividends = preprocess_dividends(stock_dividends)
    dividends = pd.concat([etf_dividends, stock_dividends], ignore_index=True)
    logger.info("Dividends Data (ETF and stocks) loaded!")

    # Received interest on cash deposits, tracked in the `Zinsen` sheet and split
    # into Tagesgeld (instant-access) and Festgeld (fixed-term) by account.
    interest = preprocess_interest(
        load_data(PATH_STOCKS_TRADES, file_type="excel", sheet_name="Zinsen")
    )
    logger.info("Interest Data (Zinsen) loaded!")

    # Riester pension contributions (an expense), tracked in the `Riester Buy`
    # sheet; both monthly contributions and one-off payments are summed.
    riester = preprocess_riester(
        load_data(PATH_STOCKS_TRADES, file_type="excel", sheet_name="Riester Buy")
    )
    logger.info("Riester Data (Riester Buy) loaded!")
    # The Raisin export starts with a byte order mark
    riester_fees = preprocess_riester_fees(
        pd.read_csv(PATH_RIESTER_FEES, sep=";", decimal=",", encoding="utf-8-sig")
    )
    riester_values = preprocess_riester_values(
        load_data(PATH_RIESTER_VALUE, file_type="excel", sheet_name=RIESTER_VALUE_SHEET)
    )
    logger.info("Riester fees and contract values loaded!")

    etf_mergers = load_data(
        PATH_STOCK_MERGERS,
        file_type="excel",
    )
    etf_mergers = preprocess_mergers(etf_mergers)
    logger.info("Mergers Data loaded!")

    ### EXTRACT

    # Load ETF master data (regenerated separately via init_master_data.py)
    master_data = load_data(
        filepath=PATH_ETF_MASTER_DATA, used_library="pandas", file_type="csv"
    )
    # TODO: Store these snapshots to create a history, also do not save data inside the function!
    # The Riester row only classifies the contract: Yahoo knows no `RIESTER`
    initialize_market_snapshot(
        etf_isins=[
            isin for isin in master_data["isin"].dropna().unique() if isin != RIESTER_ID
        ],
        out_path=PATH_ETF_MARKET_SNAPSHOT,
    )
    master_data = preprocess_master_data(master_data)
    logger.info("ETF Master Data loaded and preprocessed!")

    # Extract current ETF price data
    # TODO: Store these snapshots to create a history
    etf_current_prices = extract_current_etf_prices(
        etfs=master_data[["isin", "symbol", "currency"]],
    )
    save_data(
        data=etf_current_prices,
        filepath=PATH_ETF_PRICE_CURRENT,
    )
    logger.info(f"Updated current price data in {PATH_ETF_PRICE_CURRENT}!")

    # Extract historic ETF price data
    etf_historic_prices = extract_historic_etf_prices(
        etfs=master_data[["isin", "symbol", "currency"]].dropna(subset=["symbol"]),
    )
    etf_historic_prices = rebase_prices_for_splits(
        etf_historic_prices, stock_splits, etf_portfolio
    )
    save_data(
        data=etf_historic_prices,
        filepath=PATH_ETF_PRICE_HISTORIC,
    )
    logger.info(f"Updated historic price data in {PATH_ETF_PRICE_HISTORIC}!")

    # Load individual-stock master data and extract current prices. Stocks carry
    # no ISIN, so the security name is used as the identifier (`isin` column).
    stock_master = load_data(
        filepath=PATH_STOCKS_MASTER_DATA, used_library="pandas", file_type="csv"
    )
    stock_master["isin"] = stock_master["name"]
    stock_current_prices = extract_current_etf_prices(
        etfs=stock_master[["isin", "symbol", "currency"]],
    )
    logger.info("Individual stock master data loaded and current prices fetched!")

    ### TRANSFORM

    # Transform monthly portfolio history to cumulative share holdings per month.
    # The rebalancing trades move real shares, so they are folded into the
    # holdings (and the portfolio value / cost basis below), but not into the
    # gross monthly investments.
    etf_portfolio = apply_splits(etf_portfolio, stock_splits)
    etf_rebalancing = apply_splits(etf_rebalancing, stock_splits)
    etf_portfolio = apply_mergers(etf_portfolio, etf_mergers)
    etf_rebalancing = apply_mergers(etf_rebalancing, etf_mergers)
    etf_holdings = pd.concat([etf_portfolio, etf_rebalancing], ignore_index=True)
    etf_shares = aggregate_monthly_shares(etf_holdings)
    save_data(etf_shares, PATH_ETF_SHARES_MONTHLY)
    logger.info("Monthly ETF share holdings computed and saved!")

    # The latest execution of the monthly savings plan (highest Buys `index`)
    savings_plan = latest_savings_plan(etf_buys, master_data)
    save_data(savings_plan, PATH_ETF_SAVINGS_PLAN)
    logger.info(
        f"Latest savings plan execution #{savings_plan['index'].max()} saved: "
        f"{savings_plan['amount'].sum():,.2f} EUR in {len(savings_plan)} ETFs"
    )

    # Same for the individual stock portfolio (identified by name), after
    # re-basing pre-split shares into post-split units.
    stock_portfolio = apply_splits(stock_portfolio, stock_splits)
    stock_shares = aggregate_monthly_shares(stock_portfolio)
    save_data(stock_shares, PATH_STOCKS_SHARES_MONTHLY)
    logger.info("Monthly stock share holdings computed and saved!")

    # Investment transactions of the ETF category: the regular ETF trades plus
    # the non-portfolio stock trades (e.g. the expired Put Option), which are
    # booked as a plain investment expense rather than as a holding. Rebalancing
    # trades are excluded; only their monthly net is booked (see below).
    investment_trades = pd.concat(
        [etf_portfolio, stock_non_portfolio], ignore_index=True
    )

    # Monthly net invested amount and order costs of those same trades
    monthly_investments = aggregate_monthly_investments(investment_trades)
    save_data(monthly_investments, PATH_ETF_MONTHLY_INVESTMENTS)
    logger.info("Monthly investments and order costs computed and saved!")

    # All trades booked in the cashflow, each with its category: the individual
    # stock trades get a category of their own next to the trades above.
    cashflow_trades = pd.concat(
        [
            investment_trades.assign(category=CATEGORY_INVESTMENT),
            stock_portfolio.assign(category=CATEGORY_STOCK_INVESTMENT),
        ],
        ignore_index=True,
    )

    # Monthly net rebalancing cashflow (sell proceeds - buy spend - order fees),
    # split into an expense/income column and booked separately from the gross
    # investments above.
    monthly_rebalancing = aggregate_monthly_rebalancing(etf_rebalancing)
    save_data(monthly_rebalancing, PATH_ETF_MONTHLY_REBALANCING)
    logger.info("Monthly net rebalancing cashflow computed and saved!")

    # Monthly received dividends per security (ETFs and individual stocks)
    monthly_dividends = aggregate_monthly_dividends(dividends)
    save_data(monthly_dividends, PATH_ETF_MONTHLY_DIVIDENDS)
    logger.info("Monthly dividends per security computed and saved!")

    # Monthly received interest per category (Tagesgeld / Festgeld)
    monthly_interest = aggregate_monthly_interest(interest)
    save_data(monthly_interest, PATH_MONTHLY_INTEREST)
    logger.info("Monthly interest per category computed and saved!")

    # Every received dividend and interest payment with its holding / account,
    # for the yearly earnings per holding in the dashboard
    # Fixed-term deposits of the cash balance sheet name the Festgeld interest
    # whose code is `ZF_<Vertrags-ID>`
    term_deposits = preprocess_term_deposits(
        load_data(
            PATH_CASH_BALANCE_SHEET,
            file_type="excel",
            sheet_name=CASH_SHEET_TERM_DEPOSITS,
        )
    )
    save_data(
        build_earnings(dividends, interest, term_deposits), PATH_PORTFOLIO_EARNINGS
    )
    logger.info(f"Earnings (dividends and interest) saved in {PATH_PORTFOLIO_EARNINGS}")

    # Monthly Riester pension contributions (booked as an expense downstream)
    monthly_riester = aggregate_monthly_riester(riester)
    save_data(monthly_riester, PATH_MONTHLY_RIESTER)
    logger.info("Monthly Riester contributions computed and saved!")

    # Calculate current portfolio value (ETFs and individual stocks). Rebalancing
    # trades are part of the holdings, so `etf_holdings` (regular + rebalancing)
    # supplies both the share counts and the invested-amount / cost basis.
    # Estimated ongoing costs (TER) of every ETF so far, from the monthly
    # holdings valued at the historic monthly prices
    etf_ter_costs = calculate_ter_costs(
        etf_shares, etf_historic_prices, etf_current_prices, master_data
    )
    portfolio_value = calculate_portfolio_value(
        etf_shares, etf_current_prices, master_data, etf_holdings, etf_ter_costs
    )
    save_data(portfolio_value, PATH_ETF_PORTFOLIO_VALUE)

    stock_portfolio_value = calculate_portfolio_value(
        stock_shares, stock_current_prices, stock_master, stock_portfolio
    )
    save_data(stock_portfolio_value, PATH_STOCKS_PORTFOLIO_VALUE)
    logger.info("Stock portfolio value computed and saved!")

    # Single combined table with a security_type of ETF or Aktie
    combined_portfolio_value = combine_portfolio_values(
        portfolio_value, stock_portfolio_value
    )
    # The Riester contract joins as one more position (security_type Riester),
    # valued by hand instead of by a price
    riester_value = calculate_riester_value(
        riester, riester_fees, riester_values, master_data
    )
    save_data(
        pd.concat([combined_portfolio_value, riester_value], ignore_index=True),
        PATH_PORTFOLIO_VALUE_COMBINED,
    )
    logger.info(
        f"Combined ETF + stock portfolio value saved in {PATH_PORTFOLIO_VALUE_COMBINED}"
    )

    # Every dated cashflow per ETF/stock (all trades incl. rebalancing and the
    # non-portfolio stock trades, dividends) plus the current value, for the
    # money-weighted returns. The prices above are fetched today.
    portfolio_cashflows = build_portfolio_cashflows(
        trades=pd.concat(
            [
                etf_holdings.assign(security_type="ETF"),
                stock_trades.assign(security_type="Aktie"),
            ],
            ignore_index=True,
        ),
        dividends=dividends,
        portfolio_value=combined_portfolio_value,
        mergers=etf_mergers,
        valuation_date=pd.Timestamp.today().normalize(),
    )
    # Riester: contributions and the value at the date it was recorded
    portfolio_cashflows = (
        pd.concat(
            [portfolio_cashflows, build_riester_cashflows(riester, riester_value)],
            ignore_index=True,
        )
        .sort_values(["date", "isin"])
        .reset_index(drop=True)
    )
    save_data(portfolio_cashflows, PATH_PORTFOLIO_CASHFLOWS)
    logger.info(f"Portfolio cashflows saved in {PATH_PORTFOLIO_CASHFLOWS}")

    # Every trade of the actual ETF and stock positions (incl. rebalancing, after
    # mergers and splits, so share counts add up), from which the target stage
    # derives the sold positions.
    position_trades = pd.concat(
        [
            etf_holdings.assign(security_type="ETF"),
            stock_portfolio.assign(security_type="Aktie"),
        ],
        ignore_index=True,
    )

    # The target stage books single transactions, so it gets the transaction-level
    # tables; the monthly aggregates above stay transform-stage outputs. Only
    # rebalancing is handed over monthly, since only its monthly net is a real
    # cashflow (the sells fund the buys).
    return (
        portfolio_value,
        cashflow_trades,
        dividends,
        monthly_rebalancing,
        interest,
        riester,
        position_trades,
        etf_mergers,
    )


if __name__ == "__main__":
    run_stocks()
