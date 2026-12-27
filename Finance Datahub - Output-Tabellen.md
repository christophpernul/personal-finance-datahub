---
title: Finance Datahub - Output-Tabellen
tags:
  - finance
  - datahub
  - datenkatalog
aliases:
  - Datahub Tabellen
  - Finanzdaten Katalog
stand: 2026-11-28
---

# Finance Datahub - Output-Tabellen

Datenkatalog der CSV-Dateien, die der **personal-finance-datahub** erzeugt (Repo: `D:\Documents\Projects\personal-finance-datahub`). Er sagt, welche Datei welche Daten enthält. Die Werte selbst stehen nur in den CSVs.

## Hinweise für Claude

- **Datenordner:** `D:\SynologyDrive\Finance\data\datahub\` mit `source\` (Eingaben), `transform\` (berechnet) und `target\` (dashboard-fertig).
- **CSV-Format:** Trennzeichen `;`, Dezimalkomma, UTF-8, ISO-Datum (`YYYY-MM-DD`). In pandas: `pd.read_csv(pfad, sep=";", decimal=",")`.
- **Ausnahme Format:** Die beiden Toshl-Rohtabellen (`toshl_cashflow`, `toshl_replaced_bookings`) behalten US-Format (Datum `M/D/YY`, Betrag mit Dezimalpunkt und Tausenderkomma).
- **Währung:** EUR (Ausnahmen: Toshl-Originalspalten und `market_snapshot`).
- **Vorzeichen Cashflow:** positiv = Geldeingang, negativ = Ausgabe.
- **Monatstabellen:** `date` ist der Monatsletzte. Der laufende Monat ist unvollständig, sein Datum kann in der Zukunft liegen.
- **Aktualität:** Alle Dateien werden bei jedem Pipeline-Lauf überschrieben. Vor einer Antwort das Änderungsdatum der Datei prüfen. `transform\` und `target\` nie von Hand ändern.
- **Pipeline starten:** im Ordner `src` mit `../.venv/Scripts/python.exe run.py` (Reihenfolge cashflow → stocks → crypto → cash → target).

## Welche Tabelle für welche Frage?

| Frage | Datei |
| --- | --- |
| Einnahmen/Ausgaben, einzelne Buchungen | `target\target_cashflow__incomes.csv`, `target\target_cashflow__expenses.csv` |
| Einnahmen/Ausgaben je Monat und Kategorie | `target\target_cashflow__incomes_monthly.csv`, `target\target_cashflow__expenses_monthly.csv` |
| Aktueller Wert von ETFs, Aktien, Riester | `transform\transform_portfolio__value.csv` |
| Allokation (Region, ETF-Typ, Depot), TER | `transform\transform_portfolio__value.csv` |
| Letzte Sparplanausführung | `transform\transform_etf__savings_plan.csv` |
| Stückzahlen im Zeitverlauf | `transform\transform_etf__shares_monthly.csv`, `transform\transform_stocks__shares_monthly.csv` |
| Dividenden und Zinsen | `transform\transform_portfolio__earnings.csv` |
| Rendite pro Jahr (XIRR) | `transform\transform_portfolio__cashflows.csv` |
| Verkaufte Positionen, realisierter Gewinn | `target\target_portfolio__sold_positions.csv` (+ `..._flows.csv`) |
| Krypto: aktueller Bestand und Wert | `transform\transform_crypto__portfolio_value.csv` (je Börse), `transform\transform_crypto__coins.csv` (je Coin) |
| Krypto: Trades, realisierter Gewinn, Historie | `transform\transform_crypto__trades.csv`, `..._ledger.csv`, `..._holdings_monthly.csv` |
| Kontostände, Zinssätze | `transform\transform_cash__balances_monthly.csv` |
| Festgeld, Fälligkeiten | `transform\transform_cash__term_deposits.csv` |
| Liquidität (verfügbar/gebunden/Schulden) | `transform\transform_cash__liquidity_monthly.csv` |
| Historische ETF-Kurse | `source\source_etf__price_historic.csv` |

**Gesamtvermögen** gibt es nicht als fertige Tabelle. Es ergibt sich aus:
1. Summe `value` in `transform_portfolio__value.csv` (ETFs, Aktien, Riester)
2. Summe `value` in `transform_crypto__portfolio_value.csv` (inkl. EUR-Guthaben auf Börsen)
3. `transform_cash__liquidity_monthly.csv`, nur die Zeilen des aktuellen Monatsletzten: `verfügbar + gebunden + verbindlichkeiten` (Schulden sind schon negativ)

---

## Cashflow (target)

Alle Quellen zusammengeführt: Toshl, ETF-Trades, Dividenden, Zinsen, Riester, Investmentkosten, Krypto. **Erste Wahl für Cashflow-Fragen.**

### target_cashflow__incomes.csv / target_cashflow__expenses.csv
Eine Zeile pro Buchung.

| Spalte | Bedeutung |
| --- | --- |
| `date` | Buchungsdatum |
| `tag` | Toshl-Tag bzw. technischer Tag (`Rebalancing`, `order_costs`, ...) |
| `category` | Dashboard-Kategorie |
| `amount` | EUR, Einnahmen positiv, Ausgaben negativ |
| `description` | Freitext aus Toshl; bei Krypto Börse und Richtung; sonst leer |

**Ausgaben-Kategorien**
- Konsum (Toshl): `Home`, `Lebensmittel`, `Restaurants`, `Fast Food & Sweets`, `Alcohol`, `non Alcoholics`, `Vacation`, `Transportation`, `Sports`, `Events & Leisure`, `Internet & Apps`, `Clothes & Health`, `Wohnungseinrichtung`, `Devices`, `Presents`, `Donations`, `Steuern & Gebühren`, `Kaution`
- Vermögen und Anlagekosten: `Investment`, `Aktien Investment`, `order_costs`, `Investment Costs`, `Riester`, `Crypto`, `Stocks`

**Einnahmen-Kategorien:** `Salary`, `Compensation`, `Present`, `Privatverkauf`, `Zuwendungen`, `Tax Compensation`, `Dividends`, `Tagesgeld`, `Festgeld`, `Investment`, `Aktien Investment`, `Investment Costs` (Gutschrift), `Crypto`

Welche Toshl-Tags zu welcher Kategorie gehören, steht in `toshl_tag_categorization.json` im Repo.

**Fallstricke**
- `Investment` enthält ETF-Käufe und -Verkäufe, Trades ohne Bestand (z. B. Optionen), den monatlichen Rebalancing-Saldo (Tag `Rebalancing`) und Gewinne aus Toshl.
- Käufe und Verkäufe von **Einzelaktien** aus der Trade-Tabelle stehen in der eigenen Kategorie `Aktien Investment`, **nicht** in `Investment`. Ihre Ordergebühren stehen wie bei ETFs in `order_costs`. Die Kategorie `Stocks` stammt aus dem Toshl-Tag `equity purchase`.
- `Crypto` ist nur das Geld zwischen Bank und Börse, nicht die einzelnen Trades.
- Urlaubsbuchungen aus Toshl laufen unter dem Tag `vacation`.
- Für Konsumausgaben oder eine Sparquote die Vermögenskategorien (`Investment`, `Aktien Investment`, `Crypto`, `Stocks`, `Riester`) getrennt betrachten.

### target_cashflow__incomes_monthly.csv / target_cashflow__expenses_monthly.csv
Dieselben Buchungen je Monat summiert, **Wide-Format**: `date` plus eine Spalte pro Kategorie. Kategorien mit Gesamtsumme 0 fehlen, Monate ohne jede Buchung ebenfalls. Toshl-Daten beginnen 2019; ältere Zeilen stammen aus anderen Quellen (Krypto ab Ende 2017).

---

## Cashflow (transform, Zwischenstufe: nur Toshl)

| Datei | Inhalt | Spalten |
| --- | --- | --- |
| `transform_cashflow__toshl_cashflow.csv` | Alle Toshl-Exporte zusammengefügt, unbereinigt (US-Format) | `Date`, `Account`, `Category`, `Tags`, `Expense amount`, `Income amount`, `Currency`, `In main currency`, `Main currency`, `Description` |
| `transform_cashflow__toshl_replaced_bookings.csv` | Aussortierte Toshl-Buchungen (kommen aus anderer Quelle), mit Begründung | wie oben + `reason` |
| `transform_cashflow__incomes.csv` | Bereinigte Toshl-Einnahmen (> 0) | `date`, `tag`, `amount`, `description` |
| `transform_cashflow__expenses.csv` | Bereinigte Toshl-Ausgaben (≤ 0) | `date`, `tag`, `amount`, `description` |
| `transform_cashflow__incomes_monthly.csv` | Je Monat und Tag summiert (Long-Format) | `date`, `tag`, `amount` |
| `transform_cashflow__expenses_monthly.csv` | Je Monat und Tag summiert (Long-Format) | `date`, `tag`, `amount` |

Nützlich für Auswertungen auf Tag-Ebene ohne die Zusatzquellen.

---

## Portfolio: ETFs, Aktien, Riester

Bei Einzelaktien enthält die Spalte `isin` den **Namen** der Aktie.

### transform_portfolio__value.csv
Aktueller Stand, eine Zeile je gehaltener Position (ETF, Aktie, Riester). **Erste Wahl für den Depotwert.**

| Spalte | Bedeutung |
| --- | --- |
| `date` | Monat des letzten Trades (Riester: Datum des erfassten Werts), **nicht** das Kursdatum |
| `isin`, `name`, `symbol` | Kennung, Name, Yahoo-Ticker |
| `security_type` | `ETF`, `Aktie`, `Riester` |
| `type` | Yahoo-Typ (`ETF`, `EQUITY`, `MUTUALFUND`) bzw. `Riester` |
| `cumulative_shares`, `price` | Stückzahl und aktueller Kurs (Riester: leer) |
| `value` | aktueller Wert |
| `total_investment` | Kaufbetrag der noch gehaltenen Anteile nach FIFO (Riester: alle Einzahlungen) |
| `total_cost` | Kaufgebühren der noch gehaltenen Anteile (Riester: Vertragsgebühren) |
| `value_gained` | `value - total_investment - total_cost` (Riester: `value - total_investment`) |
| `value_gained_pct` | `value_gained / total_investment` in % |
| `depot`, `currency` | Broker, Kurswährung |
| `ter` | TER in % p. a. |
| `region` | `usa`, `europe`, `emerging`, `world`, `commodities` |
| `distribution` | `accumulating`, `distributing` |
| `replication` | `physical`, `synthetic` |
| `etf_type` | `index`, `dividend`, `value`, `small_cap`, `energy`, `real_estate`, `commodity` |
| `ter_cost_to_date` | **geschätzte** laufende TER-Kosten bisher |

**Fallstricke**
- Nur gehaltene Positionen. Krypto und Cash fehlen.
- `value_gained` ist nur der **unrealisierte** Gewinn der gehaltenen Anteile. Realisierte Gewinne und Verluste früherer Verkäufe fehlen; vollständig verkaufte Positionen stehen in den Sold Positions, Teilverkäufe gehaltener Positionen in keiner der beiden Tabellen.
- Dividenden sind in `value_gained` nicht enthalten.

### transform_etf__portfolio_value.csv / transform_stocks__portfolio_value.csv
Die Teilmengen nur ETFs bzw. nur Aktien, gleiche Spalten ohne `security_type`.

### transform_etf__savings_plan.csv
Letzte Sparplanausführung (höchster `index` im Blatt `Buys`), eine Zeile je ETF.
`index`, `date`, `isin`, `name`, `depot`, `amount`, `cost`, `shares`, `price`, `ter`, `region`, `distribution`, `replication`, `etf_type`

### transform_etf__shares_monthly.csv / transform_stocks__shares_monthly.csv
Kumulierte Stückzahl je Wertpapier zum Monatsende, nur Bestände > 0, nach Fusionen bzw. Splits.
`date`, `isin`, `cumulative_shares`

### transform_etf__monthly_investments.csv
Je Monat investiert und verkauft: ETF-Trades plus Trades ohne Bestand (z. B. Optionen). Ohne Rebalancing und ohne Einzelaktien.
`date`, `expense_investment`, `income_investment`, `order_costs` (alle positiv notiert)

### transform_etf__monthly_rebalancing.csv
Netto-Cashflow des Rebalancings je Monat (Verkäufe - Käufe - Gebühren).
`date`, `expense_rebalancing`, `income_rebalancing` (positiv notiert)

### transform_etf__monthly_dividends.csv
Dividenden je Monat und Wertpapier, **ETFs und Aktien** (bei Aktien `isin` leer).
`date`, `isin`, `name`, `dividend`

### transform_stocks__monthly_interest.csv
Erhaltene Zinsen je Monat, nach Steuer (trotz Dateiname keine Aktiendaten).
`date`, `category` (`Tagesgeld`/`Festgeld`), `interest`

### transform_stocks__monthly_riester.csv
Riester-Einzahlungen je Monat.
`date`, `riester` (positiv notiert)

---

## Erträge und Rendite

### transform_portfolio__earnings.csv
Jede einzelne Dividenden- und Zinszahlung. **Erste Wahl für Ertragsfragen.**

| Spalte | Bedeutung |
| --- | --- |
| `date` | Zahlungsdatum |
| `kind` | `dividend`, `interest` |
| `category` | `ETF`, `Aktie`, `Tagesgeld`, `Festgeld` |
| `holding` | ISIN, Aktienname, Zinskonto-Code oder Festgeld-Vertrags-ID |
| `name` | Anzeigename |
| `amount` | erhaltener Betrag (Zinsen nach Steuer) |

### transform_portfolio__cashflows.csv
Alle Zahlungsströme aus Anlegersicht für die XIRR-Berechnung.
`date`, `isin`, `security_type`, `type` (`buy`, `sell`, `dividend`, `value`), `amount`

- Käufe inkl. Gebühren negativ, Verkäufe (nach Gebühren) und Dividenden positiv.
- `value`-Zeilen sind der aktuelle Wert, als würde heute verkauft. Beim Summieren realer Zahlungen weglassen.
- Die Rendite selbst ist nicht gespeichert, das Dashboard berechnet sie.

---

## Verkaufte Positionen

Eine Position beginnt mit dem ersten Kauf und endet mit dem Verkauf, der den Bestand auf null bringt (Toleranz 1 %). Teilverkäufe noch gehaltener Positionen fehlen.

### target_portfolio__sold_positions.csv
Eine Zeile je geschlossener ETF- oder Aktienposition.

| Spalte | Bedeutung |
| --- | --- |
| `position_id` | `<isin>#<n>` |
| `isin`, `name`, `security_type`, `depot` | Wertpapier |
| `open_date`, `close_date`, `holding_days` | Haltezeitraum |
| `shares_bought`, `buy_amount`, `sell_amount` | Stückzahl, Kaufsumme, Verkaufserlös |
| `price_gain` | `sell_amount - buy_amount` |
| `dividends` | Dividenden der Position |
| `order_costs`, `ongoing_costs`, `total_costs` | Gebühren (positiv notiert) |
| `net_profit` | Verkauf + Dividenden - Kauf - Kosten |
| `roi_pct` | `net_profit / buy_amount` in % |
| `annual_return_pct` | XIRR p. a. in % |
| `rebought` | Wertpapier wurde danach erneut gekauft |

### target_portfolio__sold_position_flows.csv
Einzelne Zahlungsströme dieser Positionen; die Summe je Position ergibt `net_profit`.
`position_id`, `date`, `type` (`Buy`, `Sell`, `Order costs`, `Dividend`, `Ongoing costs`), `amount`

---

## Krypto

Börsen/Wallets: `kraken`, `binance`, `kucoin`, `myetherwallet`. Kostenbasis nach Durchschnittskostenmethode über alle Börsen. Zeitstempel in UTC.

### transform_crypto__portfolio_value.csv
Aktueller Bestand je Börse/Wallet und Coin (inkl. EUR).
`date`, `exchange`, `coin`, `name`, `amount`, `price`, `value`, `total_investment`, `total_cost`, `value_gained`, `value_gained_pct`, `symbol`, `currency`

### transform_crypto__coins.csv
Eine Zeile je jemals gehaltenem Coin (auch verkaufte, inkl. EUR).
Zusätzlich zu den Spalten oben (ohne `exchange`):
- `realized_gain`: realisierter Gewinn aus Verkäufen gegen EUR
- `removed_cost`: Kostenbasis von Coins, die ohne Gegenbuchung abgegangen sind
- `value_gained`: nur der **unrealisierte** Gewinn nach Gebühren

### transform_crypto__trades.csv
Eine Zeile je Trade.
`date`, `exchange`, `refid`, `coin_sold`, `amount_sold`, `coin_bought`, `amount_bought`, `cost_basis`, `fee_eur`, `realized_gain`

### transform_crypto__ledger.csv
Rohbuch: jede Bestandsänderung. Änderung = `amount - fee`.
`date`, `exchange`, `refid`, `type` (`deposit`, `withdrawal`, `trade`, `reward`, `removal`), `coin`, `amount`, `fee`

### transform_crypto__holdings_monthly.csv
Bestand je Börse und Coin zum Monatsende, nur Mengen (keine EUR-Werte).
`date`, `exchange`, `coin`, `amount`

---

## Cash: Konten, Festgeld, Liquidität

Zinssätze `rate_pa` sind Anteile (0,04 = 4 %).

### transform_cash__balances_monthly.csv
Kontostand je Konto und Monatsende.
`date`, `account_id`, `bank`, `platform`, `name`, `type` (`Giro`, `Tagesgeld`, `Verrechnung`, `Sparbuch`, `Kreditkarte`, `Kredit`), `is_liability`, `rate_pa`, `rate_valid_until`, `balance`, `balance_date`, `is_stale`

- Fehlt ein Monatsstand, wird der letzte fortgeschrieben (`balance_date`); `is_stale` = älter als 35 Tage.
- `rate_pa` ist immer der **aktuelle** Zins, keine Zinshistorie.
- Stände nicht über mehrere Monate summieren.

### transform_cash__term_deposits.csv
Eine Zeile je Festgeld, Stand zum Zeitpunkt des Laufs.
`deposit_id`, `bank`, `platform`, `name`, `principal`, `rate_pa`, `start_date`, `end_date`, `payout_account_id`, `status` (`läuft`, `abgelaufen`, `zukünftig`), `term_days`, `days_remaining`, `progress_pct`, `comment`

### transform_cash__liquidity_monthly.csv
Long-Format je Monatsende.
`date`, `bucket` (`verfügbar`, `gebunden`, `verbindlichkeiten`), `value`, `is_projection`

- Zeilen mit `is_projection = True` sind eine Prognose bis zur letzten Fälligkeit.
- Vor dem ersten erfassten Kontostand gibt es nur `gebunden`.

---

## Kurse und Stammdaten (in `source\`)

| Datei | Inhalt | Spalten |
| --- | --- | --- |
| `source_etf__price_current.csv` | Aktueller ETF-Kurs in EUR | `isin`, `date`, `price` |
| `source_etf__price_historic.csv` | Monatskurse der ETFs ab 2019 in EUR; `date` mit Zeitzone (Monatsanfang) | `date`, `isin`, `price` |
| `source_etf__market_snapshot.csv` | 52-Wochen- und Allzeit-Hoch/Tief, Durchschnitte; **in Kurswährung**, von der Pipeline nicht weiterverwendet | `isin`, `last_close_price`, `reg_market_volume`, `low_52_week`, `high_52_week`, `all_time_low`, `all_time_high`, `fifty_day_avg`, `two_hundred_day_avg` |
| `source_etf__master_data.csv` | ETF-Stammdaten (von Hand gepflegt) | `isin`, `name`, `symbol`, `type`, `currency`, `exchange_name`, `ter`, `region`, `distribution`, `replication`, `etf_type`, `comment` |

USD-Kurse werden mit dem **heutigen** Wechselkurs umgerechnet, auch historische.
