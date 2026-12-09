# Power BI Financial Market Dashboard

The Power BI dashboard provides an interactive view of financial market data stored in the project's PostgreSQL `analytics` schema. The report is built with Power BI and uses DAX measures for its KPI cards and analysis.

[Open the Power BI dashboard](../../Market%20Data%20Pipeline.pbix)

## Report pages

### Project Introduction

Introduces the project and the dashboard's purpose: exploring stock market price, return, volatility, and trading-volume data through an interactive report.

### Financial Market Overview

Presents the market overview through KPI cards, stock-level charts, and dropdown slicers. The selected date period and stock symbol determine the report context for the displayed analysis.

## Key performance indicators

- **Latest Stock Price** — the most recent stock price available in the active report context.
- **Period Return** — summarizes stock price performance over the selected date period.
- **30D Volatility** — represents volatility over a 30-day window; the pipeline's `analytics` metrics define 30-day volatility as the standard deviation of the last 30 daily returns.
- **Tracked Assets** — the number of stock symbols represented in the active report context.

## Visuals

- **Stock Price Trend (Line Chart)** — displays stock prices over time to support trend analysis.
- **30-Day Volatility by Stock (Horizontal Bar Chart)** — compares 30-day volatility across stocks.
- **Trading Volume by Stock (Treemap)** — presents trading volume by stock in a treemap for a compact asset-level comparison.

## Filters

The report provides two dropdown slicers:

- **Date Period** — filters the analysis to the selected date range.
- **Stock Symbol** — filters the analysis to the selected stock symbol or symbols.

The slicers provide report context for the KPI cards and visuals.

## Data and calculations

The dashboard uses the project's PostgreSQL `analytics` schema, including the stock-symbol and daily-price analytics data. Power BI connects the data to the report, and DAX is used for dashboard calculations and KPI measures. The documented 30-day volatility metric follows the pipeline definition in the root README: standard deviation of the last 30 daily returns.
