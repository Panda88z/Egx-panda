# Egx-panda 🐼 — EGX Stock Radar

A real scanner for the Egyptian Exchange (EGX), built around one
price-action model: **breakout → retest → entry candle**.

It scans **all stocks listed on the EGX** (universe pulled live from
TradingView, ~300 symbols; EGX30 / EGX70 / EGX33 membership is kept as a
tag) and classifies every stock by where it stands in the model — instead
of chasing breakouts, it waits for the pullback and the confirmation
candle. Every call comes with the numbers behind it: why a breakout is
holding or failed (dates, closes, % distances, volumes) and exactly what
signal is still being waited for (trigger price, volume needed,
invalidation level).

## The model

1. **Breakout** — a daily close above the prior 20-session high, on volume
   at least 1.4× the prior 20-session average.
2. **Retest** — price pulls back and its low touches the breakout level
   (within −3% / +3%), without any daily close more than 2% below it
   (a close below that = failed breakout).
3. **Entry candle** — the latest session prints a strong bullish candle
   closing in the top 30% of its range and above the prior session's high,
   or a hammer at the level.

### Stages

| Stage | Meaning |
|---|---|
| `FULL_PATTERN` | Breakout + retest + entry candle — model complete |
| `IN_RETEST` | Retest done, waiting for an entry candle |
| `BROKE_OUT` | Broke out on the latest session, no retest yet |
| `WAITING_RETEST` | Broke out earlier, pullback hasn't touched the level |
| `NEAR_BREAKOUT` | Within 3% of the 20-day high, above MA50 |
| `FAILED` | Closed >2% below the breakout level |
| `NO_BREAKOUT` | Nothing in the model right now |

For retested stocks the scanner also reports a reference stop (1% below
the lowest low since the retest), the risk % from the latest close, and
1R / 2R targets — plus RSI, MA20/MA50 and average traded value (liquidity).

## Data source

**TradingView's chart feed** (`data.tradingview.com`) — the same bars
shown on tradingview.com. No Yahoo data is used anywhere in this project.

## Usage

```bash
pip install -r requirements.txt
python scanner.py                 # ALL EGX stocks
python scanner.py EFID LCSW       # specific tickers only
python scanner.py --indices-only  # only EGX30/EGX70/EGX33 members
python scanner.py --no-excel      # skip the Excel workbook
```

Outputs, written next to `scanner.py`:

- `scan_report.xlsx` — organised workbook: a summary sheet plus one sheet
  per stage, with numeric reasons and "waiting for" columns (Arabic)
- `scan_report.md` — human-readable report (Arabic names included)
- `scan_results.json` — full machine-readable result

## Disclaimer

This is a pattern filter for further human review. It is **not**
investment advice, it makes no return promises, and it does not place
trades. Every decision stays with the person reading the report.
