# EarlyMove 100

Scanner-only browser app comparing Hyperliquid perpetual executed trades with Binance Spot aggregate trades.

## Deploy to Vercel
1. Create a GitHub repository named `earlymove100`.
2. Upload these five files to the repository root.
3. Import the repository into Vercel.
4. Framework preset: Other. Build command: leave blank. Output directory: `.`.
5. Deploy. No environment variables, API keys, wallet connection or trading permissions are needed.

## Method
Loads Binance 24-hour tickers and Hyperliquid market metadata, selects up to 100 matching liquid USDT symbols, then streams Binance `@aggTrade` and Hyperliquid `trades`. It compares recent returns and flags a possible external-first divergence.

## Limitations
Hyperliquid perpetuals and Binance Spot are different instruments. Basis, funding, liquidity, latency and symbol differences can create false signals. This is a measurement experiment, not a proven prediction system. It does not yet include DEX/on-chain swaps. Keep the page open for live feeds. No orders are ever sent.
