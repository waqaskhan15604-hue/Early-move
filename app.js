
const BINANCE_API = "https://api.binance.com";
const HYPERLIQUID_API = "https://api.hyperliquid.xyz/info";

const CONFIG = {
  MAX_MARKETS: 100,
  MIN_BINANCE_VOLUME: 2_000_000,
  DEPTH_USD: 100,
  HISTORY_MS: 60_000,
  BASELINE_MS: 25_000,
  MOVE_WINDOW_MS: 3_000,
  MIN_MOVE_PCT: 0.12,
  MIN_SPREAD_PCT: 0.10,
  MIN_NET_PROFIT_USD: 0.05,
  ESTIMATED_FEE_RATE: 0.001,
  ESTIMATED_SLIPPAGE_RATE: 0.0005,
  REFRESH_MS: 30_000
};

const state = {
  markets: new Map(),
  binanceSockets: [],
  hyperSocket: null,
  lastUpdate: null,
  running: false
};

const $ = (id) => document.getElementById(id);

function number(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n : 0;
}

function pct(a, b) {
  if (!a || !b) return 0;
  return ((a - b) / b) * 100;
}

function average(values) {
  if (!values.length) return 0;
  return values.reduce((a, b) => a + b, 0) / values.length;
}

function addPrice(history, price, time = Date.now()) {
  history.push({ price, time });
  const cutoff = time - CONFIG.HISTORY_MS;
  while (history.length && history[0].time < cutoff) {
    history.shift();
  }
}

function priceAt(history, targetTime) {
  if (!history.length) return null;

  let result = history[0];

  for (const point of history) {
    if (point.time <= targetTime) result = point;
    else break;
  }

  return result.price;
}

function returnOver(history, windowMs) {
  if (history.length < 2) return 0;

  const latest = history[history.length - 1];
  const oldPrice = priceAt(history, latest.time - windowMs);

  if (!oldPrice) return 0;
  return pct(latest.price, oldPrice);
}

function getMarket(symbol) {
  if (!state.markets.has(symbol)) {
    state.markets.set(symbol, {
      symbol,
      binanceHistory: [],
      hyperHistory: [],
      binanceBid: 0,
      binanceAsk: 0,
      hyperBid: 0,
      hyperAsk: 0,
      binanceBidQty: 0,
      binanceAskQty: 0,
      hyperBidQty: 0,
      hyperAskQty: 0,
      volume: 0,
      lastSignal: "WAIT",
      lead: "NONE",
      sequenceCount: 0,
      lastLead: null,
      lastLeadTime: 0,
      netProfit: 0,
      spread: 0
    });
  }

  return state.markets.get(symbol);
}

async function loadMarkets() {
  setStatus("Loading market list...");

  const [binanceResponse, hyperResponse] = await Promise.all([
    fetch(`${BINANCE_API}/api/v3/ticker/24hr`),
    fetch(HYPERLIQUID_API, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ type: "meta" })
    })
  ]);

  if (!binanceResponse.ok || !hyperResponse.ok) {
    throw new Error("Could not load exchange market data.");
  }

  const binanceData = await binanceResponse.json();
  const hyperData = await hyperResponse.json();

  const hyperSymbols = new Set(
    (hyperData.universe || []).map(x => x.name)
  );

  const selected = binanceData
    .filter(x =>
      x.symbol.endsWith("USDT") &&
      number(x.quoteVolume) >= CONFIG.MIN_BINANCE_VOLUME
    )
    .filter(x => hyperSymbols.has(x.symbol.replace("USDT", "")))
    .sort((a, b) => number(b.quoteVolume) - number(a.quoteVolume))
    .slice(0, CONFIG.MAX_MARKETS);

  if (!selected.length) {
    throw new Error("No matching liquid markets found.");
  }

  state.markets.clear();

  for (const item of selected) {
    const symbol = item.symbol.replace("USDT", "");
    const market = getMarket(symbol);
    market.volume = number(item.quoteVolume);
  }

  renderMarkets();
  return selected.map(x => x.symbol.replace("USDT", ""));
}

async function loadBinanceBooks(symbols) {
  const results = await Promise.allSettled(
    symbols.map(async symbol => {
      const response = await fetch(
        `${BINANCE_API}/api/v3/ticker/bookTicker?symbol=${symbol}USDT`
      );

      if (!response.ok) throw new Error("Book unavailable");

      const book = await response.json();
      const market = getMarket(symbol);

      market.binanceBid = number(book.bidPrice);
      market.binanceAsk = number(book.askPrice);
      market.binanceBidQty = number(book.bidQty);
      market.binanceAskQty = number(book.askQty);
    })
  );

  return results;
}

async function loadHyperBooks(symbols) {
  const results = await Promise.allSettled(
    symbols.map(async symbol => {
      const response = await fetch(HYPERLIQUID_API, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          type: "l2Book",
          coin: symbol
        })
      });

      if (!response.ok) throw new Error("Book unavailable");

      const book = await response.json();
      const market = getMarket(symbol);

      const bids = book.levels?.[0] || [];
      const asks = book.levels?.[1] || [];

      if (bids.length) {
        market.hyperBid = number(bids[0].px);
        market.hyperBidQty = number(bids[0].sz);
      }

      if (asks.length) {
        market.hyperAsk = number(asks[0].px);
        market.hyperAskQty = number(asks[0].sz);
      }
    })
  );

  return results;
}

function connectBinance(symbols) {
  for (const socket of state.binanceSockets) {
    try { socket.close(); } catch {}
  }

  state.binanceSockets = [];

  const streams = symbols.map(
    s => `${s.toLowerCase()}usdt@aggTrade`
  );

  const chunkSize = 80;

  for (let i = 0; i < streams.length; i += chunkSize) {
    const chunk = streams.slice(i, i + chunkSize);
    const url = `wss://stream.binance.com:9443/stream?streams=${chunk.join("/")}`;

    const socket = new WebSocket(url);

    socket.onmessage = event => {
      try {
        const data = JSON.parse(event.data).data;
        const symbol = data.s.replace("USDT", "");
        const market = getMarket(symbol);

        addPrice(
          market.binanceHistory,
          number(data.p),
          number(data.T) || Date.now()
        );

        evaluateMarket(market);
      } catch (error) {
        console.error("Binance trade error:", error);
      }
    };

    socket.onopen = () => setStatus("Binance live");
    socket.onerror = () => setStatus("Binance connection issue");
    socket.onclose = () => setStatus("Binance disconnected");

    state.binanceSockets.push(socket);
  }
}

function connectHyperliquid(symbols) {
  if (state.hyperSocket) {
    try { state.hyperSocket.close(); } catch {}
  }

  const socket = new WebSocket("wss://api.hyperliquid.xyz/ws");
  state.hyperSocket = socket;

  socket.onopen = () => {
    for (const symbol of symbols) {
      socket.send(JSON.stringify({
        method: "subscribe",
        subscription: {
          type: "trades",
          coin: symbol
        }
      }));
    }

    setStatus("Hyperliquid live");
  };

  socket.onmessage = event => {
    try {
      const message = JSON.parse(event.data);

      if (message.channel !== "trades") return;

      for (const trade of message.data || []) {
        const market = getMarket(trade.coin);

        addPrice(
          market.hyperHistory,
          number(trade.px),
          number(trade.time) || Date.now()
        );

        evaluateMarket(market);
      }
    } catch (error) {
      console.error("Hyperliquid trade error:", error);
    }
  };

  socket.onerror = () => setStatus("Hyperliquid connection issue");
  socket.onclose = () => setStatus("Hyperliquid disconnected");
}

function depthUsd(price, quantity) {
  return price * quantity;
}

function evaluateMarket(market) {
  const now = Date.now();

  const b = market.binanceHistory;
  const h = market.hyperHistory;

  if (b.length < 5 || h.length < 5) return;

  const binanceMove = returnOver(b, CONFIG.MOVE_WINDOW_MS);
  const hyperMove = returnOver(h, CONFIG.MOVE_WINDOW_MS);

  const binanceBase = returnOver(b, CONFIG.BASELINE_MS);
  const hyperBase = returnOver(h, CONFIG.BASELINE_MS);

  const binanceRecent = Math.abs(binanceMove);
  const hyperRecent = Math.abs(hyperMove);

  let lead = "NONE";
  let reason = "No confirmed lead";

  const threshold = CONFIG.MIN_MOVE_PCT;

  if (
    Math.abs(hyperMove) >= threshold &&
    Math.abs(binanceMove) < Math.abs(hyperMove) * 0.5
  ) {
    lead = "HYPERLIQUID FIRST";
    reason = "Hyperliquid moved first; Binance has not matched the move yet.";
  } else if (
    Math.abs(binanceMove) >= threshold &&
    Math.abs(hyperMove) < Math.abs(binanceMove) * 0.5
  ) {
    lead = "BINANCE FIRST";
    reason = "Binance moved first; Hyperliquid has not matched the move yet.";
  }

  if (lead !== "NONE") {
    if (
      market.lastLead !== lead ||
      now - market.lastLeadTime > 10_000
    ) {
      market.sequenceCount++;
      market.lastLead = lead;
      market.lastLeadTime = now;
    }
  }

  const spreadA = market.binanceBid > 0 && market.hyperAsk > 0
    ? pct(market.binanceBid, market.hyperAsk)
    : 0;

  const spreadB = market.hyperBid > 0 && market.binanceAsk > 0
    ? pct(market.hyperBid, market.binanceAsk)
    : 0;

  const grossSpread = Math.max(spreadA, spreadB);

  const fees = CONFIG.ESTIMATED_FEE_RATE * 2 * 100;
  const slippage = CONFIG.ESTIMATED_SLIPPAGE_RATE * 2 * 100;

  const netSpread = grossSpread - fees - slippage;

  const availableA = Math.min(
    depthUsd(market.binanceBid, market.binanceBidQty),
    depthUsd(market.hyperAsk, market.hyperAskQty)
  );

  const availableB = Math.min(
    depthUsd(market.hyperBid, market.hyperBidQty),
    depthUsd(market.binanceAsk, market.binanceAskQty)
  );

  const availableDepth = Math.max(availableA, availableB);

  const netProfit = 100 * netSpread / 100;

  market.spread = grossSpread;
  market.netProfit = netProfit;

  let signal = "WAIT";

  if (
    lead !== "NONE" &&
    grossSpread >= CONFIG.MIN_SPREAD_PCT &&
    netSpread > 0 &&
    availableDepth >= CONFIG.DEPTH_USD &&
    netProfit >= CONFIG.MIN_NET_PROFIT_USD
  ) {
    signal = "POTENTIAL OPPORTUNITY";
  } else if (lead !== "NONE") {
    signal = "POTENTIAL LEAD";
  }

  market.lead = lead;
  market.lastSignal = signal;
  market.reason = reason;
  market.binanceMove = binanceMove;
  market.hyperMove = hyperMove;
  market.netSpread = netSpread;
  market.availableDepth = availableDepth;

  renderMarkets();
}

function setStatus(message) {
  const element = $("status");
  if (element) element.textContent = message;
}

function renderMarkets() {
  const tbody = $("marketTable");
  if (!tbody) return;

  const markets = [...state.markets.values()];

  const signals = markets.filter(
    x => x.lastSignal === "POTENTIAL OPPORTUNITY"
  );

  const leads = markets.filter(
    x => x.lead !== "NONE"
  );

  if ($("marketCount")) {
    $("marketCount").textContent = markets.length;
  }

  if ($("signalCount")) {
    $("signalCount").textContent = signals.length;
  }

  if ($("leadCount")) {
    $("leadCount").textContent = leads.length;
  }

  tbody.innerHTML = markets
    .sort((a, b) => b.netProfit - a.netProfit)
    .map(market => `
      <tr>
        <td>${market.symbol}/USDT</td>
        <td>${market.binanceMove?.toFixed(3) || "0.000"}%</td>
        <td>${market.hyperMove?.toFixed(3) || "0.000"}%</td>
        <td>${market.lead}</td>
        <td>${market.spread.toFixed(3)}%</td>
        <td>${market.netSpread?.toFixed(3) || "0.000"}%</td>
        <td>$${market.netProfit.toFixed(3)}</td>
        <td>$${(market.availableDepth || 0).toFixed(2)}</td>
        <td>${market.lastSignal}</td>
      </tr>
    `)
    .join("");
}

async function startScanner() {
  if (state.running) return;

  state.running = true;

  try {
    const symbols = await loadMarkets();

    await Promise.all([
      loadBinanceBooks(symbols),
      loadHyperBooks(symbols)
    ]);

    connectBinance(symbols);
    connectHyperliquid(symbols);

    setStatus(`Monitoring ${symbols.length} markets`);
    state.lastUpdate = Date.now();

    setInterval(async () => {
      try {
        await Promise.all([
          loadBinanceBooks(symbols),
          loadHyperBooks(symbols)
        ]);

        for (const market of state.markets.values()) {
          evaluateMarket(market);
        }

        state.lastUpdate = Date.now();
      } catch (error) {
        console.error("Book refresh error:", error);
      }
    }, CONFIG.REFRESH_MS);

  } catch (error) {
    state.running = false;
    setStatus(`ERROR: ${error.message}`);
    console.error(error);
  }
}

document.addEventListener("DOMContentLoaded", () => {
  const startButton = $("startScanner");

  if (startButton) {
    startButton.addEventListener("click", startScanner);
  }

  startScanner();
});
