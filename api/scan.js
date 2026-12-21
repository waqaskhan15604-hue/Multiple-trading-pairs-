
const BASE_URL = "https://api.binance.com";
const FEE_RATE = 0.001; // 0.1% per trade
const MIN_PROFIT_USDT = 0.000001;
const MAX_RESULTS = 100;
const MAX_ROUTES = 500000;
const MAX_ORDERBOOK_CONCURRENCY = 20;

async function fetchJSON(url) {
  const response = await fetch(url);

  if (!response.ok) {
    throw new Error(`Binance HTTP ${response.status}: ${url}`);
  }

  return response.json();
}

function roundDown(value, precision) {
  const factor = 10 ** Math.min(precision, 15);
  return Math.floor((value + 1e-12) * factor) / factor;
}

function getRules(symbol) {
  const filters = symbol.filters || [];
  const lot = filters.find(f => f.filterType === "LOT_SIZE");
  const marketLot = filters.find(f => f.filterType === "MARKET_LOT_SIZE");
  const notional = filters.find(f =>
    f.filterType === "NOTIONAL" ||
    f.filterType === "MIN_NOTIONAL"
  );

  const step = Number(
    marketLot?.stepSize > 0 ? marketLot.stepSize : lot?.stepSize || 0.00000001
  );

  const minQty = Math.max(
    Number(lot?.minQty || 0),
    Number(marketLot?.minQty || 0)
  );

  return {
    step,
    precision: Math.max(0, Math.min(12, (String(step).split(".")[1] || "").length)),
    minQty,
    minNotional: Number(notional?.minNotional || 0)
  };
}

function buildMarketGraph(exchangeInfo) {
  const graph = new Map();

  for (const s of exchangeInfo.symbols) {
    if (
      s.status !== "TRADING" ||
      !s.isSpotTradingAllowed ||
      !s.baseAsset ||
      !s.quoteAsset
    ) continue;

    const rules = getRules(s);
    const market = {
      symbol: s.symbol,
      base: s.baseAsset,
      quote: s.quoteAsset,
      rules
    };

    if (!graph.has(s.quoteAsset)) graph.set(s.quoteAsset, []);
    if (!graph.has(s.baseAsset)) graph.set(s.baseAsset, []);

    // Spend quote asset to buy base asset.
    graph.get(s.quoteAsset).push({
      market,
      from: s.quoteAsset,
      to: s.baseAsset,
      side: "BUY"
    });

    // Sell base asset to receive quote asset.
    graph.get(s.baseAsset).push({
      market,
      from: s.baseAsset,
      to: s.quoteAsset,
      side: "SELL"
    });
  }

  return graph;
}

function discoverRoutes(graph, start = "USDT", minHops = 3, maxHops = 6) {
  const routes = [];
  const visitedAssets = new Set([start]);

  function walk(asset, path) {
    if (path.length >= maxHops) return;

    for (const edge of graph.get(asset) || []) {
      const nextLength = path.length + 1;

      if (edge.to === start) {
        if (nextLength >= minHops) {
          routes.push([...path, edge]);
        }
        continue;
      }

      if (nextLength >= maxHops || visitedAssets.has(edge.to)) {
        continue;
      }

      visitedAssets.add(edge.to);
      walk(edge.to, [...path, edge]);
      visitedAssets.delete(edge.to);

      if (routes.length >= MAX_ROUTES) return;
    }
  }

  walk(start, []);
  return routes;
}

function consumeBook(edge, book, amount) {
  const levels = edge.side === "BUY" ? book.asks : book.bids;

  if (!Array.isArray(levels) || !levels.length) return null;

  let remaining = amount;
  let received = 0;

  for (const level of levels) {
    const price = Number(level[0]);
    const quantity = Number(level[1]);

    if (!(price > 0) || !(quantity > 0)) continue;

    if (edge.side === "BUY") {
      const spend = Math.min(remaining, price * quantity);
      const bought = spend / price;

      received += bought;
      remaining -= spend;
    } else {
      const sold = Math.min(remaining, quantity);

      received += sold * price;
      remaining -= sold;
    }

    if (remaining <= 1e-12) break;
  }

  if (remaining > Math.max(1e-10, amount * 1e-8)) {
    return null;
  }

  if (edge.side === "BUY") {
    received = roundDown(
      received * (1 - FEE_RATE),
      edge.market.rules.precision
    );
  } else {
    received *= 1 - FEE_RATE;
  }

  if (!(received > 0)) return null;

  return received;
}

async function mapLimit(items, limit, callback) {
  const results = new Array(items.length);
  let next = 0;

  async function worker() {
    while (true) {
      const index = next++;
      if (index >= items.length) return;
      results[index] = await callback(items[index], index);
    }
  }

  await Promise.all(
    Array.from(
      { length: Math.min(limit, items.length) },
      () => worker()
    )
  );

  return results;
}

async function getOrderBooks(routes) {
  const symbols = [...new Set(
    routes.flatMap(route => route.map(edge => edge.market.symbol))
  )];

  const books = new Map();

  await mapLimit(symbols, MAX_ORDERBOOK_CONCURRENCY, async symbol => {
    try {
      const book = await fetchJSON(
        `${BASE_URL}/api/v3/depth?symbol=${symbol}&limit=100`
      );
      books.set(symbol, book);
    } catch {
      books.set(symbol, null);
    }
  });

  return books;
}

function simulateRoute(route, books, initialAmount) {
  let amount = initialAmount;
  const steps = [];

  for (const edge of route) {
    const book = books.get(edge.market.symbol);

    if (!book) return null;

    const input = amount;
    amount = consumeBook(edge, book, input);

    if (amount === null) return null;

    steps.push({
      pair: edge.market.symbol,
      side: edge.side,
      from: edge.from,
      to: edge.to,
      input,
      output: amount
    });
  }

  const profit = amount - initialAmount;
  const profitPercent = (profit / initialAmount) * 100;

  if (profit <= MIN_PROFIT_USDT) return null;

  return {
    route: route.map(e => e.market.symbol),
    steps,
    startingUSDT: initialAmount,
    finalUSDT: amount,
    netProfitUSDT: profit,
    netProfitPercent: profitPercent
  };
}

async function runScan() {
  const exchangeInfo = await fetchJSON(
    `${BASE_URL}/api/v3/exchangeInfo`
  );

  const graph = buildMarketGraph(exchangeInfo);
  const routes = discoverRoutes(graph);

  const books = await getOrderBooks(routes);

  const capital = Number(process.env.SCAN_CAPITAL || 100);

  const opportunities = [];

  for (const route of routes) {
    const result = simulateRoute(route, books, capital);

    if (result) opportunities.push(result);
  }

  opportunities.sort(
    (a, b) => b.netProfitUSDT - a.netProfitUSDT
  );

  return {
    success: true,
    exchange: "Binance Spot",
    strategy: "Multi-Pair Order Book Arbitrage",
    routeLengths: [3, 4, 5, 6],
    totalRoutesDiscovered: routes.length,
    scannedOrderBooks: books.size,
    initialCapitalUSDT: capital,
    profitableCount: opportunities.length,
    opportunities: opportunities.slice(0, MAX_RESULTS),
    timestamp: new Date().toISOString()
  };
}

module.exports = async (req, res) => {
  try {
    const result = await runScan();
    res.setHeader("Cache-Control", "no-store");
    res.status(200).json(result);
  } catch (error) {
    res.status(500).json({
      success: false,
      error: error.message
    });
  }
};
