
const BASE = "https://api.binance.com";

const FEE = 0.001;
const MIN_HOPS = 3;
const MAX_HOPS = 6;

const MAX_DISCOVERED_ROUTES = 250000;
const MAX_CANDIDATES = 150;
const MAX_BOOK_SYMBOLS = 250;
const BOOK_LIMIT = 20;
const CONCURRENCY = 8;

async function getJSON(url) {
  const response = await fetch(url);

  if (!response.ok) {
    throw new Error(`Binance HTTP ${response.status}`);
  }

  return response.json();
}

function roundDown(value, step) {
  if (!(step > 0)) return value;
  return Math.floor((value + step * 1e-9) / step) * step;
}

function getRules(s) {
  const filters = s.filters || [];

  const lot = filters.find(f => f.filterType === "LOT_SIZE");
  const marketLot = filters.find(f => f.filterType === "MARKET_LOT_SIZE");
  const notional = filters.find(f =>
    f.filterType === "NOTIONAL" ||
    f.filterType === "MIN_NOTIONAL"
  );

  const step = Number(
    marketLot?.stepSize > 0
      ? marketLot.stepSize
      : lot?.stepSize || 0.00000001
  );

  return {
    step,
    minQty: Math.max(
      Number(lot?.minQty || 0),
      Number(marketLot?.minQty || 0)
    ),
    maxQty: Math.min(
      Number(lot?.maxQty || Infinity),
      Number(marketLot?.maxQty || Infinity)
    ),
    minNotional: Number(notional?.minNotional || 0)
  };
}

function buildGraph(info) {
  const graph = new Map();

  function add(asset, edge) {
    if (!graph.has(asset)) graph.set(asset, []);
    graph.get(asset).push(edge);
  }

  for (const s of info.symbols) {
    if (
      s.status !== "TRADING" ||
      !s.isSpotTradingAllowed ||
      !s.baseAsset ||
      !s.quoteAsset
    ) continue;

    const market = {
      symbol: s.symbol,
      base: s.baseAsset,
      quote: s.quoteAsset,
      rules: getRules(s)
    };

    add(s.quoteAsset, {
      market,
      from: s.quoteAsset,
      to: s.baseAsset,
      side: "BUY"
    });

    add(s.baseAsset, {
      market,
      from: s.baseAsset,
      to: s.quoteAsset,
      side: "SELL"
    });
  }

  return graph;
}

function discoverRoutes(graph, start = "USDT") {
  const routes = [];
  const visited = new Set([start]);
  let truncated = false;

  function walk(asset, path) {
    if (routes.length >= MAX_DISCOVERED_ROUTES) {
      truncated = true;
      return;
    }

    if (path.length >= MAX_HOPS) return;

    for (const edge of graph.get(asset) || []) {
      if (routes.length >= MAX_DISCOVERED_ROUTES) {
        truncated = true;
        return;
      }

      const nextLength = path.length + 1;

      if (edge.to === start) {
        if (nextLength >= MIN_HOPS) {
          routes.push([...path, edge]);
        }
        continue;
      }

      if (nextLength >= MAX_HOPS || visited.has(edge.to)) {
        continue;
      }

      visited.add(edge.to);
      walk(edge.to, [...path, edge]);
      visited.delete(edge.to);
    }
  }

  walk(start, []);

  return { routes, truncated };
}

function estimateRate(edge, tickers) {
  const t = tickers.get(edge.market.symbol);
  if (!t) return 0;

  const price = edge.side === "BUY"
    ? Number(t.askPrice)
    : Number(t.bidPrice);

  if (!(price > 0)) return 0;

  return edge.side === "BUY"
    ? (1 / price) * (1 - FEE)
    : price * (1 - FEE);
}

function rankRoutes(routes, tickers) {
  return routes.map(route => {
    let multiplier = 1;

    for (const edge of route) {
      const rate = estimateRate(edge, tickers);

      if (!rate) {
        multiplier = 0;
        break;
      }

      multiplier *= rate;
    }

    return { route, multiplier };
  })
  .filter(x => x.multiplier > 0)
  .sort((a, b) => b.multiplier - a.multiplier);
}

function selectCandidates(ranked) {
  const selected = [];
  const symbols = new Set();

  for (const item of ranked) {
    if (selected.length >= MAX_CANDIDATES) break;

    const routeSymbols = [
      ...new Set(item.route.map(e => e.market.symbol))
    ];

    const newSymbols = routeSymbols.filter(s => !symbols.has(s));

    if (symbols.size + newSymbols.length > MAX_BOOK_SYMBOLS) {
      continue;
    }

    selected.push(item);

    for (const s of newSymbols) {
      symbols.add(s);
    }
  }

  return {
    candidates: selected,
    symbols: [...symbols]
  };
}

async function mapLimit(items, limit, callback) {
  const results = new Array(items.length);
  let next = 0;

  async function worker() {
    while (true) {
      const i = next++;

      if (i >= items.length) return;

      try {
        results[i] = await callback(items[i]);
      } catch (error) {
        results[i] = null;
      }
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

async function loadBooks(symbols) {
  const books = new Map();

  await mapLimit(symbols, CONCURRENCY, async symbol => {
    const book = await getJSON(
      `${BASE}/api/v3/depth?symbol=${symbol}&limit=${BOOK_LIMIT}`
    );

    books.set(symbol, book);
  });

  return books;
}

function executeEdge(edge, book, amount) {
  const rules = edge.market.rules;
  let received = 0;
  let remaining = amount;
  let quoteUsed = 0;

  if (edge.side === "BUY") {
    for (const [p, q] of book.asks || []) {
      const price = Number(p);
      const available = Number(q);

      if (!(price > 0) || !(available > 0)) continue;

      const spend = Math.min(remaining, price * available);
      const quantity = spend / price;

      received += quantity;
      quoteUsed += spend;
      remaining -= spend;

      if (remaining <= 1e-10) break;
    }

    if (remaining > Math.max(1e-9, amount * 1e-8)) return null;

    received = roundDown(received, rules.step);

    if (
      received < rules.minQty ||
      received > rules.maxQty ||
      received * Number(book.asks[0][0]) < rules.minNotional
    ) return null;

    return received * (1 - FEE);
  }

  const quantity = roundDown(amount, rules.step);

  if (
    quantity < rules.minQty ||
    quantity > rules.maxQty
  ) return null;

  let sellRemaining = quantity;

  for (const [p, q] of book.bids || []) {
    const price = Number(p);
    const available = Number(q);

    if (!(price > 0) || !(available > 0)) continue;

    const sold = Math.min(sellRemaining, available);

    received += sold * price;
    sellRemaining -= sold;

    if (sellRemaining <= 1e-10) break;
  }

  if (sellRemaining > Math.max(1e-10, quantity * 1e-8)) {
    return null;
  }

  if (received < rules.minNotional) return null;

  return received * (1 - FEE);
}

function simulate(route, books, capital) {
  let amount = capital;
  const steps = [];

  for (const edge of route) {
    const book = books.get(edge.market.symbol);

    if (!book) return null;

    const input = amount;
    const output = executeEdge(edge, book, input);

    if (output === null || !(output > 0)) return null;

    steps.push({
      pair: edge.market.symbol,
      side: edge.side,
      input: Number(input.toFixed(10)),
      output: Number(output.toFixed(10))
    });

    amount = output;
  }

  const profit = amount - capital;

  return {
    route: route.map(e => e.market.symbol),
    steps,
    startingUSDT: capital,
    finalUSDT: amount,
    netProfitUSDT: profit,
    netProfitPercent: (profit / capital) * 100
  };
}

async function runScan(capital) {
  const [info, tickerData] = await Promise.all([
    getJSON(`${BASE}/api/v3/exchangeInfo`),
    getJSON(`${BASE}/api/v3/ticker/bookTicker`)
  ]);

  const graph = buildGraph(info);

  const tickers = new Map(
    tickerData.map(t => [t.symbol, t])
  );

  const discovered = discoverRoutes(graph);
  const ranked = rankRoutes(discovered.routes, tickers);
  const selection = selectCandidates(ranked);

  const books = await loadBooks(selection.symbols);

  const opportunities = [];
  let rejected = 0;

  for (const item of selection.candidates) {
    const result = simulate(item.route, books, capital);

    if (result && result.netProfitUSDT > 0) {
      opportunities.push(result);
    } else {
      rejected++;
    }
  }

  opportunities.sort(
    (a, b) => b.netProfitUSDT - a.netProfitUSDT
  );

  return {
    success: true,
    exchange: "Binance Spot",
    strategy: "Multi-Pair Order Book Arbitrage",
    initialCapitalUSDT: capital,
    feePerTradePercent: FEE * 100,
    minimumPairs: MIN_HOPS,
    maximumPairs: MAX_HOPS,
    totalRoutesDiscovered: discovered.routes.length,
    discoveryTruncated: discovered.truncated,
    candidateRoutesTested: selection.candidates.length,
    orderBooksLoaded: books.size,
    rejectedRoutes: rejected,
    profitableCount: opportunities.length,
    opportunities: opportunities.slice(0, 100),
    timestamp: new Date().toISOString()
  };
}

module.exports = async (req, res) => {
  res.setHeader("Cache-Control", "no-store");

  if (req.method !== "GET") {
    return res.status(405).json({
      success: false,
      error: "GET requests only"
    });
  }

  const capital = Number(req.query?.capital || 100);

  if (!Number.isFinite(capital) || capital <= 0 || capital > 100000) {
    return res.status(400).json({
      success: false,
      error: "Capital must be between 0 and 100000 USDT"
    });
  }

  try {
    const result = await runScan(capital);
    return res.status(200).json(result);
  } catch (error) {
    return res.status(500).json({
      success: false,
      error: error.message
    });
  }
};
