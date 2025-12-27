const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const WebSocket = require("ws");
const axios = require("axios");
const cors = require("cors");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: "http://localhost:5173",
    methods: ["GET", "POST"],
  },
});

app.use(cors());
app.use(express.json());

let recentTrades = [];
const MAX_TRADES = 100;

const binanceWS = new WebSocket(
  "wss://stream.binance.com:9443/ws/btcusdt@trade"
);

binanceWS.on("message", (data) => {
  try {
    const trade = JSON.parse(data);
    const price = parseFloat(trade.p);
    const quantity = parseFloat(trade.q);
    const value = price * quantity;

    trade.valueUSD = value;

    recentTrades.push({
      time: new Date(trade.T).toLocaleTimeString(),
      price: price,
      volume: quantity,
      value: value,
    });

    if (recentTrades.length > MAX_TRADES) {
      recentTrades.shift();
    }

    io.emit("trade", {
      ...trade,
      isWhale: value > 500000,
    });

    if (value > 500000) {
      console.log(
        "WHALE ALERT: $" + value.toLocaleString() + " trade detected!"
      );
      io.emit("whaleAlert", {
        price: price,
        quantity: quantity,
        value: value,
        timestamp: new Date(trade.T).toLocaleTimeString(),
        side: trade.m ? "SELL" : "BUY",
      });
    }
  } catch (error) {
    console.error("Error processing trade:", error);
  }
});

binanceWS.on("error", (error) => {
  console.error("WebSocket error:", error);
});

app.get("/api/coin-info", async (req, res) => {
  try {
    const response = await axios.get(
      "https://api.coingecko.com/api/v3/coins/bitcoin",
      {
        params: {
          localization: false,
          tickers: false,
          market_data: true,
          community_data: false,
          developer_data: false,
          sparkline: false,
        },
      }
    );

    res.json({
      id: response.data.id,
      symbol: response.data.symbol,
      name: response.data.name,
      image: response.data.image.large,
      current_price: response.data.market_data.current_price.usd,
      market_cap: response.data.market_data.market_cap.usd,
      price_change_24h: response.data.market_data.price_change_24h,
    });
  } catch (error) {
    console.error("CoinGecko API error:", error);
    res.status(500).json({ error: "Failed to fetch coin data" });
  }
});

app.get("/api/recent-trades", (req, res) => {
  res.json(recentTrades.slice(-50));
});

io.on("connection", (socket) => {
  console.log("Client connected:", socket.id);
  socket.emit("initData", {
    message: "Connected to Whale Watcher",
    recentTrades: recentTrades.slice(-20),
  });

  socket.on("disconnect", () => {
    console.log("Client disconnected:", socket.id);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log("Server running on port " + PORT);
  console.log("Connected to Binance WebSocket");
});
