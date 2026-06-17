"""
kafka_config.py #Cấu hình 
Kafka connection configuration và topic definitions
"""
import os
from typing import Dict, Any, List
from pathlib import Path
from dotenv import load_dotenv

# Tìm file .env ở thư mục gốc của dự án (Project Root)
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

# ─────────────────────────────────────────────
# Kafka Broker Settings
# ─────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# ─────────────────────────────────────────────
# Topic Definitions
# ─────────────────────────────────────────────
# kiểu Medallion Architecture (Bronze → Silver → Gold)
TOPICS = {
    "raw_ticks":        "raw-crypto-ticks",        # WebSocket tick data (real-time)    dữ liệu real-time
    "raw_ohlcv":        "raw-ohlcv",               # 1-min OHLCV candles    dữ liệu candle
    "raw_orderbook":    "raw-orderbook",            # Order book snapshots
    "alert_events":     "alert-events",             # Alert trigger events
}

# Supported trading pairs
_raw_symbols = os.getenv("ACTIVE_SYMBOLS", "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT,XRPUSDT")
SUPPORTED_SYMBOLS: List[str] = [s.strip().upper() for s in _raw_symbols.split(",") if s.strip()]

# ─────────────────────────────────────────────
# Producer Configuration
# ─────────────────────────────────────────────
PRODUCER_CONFIG: Dict[str, Any] = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "client.id":         "binance-producer",
    # Keep a minimal set of keys compatible with librdkafka / confluent-kafka
    # Avoid Java-client-only keys like `buffer.memory`, `batch.size`, `linger.ms`.
    "compression.type":  "snappy",
    "enable.idempotence": True,
}

# ─────────────────────────────────────────────
# Binance API Settings
# ─────────────────────────────────────────────
BINANCE_WS_BASE_URL:   str = "wss://stream.binance.com:9443/ws"
BINANCE_REST_BASE_URL: str = "https://api.binance.com"

# Private API: Dùng để:
# Đặt lệnh (buy/sell)
# Xem tài khoản
# Xem số dư
BINANCE_API_KEY:       str = os.getenv("BINANCE_API_KEY", "")
BINANCE_API_SECRET:    str = os.getenv("BINANCE_API_SECRET", "")

# REST API endpoints
BINANCE_REST_ENDPOINTS = {
    "klines":        "/api/v3/klines",
    "exchange_info": "/api/v3/exchangeInfo",
    "order_book":    "/api/v3/depth",
    "ticker_24h":    "/api/v3/ticker/24hr",
}

# Reconnect settings
WS_RECONNECT_INITIAL_DELAY: float = 1.0   # seconds
WS_RECONNECT_MAX_DELAY:     float = 60.0  # seconds
WS_RECONNECT_MULTIPLIER:    float = 2.0
WS_PING_INTERVAL:           int   = 20    # seconds
WS_PING_TIMEOUT:            int   = 10    # seconds

# REST rate-limit guard
REST_REQUEST_DELAY_MS: float = 100        # ms between REST requests
REST_MAX_LIMIT:        int   = 1000       # max rows per REST klines call
