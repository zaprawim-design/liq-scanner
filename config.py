"""
Configuration for Bybit Liquidation Hunter.
Listens to live liquidation stream via WebSocket, alerts on cascades for contrarian entries.
"""
import os

# ---------- Telegram ----------
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = int(os.getenv("TELEGRAM_CHAT_ID", "0"))

# ---------- Pre-filter for subscribed symbols ----------
MIN_AGE_DAYS = int(os.getenv("MIN_AGE_DAYS", "90"))
MIN_VOLUME_USD_24H = float(os.getenv("MIN_VOLUME_USD_24H", "1500000"))  # $1.5M
SYMBOL_REFRESH_HOURS = int(os.getenv("SYMBOL_REFRESH_HOURS", "6"))

# ---------- Liquidation thresholds (USD in rolling window) ----------
LIQ_WINDOW_SEC = int(os.getenv("LIQ_WINDOW_SEC", "300"))           # 5 minutes
LIQ_1STAR_USD = float(os.getenv("LIQ_1STAR_USD", "400000"))        # $400K = 1 star
LIQ_2STAR_USD = float(os.getenv("LIQ_2STAR_USD", "800000"))        # $800K = 2 stars
LIQ_3STAR_USD = float(os.getenv("LIQ_3STAR_USD", "2000000"))       # $2.0M = 3 stars
MIN_STARS_TO_ALERT = int(os.getenv("MIN_STARS_TO_ALERT", "1"))

# BTC market-wide filter — DON'T LOWER THIS, it's your main protection
BTC_LIQ_THRESHOLD = float(os.getenv("BTC_LIQ_THRESHOLD", "5000000"))

# ---------- Alert cooldown per symbol+side ----------
COOLDOWN_MIN = int(os.getenv("COOLDOWN_MIN", "15"))

# ---------- Trade parameters — DON'T CHANGE without testing ----------
TARGET_PCT = float(os.getenv("TARGET_PCT", "1.0"))
STOPLOSS_PCT = float(os.getenv("STOPLOSS_PCT", "1.5"))
POSITION_TIMEOUT_MIN = int(os.getenv("POSITION_TIMEOUT_MIN", "30"))
POSITION_CHECK_INTERVAL_MIN = int(os.getenv("POSITION_CHECK_INTERVAL_MIN", "2"))
POSITIONS_FILE = os.getenv("POSITIONS_FILE", "liq_positions.json")

# ---------- Blacklist (giants excluded from tracking) ----------
BLACKLIST = {
    "BTC", "ETH", "XRP", "SOL", "BNB", "ADA", "DOGE", "TRX",
    "AVAX", "DOT", "LINK", "MATIC", "LTC", "BCH", "TON",
    "USDC", "USDT", "DAI", "TUSD", "FDUSD",
}
