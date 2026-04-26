import logging
import asyncio
import requests
import uuid
import time
from datetime import datetime
from telegram import (
    Update, 
    InlineQueryResultArticle, 
    InputTextMessageContent, 
    InlineKeyboardMarkup, 
    InlineKeyboardButton,
    ReplyKeyboardMarkup,
    KeyboardButton
)
from telegram.ext import (
    ApplicationBuilder, 
    InlineQueryHandler, 
    CommandHandler, 
    ContextTypes,
    MessageHandler,
    filters
)

# 1. SETUP LOGGING
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s', 
    level=logging.INFO
)
logger = logging.getLogger(__name__)

# --- CONFIGURATION ---
BOT_USERNAME = "RiverAiNews_bot"
TOKEN = ""

# Cache TTLs (seconds)
COIN_CACHE_TTL = 130              # Crypto prices: 2 minutes 10 seconds (to avoid rate limits while keeping data reasonably fresh)
FIAT_CACHE_TTL = 600              # Fiat rates: 10 minutes
PENDING_REQUEST_TIMEOUT = 30      # Abandon dedup after 30 seconds
API_TIMEOUT = 10                  # API request timeout

# TTL-BASED CACHE with timestamps
GLOBAL_CACHE = {
    "coins": {},      # {"BTC": {"data": {...}, "timestamp": <time>, "ttl": 120}}
    "fiat": {"USD": {"rate": 1.0, "timestamp": time.time(), "ttl": FIAT_CACHE_TTL}}
}

# Request deduplication
PENDING_REQUESTS = {}  # {"BTC-usd": <asyncio.Task>, ...}

# Circuit breaker
CIRCUIT_BREAKER = {
    "coingecko_failures": 0,
    "binance_failures": 0,
    "kucoin_failures": 0,
    "last_failure_time": {}
}

COINS = {
    "BTC": {"id": "bitcoin", "binance": "BTCUSDT", "name": "Bitcoin"},
    "ETH": {"id": "ethereum", "binance": "ETHUSDT", "name": "Ethereum"},
    "USDT": {"id": "tether", "binance": "USDTUSD", "name": "Tether"},
    "SOL": {"id": "solana", "binance": "SOLUSDT", "name": "Solana"},
    "BNB": {"id": "binancecoin", "binance": "BNBUSDT", "name": "BNB Coin"},
    "XRP": {"id": "ripple", "binance": "XRPUSDT", "name": "XRP"},
    "TON": {"id": "the-open-network", "binance": "TONUSDT", "name": "Toncoin"},
    "DOGE": {"id": "dogecoin", "binance": "DOGEUSDT", "name": "Dogecoin"},
    "ADA": {"id": "cardano", "binance": "ADAUSDT", "name": "Cardano"},
    "TRX": {"id": "tron", "binance": "TRXUSDT", "name": "TRON"},
    "AVAX": {"id": "avalanche-2", "binance": "AVAXUSDT", "name": "Avalanche"},
    "LINK": {"id": "chainlink", "binance": "LINKUSDT", "name": "Chainlink"},
    "DOT": {"id": "polkadot", "binance": "DOTUSDT", "name": "Polkadot"},
    "MATIC": {"id": "matic-network", "binance": "MATICUSDT", "name": "Polygon"},
    "LTC": {"id": "litecoin", "binance": "LTCUSDT", "name": "Litecoin"}
}

FIAT_CURRENCIES = ["USD", "EUR", "INR", "GBP", "AED", "JPY", "CAD", "AUD", "CHF", "CNY"]

# ============================================================================
# PHASE 1 & 2: CACHE MANAGEMENT + SMART FETCH FUNCTIONS
# ============================================================================

def is_cache_fresh(symbol: str, cache_type: str = "coins") -> bool:
    """Check if cache entry exists and TTL not expired"""
    if cache_type == "coins":
        if symbol not in GLOBAL_CACHE["coins"]:
            return False
        entry = GLOBAL_CACHE["coins"][symbol]
        age = time.time() - entry["timestamp"]
        return age < entry["ttl"]
    elif cache_type == "fiat":
        if symbol not in GLOBAL_CACHE["fiat"]:
            return False
        entry = GLOBAL_CACHE["fiat"][symbol]
        age = time.time() - entry["timestamp"]
        return age < entry["ttl"]
    return False

def get_cache_age(symbol: str, cache_type: str = "coins") -> float:
    """Return age of cache entry in seconds"""
    if cache_type == "coins" and symbol in GLOBAL_CACHE["coins"]:
        return time.time() - GLOBAL_CACHE["coins"][symbol]["timestamp"]
    elif cache_type == "fiat" and symbol in GLOBAL_CACHE["fiat"]:
        return time.time() - GLOBAL_CACHE["fiat"][symbol]["timestamp"]
    return float('inf')

def cache_set(symbol: str, data: dict, ttl: int = COIN_CACHE_TTL, cache_type: str = "coins"):
    """Store cache entry with timestamp and TTL"""
    if cache_type == "coins":
        GLOBAL_CACHE["coins"][symbol] = {
            "data": data,
            "timestamp": time.time(),
            "ttl": ttl
        }
        logger.debug(f"[CACHE] Set {symbol} (TTL: {ttl}s)")
    elif cache_type == "fiat":
        GLOBAL_CACHE["fiat"][symbol] = {
            "rate": data,
            "timestamp": time.time(),
            "ttl": ttl
        }

def cache_get(symbol: str, cache_type: str = "coins") -> dict | None:
    """Retrieve cache entry if fresh"""
    if is_cache_fresh(symbol, cache_type):
        if cache_type == "coins":
            return GLOBAL_CACHE["coins"][symbol]["data"]
        elif cache_type == "fiat":
            return GLOBAL_CACHE["fiat"][symbol]["rate"]
    return None


# API FETCHING - ALL SOURCES WITH FALLBACK STRATEGY


FEAR_GREED_API = "https://api.alternative.me/fng/"

async def fetch_market_pulse():
    """Fetches Fear & Greed Index and finds top movers from cached data"""
    try:
        # 1. Fetch Fear & Greed Index
        res = await asyncio.to_thread(requests.get, FEAR_GREED_API, timeout=5)
        fng_data = res.json()['data'][0]
        fng_val = fng_data['value']
        fng_alias = fng_data['value_classification']
        
        # 2. Analyze top movers from our GLOBAL_CACHE
        # We look at the coins we've already fetched
        coin_list = []
        for sym, entry in GLOBAL_CACHE["coins"].items():
            coin_list.append({
                "sym": sym,
                "change": entry["data"].get("change", 0)
            })
        
        # Sort by 24h change
        sorted_coins = sorted(coin_list, key=lambda x: x['change'], reverse=True)
        
        emoji = "😨" if int(fng_val) < 40 else "😐" if int(fng_val) < 60 else "🚀"
        
        text = (
            f"📊 <b>Market Pulse</b>\n\n"
            f"🌡 <b>Sentiment:</b> {fng_val}/100 ({fng_alias}) {emoji}\n"
            f"<i>The Fear & Greed Index helps gauge if the market is overbought or undersold.</i>\n\n"
            f"📈 <b>Top Gainer:</b> {sorted_coins[0]['sym']} ({sorted_coins[0]['change']:+.2f}%)\n"
            f"📉 <b>Top Loser:</b> {sorted_coins[-1]['sym']} ({sorted_coins[-1]['change']:+.2f}%)\n"
            f"───\n"
            f"💡 <i>Tip: Use @{BOT_USERNAME} in any chat to share live prices!</i>"
        )
        return text
    except Exception as e:
        logger.error(f"Error in market pulse: {e}")
        return "❌ Periodically update prices first to see market trends!"
    

async def fetch_global_stats():
    """Fetches global crypto market data (Market Cap, Dominance, etc.)"""
    try:
        url = "https://api.coingecko.com/api/v3/global"
        res = await asyncio.to_thread(requests.get, url, timeout=5)
        data = res.json()["data"]
        
        total_cap = data["total_market_cap"]["usd"]
        btc_dom = data["market_cap_percentage"]["btc"]
        eth_dom = data["market_cap_percentage"]["eth"]
        active_coins = data["active_cryptocurrencies"]
        
        text = (
            "🌍 <b>Global Market Overview</b>\n\n"
            f"💰 <b>Total Market Cap:</b> <code>${total_cap/1e12:.2f} Trillion</code>\n"
            f"₿ <b>BTC Dominance:</b> <code>{btc_dom:.1f}%</code>\n"
            f"Ξ <b>ETH Dominance:</b> <code>{eth_dom:.1f}%</code>\n"
            f"🪙 <b>Active Coins:</b> <code>{active_coins:,}</code>\n"
            "───\n"
            "<i>This shows the overall health of the entire crypto ecosystem.</i>"
        )
        return text
    except Exception as e:
        logger.error(f"Global stats error: {e}")
        return "❌ Unable to fetch global stats right now."

def fetch_from_coingecko(coin_id: str, currency: str = "usd") -> dict | None:
    """Fetch from CoinGecko - Most comprehensive data"""
    try:
        url = f"https://api.coingecko.com/api/v3/coins/markets?vs_currency={currency}&ids={coin_id}&order=market_cap_desc&sparkline=false"
        res = requests.get(url, timeout=API_TIMEOUT)
        res.raise_for_status()
        data = res.json()
        if data:
            logger.info(f"[API] CoinGecko SUCCESS: {coin_id}")
            return {
                "source": "CoinGecko",
                "price": data[0]["current_price"],
                "change": data[0]["price_change_percentage_24h"] or 0,
                "market_cap": data[0]["market_cap"],
                "market_cap_rank": data[0]["market_cap_rank"],
                "high_24h": data[0]["high_24h"],
                "low_24h": data[0]["low_24h"],
                "volume": data[0]["total_volume"],
                "circulating_supply": data[0]["circulating_supply"],
                "total_supply": data[0]["total_supply"],
                "max_supply": data[0]["max_supply"],
                "ath": data[0]["ath"],
                "ath_change": data[0]["ath_change_percentage"],
                "atl": data[0]["atl"],
                "atl_change": data[0]["atl_change_percentage"],
                "fdv": data[0]["fully_diluted_valuation"],
                "last_updated": data[0]["last_updated"],
                "image": data[0]["image"]
            }
    except requests.Timeout:
        logger.warning(f"[API] CoinGecko TIMEOUT for {coin_id}")
        CIRCUIT_BREAKER["coingecko_failures"] += 1
    except Exception as e:
        logger.error(f"[API] CoinGecko ERROR for {coin_id}: {e}")
        CIRCUIT_BREAKER["coingecko_failures"] += 1
    return None

def fetch_from_binance(binance_symbol: str) -> dict | None:
    """Fetch from Binance - Fast price data"""
    try:
        url = f"https://api.binance.com/api/v3/ticker/24hr?symbol={binance_symbol}"
        res = requests.get(url, timeout=API_TIMEOUT)
        res.raise_for_status()
        data = res.json()
        logger.info(f"[API] Binance SUCCESS: {binance_symbol}")
        return {
            "source": "Binance",
            "price": float(data["lastPrice"]),
            "change": float(data["priceChangePercent"]),
            "high_24h": float(data["highPrice"]),
            "low_24h": float(data["lowPrice"]),
            "volume": float(data["quoteVolume"]),
            "bid": float(data["bidPrice"]),
            "ask": float(data["askPrice"])
        }
    except requests.Timeout:
        logger.warning(f"[API] Binance TIMEOUT for {binance_symbol}")
        CIRCUIT_BREAKER["binance_failures"] += 1
    except Exception as e:
        logger.error(f"[API] Binance ERROR for {binance_symbol}: {e}")
        CIRCUIT_BREAKER["binance_failures"] += 1
    return None

def fetch_from_kucoin(kucoin_symbol: str) -> dict | None:
    """Fetch from KuCoin - Alternative exchange"""
    try:
        url = f"https://api.kucoin.com/api/v1/market/stats?symbol={kucoin_symbol}"
        res = requests.get(url, timeout=API_TIMEOUT)
        res.raise_for_status()
        data = res.json()["data"]
        logger.info(f"[API] KuCoin SUCCESS: {kucoin_symbol}")
        return {
            "source": "KuCoin",
            "price": float(data["last"]),
            "change": float(data["changeRate"]) * 100,
            "high_24h": float(data["high"]),
            "low_24h": float(data["low"]),
            "volume": float(data["volValue"]),
            "buy": float(data["buy"]),
            "sell": float(data["sell"])
        }
    except requests.Timeout:
        logger.warning(f"[API] KuCoin TIMEOUT for {kucoin_symbol}")
        CIRCUIT_BREAKER["kucoin_failures"] += 1
    except Exception as e:
        logger.error(f"[API] KuCoin ERROR for {kucoin_symbol}: {e}")
        CIRCUIT_BREAKER["kucoin_failures"] += 1
    return None

def fetch_coin_data_with_fallback(symbol: str) -> dict | None:
    """
    Smart fetch with fallback chain:
    CoinGecko (best data) → Binance (fast) → KuCoin (alternative)
    """
    if symbol not in COINS:
        logger.warning(f"[FETCH] Unknown symbol: {symbol}")
        return None
    
    coin_info = COINS[symbol]
    
    # Try CoinGecko first
    data = fetch_from_coingecko(coin_info["id"])
    if data:
        return data
    
    # Try Binance
    data = fetch_from_binance(coin_info["binance"])
    if data:
        return data
    
    # Try KuCoin
    kucoin_symbol = f"{symbol}-USDT" if symbol != "USDT" else "USDT-USDT"
    data = fetch_from_kucoin(kucoin_symbol)
    if data:
        return data
    
    logger.error(f"[FETCH] ALL APIs FAILED for {symbol}")
    return None


# PHASE 2: SMART GET-OR-FETCH WITH DEDUPLICATION


async def get_or_fetch_coin(symbol: str) -> dict | None:
    """
    Smart fetch with caching and deduplication:
    1. Check cache → if fresh, return
    2. Check pending requests → if exists, await
    3. Fetch from API → cache and return
    """
    
    # Step 1: Check cache
    cached = cache_get(symbol, "coins")
    if cached:
        age = get_cache_age(symbol, "coins")
        logger.info(f"[GET-OR-FETCH] Cache HIT for {symbol} (age: {age:.1f}s)")
        return cached
    
    # Step 2: Check pending requests (deduplication)
    key = f"{symbol}-usd"
    if key in PENDING_REQUESTS:
        logger.info(f"[GET-OR-FETCH] Dedup: Awaiting pending request for {symbol}")
        try:
            return await asyncio.wait_for(PENDING_REQUESTS[key], timeout=PENDING_REQUEST_TIMEOUT)
        except asyncio.TimeoutError:
            logger.warning(f"[GET-OR-FETCH] Pending request timeout for {symbol}")
            del PENDING_REQUESTS[key]
    
    # Step 3: Fetch from API
    logger.info(f"[GET-OR-FETCH] Cache MISS for {symbol}, fetching from API...")
    
    async def fetch_task():
        data = await asyncio.to_thread(fetch_coin_data_with_fallback, symbol)
        if data:
            cache_set(symbol, data, ttl=COIN_CACHE_TTL, cache_type="coins")
            logger.info(f"[GET-OR-FETCH] Fetched and cached {symbol} from {data.get('source', 'Unknown')}")
            return data
        return None
    
    task = asyncio.create_task(fetch_task())
    PENDING_REQUESTS[key] = task
    
    try:
        result = await asyncio.wait_for(task, timeout=PENDING_REQUEST_TIMEOUT)
        del PENDING_REQUESTS[key]
        return result
    except asyncio.TimeoutError:
        logger.error(f"[GET-OR-FETCH] Fetch timeout for {symbol}")
        del PENDING_REQUESTS[key]
        return None
    except Exception as e:
        logger.error(f"[GET-OR-FETCH] Error fetching {symbol}: {e}")
        if key in PENDING_REQUESTS:
            del PENDING_REQUESTS[key]
        return None

async def get_or_fetch_fiat_rates() -> dict | bool:
    """Fetch fiat rates if stale"""
    
    # Check if rates are fresh
    if all(is_cache_fresh(f, "fiat") for f in FIAT_CURRENCIES):
        logger.debug("[FIAT] All rates fresh from cache")
        return True
    
    try:
        logger.info("[FIAT] Fetching fresh rates from Frankfurter")
        url = f"https://api.frankfurter.dev/v1/latest?base=USD&symbols={','.join(FIAT_CURRENCIES)}"
        res = await asyncio.to_thread(requests.get, url, timeout=API_TIMEOUT)
        res.raise_for_status()
        rates = res.json().get("rates", {})
        
        for f_code, rate in rates.items():
            cache_set(f_code, rate, ttl=FIAT_CACHE_TTL, cache_type="fiat")
        
        logger.info(f"[FIAT] Updated {len(rates)} fiat rates")
        return True
    except Exception as e:
        logger.error(f"[FIAT] Error fetching rates: {e}")
        return False


# PHASE 3 & 6: MESSAGE FORMATTING HELPERS


def format_coin_message(coin_data: dict, symbol: str) -> str:
    """Format detailed coin message with professional HTML"""
    
    price = coin_data.get("price", 0)
    change = coin_data.get("change", 0)
    arrow = "📈" if change >= 0 else "📉"
    
    # Build message based on available data
    lines = [f"💹 <b>{COINS[symbol]['name']} ({symbol})</b>\n"]
    
    # Price & Change
    lines.append(f"💰 <b>Price:</b> <code>${price:,.2f}</code>")
    lines.append(f"{arrow} <b>24h Change:</b> <code>{change:+.2f}%</code>\n")
    
    # Market metrics (if available from CoinGecko)
    if "market_cap" in coin_data and coin_data["market_cap"]:
        market_cap = coin_data["market_cap"]
        rank = coin_data.get("market_cap_rank", "N/A")
        lines.append(f"🏆 <b>Rank:</b> <code>#{rank}</code> | 💵 <b>Market Cap:</b> <code>${market_cap/1e9:.2f}B</code>")
    
    # High/Low
    if "high_24h" in coin_data:
        high = coin_data["high_24h"]
        low = coin_data["low_24h"]
        lines.append(f"⬆️ <b>24h High:</b> <code>${high:,.2f}</code> | ⬇️ <b>24h Low:</b> <code>${low:,.2f}</code>")
    
    # Volume
    if "volume" in coin_data and coin_data["volume"]:
        volume = coin_data["volume"]
        lines.append(f"📊 <b>24h Volume:</b> <code>${volume/1e9:.2f}B</code>")
    
    # Supply info (if available)
    if "circulating_supply" in coin_data:
        circ = coin_data.get("circulating_supply", 0)
        total = coin_data.get("total_supply", 0)
        max_s = coin_data.get("max_supply")
        
        if circ and total:
            lines.append(f"🔄 <b>Supply:</b> <code>{circ/1e6:.2f}M</code> / <code>{total/1e6:.2f}M</code>")
    
    # ATH/ATL (if available)
    if "ath" in coin_data and coin_data["ath"]:
        ath = coin_data["ath"]
        ath_change = coin_data.get("ath_change", 0)
        atl = coin_data.get("atl", 0)
        atl_change = coin_data.get("atl_change", 0)
        
        lines.append(f"🎯 <b>ATH:</b> <code>${ath:,.2f}</code> <i>({ath_change:+.1f}%)</i> | 📉 <b>ATL:</b> <code>${atl:,.2f}</code> <i>({atl_change:+.1f}%)</i>")
    
    # FDV (if available)
    if "fdv" in coin_data and coin_data["fdv"]:
        fdv = coin_data["fdv"]
        lines.append(f"💎 <b>FDV:</b> <code>${fdv/1e9:.2f}B</code>")
    
    # Source & timestamp
    source = coin_data.get("source", "Unknown")
    if "last_updated" in coin_data:
        try:
            updated = datetime.fromisoformat(coin_data["last_updated"].replace("Z", "+00:00"))
            age = (datetime.now(updated.tzinfo) - updated).total_seconds()
            age_str = f"{int(age)}s" if age < 60 else f"{int(age/60)}m" if age < 3600 else f"{int(age/3600)}h"
        except:
            age_str = "unknown"
    else:
        age_str = "unknown"
    
    lines.append(f"\n📡 <i>Source: {source} | Updated: {age_str} ago</i>")
    
    return "\n".join(lines)

def format_conversion_message(amount: float, src: str, tgt: str, result: float, rate: float) -> str:
    """Format conversion result with calculation"""
    
    is_fiat_target = tgt in FIAT_CURRENCIES
    prec = 2 if is_fiat_target else 6
    
    return f"""✅ <b>Conversion Result</b>

<b>Input:</b> <code>{amount:,.2f} {src}</code>
<b>Output:</b> <code>{result:,.{prec}f} {tgt}</code>
<b>Rate:</b> <code>1 {src} = {rate:,.{prec}f} {tgt}</code>

📡 <i>Data from CoinGecko / Frankfurter</i>"""

def get_stale_cache_message(age_minutes: float) -> str:
    """Return warning message for stale cache"""
    return f"⚠️ <i>Data is {int(age_minutes)} minutes old</i>"


# PHASE 3: INLINE QUERY HANDLER (FIXED)


async def inline_query(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle inline queries with smart cache + fallback"""
    
    query = update.inline_query.query.upper().strip()
    if not query:
        return
    
    parts = query.split()
    results = []
    
    # Keyboard button to use bot privately
    private_btn = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔒 Use Bot Privately", url=f"https://t.me/{BOT_USERNAME}")]
    ])
    
    logger.info(f"[INLINE] Query: {query}")
    
    try:
        # ===== SCENARIO 1: PRICE CHECK (1 part) =====
        if len(parts) == 1:
            symbol = parts[0]
            
            if symbol not in COINS:
                logger.warning(f"[INLINE] Unknown symbol: {symbol}")
                return
            
            # Smart fetch (cache or API)
            coin_data = await get_or_fetch_coin(symbol)
            
            if coin_data:
                # Check if data is stale
                age = get_cache_age(symbol, "coins")
                message = format_coin_message(coin_data, symbol)
                
                if age > 300:  # Older than 5 minutes
                    message += f"\n\n{get_stale_cache_message(age/60)}"
                
                results.append(InlineQueryResultArticle(
                    id=str(uuid.uuid4()),
                    title=f"{symbol} Price & Insights",
                    description=f"${coin_data['price']:,.2f} | {coin_data['change']:+.2f}%",
                    input_message_content=InputTextMessageContent(message, parse_mode="HTML"),
                    reply_markup=private_btn,
                    thumbnail_url=coin_data.get("image")
                ))
                logger.info(f"[INLINE] Price result for {symbol}")
            else:
                # Try to use stale cache as fallback
                stale = cache_get(symbol, "coins") if symbol in GLOBAL_CACHE["coins"] else None
                if stale:
                    age = get_cache_age(symbol, "coins")
                    message = format_coin_message(stale, symbol)
                    message += f"\n\n{get_stale_cache_message(age/60)}"
                    
                    results.append(InlineQueryResultArticle(
                        id=str(uuid.uuid4()),
                        title=f"{symbol} (Cached Data)",
                        description=f"${stale['price']:,.2f} | Last update: {int(age/60)}m ago",
                        input_message_content=InputTextMessageContent(message, parse_mode="HTML"),
                        reply_markup=private_btn
                    ))
                    logger.info(f"[INLINE] Using stale cache for {symbol}")
                else:
                    logger.error(f"[INLINE] Failed to fetch {symbol} and no cache available")
        
        # ===== SCENARIO 2: CONVERSION (3 parts) =====
        elif len(parts) == 3:
            try:
                amount = float(parts[0])
                src = parts[1]
                tgt = parts[2]
                
                # Validate amount
                if amount <= 0 or amount > 1e10:
                    logger.warning(f"[INLINE] Invalid amount: {amount}")
                    return
                
                if src not in COINS:
                    logger.warning(f"[INLINE] Unknown source symbol: {src}")
                    return
                
                # Fetch source coin in parallel with fiat rates
                src_data, fiat_ok = await asyncio.gather(
                    get_or_fetch_coin(src),
                    get_or_fetch_fiat_rates(),
                    return_exceptions=True
                )
                
                if isinstance(src_data, Exception) or not src_data:
                    logger.error(f"[INLINE] Failed to fetch {src}")
                    return
                
                src_usd = src_data["price"]
                result_val = 0.0
                rate = 0.0
                
                # To Fiat
                if tgt in FIAT_CURRENCIES and tgt in GLOBAL_CACHE["fiat"]:
                    tgt_rate = GLOBAL_CACHE["fiat"][tgt].get("rate", 1.0)
                    rate = src_usd * tgt_rate
                    result_val = amount * rate
                    
                    message = format_conversion_message(amount, src, tgt, result_val, rate)
                    results.append(InlineQueryResultArticle(
                        id=str(uuid.uuid4()),
                        title=f"Convert {amount} {src} → {tgt}",
                        description=f"{result_val:,.2f} {tgt}",
                        input_message_content=InputTextMessageContent(message, parse_mode="HTML"),
                        reply_markup=private_btn
                    ))
                    logger.info(f"[INLINE] Conversion {src} → {tgt} (Fiat)")
                
                # To Crypto
                elif tgt in COINS:
                    tgt_data = await get_or_fetch_coin(tgt)
                    if tgt_data:
                        tgt_usd = tgt_data["price"]
                        rate = src_usd / tgt_usd
                        result_val = amount * rate
                        
                        message = format_conversion_message(amount, src, tgt, result_val, rate)
                        results.append(InlineQueryResultArticle(
                            id=str(uuid.uuid4()),
                            title=f"Convert {amount} {src} → {tgt}",
                            description=f"{result_val:,.6f} {tgt}",
                            input_message_content=InputTextMessageContent(message, parse_mode="HTML"),
                            reply_markup=private_btn
                        ))
                        logger.info(f"[INLINE] Conversion {src} → {tgt} (Crypto)")
                    else:
                        logger.error(f"[INLINE] Failed to fetch target coin {tgt}")
                        return
                else:
                    logger.warning(f"[INLINE] Unknown target currency: {tgt}")
                    return
            
            except ValueError as e:
                logger.warning(f"[INLINE] Invalid conversion format: {e}")
                return
            except Exception as e:
                logger.error(f"[INLINE] Conversion error: {e}")
                return
    
    except Exception as e:
        logger.error(f"[INLINE] Unexpected error: {e}")
    
    await update.inline_query.answer(results, cache_time=30)


# PHASE 4: OPTIMIZED BACKGROUND JOB


async def optimized_cache_update_job(context: ContextTypes.DEFAULT_TYPE):
    """Background job: Update only STALE cache entries in PARALLEL"""
    
    logger.info("[BACKGROUND] Cache update job started")
    start_time = time.time()
    
    # Find stale coins
    stale_coins = [
        s for s in COINS 
        if not is_cache_fresh(s, "coins") or get_cache_age(s, "coins") > COIN_CACHE_TTL * 0.8
    ]
    
    if not stale_coins:
        logger.info("[BACKGROUND] All coins fresh, skipping update")
        return
    
    logger.info(f"[BACKGROUND] Found {len(stale_coins)} stale coins, fetching in parallel...")
    
    # Fetch all stale coins in parallel
    tasks = [get_or_fetch_coin(coin) for coin in stale_coins]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    
    # Count successes
    success_count = sum(1 for r in results if r and not isinstance(r, Exception))
    logger.info(f"[BACKGROUND] Updated {success_count}/{len(stale_coins)} coins")
    
    # Update fiat rates
    logger.info("[BACKGROUND] Updating fiat rates...")
    try:
        await get_or_fetch_fiat_rates()
        logger.info("[BACKGROUND] Fiat rates updated")
    except Exception as e:
        logger.error(f"[BACKGROUND] Fiat update error: {e}")
    
    elapsed = time.time() - start_time
    logger.info(f"[BACKGROUND] Job completed in {elapsed:.2f}s")

# START COMMAND


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Send welcome message"""
    # Main Menu Buttons
    name = update.effective_user.first_name 
    keyboard = [
        [KeyboardButton("💰 Live Prices"), KeyboardButton("📊 Market Pulse")],
        [KeyboardButton("🌍 Global Stats"), KeyboardButton("❓ How to use")],
    ]
    reply_markup = ReplyKeyboardMarkup(keyboard, resize_keyboard=True)
    text = (
        f"Hey {name}! ✦ ✧ <b>WELCOME  TO  CRYPTO INSIGHTS</b> ✧ ✦\n"
        "✫───✧───✫───✧───✫\n\n"
        "✯ Your all-in-one companion for <b>Live Prices</b>, <b>Instant Conversions</b>, and <b>Market Sentiment</b>.\n\n"
        "✪ <b>HOW TO USE INLINE MODE:</b>\n"
        "<blockquote>You can use this bot in <b>any</b> chat or group without adding it! Just type my username followed by a coin or conversion:</blockquote>\n\n"
        "✮ <b>Examples:</b>\n"
        "• <code>@Cryptoconvertnewsbot BTC</code>\n"
        "• <code>@Cryptoconvertnewsbot 1.5 ETH EUR</code>\n\n"
        "✯────────────────✯\n"
        "✰ <i>What would you like to do today?</i>"
    )
    try:
        await context.bot.send_photo(
            chat_id=update.effective_chat.id,
            photo="AgACAgUAAxkBAAMYae2iwq3gcKtxNThgdS93F605jpIAArsSaxuPaHFXDRmJ1q__x-YBAAMCAAN3AAM7BA",
            caption=text,
            reply_markup=reply_markup,
            parse_mode='HTML'
        )
    except Exception as e:
        logger.error(f"Error sending start photo: {e}")
        # Fallback to text message if the photo ID is invalid or expired
        #await update.message.reply_text(text, reply_markup=reply_markup, parse_mode='HTML')

async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Detailed Help Guide"""
    help_text = (
        "📖 <b>How to use @{BOT_USERNAME}</b>\n\n"
        "This bot is primarily an <b>Inline Bot</b>, meaning you can use it in <i>any</i> chat without adding it there!\n\n"
        "⚡ <b>Commands:</b>\n"
        "• Type <code>@{BOT_USERNAME} BTC</code> to see price & stats.\n"
        "• Type <code>@{BOT_USERNAME} 1.5 ETH USD</code> to convert to cash.\n"
        "• Type <code>@{BOT_USERNAME} 500 DOGE BTC</code> to compare coins.\n\n"
        "<b>Private Chat Features:</b>\n"
        "• 📊 <b>Market Pulse:</b> Check the Fear & Greed index.\n"
        "• 💰 <b>Live Prices:</b> Get a snapshot of the top 15 coins."
        "• 🌍 <b>Global Stats:</b> See total market cap, BTC dominance, and more.\n\n"
    ).format(BOT_USERNAME=BOT_USERNAME)
    
    await update.message.reply_text(help_text, parse_mode="HTML")

async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handles the Main Menu Button Clicks"""
    text = update.message.text

    if text == "💰 Live Prices":
        # Quick summary of top 5
        summary = "💰 <b>Current Prices (USD)</b>\n\n"
        for sym in ["BTC", "ETH", "SOL", "TON", "BNB"]:
            data = await get_or_fetch_coin(sym)
            if data:
                summary += f"• <b>{sym}:</b> <code>${data['price']:,.2f}</code> ({data['change']:+.2f}%)\n"
        await update.message.reply_text(summary, parse_mode="HTML")

    elif text == "📊 Market Pulse":
        pulse_text = await fetch_market_pulse()
        await update.message.reply_text(pulse_text, parse_mode="HTML")
    
    elif text == "🌍 Global Stats":
        global_text = await fetch_global_stats()
        await update.message.reply_text(global_text, parse_mode="HTML")

    elif text == "❓ How to use":
        await help_command(update, context)
        
    elif text == "🔄 Refresh Data":
        await update.message.reply_text("🔄 <i>Updating cache for all coins...</i>", parse_mode="HTML")
        await optimized_cache_update_job(context)
        await update.message.reply_text("✅ All data refreshed!")

# MAIN: APPLICATION SETUP


if __name__ == '__main__':
    app = ApplicationBuilder().token(TOKEN).build()
    
    # Add handlers
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_command)) # Add this
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message))
    app.add_handler(InlineQueryHandler(inline_query))
    
   
    app.job_queue.run_repeating(
        optimized_cache_update_job, 
        interval=300,      # 5 minutes
        first=2            
    )
    
    logger.info("="*80)
    logger.info("🚀 Cryptocurrency Inline Bot Started")
    logger.info("="*80)
    logger.info(f"✅ Cache TTL - Coins: {COIN_CACHE_TTL}s | Fiat: {FIAT_CACHE_TTL}s")
    logger.info(f"✅ API Timeout: {API_TIMEOUT}s | Request Dedup Timeout: {PENDING_REQUEST_TIMEOUT}s")
    logger.info(f"✅ Background Job: Every 300s (only refreshes stale entries)")
    logger.info(f"✅ Supported coins: {', '.join(COINS.keys())}")
    logger.info("="*80)
    
    app.run_polling()
