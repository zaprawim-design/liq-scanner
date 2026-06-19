"""
Bybit Liquidation Hunter — listens to live Bybit WebSocket liquidation stream.
When liquidations cascade past threshold for a symbol, alerts for CONTRARIAN entry:
  - Longs liquidated (price dumped) → LONG signal (expect bounce up)
  - Shorts liquidated (price pumped) → SHORT signal (expect drop)
"""
import asyncio
import json
import logging
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Optional

import aiohttp
from aiogram import Bot, Dispatcher, types, F
from aiogram.filters import Command
from aiogram.enums import ParseMode
from aiogram.client.default import DefaultBotProperties
from aiogram.utils.keyboard import InlineKeyboardBuilder

from config import (
    TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID,
    MIN_AGE_DAYS, MIN_VOLUME_USD_24H, SYMBOL_REFRESH_HOURS,
    LIQ_WINDOW_SEC, LIQ_1STAR_USD, LIQ_2STAR_USD, LIQ_3STAR_USD,
    MIN_STARS_TO_ALERT, BTC_LIQ_THRESHOLD, COOLDOWN_MIN,
    TARGET_PCT, STOPLOSS_PCT, POSITION_TIMEOUT_MIN, POSITION_CHECK_INTERVAL_MIN,
    POSITIONS_FILE, BLACKLIST,
)
from positions import PositionStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("liq")

BYBIT_REST = "https://api.bybit.com"
BYBIT_WS = "wss://stream.bybit.com/v5/public/linear"

# ---------- State ----------
# liq_data[symbol]["Buy"|"Sell"] = deque[(ts, usd_value)]
liq_data: dict = defaultdict(lambda: {"Buy": deque(), "Sell": deque()})
last_alert: dict[str, float] = {}        # f"{symbol}#{side}" -> ts
symbol_info: dict[str, dict] = {}        # symbol -> {volume_24h, age_days, price}
btc_liq: dict = {"Buy": deque(), "Sell": deque()}
total_events = 0  # counter for status
total_alerts = 0
ws_state = {"connected_since": None, "last_msg_ts": 0}

store = PositionStore(POSITIONS_FILE)


# ---------- REST helpers ----------

async def fetch_json(session, url, params=None):
    async with session.get(url, params=params, timeout=30) as r:
        r.raise_for_status()
        return await r.json()


async def fetch_symbol_universe(session) -> dict[str, dict]:
    """Returns dict {symbol: {volume_24h, age_days}} for filtered USDT perps."""
    out = {}
    instruments, cursor = [], ""
    while True:
        params = {"category": "linear", "limit": 1000}
        if cursor:
            params["cursor"] = cursor
        data = await fetch_json(session, f"{BYBIT_REST}/v5/market/instruments-info", params)
        result = data.get("result", {})
        instruments.extend(result.get("list", []))
        cursor = result.get("nextPageCursor", "")
        if not cursor:
            break

    ticker_data = await fetch_json(session, f"{BYBIT_REST}/v5/market/tickers", {"category": "linear"})
    tickers = {t["symbol"]: t for t in ticker_data.get("result", {}).get("list", [])}

    now_ms = int(time.time() * 1000)
    min_age_ms = MIN_AGE_DAYS * 86_400_000

    for inst in instruments:
        symbol = inst.get("symbol", "")
        if not symbol.endswith("USDT"):
            continue
        if inst.get("contractType") != "LinearPerpetual":
            continue
        if inst.get("status") != "Trading":
            continue
        base = symbol.replace("USDT", "")
        if base in BLACKLIST:
            continue
        launch_time = int(inst.get("launchTime", 0) or 0)
        if launch_time == 0 or (now_ms - launch_time) < min_age_ms:
            continue
        t = tickers.get(symbol)
        if not t:
            continue
        try:
            turnover = float(t.get("turnover24h", 0))
            price = float(t.get("lastPrice", 0))
        except (ValueError, TypeError):
            continue
        if turnover < MIN_VOLUME_USD_24H:
            continue
        out[symbol] = {
            "volume_24h": turnover,
            "age_days": (now_ms - launch_time) // 86_400_000,
            "price": price,
        }
    return out


async def get_current_price(session, symbol) -> Optional[float]:
    try:
        data = await fetch_json(
            session, f"{BYBIT_REST}/v5/market/tickers",
            {"category": "linear", "symbol": symbol},
        )
        return float(data["result"]["list"][0]["lastPrice"])
    except Exception:
        return None


# ---------- Liquidation processing ----------

def add_liquidation(symbol: str, side: str, usd_value: float) -> Optional[float]:
    """Add to rolling window, return total in window if threshold reached."""
    ts = time.time()
    cutoff = ts - LIQ_WINDOW_SEC

    if side not in ("Buy", "Sell"):
        return None

    if symbol == "BTCUSDT":
        buf = btc_liq[side]
    else:
        buf = liq_data[symbol][side]

    buf.append((ts, usd_value))
    while buf and buf[0][0] < cutoff:
        buf.popleft()

    return sum(v for _, v in buf)


def btc_same_side_total(side: str) -> float:
    return sum(v for _, v in btc_liq[side])


def make_keyboard(symbol: str):
    bybit_url = f"https://www.bybit.com/trade/usdt/{symbol}"
    builder = InlineKeyboardBuilder()
    builder.button(text="📱 Открыть в Bybit", url=bybit_url)
    builder.button(text="✅ Я в сделке", callback_data=f"in:{symbol}")
    builder.adjust(1)
    return builder.as_markup()


def compute_stars(total_usd: float) -> int:
    if total_usd >= LIQ_3STAR_USD:
        return 3
    if total_usd >= LIQ_2STAR_USD:
        return 2
    if total_usd >= LIQ_1STAR_USD:
        return 1
    return 0


async def send_liquidation_alert(bot: Bot, symbol: str, liq_side: str, total_usd: float, current_price: float):
    """
    liq_side semantics:
      "Buy"  = liquidation orders are BUYS → SHORT positions being closed → price PUMPED → we SHORT (expecting drop)
      "Sell" = liquidation orders are SELLS → LONG positions being closed → price DUMPED → we LONG (expecting bounce)
    """
    global total_alerts

    if liq_side == "Buy":
        our_side = "SHORT"
        side_emoji = "🔴"
        tp = current_price * (1 - TARGET_PCT / 100)
        sl = current_price * (1 + STOPLOSS_PCT / 100)
        explanation = "ликвидируются шорты → ожидаем откат вниз"
    else:
        our_side = "LONG"
        side_emoji = "🟢"
        tp = current_price * (1 + TARGET_PCT / 100)
        sl = current_price * (1 - STOPLOSS_PCT / 100)
        explanation = "ликвидируются лонги → ожидаем отскок вверх"

    info = symbol_info.get(symbol, {})
    base = symbol.replace("USDT", "")
    stars = compute_stars(total_usd)
    star_emoji = "⭐" * stars
    star_label = {1: "СЛАБЫЙ", 2: "ХОРОШИЙ", 3: "ПРЕМИУМ"}[stars]
    btc_same = btc_same_side_total(liq_side)

    text = (
        f"{side_emoji} <b>{our_side}</b> {star_emoji} <b>{star_label}</b> — <b>{base}</b>\n\n"
        f"💥 Каскад ликвидаций: <b>${total_usd:,.0f}</b>\n"
        f"   за последние <b>{LIQ_WINDOW_SEC // 60} мин</b>\n"
        f"   <i>{explanation}</i>\n\n"
        f"💵 Цена: <code>${current_price:.6g}</code>\n"
        f"📊 Объём 24ч: ${info.get('volume_24h', 0)/1e6:.0f}M\n"
        f"📅 Возраст: {info.get('age_days', 0)} дней\n"
        f"₿ BTC ликвид. same-side за 5мин: ${btc_same/1e6:.1f}M\n\n"
        f"🎯 <b>TP (+{TARGET_PCT}%):</b> <code>${tp:.6g}</code>\n"
        f"🛑 <b>SL (−{STOPLOSS_PCT}%):</b> <code>${sl:.6g}</code>\n"
        f"⏱ <b>Тайм-стоп:</b> {POSITION_TIMEOUT_MIN} мин\n\n"
        f"<i>Заходи быстро — каскады длятся секунды. Стоп обязателен.</i>"
    )

    try:
        await bot.send_message(TELEGRAM_CHAT_ID, text, reply_markup=make_keyboard(symbol),
                               disable_web_page_preview=True)
        total_alerts += 1
    except Exception as e:
        log.warning(f"alert send fail {symbol}: {e}")


async def handle_liquidation_event(bot: Bot, evt: dict):
    """Process a single liquidation data entry."""
    global total_events
    total_events += 1

    # Bybit v5 may use different field names; handle both
    symbol = evt.get("symbol") or evt.get("s")
    side = evt.get("side") or evt.get("S")
    price_raw = evt.get("price") or evt.get("p")
    size_raw = evt.get("size") or evt.get("v") or evt.get("qty")
    if not symbol or not side or price_raw is None or size_raw is None:
        return
    try:
        price = float(price_raw)
        size = float(size_raw)
    except (ValueError, TypeError):
        return
    if price <= 0 or size <= 0:
        return

    usd_value = price * size

    # Update rolling window
    total = add_liquidation(symbol, side, usd_value)
    if total is None:
        return

    # Don't alert on BTC (in blacklist, but BTC tracked separately for market filter)
    if symbol == "BTCUSDT":
        return

    # Skip unknown / unfiltered symbols
    if symbol not in symbol_info:
        return

    # Check threshold
    stars = compute_stars(total)
    if stars < MIN_STARS_TO_ALERT:
        return

    # Cooldown
    cd_key = f"{symbol}#{side}"
    if (time.time() - last_alert.get(cd_key, 0)) < COOLDOWN_MIN * 60:
        return

    # BTC same-side market filter
    if btc_same_side_total(side) >= BTC_LIQ_THRESHOLD:
        log.info(f"Skip {symbol} {side}: BTC market-wide event in progress")
        return

    last_alert[cd_key] = time.time()
    await send_liquidation_alert(bot, symbol, side, total, price)


# ---------- WebSocket ----------

async def ws_subscribe(ws, symbols: list[str]):
    """Subscribe to liquidation streams in batches."""
    batch_size = 10
    for i in range(0, len(symbols), batch_size):
        batch = symbols[i:i + batch_size]
        msg = {"op": "subscribe", "args": [f"liquidation.{s}" for s in batch]}
        await ws.send_str(json.dumps(msg))
        await asyncio.sleep(0.1)
    # Also subscribe to BTC for market filter
    if "BTCUSDT" not in symbols:
        await ws.send_str(json.dumps({"op": "subscribe", "args": ["liquidation.BTCUSDT"]}))
    log.info(f"Subscribed to {len(symbols)} symbols + BTC")


async def ws_ping_loop(ws):
    while not ws.closed:
        await asyncio.sleep(20)
        try:
            await ws.send_str(json.dumps({"op": "ping"}))
        except Exception:
            return


async def ws_runner(bot: Bot):
    """WebSocket main loop with reconnect."""
    while True:
        symbols = list(symbol_info.keys())
        if not symbols:
            log.warning("No symbols to subscribe to, waiting...")
            await asyncio.sleep(10)
            continue

        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(BYBIT_WS, heartbeat=30, timeout=30) as ws:
                    ws_state["connected_since"] = time.time()
                    log.info(f"WS connected to {BYBIT_WS}")
                    await ws_subscribe(ws, symbols)
                    ping_task = asyncio.create_task(ws_ping_loop(ws))

                    async for msg in ws:
                        ws_state["last_msg_ts"] = time.time()
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            try:
                                data = json.loads(msg.data)
                            except json.JSONDecodeError:
                                continue
                            topic = data.get("topic", "")
                            if topic.startswith("liquidation."):
                                payload = data.get("data")
                                if isinstance(payload, list):
                                    for evt in payload:
                                        await handle_liquidation_event(bot, evt)
                                elif isinstance(payload, dict):
                                    await handle_liquidation_event(bot, payload)
                        elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSED):
                            log.warning(f"WS closed/error: {msg}")
                            break

                    ping_task.cancel()
        except Exception as e:
            log.error(f"WS connection failed: {e}")

        ws_state["connected_since"] = None
        log.info("Reconnecting in 5s...")
        await asyncio.sleep(5)


# ---------- Symbol universe refresh ----------

async def symbol_refresh_loop():
    """Periodically refresh subscribed symbol universe."""
    while True:
        await asyncio.sleep(SYMBOL_REFRESH_HOURS * 3600)
        log.info("Refreshing symbol universe...")
        try:
            async with aiohttp.ClientSession() as session:
                new_info = await fetch_symbol_universe(session)
            added = set(new_info.keys()) - set(symbol_info.keys())
            removed = set(symbol_info.keys()) - set(new_info.keys())
            symbol_info.clear()
            symbol_info.update(new_info)
            log.info(f"Symbol refresh: {len(new_info)} total, +{len(added)} added, -{len(removed)} removed")
        except Exception as e:
            log.error(f"Symbol refresh failed: {e}")


# ---------- Position monitoring ----------

async def check_positions(bot: Bot):
    if not store.positions:
        return
    async with aiohttp.ClientSession() as session:
        now = time.time()
        for key, pos in list(store.positions.items()):
            age_min = (now - pos["opened_at"]) / 60
            if age_min < POSITION_TIMEOUT_MIN or pos.get("warned_timeout"):
                continue
            price = await get_current_price(session, pos["symbol"])
            if price is None:
                continue
            entry = pos["entry_price"]
            side = pos["side"]
            pnl_pct = ((price - entry) / entry * 100) if side == "LONG" else ((entry - price) / entry * 100)
            base = pos["symbol"].replace("USDT", "")
            try:
                await bot.send_message(
                    TELEGRAM_CHAT_ID,
                    f"⏰ <b>{base}</b> {side} висит {age_min:.0f} мин\n\n"
                    f"Вход: <code>${entry:.6g}</code>\n"
                    f"Сейчас: <code>${price:.6g}</code>\n"
                    f"P&L: <b>{pnl_pct:+.2f}%</b>\n\n"
                    f"<b>Тайм-стоп.</b> Рекомендую закрыть.\n"
                    f"<code>/remove {base} {side}</code>"
                )
                store.mark_warned(key)
            except Exception as e:
                log.warning(f"position warn {key}: {e}")


async def position_monitor_loop(bot: Bot):
    while True:
        await check_positions(bot)
        await asyncio.sleep(POSITION_CHECK_INTERVAL_MIN * 60)


# ---------- Bot commands ----------

dp = Dispatcher()


@dp.message(Command("start", "help"))
async def cmd_start(msg: types.Message):
    await msg.answer(
        "✅ <b>Bybit Liquidation Hunter</b>\n\n"
        "<b>Стратегия:</b> ловим каскады ликвидаций через WebSocket и заходим контр-трендом.\n"
        "  🟢 Ликвидируются лонги (цена дампнула) → LONG на отскок\n"
        "  🔴 Ликвидируются шорты (цена пампнула) → SHORT на откат\n\n"
        "<b>Команды:</b>\n"
        "/status — статус WS соединения и статистика\n"
        "/settings — фильтры и пороги\n"
        "/symbols — сколько монет отслеживается\n"
        "/add SYMBOL SIDE PRICE — записать сделку\n"
        "/positions — открытые позиции\n"
        "/remove SYMBOL [SIDE] — закрыть в трекере\n\n"
        "<b>Звёзды (по объёму ликвидаций за 5 мин):</b>\n"
        f"⭐ ≥ ${LIQ_1STAR_USD/1000:.0f}K\n"
        f"⭐⭐ ≥ ${LIQ_2STAR_USD/1000:.0f}K\n"
        f"⭐⭐⭐ ≥ ${LIQ_3STAR_USD/1e6:.1f}M\n\n"
        "<b>⚠️ Действовать быстро.</b> Каскады длятся секунды, "
        "если опоздал на минуту — пропусти, не догоняй."
    )


@dp.message(Command("status"))
async def cmd_status(msg: types.Message):
    if ws_state["connected_since"]:
        uptime_min = (time.time() - ws_state["connected_since"]) / 60
        last_msg_ago = time.time() - ws_state["last_msg_ts"] if ws_state["last_msg_ts"] else None
        ws_status = f"🟢 connected ({uptime_min:.0f} мин)"
        if last_msg_ago is not None:
            ws_status += f", последнее сообщение: {last_msg_ago:.0f}с назад"
    else:
        ws_status = "🔴 disconnected"

    await msg.answer(
        f"<b>Статус:</b>\n\n"
        f"WebSocket: {ws_status}\n"
        f"Отслеживается монет: <b>{len(symbol_info)}</b>\n"
        f"Получено событий: <b>{total_events:,}</b>\n"
        f"Отправлено алертов: <b>{total_alerts}</b>\n\n"
        f"<b>BTC ликвидации (5мин):</b>\n"
        f"  Buy (шорты): ${btc_same_side_total('Buy')/1e6:.2f}M\n"
        f"  Sell (лонги): ${btc_same_side_total('Sell')/1e6:.2f}M"
    )


@dp.message(Command("symbols"))
async def cmd_symbols(msg: types.Message):
    if not symbol_info:
        await msg.answer("Список монет пуст. Подожди обновления.")
        return
    sorted_syms = sorted(symbol_info.items(), key=lambda x: -x[1]["volume_24h"])
    top10 = sorted_syms[:10]
    lines = [f"<b>Отслеживается {len(symbol_info)} монет</b>",
             "Топ-10 по 24ч объёму:"]
    for sym, info in top10:
        base = sym.replace("USDT", "")
        lines.append(f"• {base}: ${info['volume_24h']/1e6:.0f}M ({info['age_days']}д)")
    await msg.answer("\n".join(lines))


@dp.message(Command("settings"))
async def cmd_settings(msg: types.Message):
    await msg.answer(
        f"<b>Фильтры:</b>\n"
        f"• Возраст ≥ <b>{MIN_AGE_DAYS} дней</b>\n"
        f"• Объём 24ч ≥ <b>${MIN_VOLUME_USD_24H/1e6:.0f}M</b>\n"
        f"• Обновление списка: каждые <b>{SYMBOL_REFRESH_HOURS}ч</b>\n\n"
        f"<b>Ликвидации (окно {LIQ_WINDOW_SEC}с):</b>\n"
        f"• ⭐ ≥ ${LIQ_1STAR_USD/1000:.0f}K\n"
        f"• ⭐⭐ ≥ ${LIQ_2STAR_USD/1000:.0f}K\n"
        f"• ⭐⭐⭐ ≥ ${LIQ_3STAR_USD/1e6:.1f}M\n"
        f"• Мин звёзд: <b>{MIN_STARS_TO_ALERT}</b>\n"
        f"• Кулдаун: <b>{COOLDOWN_MIN} мин</b>\n"
        f"• BTC market-wide skip: ≥ ${BTC_LIQ_THRESHOLD/1e6:.0f}M\n\n"
        f"<b>Сделка:</b>\n"
        f"• TP: +<b>{TARGET_PCT}%</b>\n"
        f"• SL: −<b>{STOPLOSS_PCT}%</b>\n"
        f"• Тайм-стоп: <b>{POSITION_TIMEOUT_MIN} мин</b>"
    )


@dp.message(Command("add"))
async def cmd_add(msg: types.Message):
    parts = (msg.text or "").split()
    if len(parts) != 4:
        await msg.answer("Использование: <code>/add SYMBOL SIDE PRICE</code>\nПример: <code>/add ARB SHORT 1.234</code>")
        return
    symbol, side = parts[1].upper(), parts[2].upper()
    if side not in ("LONG", "SHORT"):
        await msg.answer("❌ SIDE должен быть LONG или SHORT.")
        return
    try:
        price = float(parts[3])
    except ValueError:
        await msg.answer("❌ Цена должна быть числом.")
        return
    if store.add(symbol, side, price):
        base = symbol.replace("USDT", "")
        if side == "LONG":
            tp = price * (1 + TARGET_PCT / 100)
            sl = price * (1 - STOPLOSS_PCT / 100)
        else:
            tp = price * (1 - TARGET_PCT / 100)
            sl = price * (1 + STOPLOSS_PCT / 100)
        await msg.answer(
            f"✅ <b>{base} {side}</b> добавлен\n"
            f"Вход: <code>${price:.6g}</code>\n"
            f"TP: <code>${tp:.6g}</code>  |  SL: <code>${sl:.6g}</code>\n"
            f"Тайм-стоп: {POSITION_TIMEOUT_MIN} мин"
        )
    else:
        await msg.answer(f"⚠️ Позиция {symbol} {side} уже есть.")


@dp.message(Command("positions"))
async def cmd_positions(msg: types.Message):
    positions = store.list_all()
    if not positions:
        await msg.answer("Открытых позиций нет.")
        return
    lines = ["<b>Открытые позиции:</b>\n"]
    async with aiohttp.ClientSession() as session:
        total_pnl = 0.0
        for key, pos in positions.items():
            base = pos["symbol"].replace("USDT", "")
            side = pos["side"]
            entry = pos["entry_price"]
            price = await get_current_price(session, pos["symbol"])
            age_min = (time.time() - pos["opened_at"]) / 60
            if price is None:
                lines.append(f"• <b>{base}</b> {side} вход <code>${entry:.6g}</code> ({age_min:.0f}м) — нет цены")
                continue
            pnl_pct = ((price - entry) / entry * 100) if side == "LONG" else ((entry - price) / entry * 100)
            total_pnl += pnl_pct
            if pnl_pct >= TARGET_PCT:
                icon = "✅"
            elif pnl_pct <= -STOPLOSS_PCT:
                icon = "🛑"
            elif age_min >= POSITION_TIMEOUT_MIN:
                icon = "⏰"
            else:
                icon = "⏳"
            side_emoji = "🟢" if side == "LONG" else "🔴"
            lines.append(
                f"{icon} {side_emoji} <b>{base}</b> {side}: "
                f"<code>${entry:.6g}</code> → <code>${price:.6g}</code>  "
                f"<b>{pnl_pct:+.2f}%</b>  ({age_min:.0f}м)"
            )
    lines.append(f"\n<b>Сумма P&amp;L: {total_pnl:+.2f}%</b>")
    await msg.answer("\n".join(lines))


@dp.message(Command("remove"))
async def cmd_remove(msg: types.Message):
    parts = (msg.text or "").split()
    if len(parts) < 2 or len(parts) > 3:
        await msg.answer("Использование: <code>/remove SYMBOL [SIDE]</code>")
        return
    symbol = parts[1].upper()
    side = parts[2].upper() if len(parts) == 3 else None
    if side and side not in ("LONG", "SHORT"):
        await msg.answer("❌ SIDE должен быть LONG или SHORT.")
        return
    n = store.remove(symbol, side)
    await msg.answer(f"✅ Удалено позиций: {n}" if n else f"⚠️ Нет позиций по {symbol}.")


@dp.callback_query(F.data.startswith("in:"))
async def cb_in_trade(cb: types.CallbackQuery):
    symbol = cb.data.split(":")[1]
    async with aiohttp.ClientSession() as session:
        price = await get_current_price(session, symbol)
    if price is None:
        await cb.answer("Не смог получить цену.", show_alert=True)
        return
    side = "LONG"
    if cb.message and cb.message.text and "SHORT" in cb.message.text[:60]:
        side = "SHORT"
    if store.add(symbol, side, price):
        base = symbol.replace("USDT", "")
        await cb.message.answer(
            f"✅ <b>{base} {side}</b> записан\n"
            f"Вход (рынок): <code>${price:.6g}</code>\n"
            f"Тайм-стоп: {POSITION_TIMEOUT_MIN} мин"
        )
        await cb.answer("Записано")
    else:
        await cb.answer("Позиция уже есть.", show_alert=True)


# ---------- Entry point ----------

async def main():
    bot = Bot(
        token=TELEGRAM_BOT_TOKEN,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    log.info("Liquidation Hunter starting...")

    # Initial symbol load
    async with aiohttp.ClientSession() as session:
        info = await fetch_symbol_universe(session)
    symbol_info.update(info)
    log.info(f"Loaded {len(symbol_info)} symbols to monitor")

    try:
        await bot.send_message(
            TELEGRAM_CHAT_ID,
            f"🚀 <b>Liquidation Hunter</b> запущен.\n"
            f"Подписан на {len(symbol_info)} монет.\n"
            f"Триггеры: ${LIQ_1STAR_USD/1000:.0f}K / ${LIQ_2STAR_USD/1000:.0f}K / ${LIQ_3STAR_USD/1e6:.1f}M\n"
            f"Команды: /help"
        )
    except Exception as e:
        log.error(f"startup msg failed: {e}")

    asyncio.create_task(ws_runner(bot))
    asyncio.create_task(symbol_refresh_loop())
    asyncio.create_task(position_monitor_loop(bot))

    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
