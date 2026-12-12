import os
import time
import asyncio
import logging
import datetime
import zoneinfo
import aiohttp
from aiohttp import web

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")

CHECK_INTERVAL = 120  # seconds

TRACKED_CURRENCIES = ["USDT", "BTC", "ETH"]

OKX_STATUS_URL = "https://okx.com"
OKX_BTC_TICKER_URL = "https://okx.com"
COINBASE_BTC_URL = "https://coinbase.com"
MEMPOOL_FEES_URL = "https://mempool.space"
DEFILLAMA_URL = "https://llama.fi"

BTC_SPREAD_ALERT_PCT = 0.50
MEMPOOL_FEE_ALERT_SAT = 80
RESERVE_6H_DROP_PCT = 5.0

REPORT_HOURS = {8, 20}
WARSAW_TZ = zoneinfo.ZoneInfo("Europe/Warsaw")

RESERVE_HISTORY: dict[str, float] = {}
RESERVE_SERIES: dict[str, list[tuple[float, float]]] = {}
SENT_ALERT_KEYS: set[str] = set()
ALERT_COOLDOWNS: dict[str, float] = {}
SENT_REPORT_HOURS: set[tuple[datetime.date, int]] = set()
IGNORE_TITLES = []


def can_send_cooled_alert(key: str, cooldown_sec: int = 1800) -> bool:
    now = time.time()
    last = ALERT_COOLDOWNS.get(key, 0.0)
    if now - last >= cooldown_sec:
        ALERT_COOLDOWNS[key] = now
        return True
    return False


async def send_telegram(text: str, silent: bool = True) -> bool:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        log.warning("Telegram token or chat ID not set. Message skipped.")
        return False

    url = f"https://telegram.org{TELEGRAM_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_notification": silent,
    }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(url, json=payload, timeout=10) as resp:
                if resp.status != 200:
                    body = await resp.text()
                    log.error(f"Telegram API error {resp.status}: {body}")
                    return False
                return True
    except Exception as e:
        log.error(f"Failed to send Telegram message: {e}")
        return False


async def check_okx_status(session: aiohttp.ClientSession) -> list[str]:
    alerts = []
    try:
        async with session.get(OKX_STATUS_URL, timeout=10) as resp:
            if resp.status != 200:
                log.error(f"OKX status API returned HTTP {resp.status}")
                key = f"okx_http_{resp.status}"
                if key not in SENT_ALERT_KEYS:
                    alerts.append(f"🚨 OKX API niedostępne: HTTP {resp.status}")
                    SENT_ALERT_KEYS.add(key)
                return alerts

            data = await resp.json()
            if data.get("code") != "0":
                log.error(f"OKX status API error code: {data.get('code')}")
                return alerts

            items = data.get("data", [])
            current_keys = set()

            for item in items:
                title = item.get("title", "")
                state = item.get("state", "")
                service_type = item.get("serviceType", "")
                sched_beg = item.get("schedBeg", "")
                sched_end = item.get("schedEnd", "")

                if any(ign.lower() in title.lower() for ign in IGNORE_TITLES):
                    continue

                if state in ("ongoing", "scheduled"):
                    alert_key = f"okx_maint_{title}_{sched_beg}"
                    current_keys.add(alert_key)

                    if alert_key not in SENT_ALERT_KEYS:
                        msg = (
                            f"🚨 <b>OKX maintenance: {title}</b> (stan: {state})\n"
                            f"Usługa: {service_type}\n"
                            f"Czas: {sched_beg} - {sched_end}"
                        )
                        alerts.append(msg)
                        SENT_ALERT_KEYS.add(alert_key)

            keys_to_remove = {
                k for k in SENT_ALERT_KEYS if k.startswith("okx_maint_") and k not in current_keys
            }
            SENT_ALERT_KEYS.difference_update(keys_to_remove)

    except Exception as e:
        log.error(f"Error checking OKX status: {e}")

    return alerts


async def check_defillama_reserves(session: aiohttp.ClientSession) -> list[str]:
    alerts = []
    try:
        async with session.get(DEFILLAMA_URL, timeout=15) as resp:
            if resp.status != 200:
                log.error(f"DefiLlama API returned HTTP {resp.status}")
                return alerts

            data = await resp.json()
            tokens = data.get("currentChainBalances", {})
            token_data = data.get("tokens", [])
            current_balances: dict[str, float] = {}

            if isinstance(token_data, list):
                for entry in token_data:
                    date_tokens = entry.get("tokens", {})
                    for symbol, amount in date_tokens.items():
                        symbol_upper = symbol.upper()
                        if symbol_upper in TRACKED_CURRENCIES:
                            current_balances[symbol_upper] = float(amount)

            if not current_balances and isinstance(tokens, dict):
                for chain, chain_tokens in tokens.items():
                    if isinstance(chain_tokens, dict):
                        for symbol, amount in chain_tokens.items():
                            symbol_upper = symbol.upper()
                            if symbol_upper in TRACKED_CURRENCIES:
                                current_balances[symbol_upper] = (
                                    current_balances.get(symbol_upper, 0.0) + float(amount)
                                )

            now_ts = time.time()
            for symbol, current_val in current_balances.items():
                if symbol in RESERVE_HISTORY:
                    prev_val = RESERVE_HISTORY[symbol]
                    if prev_val > 0:
                        pct_change = ((current_val - prev_val) / prev_val) * 100
                        if pct_change <= -5.0:
                            alert_key = f"reserve_drop_{symbol}_{datetime.datetime.now().strftime('%Y%m%d_%H')}"
                            if alert_key not in SENT_ALERT_KEYS:
                                msg = (
                                    f"⚠️ <b>ALERT REZERW: Spadek {symbol} o {abs(pct_change):.1f}%!</b>\n"
                                    f"Poprzednio: {prev_val:,.2f} -> Teraz: {current_val:,.2f}"
                                )
                                alerts.append(msg)
                                SENT_ALERT_KEYS.add(alert_key)

                RESERVE_HISTORY[symbol] = current_val

                series = RESERVE_SERIES.setdefault(symbol, [])
                series.append((now_ts, current_val))
                series[:] = [item for item in series if now_ts - item[0] <= 7 * 3600]

                ref_6h = next((item for item in series if now_ts - item[0] >= 6 * 3600), None)
                if ref_6h and ref_6h[1] > 0:
                    pct_6h = ((current_val - ref_6h[1]) / ref_6h[1]) * 100
                    if pct_6h <= -RESERVE_6H_DROP_PCT and can_send_cooled_alert(f"reserve_6h_{symbol}", 3600):
                        alerts.append(
                            f"⚠️ <b>ALERT REZERW 6h: Spadek {symbol} o {abs(pct_6h):.1f}%</b>\n"
                            f"6h temu: {ref_6h[1]:,.2f} -> Teraz: {current_val:,.2f}"
                        )

    except Exception as e:
        log.error(f"Error checking DefiLlama reserves: {e}")

    return alerts


async def check_btc_spread(session: aiohttp.ClientSession) -> list[str]:
    alerts = []
    try:
        async with session.get(OKX_BTC_TICKER_URL, timeout=10) as r_okx:
            if r_okx.status != 200:
                return alerts
            okx_json = await r_okx.json()
            okx_price = float(okx_json["data"][0]["last"])

        async with session.get(COINBASE_BTC_URL, timeout=10) as r_cb:
            if r_cb.status != 200:
                return alerts
            cb_json = await r_cb.json()
            cb_price = float(cb_json["data"]["amount"])

        if cb_price <= 0:
            return alerts

        diff_pct = ((okx_price - cb_price) / cb_price) * 100
        if abs(diff_pct) >= BTC_SPREAD_ALERT_PCT and can_send_cooled_alert("btc_spread"):
            alerts.append(
                f"⚠️ <b>Rozjazd ceny BTC: {diff_pct:+.2f}%</b>\n"
                f"OKX: {okx_price:,.0f} USD | Coinbase: {cb_price:,.0f} USD\n"
                f"Sprawdź, czy wypłaty BTC działają normalnie."
            )
    except Exception as e:
        log.error(f"Error checking BTC spread: {e}")

    return alerts


async def check_btc_mempool(session: aiohttp.ClientSession) -> list[str]:
    alerts = []
    try:
        async with session.get(MEMPOOL_FEES_URL, timeout=10) as resp:
            if resp.status != 200:
                return alerts
            data = await resp.json()
            fastest = int(data.get("fastestFee", 0))
            if fastest >= MEMPOOL_FEE_ALERT_SAT and can_send_cooled_alert("btc_mempool", 3600):
                alerts.append(
                    f"⚠️ <b>Korek w sieci Bitcoin: {fastest} sat/vB</b>\n"
                    f"Wypłata BTC może być droższa i wolniejsza."
                )
    except Exception as e:
        log.error(f"Error checking BTC mempool: {e}")

    return alerts


async def monitor_loop():
    log.info("Starting OKX & Reserve monitoring loop...")

    async with aiohttp.ClientSession() as session:
        while True:
            try:
                now_warsaw = datetime.datetime.now(WARSAW_TZ)

                for alert in await check_okx_status(session):
                    await send_telegram(alert, silent=False)

