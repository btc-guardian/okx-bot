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

CHECK_INTERVAL = 120

OKX_STATUS_URL = "https://okx.com"
OKX_CURRENCIES_URL = "https://okx.com"
OKX_BTC_URL = "https://okx.com"
OKX_ETH_URL = "https://okx.com"
COINBASE_BTC_URL = "https://coinbase.com"
DEFILLAMA_URL = "https://llama.fi"

CRITICAL_NETWORKS = {
    "USDT": {"USDT-TRC20", "USDT-ERC20", "USDT-Arbitrum One", "USDT-Solana"},
    "USDC": {"USDC-ERC20", "USDC-Arbitrum One", "USDC-Solana"},
    "BTC": {"BTC-Bitcoin"},
    "ETH": {"ETH-ERC20", "ETH-Arbitrum One"},
}

BTC_WEIGHT = 0.40
ETH_WEIGHT = 0.48
FLOW_6H_PCT = -5.0
FLOW_24H_PCT = -10.0
SPREAD_PCT = 0.40
SPREAD_PERSIST_SEC = 600
STALE_SEC = 900

REPORT_HOURS = {0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22}
WARSAW_TZ = zoneinfo.ZoneInfo("Europe/Warsaw")
IGNORE_TITLES = []

TVL_SAMPLES: list[tuple[float, float, float, float]] = []
SENT_ALERT_KEYS: set[str] = set()
ALERT_COOLDOWNS: dict[str, float] = {}
SENT_REPORT_HOURS: set[tuple[datetime.date, int]] = set()
SPREAD_START_TS: float | None = None
LAST_OK_TS: dict[str, float] = {}
SILENT_SOURCES_NOTIFIED: set[str] = set()
HALTED_NETWORKS_NOTIFIED: set[str] = set()


def cooled(key: str, sec: int = 1800) -> bool:
    now = time.time()
    if now - ALERT_COOLDOWNS.get(key, 0.0) >= sec:
        ALERT_COOLDOWNS[key] = now
        return True
    return False


async def send_telegram(text: str, silent: bool = True) -> bool:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        log.warning("Telegram token or chat ID not set.")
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
                return resp.status == 200
    except Exception as e:
        log.error(f"Telegram send error: {e}")
        return False


async def check_okx_status(session: aiohttp.ClientSession) -> list[str]:
    alerts = []
    try:
        async with session.get(OKX_STATUS_URL, timeout=10) as resp:
            if resp.status != 200:
                return alerts
            data = await resp.json()
            if data.get("code") != "0":
                return alerts

            LAST_OK_TS["status"] = time.time()
            current_keys = set()

            for item in data.get("data", []):
                title = item.get("title", "")
                state = item.get("state", "")
                service_type = item.get("serviceType", "")
                sched_beg = item.get("schedBeg", "")
                sched_end = item.get("schedEnd", "")

                if any(ign.lower() in title.lower() for ign in IGNORE_TITLES):
                    continue

                if state in ("ongoing", "scheduled"):
                    key = f"okx_maint_{title}_{sched_beg}"
                    current_keys.add(key)
                    if key not in SENT_ALERT_KEYS:
                        alerts.append(
                            f"🚨 <b>OKX status: {title}</b> ({state})\n"
                            f"Usługa: {service_type}\n"
                            f"Czas: {sched_beg} - {sched_end}"
                        )
                        SENT_ALERT_KEYS.add(key)

            stale_keys = {k for k in SENT_ALERT_KEYS if k.startswith("okx_maint_") and k not in current_keys}
            SENT_ALERT_KEYS.difference_update(stale_keys)
    except Exception as e:
        log.error(f"OKX status error: {e}")

    return alerts


async def check_okx_withdrawals(session: aiohttp.ClientSession) -> list[str]:
    alerts = []
    try:
        async with session.get(OKX_CURRENCIES_URL, timeout=10) as resp:
            if resp.status != 200:
                return alerts
            data = await resp.json()

            if data.get("code") != "0":
                log.warning(f"OKX currencies API returned code {data.get('code')}: {data.get('msg')}")
                return alerts

            LAST_OK_TS["withdrawals"] = time.time()
            currently_halted = set()

            for item in data.get("data", []):
                ccy = item.get("ccy", "")
                chain = item.get("chain", "")
                can_wd = item.get("canWd", True)

                if ccy in CRITICAL_NETWORKS and chain in CRITICAL_NETWORKS[ccy]:
                    if not can_wd:
                        currently_halted.add(chain)
                        if chain not in HALTED_NETWORKS_NOTIFIED:
                            alerts.append(
                                f"🚨 <b>WSTRZYMANE WYPŁATY OKX: {ccy}</b>\n"
                                f"Sieć: <b>{chain}</b> (canWd = false)"
                            )
                            HALTED_NETWORKS_NOTIFIED.add(chain)

            resumed = HALTED_NETWORKS_NOTIFIED - currently_halted
            for chain in resumed:
                alerts.append(f"✅ <b>WZNOWIONE WYPŁATY OKX:</b> {chain}")
                HALTED_NETWORKS_NOTIFIED.remove(chain)

    except Exception as e:
        log.error(f"OKX withdrawals check error: {e}")

    return alerts


async def fetch_prices(session: aiohttp.ClientSession) -> tuple[float, float, float] | None:
    try:
        async with session.get(OKX_BTC_URL, timeout=10) as r1:
            if r1.status != 200:
                return None
            okx_btc = float((await r1.json())["data"][0]["last"])

        async with session.get(OKX_ETH_URL, timeout=10) as r2:
            if r2.status != 200:
                return None
            okx_eth = float((await r2.json())["data"][0]["last"])

        async with session.get(COINBASE_BTC_URL, timeout=10) as r3:
            if r3.status != 200:
                return None
            cb_btc = float((await r3.json())["data"]["amount"])

        LAST_OK_TS["prices"] = time.time()
        return okx_btc, okx_eth, cb_btc
    except Exception as e:
        log.error(f"Price fetch error: {e}")
        return None


def check_spread(okx_btc: float, cb_btc: float) -> list[str]:
    global SPREAD_START_TS
    alerts = []
    if cb_btc <= 0:
        return alerts

    now = time.time()
    diff_pct = ((okx_btc - cb_btc) / cb_btc) * 100.0

    if abs(diff_pct) >= SPREAD_PCT:
        if SPREAD_START_TS is None:
            SPREAD_START_TS = now
        elif now - SPREAD_START_TS >= SPREAD_PERSIST_SEC and cooled("btc_spread", 1800):
            mins = int((now - SPREAD_START_TS) // 60)
            alerts.append(
                f"⚠️ <b>Rozjazd BTC utrzymuje się {mins} min: {diff_pct:+.2f}%</b>\n"
                f"OKX: {okx_btc:,.0f} USD | Coinbase: {cb_btc:,.0f} USD"
            )
    else:
        SPREAD_START_TS = None

    return alerts


def adjusted_flow_pct(old: tuple[float, float, float, float], new: tuple[float, float, float, float]) -> float:
    _, tvl0, btc0, eth0 = old
    _, tvl1, btc1, eth1 = new
    raw = (tvl1 - tvl0) / tvl0
    market = BTC_WEIGHT * ((btc1 - btc0) / btc0) + ETH_WEIGHT * ((eth1 - eth0) / eth0)
    return (raw - market) * 100.0


async def check_adjusted_tvl(session: aiohttp.ClientSession, okx_btc: float, okx_eth: float) -> list[str]:
    alerts = []
    try:
        async with session.get(DEFILLAMA_URL, timeout=20) as resp:
            if resp.status != 200:
                log.warning(f"DefiLlama HTTP {resp.status}")
                return alerts
            data = await resp.json()
            series = data.get("tvl", [])
            if not series:
                return alerts

            tvl_usd = float(series[-1]["totalLiquidityUSD"])
            if tvl_usd <= 0:
                return alerts

            now = time.time()
            LAST_OK_TS["tvl"] = now
            sample = (now, tvl_usd, okx_btc, okx_eth)
            TVL_SAMPLES.append(sample)
            TVL_SAMPLES[:] = [s for s in TVL_SAMPLES if now - s[0] <= 25 * 3600]

            ref_6h = next((s for s in TVL_SAMPLES if now - s[0] >= 6 * 3600), None)
            if ref_6h:
                flow_6h = adjusted_flow_pct(ref_6h, sample)
                if flow_6h <= FLOW_6H_PCT and cooled("tvl_6h", 3600):
                    alerts.append(
                        f"⚠️ <b>Skorygowany odpływ TVL (6 h): {flow_6h:.2f}%</b>\n"
                        f"TVL teraz: {tvl_usd / 1e9:.2f} mld USD"
                    )

            ref_24h = TVL_SAMPLES[0]
            if now - ref_24h[0] >= 20 * 3600:
                flow_24h = adjusted_flow_pct(ref_24h, sample)
                if flow_24h <= FLOW_24H_PCT and cooled("tvl_24h", 7200):
                    alerts.append(
                        f"🚨 <b>Skorygowany odpływ TVL (24 h): {flow_24h:.2f}%</b>\n"
                        f"TVL teraz: {tvl_usd / 1e9:.2f} mld USD"
                    )
    except Exception as e:
        log.error(f"TVL check error: {e}")

    return alerts


def check_silence() -> list[tuple[str, bool]]:
    alerts = []
    now = time.time()
    for name, last_ts in LAST_OK_TS.items():
        age = now - last_ts
        if age >= STALE_SEC:
            if name not in SILENT_SOURCES_NOTIFIED:
                mins = int(age // 60)
                alerts.append((f"⚠️ <b>Cisza źródła „{name}” przez {mins} min</b> (brak nowych odczytów)", True))
                SILENT_SOURCES_NOTIFIED.add(name)
        else:
            if name in SILENT_SOURCES_NOTIFIED:
