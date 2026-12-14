import os
import hmac
import json
import time
import base64
import asyncio
import hashlib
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
OKX_API_KEY = os.environ.get("OKX_API_KEY")
OKX_SECRET_KEY = os.environ.get("OKX_SECRET_KEY")
OKX_PASSPHRASE = os.environ.get("OKX_PASSPHRASE")
STATE_FILE = os.environ.get("STATE_FILE", "okx_monitor_state.json")

CHECK_INTERVAL = 120
WD_DEBOUNCE_SAMPLES = 2

OKX_STATUS_URL = "".join(["https://", "www.", "okx.com", "/api/v5/system/status"])
OKX_CURRENCIES_URL = "".join(["https://", "eea.", "okx.com", "/api/v5/asset/currencies"])
OKX_BTC_URL = "".join(["https://", "www.", "okx.com", "/api/v5/market/ticker?instId=BTC-USDT"])
OKX_ETH_URL = "".join(["https://", "www.", "okx.com", "/api/v5/market/ticker?instId=ETH-USDT"])
COINBASE_BTC_URL = "".join(["https://", "api.", "coinbase.com", "/v2/prices/BTC-USD/spot"])
DEFILLAMA_URL = "".join(["https://", "api.", "llama.fi", "/protocol/okx"])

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
IGNORE_TITLES: list[str] = []

TVL_SAMPLES: list[tuple[float, float, float, float]] = []
SENT_ALERT_KEYS: set[str] = set()
ALERT_COOLDOWNS: dict[str, float] = {}
SENT_REPORT_HOURS: set[tuple[datetime.date, int]] = set()
SPREAD_START_TS: float | None = None
LAST_OK_TS: dict[str, float] = {}
SILENT_SOURCES_NOTIFIED: set[str] = set()

# Stan wypłat: klucze w formacie "CCY|CHAIN"
HALTED_NETWORKS: set[str] = set()
HALTED_SINCE_TS: dict[str, float] = {}
WD_PENDING_STATE: dict[str, bool] = {}
WD_PENDING_COUNT: dict[str, int] = {}


def _format_duration(seconds: float) -> str:
    mins = max(1, int(seconds // 60))
    if mins < 60:
        return f"{mins} min"
    hours = mins // 60
    rem_mins = mins % 60
    return f"{hours} h {rem_mins} min" if rem_mins else f"{hours} h"


def save_state() -> None:
    payload = {
        "tvl_samples": TVL_SAMPLES[-1500:],
        "alert_cooldowns": {k: v for k, v in ALERT_COOLDOWNS.items() if time.time() - v < 7 * 86400},
        "halted_networks": sorted(HALTED_NETWORKS),
        "halted_since_ts": HALTED_SINCE_TS,
    }
    tmp_path = f"{STATE_FILE}.tmp"
    try:
        parent = os.path.dirname(STATE_FILE)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        os.replace(tmp_path, STATE_FILE)
    except Exception as e:
        log.error(f"State save error: {e}")


def load_state() -> None:
    global TVL_SAMPLES, ALERT_COOLDOWNS, HALTED_NETWORKS, HALTED_SINCE_TS
    if not os.path.exists(STATE_FILE):
        return
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        now = time.time()
        raw_samples = data.get("tvl_samples", [])
        TVL_SAMPLES = [
            (float(s[0]), float(s[1]), float(s[2]), float(s[3]))
            for s in raw_samples
            if isinstance(s, (list, tuple)) and len(s) == 4 and now - float(s[0]) <= 25 * 3600
        ]
        raw_cd = data.get("alert_cooldowns", {})
        ALERT_COOLDOWNS = {
            str(k): float(v)
            for k, v in raw_cd.items()
            if isinstance(v, (int, float)) and now - float(v) < 7 * 86400
        }
        halted = data.get("halted_networks", [])
        HALTED_NETWORKS = {str(x) for x in halted if isinstance(x, str)}
        raw_since = data.get("halted_since_ts", {})
        HALTED_SINCE_TS = {
            str(k): float(v)
            for k, v in raw_since.items()
            if str(k) in HALTED_NETWORKS and isinstance(v, (int, float))
        }
        for key in HALTED_NETWORKS:
            HALTED_SINCE_TS.setdefault(key, now)
        log.info(f"Loaded state from {STATE_FILE}: {len(TVL_SAMPLES)} TVL samples, {len(HALTED_NETWORKS)} halted.")
    except Exception as e:
        log.error(f"State load error: {e}")


def cooled(key: str, sec: int = 1800) -> bool:
    now = time.time()
    if now - ALERT_COOLDOWNS.get(key, 0.0) >= sec:
        ALERT_COOLDOWNS[key] = now
        save_state()
        return True
    return False


async def send_telegram(text: str, silent: bool = True) -> bool:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        log.warning("Telegram token or chat ID not set.")
        return False

    url = "".join(["https://", "api.telegram.org", "/bot", TELEGRAM_TOKEN, "/sendMessage"])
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


def _okx_auth_headers(request_path: str) -> dict[str, str]:
    if not OKX_API_KEY or not OKX_SECRET_KEY or not OKX_PASSPHRASE:
        return {}
    ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    prehash = f"{ts}GET{request_path}"
    sign = base64.b64encode(
        hmac.new(OKX_SECRET_KEY.encode("utf-8"), prehash.encode("utf-8"), hashlib.sha256).digest()
    ).decode("utf-8")
    return {
        "OK-ACCESS-KEY": OKX_API_KEY,
        "OK-ACCESS-SIGN": sign,
        "OK-ACCESS-TIMESTAMP": ts,
        "OK-ACCESS-PASSPHRASE": OKX_PASSPHRASE,
    }


async def check_okx_withdrawals(session: aiohttp.ClientSession) -> list[str]:
    alerts = []
    headers = _okx_auth_headers("/api/v5/asset/currencies")
    if not headers:
        log.warning("Brak kluczy OKX API.")
        return alerts

    try:
        async with session.get(OKX_CURRENCIES_URL, headers=headers, timeout=10) as resp:
            if resp.status != 200:
                err_txt = await resp.text()
                log.warning(f"OKX currencies HTTP {resp.status}: {err_txt}")
                return alerts

            data = await resp.json()
            if data.get("code") != "0":
                log.warning(f"OKX currencies API error {data.get('code')}: {data.get('msg')}")
                return alerts

            now = time.time()
            LAST_OK_TS["withdrawals"] = now
            observed_can_wd: dict[str, bool] = {}

            for item in data.get("data", []):
                ccy = item.get("ccy", "")
                chain = item.get("chain", "")
                can_wd = bool(item.get("canWd", True))
                if ccy in CRITICAL_NETWORKS and chain in CRITICAL_NETWORKS[ccy]:
                    pair_key = f"{ccy}|{chain}"
                    observed_can_wd[pair_key] = can_wd

            state_changed = False

            for pair_key, can_wd in observed_can_wd.items():
                ccy, chain = pair_key.split("|", 1)
                is_currently_halted = pair_key in HALTED_NETWORKS
                target_halted = not can_wd

                if target_halted == is_currently_halted:
                    WD_PENDING_STATE.pop(pair_key, None)
                    WD_PENDING_COUNT.pop(pair_key, None)
                    continue

                if WD_PENDING_STATE.get(pair_key) == target_halted:
                    WD_PENDING_COUNT[pair_key] = WD_PENDING_COUNT.get(pair_key, 0) + 1
                else:
                    WD_PENDING_STATE[pair_key] = target_halted
                    WD_PENDING_COUNT[pair_key] = 1

                if WD_PENDING_COUNT[pair_key] >= WD_DEBOUNCE_SAMPLES:
                    WD_PENDING_STATE.pop(pair_key, None)
                    WD_PENDING_COUNT.pop(pair_key, None)

                    if target_halted:
                        HALTED_NETWORKS.add(pair_key)
                        HALTED_SINCE_TS[pair_key] = now
                        state_changed = True
                        alerts.append(
                            f"🚨 <b>WSTRZYMANE WYPŁATY OKX: {ccy}</b>\n"
                            f"Sieć: <b>{chain}</b> (canWd = false)"
                        )
                    else:
                        started_ts = HALTED_SINCE_TS.pop(pair_key, None)
                        HALTED_NETWORKS.discard(pair_key)
                        state_changed = True
                        dur_line = (
                            f"\nCzas blokady: <b>{_format_duration(now - started_ts)}</b>"
                            if started_ts is not None
                            else ""
                        )
                        alerts.append(
                            f"✅ <b>WZNOWIONE WYPŁATY OKX: {ccy}</b>\n"
                            f"Sieć: <b>{chain}</b>{dur_line}"
                        )

            if state_changed:
                save_state()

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
            save_state()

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
                alerts.append((f"✅ <b>Źródło „{name}” wróciło do normy</b>", True))
                SILENT_SOURCES_NOTIFIED.remove(name)
    return alerts


async def monitor_loop():
    now_init = time.time()
    for name in ("status", "prices", "tvl", "withdrawals"):
        LAST_OK_TS[name] = now_init

    async with aiohttp.ClientSession() as session:
        while True:
            try:
                now_warsaw = datetime.datetime.now(WARSAW_TZ)

                for alert in await check_okx_status(session):
                    await send_telegram(alert, silent=False)

                for alert in await check_okx_withdrawals(session):
                    await send_telegram(alert, silent=False)

                prices = await fetch_prices(session)
                if prices is not None:
                    okx_btc, okx_eth, cb_btc = prices
                    for alert in check_spread(okx_btc, cb_btc):
                        await send_telegram(alert, silent=False)
                    for alert in await check_adjusted_tvl(session, okx_btc, okx_eth):
                        await send_telegram(alert, silent=False)

                for alert, is_silent in check_silence():
                    await send_telegram(alert, silent=is_silent)

                today = now_warsaw.date()
                hour = now_warsaw.hour
                if hour in REPORT_HOURS and (today, hour) not in SENT_REPORT_HOURS:
                    now_ts = time.time()
                    stale = [k for k, ts in LAST_OK_TS.items() if now_ts - ts >= STALE_SEC]
                    if not stale:
                        status_msg = (
                            "🟢 <b>[STATUS] Wszystkie 4 źródła OKX działają.</b>\n"
                            "Wypłaty (canWd), TVL skorygowany, rozjazd BTC, status OKX."
                        )
                    else:
                        status_msg = (
                            f"🟡 <b>[STATUS] Częściowy problem ze źródłami:</b> {', '.join(stale)}\n"
                            "Pozostałe czujniki OKX działają poprawnie."
                        )
                    await send_telegram(status_msg, silent=True)
                    SENT_REPORT_HOURS.add((today, hour))
                    SENT_REPORT_HOURS.difference_update({k for k in SENT_REPORT_HOURS if k[0] < today})
            except Exception as e:
                log.error(f"Loop error: {e}")

            await asyncio.sleep(CHECK_INTERVAL)


async def handle_root(request):
    return web.Response(text="OKX Monitor Bot is running.")


async def handle_health(request):
    return web.json_response({"status": "ok", "timestamp": time.time()})


def create_web_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/", handle_root)
    app.router.add_get("/health", handle_health)
    return app


async def main():
    load_state()
    save_state()

    startup_msg = (
        "👋 <b>OKX Monitor v3.1 uruchomiony</b>\n"
        "• Blokada wypłat OKX (debounce 2x, czas trwania)\n"
        "• Skorygowany odpływ TVL (-5% / 6 h, -10% / 24 h)\n"
        "• Rozjazd BTC OKX vs Coinbase (>0,4% przez >10 min)\n"
        "• Status systemu OKX i cisza źródeł (>15 min)\n\n"
        "Ciche raporty: co 2 godziny (czas PL)."
    )
    await send_telegram(startup_msg, silent=True)

    port = int(os.environ.get("PORT", 8080))
    app = create_web_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    log.info(f"Web server started on port {port}")

    await monitor_loop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Bot stopped.")
