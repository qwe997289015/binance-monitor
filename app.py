# -*- coding: utf-8 -*-
"""
U 本位合约行情监控服务

仅调用币安官方公开只读行情接口 (data-api.binance.vision)，
提供行情列表与 K 线数据。不含任何下单、交易执行或市场操纵功能。
"""
import hashlib
import json
import math
import os
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import websocket
import coinglass_client as cg
import ironflow_client as ifc
from requests.adapters import HTTPAdapter
from flask import Flask, Response, jsonify, render_template, request

app = Flask(__name__)

BASE_URL = "https://data-api.binance.vision"

# 复用 HTTP 连接，避免高频 K 线扫描反复进行 TLS 握手造成 CPU 飙高。
_http = requests.Session()
_http.mount("https://", HTTPAdapter(pool_connections=32, pool_maxsize=32, max_retries=1))

# 币安 USDT 永续合约清单来源：HuggingFace 每日自动更新的数据集
# （数据源自 data.binance.vision，即币安官方公开数据镜像）
FUTURES_LIST_URL = "https://huggingface.co/api/datasets/linxy/USDT-M_Perpetual_Futures/tree/main?recursive=true"
FUTURES_LIST_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "futures_symbols.json")
FUTURES_TTL = 6 * 3600  # 秒，合约清单刷新周期

# 稳定币（作为 base 资产时不属于 U 本位合约标的）
STABLECOINS = {
    "USDC", "BUSD", "DAI", "FDUSD", "TUSD", "USDP", "PAX", "USDS",
    "XUSD", "PYUSD", "FRAX", "LUSD", "USDD", "GUSD", "USDT", "EUR", "GBP",
    "USD1", "USDE", "SUSDE", "RLUSD", "USDB", "BUIDL", "DOLA", "MIM", "CRVUSD",
    # 现货独有的一批稳定币 / 收益型美元（价格恒定在 1 USDT 附近，不属于监控标的）
    "U", "RWUSD", "BFUSD", "USDF", "AUSD", "USDG", "USDQ", "USDR", "USDL",
    "EURC", "SUSD", "USDX", "USD0", "USDH",
}
# 杠杆代币前缀（BTCUP / ETHBEAR 等，不属于普通合约标的）
LEVERAGE_BASES = ("BTC", "ETH", "BNB", "SOL", "XRP", "DOGE", "ADA", "TRX", "AVAX")
LEVERAGE_SUFFIXES = ("UP", "DOWN", "BULL", "BEAR")
# 合约面值乘数前缀：1000PEPE / 10000SATS / 1MBABYDOGE -> PEPE / SATS / BABYDOGE
_FUT_MULT_RE = __import__("re").compile(r"^(?:1000000|100000|10000|1000|1M)(.+)$")

_cache = {"data": None, "ts": 0.0, "scope": None}
_cache_lock = threading.Lock()
CACHE_TTL = 8  # 秒

# 全市场 ticker 兜底缓存（不按合约筛选）：保证持仓币/任意点开的币都有价格
_all_tickers = {}
_all_lock = threading.Lock()
ALL_TTL = 15  # 秒，后台刷新周期

# 币安现货交易状态与历史更名映射：公开 ticker 会保留已停止交易的旧代码，
# 监控列表只展示当前 TRADING 的交易对，持仓中的旧币则显示现名/下架提示。
SPOT_STATUS_TTL = 6 * 3600
_spot_status = {}
_spot_status_meta = {"ts": 0.0}
_spot_status_lock = threading.Lock()
SYMBOL_ALIASES = {
    "LIT": "HEI",      # Litentry -> Heima
    "MATIC": "POL",    # Polygon MATIC -> POL
    "FTM": "S",        # Fantom -> Sonic
    "ERD": "EGLD",     # Elrond ERD -> MultiversX EGLD
    "LEND": "AAVE",    # Aave LEND -> AAVE
    "OCEAN": "FET",    # Ocean / Fetch.ai 合并
    "BCC": "BCH",      # Bitcoin Cash 旧代码
    "TOMO": "VIC",     # TomoChain -> Viction（VIC 本身若已下架会直接标记不可交易）
}
ALIAS_TO_CURRENT = {old: new for old, new in SYMBOL_ALIASES.items()}

# 当日涨幅基准：以北京时间每天 00:00 的价格为基准，跨日自动重算
# key: symbol, value: 基准价；_day_base_date 记录基准所属北京时间日期
_day_base = {}                  # symbol -> base_price
_day_base_date = ""            # 北京时间日期 YYYY-MM-DD
_day_lock = threading.Lock()
DAY_BASE_TTL = 6 * 3600        # 最长 6 小时强制校验一次（正常跨日由日期驱动）


def _bj_today():
    """返回北京时间当天日期字符串 YYYY-MM-DD 和当天 00:00 的 UTC 毫秒时间戳。"""
    import datetime as _dt
    tz = _dt.timezone(_dt.timedelta(hours=8))
    now = _dt.datetime.now(tz)
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return now.strftime("%Y-%m-%d"), int(midnight.timestamp() * 1000)


def compute_day_base():
    """计算当日基准价：北京时间 00:00 那根 1h K 线的开盘价。

    跨日（日期变化）时重算。用并发拉取每个 USDT 交易对的当日首根 K 线。
    """
    global _day_base, _day_base_date
    date_str, midnight_ms = _bj_today()
    with _day_lock:
        if _day_base_date == date_str and _day_base:
            return  # 当天已算好

    # 从全市场缓存拿到所有 USDT 交易对
    with _all_lock:
        syms = [s for s in _all_tickers if s.endswith("USDT") and is_tradable(s)]
    if not syms:
        return

    def fetch_one(sym):
        try:
            # 拉最近 30 根 1h K 线，找我北京时间当日 00:00 之后的第一根
            rows = fetch_klines(sym, "1h", 30)
            for k in rows:
                if k["t"] >= midnight_ms:
                    return sym, k["o"]  # 该根开盘价即 00:00 价格
        except Exception:  # noqa: BLE001
            pass
        return sym, None

    bases = {}
    with ThreadPoolExecutor(max_workers=16) as pool:
        futures = [pool.submit(fetch_one, s) for s in syms]
        for fut in as_completed(futures):
            try:
                sym, price = fut.result()
                if price:
                    bases[sym] = price
            except Exception:  # noqa: BLE001
                continue

    with _day_lock:
        # 再次确认日期未变（计算期间可能跨日）
        cur_date, _ = _bj_today()
        if cur_date == date_str and bases:
            _day_base = bases
            _day_base_date = date_str


def day_change(symbol, price):
    """返回相对于当日 00:00 基准的涨幅百分比；无基准时回退用 24h 涨跌由调用方处理。"""
    with _day_lock:
        base = _day_base.get(symbol)
    if base and base > 0 and price:
        return round((price - base) / base * 100, 2)
    return None


def refresh_spot_status(force=False):
    """拉取币安全部现货交易对状态，识别已停止交易的旧行情代码。"""
    now = time.time()
    with _spot_status_lock:
        if not force and _spot_status and now - _spot_status_meta["ts"] < SPOT_STATUS_TTL:
            return _spot_status
    resp = _http.get(BASE_URL + "/api/v3/exchangeInfo", timeout=60)
    resp.raise_for_status()
    statuses = {item["symbol"]: item.get("status", "BREAK")
                for item in resp.json().get("symbols", [])}
    if not statuses:
        raise RuntimeError("币安交易对状态为空")
    with _spot_status_lock:
        _spot_status.clear()
        _spot_status.update(statuses)
        _spot_status_meta["ts"] = now
    return _spot_status


def _spot_status_worker():
    while True:
        try:
            refresh_spot_status(force=True)
        except Exception:  # noqa: BLE001
            pass
        time.sleep(SPOT_STATUS_TTL)


def start_spot_status_thread():
    threading.Thread(target=_spot_status_worker, name="spot-status", daemon=True).start()


def is_tradable(symbol):
    """状态未加载时不误过滤；加载后仅允许当前正常交易的交易对。"""
    with _spot_status_lock:
        status = _spot_status.get(symbol)
    return status is None or status == "TRADING"


def _day_base_worker():
    """后台定时检查跨日并重算基准。启动后等全市场缓存就绪再算。"""
    time.sleep(5)  # 等 start_all_ticker_thread 的首轮拉取完成
    while True:
        computed = False
        try:
            with _all_lock:
                ready = bool(_all_tickers)
            if ready:
                compute_day_base()
                with _day_lock:
                    computed = bool(_day_base)
        except Exception:  # noqa: BLE001
            pass
        # 算好后每 5 分钟检查跨日；没算好则 10 秒后快速重试
        time.sleep(300 if computed else 10)

# 预警缓存（异动 + 出货），抓取 K 线成本较高，缓存 30 秒
_alert_cache = {"data": None, "ts": 0.0}
_alert_lock = threading.Lock()
ALERT_TTL = 90  # 秒；全市场实时监控，深度 K 线扫描分批执行以控制负载
ALERT_WORKERS = 12  # 深度扫描并发数，全量合约约 25 秒跑完

# 后台扫描触发标志：force 时置 True，后台线程立即重扫
_alert_force = {"v": False}

# 清算热力图缓存：基于公开 K 线与成交量估算，短时缓存降低请求压力
_heatmap_cache = {}
_heatmap_lock = threading.Lock()
_cg_fail = {}   # CoinGlass 暂不可用/不支持的币对，短时间内不再重试
HEATMAP_TTL = 30

# 持仓预警缓存：key 为排序后的币种串，避免重复拉 K 线
_holding_cache = {}
_holding_lock = threading.Lock()
HOLDING_TTL = 30  # 秒

# 实时价格缓存：WebSocket 后台线程持续更新，前端高频轮询
_live_prices = {}          # symbol -> {price, open, high, low, vol, chg, ts}
_live_lock = threading.Lock()
_ws_url = "wss://data-stream.binance.vision/ws/!miniTicker@arr"

# 合约币种集合：symbol -> bool，只监控有 USDT 永续合约的币
_futures_symbols = set()
_futures_meta = {"count": 0, "ts": 0.0, "source": "huggingface"}
_futures_lock = threading.Lock()


def load_futures_symbols(force=False):
    """从 HuggingFace 数据集拉取币安 USDT 永续合约清单。

    优先用在线数据；失败时回退到本地缓存文件；两者都没有则不过滤（保证可用）。
    """
    global _futures_symbols, _futures_meta
    now = time.time()
    with _futures_lock:
        if not force and _futures_symbols and now - _futures_meta["ts"] < FUTURES_TTL:
            return _futures_symbols

    symbols = set()
    source = "huggingface"
    try:
        resp = requests.get(FUTURES_LIST_URL, timeout=20)
        resp.raise_for_status()
        items = resp.json()
        for it in items:
            path = it.get("path", "") if isinstance(it, dict) else str(it)
            if path.endswith("USDT") and "/" not in path:
                symbols.add(path)
        if symbols:
            # 持久化到本地，作为网络失败时的兜底
            try:
                with open(FUTURES_LIST_FILE, "w", encoding="utf-8") as f:
                    json.dump(sorted(symbols), f)
            except OSError:
                pass
    except Exception:  # noqa: BLE001
        source = "local-cache"
        if os.path.exists(FUTURES_LIST_FILE):
            try:
                with open(FUTURES_LIST_FILE, encoding="utf-8") as f:
                    symbols = set(json.load(f))
            except (OSError, ValueError):
                symbols = set()

    with _futures_lock:
        if symbols:
            _futures_symbols = symbols
            _futures_meta = {"count": len(symbols), "ts": now, "source": source}
        else:
            # 完全没有清单时，保持旧值；若旧值也为空则不做任何过滤
            _futures_meta["ts"] = now
    return _futures_symbols


def _futures_refresh_loop():
    """后台定时刷新合约清单。"""
    while True:
        try:
            load_futures_symbols(force=True)
        except Exception:  # noqa: BLE001
            pass
        time.sleep(FUTURES_TTL)


def start_futures_thread():
    # 合约清单首次加载也放到后台，避免外部网络慢时阻塞 HTTP 服务启动。
    # 清单就绪前沿用既有逻辑：不按合约清单过滤，加载完成后再应用筛选。
    t = threading.Thread(target=_futures_refresh_loop, name="futures-refresh", daemon=True)
    t.start()


def _ws_worker():
    """后台常驻：订阅币安全市场 miniTicker 推送，更新内存价格缓存。"""
    while True:
        ws = None
        try:
            ws = websocket.create_connection(_ws_url, timeout=20)
            while True:
                raw = ws.recv()
                if not raw:
                    continue
                arr = json.loads(raw)
                if not isinstance(arr, list):
                    continue
                now_ms = int(time.time() * 1000)
                with _live_lock:
                    for item in arr:
                        sym = item.get("s")
                        if not sym or not sym.endswith("USDT"):
                            continue
                        try:
                            price = float(item["c"])
                            op = float(item["o"])
                            _live_prices[sym] = {
                                "price": price,
                                "open": op,
                                "high": float(item["h"]),
                                "low": float(item["l"]),
                                "vol": float(item["q"]),
                                "chg": round((price - op) / op * 100, 2) if op else 0,
                                "ts": now_ms,
                            }
                        except (KeyError, ValueError, TypeError):
                            continue
        except Exception:  # noqa: BLE001
            pass
        finally:
            if ws is not None:
                try:
                    ws.close()
                except Exception:  # noqa: BLE001
                    pass
        time.sleep(3)  # 断线重连


def start_ws_thread():
    t = threading.Thread(target=_ws_worker, name="binance-ws", daemon=True)
    t.start()


# ============ 币安全市场强平流（公开 WebSocket） ============
# !forceOrder@arr 是币安合约的公开强平推送：任何币触发强平都会推一条，
# 覆盖全部 U 本位合约（包括 Hyperliquid 没有上架的山寨币）。免费、无需 key，
# 但只有部署后开始累积，通常需要跑一段时间才有足够样本画图。
_force_lock = threading.Lock()
_force_events = {}             # symbol -> deque[(ts_ms, price, usd, side)]
_force_meta = {"connected": False, "count": 0, "ts": 0.0, "fails": 0}
FORCE_MAX_PER_SYM = 400        # 每币最多保留的事件数（内存上限）
FORCE_MAX_AGE = 24 * 3600      # 只统计近 24 小时
_force_url = "wss://fstream.binance.com/ws/!forceOrder@arr"


def _force_worker():
    """后台订阅币安强平流，失败时逐步退避，不影响其它功能。"""
    backoff = 3
    while True:
        ws = None
        ok = False
        try:
            ws = websocket.create_connection(_force_url, timeout=20)
            ok = True
            with _force_lock:
                _force_meta["connected"] = True
                _force_meta["fails"] = 0
            backoff = 3
            while True:
                raw = ws.recv()
                if not raw:
                    continue
                msg = json.loads(raw)
                o = msg.get("o") or {}
                sym = o.get("s")
                if not sym or not sym.endswith("USDT"):
                    continue
                try:
                    price = float(o.get("ap") or o.get("p") or 0)
                    qty = float(o.get("q") or 0)
                    ts = int(o.get("T") or msg.get("E") or time.time() * 1000)
                except (TypeError, ValueError):
                    continue
                usd = price * qty
                if price <= 0 or usd <= 0:
                    continue
                # SELL = 多单被强平（卖出平多）；BUY = 空单被强平（买入平空）
                side = "long" if str(o.get("S")).upper() == "SELL" else "short"
                with _force_lock:
                    dq = _force_events.get(sym)
                    if dq is None:
                        dq = deque(maxlen=FORCE_MAX_PER_SYM)
                        _force_events[sym] = dq
                    dq.append((ts, price, usd, side))
                    _force_meta["count"] += 1
                    _force_meta["ts"] = time.time()
        except Exception:  # noqa: BLE001
            pass
        finally:
            if ws is not None:
                try:
                    ws.close()
                except Exception:  # noqa: BLE001
                    pass
            with _force_lock:
                _force_meta["connected"] = False
                if not ok:
                    _force_meta["fails"] += 1
        if not ok:
            with _force_lock:
                fails = _force_meta["fails"]
            if fails >= 5:
                backoff = min(300, backoff * 3)
        time.sleep(backoff)


def start_force_thread():
    threading.Thread(target=_force_worker, name="force-order", daemon=True).start()


def force_events(symbol, max_age=FORCE_MAX_AGE):
    """取某币近 N 秒的强平事件（按时间升序）。"""
    cutoff = int((time.time() - max_age) * 1000)
    with _force_lock:
        dq = list(_force_events.get(symbol) or ())
    return [e for e in dq if e[0] >= cutoff]


def _klines_raw(symbol: str, interval: str, limit: int):
    """直接请求币安现货 K 线，返回原始数组。"""
    resp = _http.get(
        BASE_URL + "/api/v3/klines",
        params={"symbol": symbol, "interval": interval, "limit": limit},
        timeout=12,
    )
    resp.raise_for_status()
    return resp.json()


def _multiplier(symbol: str):
    """千倍币前缀 -> (基础交易对, 价格倍数)；非千倍币返回 (symbol, 1.0)。

    币安现货没有 1000PEPE / 1000SHIB 这类合约符号，但同标的的现货对
    （PEPEUSDT、SHIBUSDT）存在，价格相差正好是指数倍，可换算复用。
    """
    base = symbol[:-4] if symbol.endswith("USDT") else symbol
    m = _FUT_MULT_RE.match(base)
    if not m:
        return symbol, 1.0
    prefix = base[: len(base) - len(m.group(1))]
    mult = 1_000_000.0 if prefix == "1M" else float(prefix)
    return m.group(1) + "USDT", mult


def fetch_klines(symbol: str, interval: str, limit: int, with_taker: bool = False):
    """拉取指定交易对的 K 线，返回标准化蜡烛列表。

    with_taker=True 时附带主动买入成交量（taker buy base volume），用于主流币资金流向判断。
    千倍合约币（1000PEPE 等）现货无同名符号时，自动降级到基础币现货并按倍数换算价格与成交量。
    """
    mult = 1.0
    try:
        raw = _klines_raw(symbol, interval, limit)
    except Exception:  # noqa: BLE001
        alt, mult = _multiplier(symbol)
        if alt != symbol and mult != 1.0:
            try:
                raw = _klines_raw(alt, interval, limit)
            except Exception:  # noqa: BLE001 - 基础币也没有现货，交给 Hyperliquid K 线兜底
                return ifc.fetch_candles(symbol[:-4], interval, limit)
        else:
            # 合约独有币（FARTCOIN 等）现货没有，用 Hyperliquid 同标的 K 线
            return ifc.fetch_candles(symbol[:-4], interval, limit)
    out = []
    for k in raw:
        row = {
            "t": int(k[0]), "o": float(k[1]) * mult, "h": float(k[2]) * mult,
            "l": float(k[3]) * mult, "c": float(k[4]) * mult, "v": float(k[5]) / mult,
        }
        if with_taker:
            row["tb"] = (float(k[9]) if len(k) > 9 else 0.0) / mult
            row["qv"] = float(k[7]) if len(k) > 7 else 0.0
            row["tbq"] = float(k[10]) if len(k) > 10 else 0.0
        out.append(row)
    return out


def is_altcoin(symbol: str, futures_only: bool = True) -> bool:
    """判断一个 USDT 交易对是否纳入监控。

    监控范围包含 BTC 与 U 本位合约，排除稳定币、杠杆代币。
    futures_only=True 时额外要求存在 USDT 永续合约；False 时为全市场。
    """
    if not symbol.endswith("USDT"):
        return False
    base = symbol[:-4]
    if base in STABLECOINS:
        return False
    for suffix in LEVERAGE_SUFFIXES:
        if base.endswith(suffix) and base[: -len(suffix)] in LEVERAGE_BASES:
            return False
    if futures_only:
        with _futures_lock:
            if _futures_symbols:
                return symbol in _futures_symbols
    return True


def fetch_tickers(scope="all", fill_all=True):
    """拉取全市场 24h ticker。

    scope='all' 返回币安全部在线 USDT 交易对（U 本位合约 + 纯现货）；
    'futures' 只返回有 USDT 永续合约的币；'spot' 只返回没有合约的纯现货币。
    fill_all=True 时把全量 USDT 价格写入兜底缓存（供 /api/live 使用）。
    每行附带 futures 布尔字段（是否有 U 本位合约）与 dayChange（当日涨幅，0 点基准）。
    """
    resp = _http.get(BASE_URL + "/api/v3/ticker/24hr", timeout=25)
    resp.raise_for_status()
    raw = resp.json()

    # 无论是否筛选，都把全量 USDT 价格写入兜底缓存（供 /api/live 使用）
    # 已停止交易的旧代码不写入，避免 /api/live 继续给下架币返回过期价格。
    if fill_all:
        all_map = {}
        for item in raw:
            sym = item.get("symbol", "")
            if not sym.endswith("USDT"):
                continue
            if not is_tradable(sym):
                continue
            try:
                all_map[sym] = {
                    "price": float(item["lastPrice"]),
                    "open": float(item["openPrice"]),
                    "high": float(item["highPrice"]),
                    "low": float(item["lowPrice"]),
                    "vol": float(item["quoteVolume"]),
                    "chg": float(item["priceChangePercent"]),
                    "ts": 0,  # REST 数据，非实时推送
                }
            except (KeyError, ValueError, TypeError):
                continue
        with _all_lock:
            _all_tickers.clear()
            _all_tickers.update(all_map)
    else:
        all_map = None

    futures_only = scope == "futures"
    spot_only = scope == "spot"
    with _futures_lock:
        fut_set = set(_futures_symbols)
    if not fut_set:
        # 冷启动时内存清单可能还没拉回来，先读本地兜底文件，避免把现货币全判成“无合约”
        try:
            if os.path.exists(FUTURES_LIST_FILE):
                with open(FUTURES_LIST_FILE, encoding="utf-8") as f:
                    fut_set = set(json.load(f))
        except (OSError, ValueError):
            fut_set = set()
    # 合约对现货常带乘数前缀（1000PEPE、1000SHIB、1MBABYDOGE…），
    # 归一化出 base 集合，避免把 PEPE 这类有合约的币错标成“纯现货”。
    fut_bases = set()
    for fsym in fut_set:
        if not fsym.endswith("USDT"):
            continue
        fb = fsym[:-4]
        fut_bases.add(fb)
        mm = _FUT_MULT_RE.match(fb)
        if mm:
            fut_bases.add(mm.group(1))
    rows = []
    for item in raw:
        symbol = item.get("symbol", "")
        if not symbol.endswith("USDT"):
            continue
        base = symbol[:-4]
        if base in STABLECOINS:
            continue
        skip = False
        for suffix in LEVERAGE_SUFFIXES:
            if base.endswith(suffix) and base[: -len(suffix)] in LEVERAGE_BASES:
                skip = True
                break
        if skip:
            continue
        if not is_tradable(symbol):
            continue  # 排除币安已停止交易的旧交易对，例如 LIT、VIC
        has_futures = (symbol in fut_set) or (base in fut_bases)
        if futures_only and not has_futures:
            continue
        if spot_only and has_futures:
            continue
        try:
            price = float(item["lastPrice"])
            dc = day_change(symbol, price)
            rows.append({
                "symbol": symbol,
                "base": base,
                "futures": has_futures,
                "aliases": [old for old, new in ALIAS_TO_CURRENT.items() if new == base],
                "price": price,
                "change": float(item["priceChangePercent"]),  # 24h 涨跌（保留）
                "dayChange": dc,                                # 当日涨幅（0点基准）
                "changeAbs": float(item["priceChange"]),
                "open": float(item["openPrice"]),
                "high": float(item["highPrice"]),
                "low": float(item["lowPrice"]),
                "vol": float(item["quoteVolume"]),
                "trades": int(item["count"]),
            })
        except (KeyError, ValueError, TypeError):
            continue
    rows.sort(key=lambda r: r["vol"], reverse=True)
    return rows


def _all_ticker_worker():
    """后台定时刷新全市场 ticker，保证 /api/live 兜底数据新鲜。"""
    while True:
        try:
            fetch_tickers(scope="all", fill_all=True)  # 仅刷新兜底缓存
        except Exception:  # noqa: BLE001
            pass
        time.sleep(ALL_TTL)


# ============ 资金流向：主力买入/卖出 USDT 金额 + 盘口挂单金额 ============

FLOW_TTL = 180        # 全市场资金流一轮的间隔（秒）
FLOW_BATCH = 24       # 每批并发请求的交易对数量
FLOW_MINUTES = 15     # 默认统计窗口（分钟）

_flow_cache = {}      # symbol -> {buy, sell, net, total, win, ts}
_flow_meta = {"ts": 0.0, "scanned": 0, "total": 0, "running": False, "rounds": 0}
_flow_lock = threading.Lock()
_book_cache = {}      # symbol -> 盘口快照
_book_lock = threading.Lock()
_BOOK_TTL = 12        # 盘口缓存秒数


def compute_flow(symbol, minutes=FLOW_MINUTES):
    """统计近 N 分钟主动买入 / 主动卖出的 USDT 金额。

    使用 1 分钟 K 线的 quoteAssetVolume（总成交额）与 takerBuyQuoteAssetVolume（主动买入额），
    两者相减即为主动卖出额。这两个字段都是计价货币（USDT）金额，可直接展示。
    """
    minutes = max(3, min(60, int(minutes)))
    rows = fetch_klines(symbol, "1m", minutes + 2, with_taker=True)
    if not rows:
        return None
    # 去掉最后一根尚未收盘的 K 线，避免金额在分钟内反复跳动
    closed = rows[:-1] if len(rows) > 1 else rows
    seg = closed[-minutes:]
    if not seg:
        return None
    buy = sum(k.get("tbq", 0.0) for k in seg)
    total = sum(k.get("qv", 0.0) for k in seg)
    if total <= 0:
        return None
    sell = max(0.0, total - buy)
    return {
        "buy": round(buy, 2),
        "sell": round(sell, 2),
        "net": round(buy - sell, 2),
        "total": round(total, 2),
        "win": minutes,
        "ts": int(time.time() * 1000),
    }


# ============ 建仓观察（吸筹结构） ============
# 只用公开 K 线：低点抬高 + 涨放量跌缩量 + 主动净流入，三项打分。
# 持仓量 / 资金费率来自合约接口，当前网络不可达时为 None，不参与打分（前端显示“暂缺”）。
ACCUM_TTL = 300           # 5 分钟一轮
ACCUM_KLINE = 500         # 4h × 500 ≈ 83 天
ACCUM_WORKERS = 12        # 并发抓 K 线，全量约 350 个币控制在 20 秒出头

_accum_lock = threading.Lock()
_accum_cache = {"data": None, "ts": 0.0}
_accum_prog = {"done": 0, "total": 0}
_accum_force = {"v": False}   # 「重新扫描」置位，后台线程提前醒来
_accum_hist = {}          # sym -> {"fail": price, "state": str, "ts": epoch}

ACCUM_WIN_RATE = 49       # 历史同类 20 日胜率（60 币 / 540 天回测）
ACCUM_MAX_DD = -14        # 平均最大回撤


def analyze_accum(sym, base, price):
    """对单个交易对做建仓结构判定，返回卡片数据或 None。"""
    k = fetch_klines(sym, "4h", ACCUM_KLINE, with_taker=True)
    n = len(k)
    if n < 120 or price <= 0:
        return None
    o = [x["o"] for x in k]
    h = [x["h"] for x in k]
    low = [x["l"] for x in k]
    c = [x["c"] for x in k]
    v = [x["v"] for x in k]
    qv = [x.get("qv", 0.0) for x in k]
    tbq = [x.get("tbq", 0.0) for x in k]

    ref = c[-31]
    chg30 = (price - ref) / ref * 100 if ref else 0.0
    hi = max(h[-ACCUM_KLINE:])
    dd_hi = (price - hi) / hi * 100 if hi else 0.0

    low_a = min(low[-30:-20])
    low_b = min(low[-20:-10])
    low_c = min(low[-10:])
    rising = low_b > low_a and low_c > low_b * 0.985
    cond_struct = bool(rising and 2 <= chg30 <= 32 and dd_hi <= -18)

    ups = [v[i] for i in range(n - 30, n) if c[i] >= o[i]]
    dns = [v[i] for i in range(n - 30, n) if c[i] < o[i]]
    vr = (sum(ups) / len(ups)) / (sum(dns) / len(dns)) if ups and dns and sum(dns) else 0.0
    shrink = v[-1] < (sum(v[-11:-1]) / 10) * 0.85 if n > 11 else False
    cond_vol = bool(vr >= 1.15 or (shrink and price >= o[-1]))

    tb_sum = sum(tbq[-30:])
    q_sum = sum(qv[-30:])
    buy_ratio = tb_sum / q_sum if q_sum > 0 else 0.0
    cond_flow = bool(q_sum > 0 and buy_ratio >= 0.52)

    cond_contract = None  # 合约持仓量 / 资金费率：数据源不可达时缺省

    score = int(cond_struct) + int(cond_vol) + int(cond_flow)
    if score >= 3:
        state = "candidate"
    elif score == 2 and cond_struct:
        state = "watch"
    else:
        return None

    fail = round(low_c * 0.99, 8)
    return {
        "sym": sym, "base": base, "price": price, "state": state, "score": score,
        "chg30": round(chg30, 2), "ddHi": round(dd_hi, 2),
        "conds": {"struct": cond_struct, "vol": cond_vol, "flow": cond_flow, "contract": cond_contract},
        "entry": [round(price * 0.985, 8), round(price * 1.008, 8)],
        "fail": fail, "pos": 5,
        "win": ACCUM_WIN_RATE, "maxDd": ACCUM_MAX_DD,
        "flowNet": round(tb_sum - (q_sum - tb_sum), 2),
        "buyRatio": round(buy_ratio * 100, 1),
        "ts": int(time.time() * 1000),
    }


def scan_accum():
    """扫描全部在线币种（合约 + 纯现货），聚合成建仓候选 / 观察 / 已失效三类。"""
    rows = fetch_tickers()
    price_map = {r["symbol"]: r["price"] for r in rows}
    fut_map = {r["symbol"]: bool(r.get("futures")) for r in rows}
    items = []
    with _accum_lock:
        _accum_prog["done"] = 0
        _accum_prog["total"] = len(rows)

    def work(r):
        try:
            res = analyze_accum(r["symbol"], r["base"], r["price"])
            if res:
                res["futures"] = bool(r.get("futures"))
            return res
        except Exception:  # noqa: BLE001
            return None

    with ThreadPoolExecutor(max_workers=ACCUM_WORKERS) as pool:
        for res in pool.map(work, rows):
            if res:
                items.append(res)
            with _accum_lock:
                _accum_prog["done"] += 1

    now = time.time()
    expired = []
    with _accum_lock:
        for it in items:
            prev = _accum_hist.get(it["sym"])
            _accum_hist[it["sym"]] = {"fail": it["fail"], "state": it["state"], "ts": now,
                                      "since": (prev or {}).get("since", now)}
        for sym, rec in list(_accum_hist.items()):
            if now - rec["ts"] > 86400:
                _accum_hist.pop(sym, None)
                continue
            # 币已下架/停牌：历史观察记录一并清掉，避免列表里留下点不开的币
            if sym not in price_map and not is_tradable(sym):
                _accum_hist.pop(sym, None)
                continue
            if rec.get("state") in ("candidate", "watch"):
                px = price_map.get(sym)
                if px and px < rec["fail"]:
                    rec["state"] = "expired"
                    rec["ts"] = now
                    expired.append({
                        "sym": sym, "base": sym[:-4], "price": px, "state": "expired",
                        "score": 0, "fail": rec["fail"], "ts": int(now * 1000),
                        "futures": fut_map.get(sym, True),
                    })

    order = {"candidate": 0, "watch": 1, "expired": 2}
    items.sort(key=lambda x: (order.get(x["state"], 3), -x.get("flowNet", 0)))
    items = [x for x in items if x["state"] != "expired"] + expired
    return {
        "items": items,
        "scanned": len(rows),
        "total": len(rows),
        "hasContract": False,
        "winRate": ACCUM_WIN_RATE,
        "maxDd": ACCUM_MAX_DD,
        "ts": int(time.time() * 1000),
    }


def _accum_worker():
    while True:
        try:
            data = scan_accum()
            with _accum_lock:
                _accum_cache["data"] = data
                _accum_cache["ts"] = time.time()
        except Exception:  # noqa: BLE001
            pass
        # 分段睡眠：点「重新扫描」时能在一秒内醒来
        slept = 0
        while slept < ACCUM_TTL:
            if _accum_force["v"]:
                _accum_force["v"] = False
                break
            time.sleep(1)
            slept += 1


def _accum_thread_delayed():
    time.sleep(12)  # 稍等行情请求高峰过去，尽快开始首扫
    _accum_worker()


def start_accum_thread():
    threading.Thread(target=_accum_thread_delayed, name="accum-scan", daemon=True).start()


@app.route("/api/accum")
def api_accum():
    if request.args.get("force"):
        _accum_force["v"] = True
    with _accum_lock:
        data = _accum_cache["data"]
        ts = _accum_cache["ts"]
        prog = dict(_accum_prog)
    # 首扫还没跑完：立刻返回进度，别让请求阻塞二三十秒
    if data is None:
        cached = _cache.get("data") or []
        total = prog.get("total") or len(cached)
        return jsonify({
            "items": [], "scanned": prog.get("done", 0), "total": total,
            "scanning": True, "hasContract": False,
            "winRate": ACCUM_WIN_RATE, "maxDd": ACCUM_MAX_DD,
            "ts": int(time.time() * 1000), "cacheAge": 0,
        })
    out = dict(data)
    out["cacheAge"] = int(time.time() - ts)
    return jsonify(out)


def compute_book(symbol, limit=100):
    """统计当前订单簿前 N 档的买单 / 卖单挂单金额（USDT）。"""
    resp = _http.get(
        BASE_URL + "/api/v3/depth",
        params={"symbol": symbol, "limit": limit},
        timeout=8,
    )
    resp.raise_for_status()
    d = resp.json()
    bids = [(float(p), float(q)) for p, q in d.get("bids", []) if float(q) > 0]
    asks = [(float(p), float(q)) for p, q in d.get("asks", []) if float(q) > 0]
    if not bids and not asks:
        return None
    bid_usd = sum(p * q for p, q in bids)
    ask_usd = sum(p * q for p, q in asks)
    return {
        "bidUsd": round(bid_usd, 2),
        "askUsd": round(ask_usd, 2),
        "ratio": round(ask_usd / bid_usd, 3) if bid_usd > 0 else None,
        "spread": round((asks[0][0] - bids[0][0]) / bids[0][0] * 100, 4)
        if bids and asks and bids[0][0] > 0 else None,
        "levels": len(bids) + len(asks),
        "ts": int(time.time() * 1000),
    }


def _flow_worker():
    """后台分批扫描全市场资金流，按 24h 成交额从大到小，优先覆盖活跃币。"""
    time.sleep(15)  # 等全市场 ticker 首轮就绪
    while True:
        started = time.time()
        try:
            with _all_lock:
                snap = dict(_all_tickers)
            # ticker 还没就绪时短暂等待重试，不要空转到下一轮
            if not snap:
                time.sleep(8)
                continue
            syms = [s for s in snap if is_altcoin(s, futures_only=False) and is_tradable(s)]
            syms.sort(key=lambda s: (snap.get(s) or {}).get("vol", 0.0), reverse=True)
            with _flow_lock:
                _flow_meta["total"] = len(syms)
                _flow_meta["running"] = True
            done = 0

            def work(sym):
                try:
                    f = compute_flow(sym)
                    if f:
                        with _flow_lock:
                            _flow_cache[sym] = f
                except Exception:  # noqa: BLE001
                    pass

            for i in range(0, len(syms), FLOW_BATCH):
                batch = syms[i:i + FLOW_BATCH]
                with ThreadPoolExecutor(max_workers=6) as pool:
                    list(pool.map(work, batch))
                done += len(batch)
                with _flow_lock:
                    _flow_meta["scanned"] = done
                    _flow_meta["ts"] = time.time()
                time.sleep(0.6)
            with _flow_lock:
                _flow_meta["running"] = False
                _flow_meta["rounds"] += 1
        except Exception:  # noqa: BLE001
            with _flow_lock:
                _flow_meta["running"] = False
        elapsed = time.time() - started
        time.sleep(max(10.0, FLOW_TTL - elapsed))


def start_flow_thread():
    threading.Thread(target=_flow_worker, name="flow-scan", daemon=True).start()


def _heatmap_prewarm_worker():
    """给热门合约币预热 Hyperliquid 真实清算档位。

    免 key 每天 100 credits、每币 5 credits。这里每天只预热成交额最高的 8 个币
    （40 credits），其余 60 留给用户主动打开的币；档位缓存 24 小时，与配额重置同步。
    """
    time.sleep(45)
    while True:
        try:
            if not ifc.quota_blocked():
                rows = fetch_tickers("futures", fill_all=False)
                done = 0
                for r in rows[:80]:
                    if done >= 8 or not ifc.budget_ok(cost=5, reserve=60):
                        break
                    base = r["base"]
                    if not ifc.to_market(base) or ifc.cached_map(base):
                        continue
                    try:
                        ifc.fetch_map(base)
                        done += 1
                    except Exception:  # noqa: BLE001 - 单个币失败不影响其余
                        continue
                    time.sleep(1.2)
        except Exception:  # noqa: BLE001
            pass
        time.sleep(86400)


def start_heatmap_prewarm_thread():
    threading.Thread(target=_heatmap_prewarm_worker, name="heatmap-prewarm", daemon=True).start()


@app.route("/api/flows")
def api_flows():
    """全市场近 N 分钟主动买卖金额（轻量，供列表展示）。"""
    with _flow_lock:
        data = {s: v for s, v in _flow_cache.items() if is_altcoin(s, futures_only=False)}
        meta = dict(_flow_meta)
    return jsonify({
        "data": data,
        "count": len(data),
        "meta": meta,
        "ts": int(time.time() * 1000),
    })


@app.route("/api/flow")
def api_flow():
    """单个交易对的资金流详情：主动买入/卖出/净额 + 盘口卖单挂单金额。"""
    symbol = request.args.get("symbol", "").upper()
    if not symbol.endswith("USDT") or len(symbol) < 6 or not symbol.isalnum():
        return jsonify({"error": "无效的交易对"}), 400
    try:
        minutes = int(request.args.get("minutes", FLOW_MINUTES))
    except ValueError:
        minutes = FLOW_MINUTES
    try:
        flow = compute_flow(symbol, minutes)
    except Exception as exc:  # noqa: BLE001
        return jsonify({"error": f"资金流获取失败: {exc}"}), 502
    if not flow:
        return jsonify({"error": "暂无成交数据"}), 404

    now = time.time()
    book = None
    with _book_lock:
        cached = _book_cache.get(symbol)
        if cached and now - cached.get("_ts", 0) < _BOOK_TTL:
            book = {k: v for k, v in cached.items() if k != "_ts"}
    if book is None:
        try:
            book = compute_book(symbol)
            if book:
                with _book_lock:
                    if len(_book_cache) > 800:
                        _book_cache.clear()
                    _book_cache[symbol] = dict(book, _ts=now)
        except Exception:  # noqa: BLE001
            book = None
    return jsonify({
        "symbol": symbol,
        "flow": flow,
        "book": book,
        "ts": int(time.time() * 1000),
    })


def start_all_ticker_thread():
    t = threading.Thread(target=_all_ticker_worker, name="all-ticker", daemon=True)
    t.start()


# ---------------------------------------------------------------------------
# 币种图标：服务端代理 + 本地缓存（浏览器只访问本站，避免第三方 CDN 被墙或跨境慢）
# ---------------------------------------------------------------------------
ICON_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "icons")
ICON_SOURCES = (
    "https://assets.coincap.io/assets/icons/{b}@2x.png",
    "https://cdn.jsdelivr.net/gh/spothq/cryptocurrency-icons@master/128/color/{b}.png",
)
_icon_mem = {}
_icon_miss = {}
_icon_progress = {"done": 0, "total": 0, "hit": 0}


def _icon_fetch(base):
    b = base.lower()
    for tpl in ICON_SOURCES:
        try:
            r = _http.get(tpl.format(b=b), timeout=6)
            if r.status_code == 200 and len(r.content) > 300 and \
                    r.headers.get("content-type", "").startswith("image"):
                return r.content
        except Exception:
            continue
    return None


def _icon_ensure(base):
    """返回图标字节；没有则抓取并落盘，失败返回 None。"""
    b = "".join(c for c in base.upper() if c.isalnum())[:16]
    if not b:
        return None
    if b in _icon_mem:
        return _icon_mem[b]
    path = os.path.join(ICON_DIR, b + ".png")
    if os.path.exists(path):
        try:
            with open(path, "rb") as f:
                data = f.read()
            if data:
                _icon_mem[b] = data
                return data
        except Exception:
            pass
    miss_at = _icon_miss.get(b)
    if miss_at and time.time() - miss_at < 3600:
        return None
    data = _icon_fetch(b)
    if not data:
        _icon_miss[b] = time.time()
        return None
    _icon_mem[b] = data
    try:
        os.makedirs(ICON_DIR, exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
    except Exception:
        pass
    return data


@app.route("/coinicon/<base>.png")
def coin_icon(base):
    data = _icon_ensure(base)
    if not data:
        return Response("", status=404, mimetype="image/png")
    return Response(data, mimetype="image/png",
                    headers={"Cache-Control": "public, max-age=604800"})


def _warm_icons():
    """启动后在后台把成交额靠前的币图标抓到本地，首屏直接命中缓存。"""
    time.sleep(8)
    bases = []
    try:
        r = _http.get(BASE_URL + "/api/v3/ticker/24hr", timeout=25)
        rows = [t for t in r.json() if str(t.get("symbol", "")).endswith("USDT")]
        rows.sort(key=lambda t: -float(t.get("quoteVolume") or 0))
        for t in rows[:560]:
            b = t["symbol"][:-4]
            if b not in bases:
                bases.append(b)
    except Exception:
        return
    _icon_progress["total"] = len(bases)

    def work(b):
        try:
            if _icon_ensure(b):
                _icon_progress["hit"] += 1
        except Exception:
            pass
        _icon_progress["done"] += 1

    with ThreadPoolExecutor(max_workers=8) as ex:
        list(ex.map(work, bases))


threading.Thread(target=_warm_icons, daemon=True).start()


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/pay")
def phantom_pay_page():
    """Phantom 内置浏览器支付页：在 Phantom 内点击 Solana Pay 链接确认转账。"""
    uri = f"solana:{PAY_ADDRESS}?amount={PAY_AMOUNT}&spl-token={USDT_MINT}"
    return render_template(
        "pay.html",
        address=PAY_ADDRESS,
        amount=PAY_AMOUNT,
        uri=uri,
        sharecode=request.args.get("sharecode", ""),
        lang=request.args.get("lang", "zh"),
    )


@app.route("/api/tickers")
def api_tickers():
    now = time.time()
    scope = request.args.get("scope", "all")
    if scope not in ("futures", "all", "spot"):
        scope = "all"
    # 冷启动时状态可能还没加载：先同步补一次，避免首个列表混入已下架币（如 VIC）。
    if not _spot_status:
        try:
            refresh_spot_status()
        except Exception:  # noqa: BLE001
            pass
    # 缓存始终存全量（合约 + 现货），切换范围时只做过滤，不用重新拉整表
    with _cache_lock:
        data = _cache["data"]
        stale = data is None or now - _cache["ts"] >= CACHE_TTL
        if stale:
            try:
                data = fetch_tickers(scope="all")
            except Exception as exc:  # noqa: BLE001
                return jsonify({"error": f"行情接口请求失败: {exc}"}), 502
            _cache["data"] = data
            _cache["ts"] = now
            _cache["scope"] = "all"
    fut_n = sum(1 for r in data if r.get("futures"))
    counts = {"all": len(data), "futures": fut_n, "spot": len(data) - fut_n}
    if scope == "futures":
        data = [r for r in data if r.get("futures")]
    elif scope == "spot":
        data = [r for r in data if not r.get("futures")]
    with _day_lock:
        base_date = _day_base_date
        base_count = len(_day_base)
    return jsonify({
        "data": data,
        "count": len(data),
        "counts": counts,
        "serverTime": int(now * 1000),
        "source": BASE_URL,
        "scope": scope,
        "dayBaseDate": base_date,
        "dayBaseCount": base_count,
        "spotStatusLoaded": bool(_spot_status),
        "spotStatusTs": _spot_status_meta["ts"],
    })


@app.route("/api/stopped")
def api_stopped():
    """返回币安已停止交易（状态非 TRADING）的 USDT 交易对。

    公开 ticker 会保留已下架/已停牌的旧代码，前端旧缓存、持仓和建仓观察里
    可能残留这些币（点开只有「已停止交易」，没有 K 线）。前端据此一键剔除。
    """
    with _spot_status_lock:
        rows = []
        for sym, st in _spot_status.items():
            if st == "TRADING" or not sym.endswith("USDT"):
                continue
            base = sym[:-4]
            alias_base = SYMBOL_ALIASES.get(base)
            alias_sym = (alias_base + "USDT") if alias_base else None
            alias_tr = (_spot_status.get(alias_sym) == "TRADING") if alias_sym else None
            rows.append({
                "symbol": sym, "status": st,
                "alias": alias_base, "aliasSymbol": alias_sym, "aliasTradable": alias_tr,
            })
    return jsonify({
        "data": rows,
        "count": len(rows),
        "loaded": bool(_spot_status),
        "ts": int(time.time() * 1000),
    })


@app.route("/api/force-status")
def api_force_status():
    """币安强平流的连接与样本状态（诊断用）。"""
    with _force_lock:
        meta = dict(_force_meta)
        syms = len(_force_events)
        total = sum(len(v) for v in _force_events.values())
    return jsonify({
        "connected": bool(meta.get("connected")),
        "count": int(meta.get("count") or 0),
        "fails": int(meta.get("fails") or 0),
        "symbols": syms,
        "buffered": total,
        "lastTs": meta.get("ts") or 0,
    })


@app.route("/api/klines")
def api_klines():
    symbol = request.args.get("symbol", "").upper()
    interval = request.args.get("interval", "1h")
    try:
        limit = min(max(int(request.args.get("limit", 48)), 1), 200)
    except ValueError:
        limit = 48
    # 允许任意 USDT 交易对：用户持仓的币、点开的币都可能有 K 线需求，
    # 不强制要求"有合约"（仅做基本合法性校验，防止乱传 symbol）
    if not symbol.endswith("USDT") or len(symbol) < 6 or not symbol.isalnum():
        return jsonify({"error": "无效的交易对"}), 400
    if interval not in {"15m", "1h", "4h", "1d"}:
        interval = "1h"
    with _spot_status_lock:
        spot_status = _spot_status.get(symbol)
    if spot_status and spot_status != "TRADING":
        base = symbol[:-4]
        alias = SYMBOL_ALIASES.get(base)
        if alias:
            return jsonify({
                "error": f"{base} 已更名为 {alias}，请查看 {alias}/USDT",
                "renamedTo": alias + "USDT",
            }), 409
        return jsonify({"error": f"{base}/USDT 已被币安停止交易，无法获取实时K线"}), 409
    try:
        candles = fetch_klines(symbol, interval, limit)
        return jsonify({"data": candles, "symbol": symbol, "interval": interval})
    except Exception as exc:  # noqa: BLE001
        return jsonify({"error": f"K线接口请求失败: {exc}"}), 502


# 时间范围预设：范围 -> (K线周期, 根数)
HEATMAP_RANGES = {
    "24h": ("15m", 96),
    "3d": ("1h", 72),
    "7d": ("4h", 42),
    "30d": ("1d", 30),
}


def build_ironflow_heatmap(raw, candles, symbol, rng):
    """把 Ironflow 的真实历史清算档位转换成前端渲染结构。

    与 CoinGlass 不同，Ironflow 免 key 只给「过去 24h 清算最密集的若干价位档」
    （离散点：价格 / 方向 / 笔数 / 清算量），没有连续时间网格。这里：
      - 用币安 K 线铺出价格轴与时间轴背景；
      - 把每个真实清算档位按价格落位、用高斯核向邻近档位扩散，形成连续热力带；
      - 清算量按真实 total_size × 价格换算成 USDT，多空按现价上下拆分。
    数据真实但为「已发生清算」，不是未来预测，前端标注为 Hyperliquid 真实清算。
    """
    levels = raw.get("levels") or []
    if not levels or len(candles) < 8:
        return None
    view = candles[-96:]
    cols = len(view)
    highs = [k["h"] for k in view]
    lows = [k["l"] for k in view]
    max_h, min_l = max(highs), min(lows)
    close = view[-1]["c"]
    # 价格轴需要同时覆盖 K 线与真实清算档位，避免档位落在画布外
    lv_prices = [lv["price"] for lv in levels]
    lo = min(min_l, min(lv_prices))
    hi = max(max_h, max(lv_prices))
    pad = (hi - lo) * 0.05 or hi * 0.01 or 1e-8
    lo, hi = lo - pad, hi + pad
    rows = 80
    step = (hi - lo) / rows
    centers = [lo + step * (i + 0.5) for i in range(rows)]

    # 每个档位的真实清算金额（USDT）= 币数量 × 价格
    sigma = max(step * 2.2, (hi - lo) * 0.012)
    profile_raw = [0.0] * rows
    amount_raw = [0.0] * rows
    for lv in levels:
        px, size = lv["price"], lv["size"]
        usd = size * px if size > 0 else 0.0
        count = lv["count"]
        for b, p in enumerate(centers):
            w = math.exp(-((p - px) / sigma) ** 2)
            # 强度综合清算笔数与金额，避免小额高频档位被淹没
            profile_raw[b] += (count * 0.6 + (usd / 1000.0) * 0.4) * w
            amount_raw[b] += usd * w

    p_top = max(profile_raw) or 1.0
    profile = [int(round(min(1.0, v / p_top) * 100)) for v in profile_raw]
    amounts = [round(v, 2) for v in amount_raw]

    # 真实档位只有离散价位、无逐时序列：沿时间轴铺成连续横向条带，
    # 用成交量做轻微调制，使条带随时间有厚薄变化而非完全平直。
    vol = [(k["v"] or 0.0) for k in view]
    vmax = max(vol) or 1.0
    grid = []
    for b in range(rows):
        base = min(1.0, profile_raw[b] / p_top)
        row = [int(round(max(0.0, min(1.0, base * (0.65 + 0.35 * vol[c] / vmax))) * 100))
               for c in range(cols)]
        grid.append(row)

    longs = [(amounts[i], centers[i]) for i in range(rows) if centers[i] < close * 0.997]
    shorts = [(amounts[i], centers[i]) for i in range(rows) if centers[i] > close * 1.003]
    long_max = max(longs) if longs else (0.0, close)
    short_max = max(shorts) if shorts else (0.0, close)

    long_total = sum(amounts[i] for i in range(rows) if centers[i] < close)
    short_total = sum(amounts[i] for i in range(rows) if centers[i] > close)
    both = long_total + short_total
    long_pct = int(round(long_total / both * 100)) if both else 50
    short_pct = 100 - long_pct
    ratio = round(long_total / short_total, 2) if short_total > 0 else None

    def peak_side(items):
        chosen = []
        for strength, price in sorted(items, reverse=True):
            if strength <= 0:
                continue
            if all(abs(price - p) / close * 100 >= 0.8 for _, p in chosen):
                chosen.append((strength, price))
            if len(chosen) >= 3:
                break
        return [
            {"price": p, "strength": round(s / (max(amounts) or 1.0), 2),
             "distancePct": round((p - close) / close * 100, 2)}
            for s, p in chosen
        ]

    return {
        "symbol": symbol,
        "price": close,
        "priceMin": lo, "priceMax": hi,
        "rows": rows, "cols": cols,
        "prices": [round(p, 10) for p in centers],
        "grid": grid,
        "profile": profile,
        "amounts": amounts,
        "candles": view,
        "pool": round(sum(amounts), 2),
        "longMax": {"price": long_max[1], "strength": round(long_max[0] / (max(amounts) or 1.0), 2),
                    "distancePct": round((long_max[1] - close) / close * 100, 2)},
        "shortMax": {"price": short_max[1], "strength": round(short_max[0] / (max(amounts) or 1.0), 2),
                     "distancePct": round((short_max[1] - close) / close * 100, 2)},
        "longZones": peak_side(longs),
        "shortZones": peak_side(shorts),
        "longTotal": round(long_total, 2),
        "shortTotal": round(short_total, 2),
        "longPct": long_pct, "shortPct": short_pct, "ratio": ratio,
        "tFrom": view[0]["t"], "tTo": view[-1]["t"],
        "model": "ironflow",
        "source": "Hyperliquid",
        "levelCount": len(levels),
        "modelNote": "数据源：Hyperliquid 真实已发生清算（Ironflow 免费接口，约 24 小时）",
        "ts": int(time.time() * 1000),
    }


def build_ironflow_map_heatmap(raw, candles, symbol, rng):
    """把 Ironflow 全市场清算地图转换成前端渲染结构。

    与 liquidation-levels（已发生清算）不同，清算地图给的是「当前所有未平仓头寸的
    真实强平价位」，更接近 CoinGlass 热力图的口径：某价位一旦被触碰会爆掉多少金额。

    免 key 每次只返回距离标记价 10% 内金额最大的 10 个档位，因此：
      - 真实档位负责「关键价位与金额」（标签、多空合计都用真实值）；
      - 时间维度用成交量和 K 线估算模型做底纹填充，保证图形连续可读。
    前端标注为 Hyperliquid 清算档位（真实值 + 模型铺底）。
    """
    levels = raw.get("levels") or []
    if not levels or len(candles) < 8:
        return None
    view = candles[-96:]
    cols = len(view)
    close = view[-1]["c"]
    mark = raw.get("mark") or close
    max_h = max(k["h"] for k in view)
    min_l = min(k["l"] for k in view)

    # 价格轴覆盖 K 线高低点、标记价与全部真实档位
    lo = min(min_l, mark, min(lv["lo"] for lv in levels))
    hi = max(max_h, mark, max(lv["hi"] for lv in levels))
    pad = (hi - lo) * 0.05 or close * 0.01 or 1e-8
    lo, hi = lo - pad, hi + pad
    rows = 80
    step = (hi - lo) / rows
    centers = [lo + step * (i + 0.5) for i in range(rows)]
    # 扩散半径略大于档位间距，让 10 个真实档位连成带状而不是孤立条纹
    sigma = max(step * 1.8, (hi - lo) * 0.022)

    # 真实档位 -> 强度（高斯扩散用于上色）与金额（落在最近档位行，保持真实值）
    real = [0.0] * rows
    amounts = [0.0] * rows
    for lv in levels:
        px = (lv["lo"] + lv["hi"]) / 2
        usd = lv["long_usd"] + lv["short_usd"]
        if usd <= 0:
            continue
        for b, p in enumerate(centers):
            w = math.exp(-((p - px) / sigma) ** 2)
            if w > 0.02:
                real[b] += usd * w
        bump = max(0, min(rows - 1, int((px - lo) / step)))
        amounts[bump] += usd

    # 方向金额按现价上下归属：下方=多头爆仓，上方=空头爆仓
    long_total = sum(lv["long_usd"] for lv in levels if (lv["lo"] + lv["hi"]) / 2 < close)
    short_total = sum(lv["short_usd"] for lv in levels if (lv["lo"] + lv["hi"]) / 2 > close)

    r_top = max(real) or 1.0
    profile = [int(round(min(1.0, v / r_top) * 100)) for v in real]

    # 真实档位只有 10 个，直接铺开会留下大片纯黑断层；
    # 这里在相邻档位之间做线性过渡、两端指数衰减，形成连续的清算云。
    anchors = [(b, real[b]) for b in range(rows) if real[b] > 0]
    interp = [0.0] * rows
    if anchors:
        first_b, first_v = anchors[0]
        last_b, last_v = anchors[-1]
        for b in range(first_b):
            interp[b] = first_v * math.exp(-(first_b - b) * 0.22)
        interp[first_b] = first_v
        prev_b, prev_v = first_b, first_v
        for b, v in anchors[1:]:
            span = b - prev_b
            for k in range(1, span):
                interp[prev_b + k] = prev_v + (v - prev_v) * (k / span)
            interp[b] = v
            prev_b, prev_v = b, v
        for b in range(last_b + 1, rows):
            interp[b] = last_v * math.exp(-(b - last_b) * 0.22)
    i_top = max(interp) or 1.0

    # 底纹：K 线估算模型只作弱化背景，真实档位仍然主导
    base = build_liquidation_model(candles, rows=rows)
    base_grid = (base or {}).get("grid") or []
    vol = [(k["v"] or 0.0) for k in view]
    vavg = (sum(vol) / len(vol)) or 1.0

    grid = []
    for b in range(rows):
        brow = base_grid[b] if len(base_grid) == rows else None
        intense = min(1.0, interp[b] / i_top)
        row = []
        for c in range(cols):
            # 时间维从旧到新逐渐加深（持仓不断累积），叠成交量微扰
            timew = 0.56 + 0.38 * (c / max(1, cols - 1))
            volmod = 0.88 + 0.24 * min(2.0, vol[c] / vavg)
            v = intense * timew * volmod
            if brow is not None:
                v = max(v, brow[c] / 100.0 * 0.12 * timew)
            row.append(int(round(max(0.0, min(1.0, v)) * 100)))
        grid.append(row)

    longs = [(amounts[i], centers[i]) for i in range(rows) if centers[i] < close * 0.997 and amounts[i] > 0]
    shorts = [(amounts[i], centers[i]) for i in range(rows) if centers[i] > close * 1.003 and amounts[i] > 0]
    long_max = max(longs) if longs else (0.0, close)
    short_max = max(shorts) if shorts else (0.0, close)

    both = long_total + short_total
    long_pct = int(round(long_total / both * 100)) if both else 50
    short_pct = 100 - long_pct
    ratio = round(long_total / short_total, 2) if short_total > 0 else None

    def peak_side(items):
        chosen = []
        for strength, price in sorted(items, reverse=True):
            if strength <= 0:
                continue
            if all(abs(price - p) / close * 100 >= 0.8 for _, p in chosen):
                chosen.append((strength, price))
            if len(chosen) >= 3:
                break
        return [
            {"price": p, "strength": round(s / (max(amounts) or 1.0), 2),
             "distancePct": round((p - close) / close * 100, 2)}
            for s, p in chosen
        ]

    return {
        "symbol": symbol,
        "price": close,
        "priceMin": lo, "priceMax": hi,
        "rows": rows, "cols": cols,
        "prices": [round(p, 10) for p in centers],
        "grid": grid,
        "profile": profile,
        "amounts": [round(v, 2) for v in amounts],
        "candles": view,
        "pool": round(sum(amounts), 2),
        "longMax": {"price": long_max[1], "strength": round(long_max[0] / (max(amounts) or 1.0), 2),
                    "distancePct": round((long_max[1] - close) / close * 100, 2)},
        "shortMax": {"price": short_max[1], "strength": round(short_max[0] / (max(amounts) or 1.0), 2),
                     "distancePct": round((short_max[1] - close) / close * 100, 2)},
        "longZones": peak_side(longs),
        "shortZones": peak_side(shorts),
        "longTotal": round(long_total, 2),
        "shortTotal": round(short_total, 2),
        "longPct": long_pct, "shortPct": short_pct, "ratio": ratio,
        "tFrom": view[0]["t"], "tTo": view[-1]["t"],
        "model": "ironflow_map",
        "source": "Hyperliquid",
        "market": raw.get("market"),
        "levelCount": len(levels),
        "modelNote": "数据源：Hyperliquid 逐仓位真实强平价位（Ironflow 清算地图，10 档/10% 范围），时间轴由成交量铺底",
        "ts": int(time.time() * 1000),
    }


def build_oi_heatmap(stats, candles, symbol, rng):
    """用 Hyperliquid 真实持仓量（OI）构建清算分布。

    免费额度下逐币「真实强平档位」每天只够 20 个币（每币 5 credits），
    但全市场 OI 快照只要 1 credit 就能覆盖 369 个市场。这里用真实 OI 总量，
    按「成交量加权的持仓成本分布 × 常见杠杆档位」反推各价位的潜在强平金额：
      - 金额规模来自真实 OI（不是拍脑袋的成交额比例）；
      - 多空占比受真实资金费率影响（正费率=多头拥挤）；
      - 时间维度仍用 K 线成交量铺底。
    这是按真实持仓量推算的分布，不是交易所逐仓位强平档位，前端标注为 OI 估算。
    """
    if not stats or len(candles) < 8:
        return None
    oi = float(stats.get("oi") or 0)
    if oi <= 0:
        return None
    view = candles[-96:]
    cols = len(view)
    if cols < 8:
        return None
    close = view[-1]["c"]
    if close <= 0:
        return None
    max_h = max(k["h"] for k in view)
    min_l = min(k["l"] for k in view)
    # 高杠杆仓位的清算价可能落在近期波动区间之外，价格轴向现价上下各留 8%
    lo = min(min_l, close * 0.92)
    hi = max(max_h, close * 1.08)
    pad = (hi - lo) * 0.02 or close * 0.01
    lo, hi = lo - pad, hi + pad
    rows = 80
    step = (hi - lo) / rows
    centers = [lo + step * (i + 0.5) for i in range(rows)]

    def clamp_b(v):
        return max(0, min(rows - 1, int((v - lo) / step)))

    # 1) 成交量加权的持仓成本分布（越近的成交越可能仍持仓）
    cost_w = [0.0] * rows
    for ci, k in enumerate(view):
        typ = (k["h"] + k["l"] + k["c"]) / 3
        w = (k["v"] or 0.0) * (0.4 + 0.6 * ci / max(1, cols - 1))
        if w <= 0:
            continue
        b = clamp_b(typ)
        for d, ww in ((-1, 0.22), (0, 0.56), (1, 0.22)):
            bb = b + d
            if 0 <= bb < rows:
                cost_w[bb] += w * ww
    total_w = sum(cost_w)
    if total_w <= 0:
        return None

    # 2) 杠杆档位分布：低倍仓位更稳、占比更大；资金费率决定多空倾斜
    levs = [(5, 0.10), (10, 0.26), (20, 0.24), (25, 0.12), (50, 0.18), (100, 0.10)]
    fr = float(stats.get("funding") or 0)
    long_share = max(0.35, min(0.65, 0.5 + fr * 200))

    amounts = [0.0] * rows
    for b in range(rows):
        if cost_w[b] <= 0:
            continue
        px0 = centers[b]
        bw = cost_w[b] / total_w
        for lev, lw in levs:
            usd = oi * bw * lw
            if usd <= 0:
                continue
            # 维持保证金率按 0.4% 粗算，贴近主流交易所逐仓强平口径
            long_liq = px0 * (1 - 1.0 / lev + 0.004)
            short_liq = px0 * (1 + 1.0 / lev - 0.004)
            for px, share in ((long_liq, long_share), (short_liq, 1.0 - long_share)):
                if px < lo or px > hi:
                    continue
                amounts[clamp_b(px)] += usd * share

    # 3) 高斯扩散，让离散清算价连成热力云
    sigma = step * 1.3
    real = [0.0] * rows
    for b, a in enumerate(amounts):
        if a <= 0:
            continue
        for bb in range(max(0, b - 3), min(rows, b + 4)):
            real[bb] += a * math.exp(-((centers[bb] - centers[b]) / sigma) ** 2)

    # 扩散会重复累加，按真实 OI 归一，保证多空合计不超过持仓量本身
    total_real = sum(real)
    if total_real > 0:
        scale = min(1.0, (oi * 0.9) / total_real)
        if scale < 1.0:
            real = [v * scale for v in real]

    r_top = max(real) or 1.0
    profile = [int(round(min(1.0, v / r_top) * 100)) for v in real]

    # 4) 时间维底纹：沿用成交量的厚薄变化，越靠当前越深
    vol = [(k["v"] or 0.0) for k in view]
    vavg = (sum(vol) / len(vol)) or 1.0
    grid = []
    for b in range(rows):
        intense = min(1.0, real[b] / r_top)
        row = []
        for c in range(cols):
            timew = 0.60 + 0.36 * (c / max(1, cols - 1))
            volmod = 0.86 + 0.26 * min(2.0, vol[c] / vavg)
            row.append(int(round(max(0.0, min(1.0, intense * timew * volmod)) * 100)))
        grid.append(row)

    longs = [(real[i], centers[i]) for i in range(rows) if centers[i] < close * 0.997 and real[i] > 0]
    shorts = [(real[i], centers[i]) for i in range(rows) if centers[i] > close * 1.003 and real[i] > 0]
    long_max = max(longs) if longs else (0.0, close)
    short_max = max(shorts) if shorts else (0.0, close)
    long_total = sum(a for a, p in longs)
    short_total = sum(a for a, p in shorts)

    both = long_total + short_total
    long_pct = int(round(long_total / both * 100)) if both else 50
    short_pct = 100 - long_pct
    ratio = round(long_total / short_total, 2) if short_total > 0 else None

    def peak_side(items):
        chosen = []
        for strength, price in sorted(items, reverse=True):
            if strength <= 0:
                continue
            if all(abs(price - p) / close * 100 >= 0.8 for _, p in chosen):
                chosen.append((strength, price))
            if len(chosen) >= 3:
                break
        return [
            {"price": p, "strength": round(s / (max(real) or 1.0), 2),
             "distancePct": round((p - close) / close * 100, 2)}
            for s, p in chosen
        ]

    return {
        "symbol": symbol,
        "price": close,
        "priceMin": lo, "priceMax": hi,
        "rows": rows, "cols": cols,
        "prices": [round(p, 10) for p in centers],
        "grid": grid,
        "profile": profile,
        "amounts": [round(v, 2) for v in real],
        "candles": view,
        "pool": round(sum(real), 2),
        "longMax": {"price": long_max[1], "strength": round(long_max[0] / (max(real) or 1.0), 2),
                    "distancePct": round((long_max[1] - close) / close * 100, 2)},
        "shortMax": {"price": short_max[1], "strength": round(short_max[0] / (max(real) or 1.0), 2),
                     "distancePct": round((short_max[1] - close) / close * 100, 2)},
        "longZones": peak_side(longs),
        "shortZones": peak_side(shorts),
        "longTotal": round(long_total, 2),
        "shortTotal": round(short_total, 2),
        "longPct": long_pct, "shortPct": short_pct, "ratio": ratio,
        "tFrom": view[0]["t"], "tTo": view[-1]["t"],
        "model": "oi",
        "source": "Hyperliquid OI",
        "market": stats.get("market"),
        "oiUsd": round(oi, 2),
        "funding": fr,
        "modelNote": "数据源：Hyperliquid 全市场真实持仓量（OI）+ 资金费率，按杠杆档位推算的清算分布（非逐仓位强平档位）",
        "ts": int(time.time() * 1000),
    }


def build_forceorder_heatmap(events, candles, symbol, rng):
    """用币安真实强平事件画价格×时间热力图。

    事件来自公开强平流（!forceOrder@arr），是真实爆仓单：覆盖全部 U 本位合约，
    包括 Hyperliquid 没有上架、CoinGlass 免费版不给的山寨币。
    只在 24h 范围使用（事件本身只保留 24 小时，画更长周期会误导）。
    """
    if rng != "24h" or len(events) < 10 or len(candles) < 8:
        return None
    view = candles[-96:]
    cols = len(view)
    close = view[-1]["c"]
    if close <= 0:
        return None
    t0, t1 = view[0]["t"], view[-1]["t"]
    span_ms = max(1, t1 - t0)
    prices = [e[1] for e in events]
    lo = min(min(k["l"] for k in view), min(prices))
    hi = max(max(k["h"] for k in view), max(prices))
    pad = (hi - lo) * 0.04 or close * 0.01
    lo, hi = lo - pad, hi + pad
    rows = 80
    step = (hi - lo) / rows
    centers = [lo + step * (i + 0.5) for i in range(rows)]

    raw = [[0.0] * cols for _ in range(rows)]
    amounts = [0.0] * rows
    long_total = short_total = 0.0
    sides = []
    for ts, price, usd, side in events:
        c = int((ts - t0) / span_ms * (cols - 1))
        c = max(0, min(cols - 1, c))
        b = max(0, min(rows - 1, int((price - lo) / step)))
        raw[b][c] += usd
        amounts[b] += usd
        sides.append((b, side))
        # 按现价上下归属：下方=多头爆仓，上方=空头爆仓
        if price < close:
            long_total += usd
        else:
            short_total += usd

    # 事件是离散点，先沿价格方向扩散，再沿时间方向平滑，连成热力带
    sigma_b = step * 1.15
    spread = [[0.0] * cols for _ in range(rows)]
    for b in range(rows):
        col = raw[b]
        if not any(col):
            continue
        for bb in range(max(0, b - 3), min(rows, b + 4)):
            w = math.exp(-((centers[bb] - centers[b]) / sigma_b) ** 2)
            if w < 0.03:
                continue
            srow = spread[bb]
            for c in range(cols):
                if col[c]:
                    srow[c] += col[c] * w
    grid_v = []
    for b in range(rows):
        row = spread[b]
        out = []
        for c in range(cols):
            left = row[c - 1] if c > 0 else row[c]
            right = row[c + 1] if c < cols - 1 else row[c]
            out.append(0.25 * left + 0.5 * row[c] + 0.25 * right)
        grid_v.append(out)

    # 弱底纹：事件稀疏时也能看出区间结构
    base = build_liquidation_model(candles, rows=rows)
    base_grid = (base or {}).get("grid") or []

    top = max(max(r) for r in grid_v) or 1.0
    grid = []
    for b in range(rows):
        brow = base_grid[b] if len(base_grid) == rows else None
        row = []
        for c in range(cols):
            v = min(1.0, grid_v[b][c] / top)
            if brow is not None:
                v = max(v, brow[c] / 100.0 * 0.14)
            row.append(int(round(max(0.0, min(1.0, v)) * 100)))
        grid.append(row)

    r_top = max(amounts) or 1.0
    profile = [int(round(min(1.0, v / r_top) * 100)) for v in amounts]

    longs = [(amounts[i], centers[i]) for i in range(rows) if centers[i] < close * 0.997 and amounts[i] > 0]
    shorts = [(amounts[i], centers[i]) for i in range(rows) if centers[i] > close * 1.003 and amounts[i] > 0]
    long_max = max(longs) if longs else (0.0, close)
    short_max = max(shorts) if shorts else (0.0, close)

    both = long_total + short_total
    long_pct = int(round(long_total / both * 100)) if both else 50
    short_pct = 100 - long_pct
    ratio = round(long_total / short_total, 2) if short_total > 0 else None

    def peak_side(items):
        chosen = []
        for strength, price in sorted(items, reverse=True):
            if strength <= 0:
                continue
            if all(abs(price - p) / close * 100 >= 0.8 for _, p in chosen):
                chosen.append((strength, price))
            if len(chosen) >= 3:
                break
        return [
            {"price": p, "strength": round(s / (max(amounts) or 1.0), 2),
             "distancePct": round((p - close) / close * 100, 2)}
            for s, p in chosen
        ]

    return {
        "symbol": symbol,
        "price": close,
        "priceMin": lo, "priceMax": hi,
        "rows": rows, "cols": cols,
        "prices": [round(p, 10) for p in centers],
        "grid": grid,
        "profile": profile,
        "amounts": [round(v, 2) for v in amounts],
        "candles": view,
        "pool": round(sum(amounts), 2),
        "longMax": {"price": long_max[1], "strength": round(long_max[0] / (max(amounts) or 1.0), 2),
                    "distancePct": round((long_max[1] - close) / close * 100, 2)},
        "shortMax": {"price": short_max[1], "strength": round(short_max[0] / (max(amounts) or 1.0), 2),
                     "distancePct": round((short_max[1] - close) / close * 100, 2)},
        "longZones": peak_side(longs),
        "shortZones": peak_side(shorts),
        "longTotal": round(long_total, 2),
        "shortTotal": round(short_total, 2),
        "longPct": long_pct, "shortPct": short_pct, "ratio": ratio,
        "tFrom": view[0]["t"], "tTo": view[-1]["t"],
        "model": "force",
        "source": "Binance 强平流",
        "eventCount": len(events),
        "modelNote": "数据源：币安公开强平推送（逐笔真实爆仓），覆盖全部 U 本位合约；数据自服务启动后累计 24 小时",
        "ts": int(time.time() * 1000),
    }


def build_coinglass_heatmap(raw, symbol, rng):
    """把 CoinGlass 清算热力图原始数据转换成前端渲染结构。

    CoinGlass 返回稀疏点 [x索引, y索引, 强度]，x 对应 K 线、y 对应价格档；
    这里聚合成价格×时间网格、价格档分布和多空爆仓统计。
    """
    ys = raw.get("y") or []
    candle_rows = raw.get("prices") or []
    points = raw.get("liq") or []
    if not ys or not candle_rows or not points:
        return None

    rows, cols = len(ys), len(candle_rows)
    grid_raw = [[0.0] * cols for _ in range(rows)]
    for point in points:
        if len(point) < 3:
            continue
        try:
            xi, yi = int(point[0]), int(point[1])
            val = float(point[2] or 0)
        except (TypeError, ValueError):
            continue
        if 0 <= xi < cols and 0 <= yi < rows:
            grid_raw[yi][xi] += val

    # CoinGlass 返回的是稀疏点阵，直接上色会是一条条断续细线（高分屏上尤其明显）。
    # 横、纵各补一次间隙插值，让离散点连成连续热力云，更接近官网观感；
    # 统计口径（最大清算/多空合计）仍用原始点，不受影响。
    grid_smooth = [row[:] for row in grid_raw]

    def _fill_gaps(vals, factor):
        idx = [i for i, v in enumerate(vals) if v > 0]
        if len(idx) < 2:
            return vals
        out = vals[:]
        for a, b in zip(idx, idx[1:]):
            if b - a > 1:
                va, vb = vals[a], vals[b]
                for k in range(a + 1, b):
                    t = (k - a) / (b - a)
                    cand = (va + (vb - va) * t) * factor
                    if cand > out[k]:
                        out[k] = cand
        return out

    for r in range(rows):
        grid_smooth[r] = _fill_gaps(grid_raw[r], 0.62)
    for c in range(cols):
        col = _fill_gaps([grid_smooth[r][c] for r in range(rows)], 0.45)
        for r in range(rows):
            grid_smooth[r][c] = col[r]

    top = max(max(row) for row in grid_smooth) or 1.0
    grid = [[int(round(min(1.0, v / top) * 100)) for v in row] for row in grid_smooth]

    # 当前截面：CoinGlass 官方「最大清算」标注与右侧分布曲线，取的是最新一列
    # 的清算量（几千万级），而不是把整段 288 列累加（那样会被放大到几十亿）。
    snap_col = cols - 1
    for c in range(cols - 1, -1, -1):
        if any(grid_raw[i][c] > 0 for i in range(rows)):
            snap_col = c
            break
    snap = [grid_raw[i][snap_col] for i in range(rows)]

    # 曲线补洞：该列某些档位为空，用相邻非零档位线性插值，避免曲线出现锯齿缺口
    profile_raw = snap[:]
    nz_idx = [i for i, v in enumerate(profile_raw) if v > 0]
    if len(nz_idx) >= 2:
        for a, b in zip(nz_idx, nz_idx[1:]):
            if b - a > 1:
                va, vb = snap[a], snap[b]
                for k in range(a + 1, b):
                    t = (k - a) / (b - a)
                    profile_raw[k] = (va + (vb - va) * t) * 0.65

    p_top = max(profile_raw) or 1.0
    profile = [int(round(min(1.0, v / p_top) * 100)) for v in profile_raw]
    amounts = [round(v, 2) for v in snap]

    candles = []
    for c in candle_rows:
        if len(c) < 6:
            continue
        try:
            candles.append({
                "t": int(c[0]) * 1000, "o": float(c[1]), "h": float(c[2]),
                "l": float(c[3]), "c": float(c[4]), "v": float(c[5]),
            })
        except (TypeError, ValueError):
            continue
    if not candles:
        return None
    close = candles[-1]["c"]

    long_total = sum(v for i, v in enumerate(snap) if ys[i] < close)
    short_total = sum(v for i, v in enumerate(snap) if ys[i] > close)
    both = long_total + short_total
    long_pct = int(round(long_total / both * 100)) if both else 50
    short_pct = 100 - long_pct
    ratio = round(long_total / short_total, 2) if short_total > 0 else None

    def peak_side(is_long):
        items = [
            (profile_raw[i], ys[i]) for i in range(rows)
            if (ys[i] < close if is_long else ys[i] > close)
        ]
        chosen = []
        for strength, price in sorted(items, reverse=True):
            if strength <= 0:
                continue
            if all(abs(price - p) / close * 100 >= 0.8 for _, p in chosen):
                chosen.append((strength, price))
            if len(chosen) >= 3:
                break
        return [
            {"price": p, "strength": round(s / p_top, 2),
             "distancePct": round((p - close) / close * 100, 2)}
            for s, p in chosen
        ]

    def max_side(is_long):
        idx = [i for i in range(rows) if (ys[i] < close if is_long else ys[i] > close)]
        if not idx:
            return {"price": close, "strength": 0.0, "distancePct": 0.0}
        i = max(idx, key=lambda k: profile_raw[k])
        return {"price": ys[i], "strength": round(profile_raw[i] / p_top, 2),
                "distancePct": round((ys[i] - close) / close * 100, 2)}

    return {
        "symbol": symbol,
        "price": close,
        "priceMin": min(ys), "priceMax": max(ys),
        "rows": rows, "cols": cols,
        "prices": [round(float(p), 10) for p in ys],
        "grid": grid,
        "profile": profile,
        "amounts": amounts,
        "candles": candles,
        "pool": round(sum(snap), 2),
        "longMax": max_side(True),
        "shortMax": max_side(False),
        "longZones": peak_side(True),
        "shortZones": peak_side(False),
        "longTotal": round(long_total, 2),
        "shortTotal": round(short_total, 2),
        "longPct": long_pct, "shortPct": short_pct, "ratio": ratio,
        "tFrom": candles[0]["t"], "tTo": candles[-1]["t"],
        "model": "coinglass",
        "source": "CoinGlass",
        "precision": raw.get("precision"),
        "sourceTime": raw.get("updateTime"),
        "modelNote": "数据源：CoinGlass 实时清算热力图（约 30 秒更新）",
        "ts": int(time.time() * 1000),
    }


def build_liquidation_model(candles, rows=80):
    """用公开K线、成交量与价格位置估算清算密集区。

    币安不公开逐价格的历史清算热力图，因此这里做的是“估算模型”：
    - 成交量分布代表潜在持仓开仓区；
    - 按常见杠杆倍数（约 0.5%/1%/2%/3%/5%/8%/12%/20% 价格波动）估算清算带；
    - 结合最近价格与成交量变化连续生成时间×价格网格。
    输出仅用于观察可能的价格磁吸区，不是交易所真实清算数据。
    """
    if len(candles) < 8:
        return None
    view = candles[-96:]
    cols = len(view)
    highs = [k["h"] for k in view]
    lows = [k["l"] for k in view]
    max_h, min_l = max(highs), min(lows)
    pad = (max_h - min_l) * 0.06 or max_h * 0.01 or 1e-8
    lo, hi = min_l - pad, max_h + pad
    step = (hi - lo) / rows
    centers = [lo + step * (i + 0.5) for i in range(rows)]

    lev_bands = [
        (0.005, 0.55), (0.010, 0.82), (0.020, 1.00), (0.030, 0.92),
        (0.050, 1.18), (0.080, 0.95), (0.120, 0.72), (0.200, 0.55),
        (0.300, 0.42),
    ]
    grid = [[0.0] * cols for _ in range(rows)]

    for ci, cur in enumerate(view):
        # 用该时刻前后各 15 根 K 线的成交分布近似“存量持仓成本区”，
        # 保证时间轴最左侧也有完整上下文，不会出现阶梯状空白。
        recent = view[max(0, ci - 15): min(cols, ci + 16)]
        prof = [0.0] * rows
        for c in recent:
            b1 = max(0, min(rows - 1, int((c["l"] - lo) / step)))
            b2 = max(0, min(rows - 1, int((c["h"] - lo) / step)))
            span = c["h"] - c["l"] or 1e-9
            mid = (c["h"] + c["l"] + c["c"]) / 3
            for b in range(b1, b2 + 1):
                p = centers[b]
                near = 1.0 - min(1.0, abs(p - mid) / span) * 0.55
                prof[b] += c["v"] * near
        pmax = max(prof) or 1.0
        close = cur["c"]
        for b, p in enumerate(centers):
            dist = abs(p - close) / close if close else 0
            lev = 0.0
            for level, weight in lev_bands:
                lev += weight * math.exp(-((dist - level) / 0.0072) ** 2)
            # 离现价越远但位于高成交区，同样可能形成清算磁吸带
            depth_boost = 1.0 + min(dist / 0.25, 1.0) * 0.30
            grid[b][ci] = (prof[b] / pmax) * lev * depth_boost

    top = max(max(row) for row in grid) or 1.0
    # 归一化后的连续强度（0~1），前端按行着色，视觉上连成横向条带
    norm = [[min(1.0, v / top) for v in row] for row in grid]

    # 沿时间轴做 3 点平滑，让每个价格带连成连续条带而不是离散色块
    smooth = []
    for r in range(rows):
        row = norm[r]
        s = []
        for c in range(cols):
            left = row[c - 1] if c > 0 else row[c]
            right = row[c + 1] if c < cols - 1 else row[c]
            s.append(0.26 * left + 0.48 * row[c] + 0.26 * right)
        smooth.append(s)
    norm = smooth
    # 轻度提升弱行，避免低位价格带完全看不见
    norm = [[min(1.0, v * 1.12) for v in row] for row in norm]

    quantized = [[int(round(v * 100)) for v in row] for row in norm]

    close = view[-1]["c"]

    # 当前清算分布：取整段时间内每个价位的清算堆积峰值。
    # 只看最后几根 K 线的话，分布会塌缩成现价附近一条窄带，导致远端没有爆仓带、
    # 多空比例严重失真；用整段峰值才能反映出区间上下沿各自堆积的仓位。
    prof_raw = [max(row) if row else 0.0 for row in norm]
    p_top = max(prof_raw) or 1.0
    profile = [min(1.0, v / p_top) for v in prof_raw]

    # 估算清算金额：以区间成交额换算清算池，按强度分配到价格带
    notional = sum(k["v"] * k["c"] for k in view)
    pool = min(max(notional * 0.004, 1200.0), 8e7)
    p_sum = sum(profile) or 1.0
    amounts = [round(pool * p / p_sum, 2) for p in profile]

    longs = [(amounts[i], centers[i]) for i in range(rows) if centers[i] < close * 0.997]
    shorts = [(amounts[i], centers[i]) for i in range(rows) if centers[i] > close * 1.003]
    long_max = max(longs) if longs else (0.0, close)
    short_max = max(shorts) if shorts else (0.0, close)

    # 多空爆仓量对比：现价下方 = 多单爆仓，上方 = 空单爆仓
    # 口径：按估算清算额在现价上下累加（与右侧分布曲线同源）
    long_total = sum(amounts[i] for i in range(rows) if centers[i] < close)
    short_total = sum(amounts[i] for i in range(rows) if centers[i] > close)
    both_total = long_total + short_total
    if both_total > 0:
        long_pct = round(long_total / both_total * 100)
        short_pct = 100 - long_pct
    else:
        long_pct = short_pct = 50
    ratio = round(long_total / short_total, 2) if short_total > 0 else None

    def peak_zones(items, min_gap):
        chosen = []
        for strength, price in sorted(items, reverse=True):
            if strength <= 0:
                continue
            if all(abs(price - p) / close * 100 >= min_gap for _, p in chosen):
                chosen.append((strength, price))
            if len(chosen) >= 3:
                break
        return [{"price": p, "strength": round(s, 2),
                 "distancePct": round((p - close) / close * 100, 2)} for s, p in chosen]

    long_zones = peak_zones(longs, 0.8)
    short_zones = peak_zones(shorts, 0.8)

    return {
        "symbol": None,
        "price": close,
        "priceMin": lo,
        "priceMax": hi,
        "rows": rows,
        "cols": cols,
        "prices": [round(p, 10) for p in centers],
        "grid": quantized,
        "profile": [round(p * 100) for p in profile],
        "amounts": amounts,
        "candles": view,
        "pool": round(pool, 2),
        "longMax": {"price": long_max[1], "strength": long_max[0],
                    "distancePct": round((long_max[1] - close) / close * 100, 2)},
        "shortMax": {"price": short_max[1], "strength": short_max[0],
                     "distancePct": round((short_max[1] - close) / close * 100, 2)},
        "longZones": long_zones,
        "shortZones": short_zones,
        "longTotal": round(long_total, 2),
        "shortTotal": round(short_total, 2),
        "longPct": long_pct,
        "shortPct": short_pct,
        "ratio": ratio,
        "tFrom": view[0]["t"],
        "tTo": view[-1]["t"],
        "model": "estimate",
        "modelNote": "基于公开K线、成交量与常见杠杆区间的估算模型，不是交易所真实清算数据",
        "ts": int(time.time() * 1000),
    }


@app.route("/api/liquidation-heatmap")
def api_liquidation_heatmap():
    symbol = request.args.get("symbol", "").upper()
    rng = request.args.get("range", "24h")
    if rng not in HEATMAP_RANGES:
        rng = "24h"
    interval, limit = HEATMAP_RANGES[rng]
    if not symbol.endswith("USDT") or len(symbol) < 6 or not symbol.isalnum():
        return jsonify({"error": "无效的交易对"}), 400
    with _spot_status_lock:
        spot_status = _spot_status.get(symbol)
    if spot_status and spot_status != "TRADING":
        base = symbol[:-4]
        alias = SYMBOL_ALIASES.get(base)
        if alias:
            return jsonify({"error": f"{base} 已更名为 {alias}，请查看 {alias}/USDT",
                            "renamedTo": alias + "USDT"}), 409
        return jsonify({"error": f"{base}/USDT 已被币安停止交易"}), 409

    key = symbol + "|" + rng
    now = time.time()
    with _heatmap_lock:
        cached = _heatmap_cache.get(key)
        if cached and now - cached["ts"] < HEATMAP_TTL:
            out = dict(cached["data"])
            out["cached"] = True
            return jsonify(out)

    # 1) 优先使用 CoinGlass 实时清算数据（约 30 秒更新）
    data = None
    with _heatmap_lock:
        failed_at = _cg_fail.get(key, 0)
    if now - failed_at > 300:
        try:
            raw = cg.fetch_heatmap("Binance_" + symbol, rng)
            data = build_coinglass_heatmap(raw, symbol, rng)
        except Exception:  # noqa: BLE001 - CoinGlass 不支持或未登录时回退估算模型
            with _heatmap_lock:
                _cg_fail[key] = now

    # 2) CoinGlass 不可用 -> 尝试 Ironflow 真实历史清算（Hyperliquid，免 key 多币种）
    candles = None
    market = ifc.to_market(symbol[:-4])
    if not data and market:
        try:
            raw = ifc.fetch_levels(symbol[:-4])
            candles = fetch_klines(symbol, interval, limit)
            data = build_ironflow_heatmap(raw, candles, symbol, rng)
        except Exception:  # noqa: BLE001 - 免费接口限流/无数据时继续下一层
            data = None

    # 2.5) 清算地图：逐仓位真实强平价位，覆盖 Hyperliquid 全部市场（山寨币主用这一层）
    if not data and market:
        try:
            raw = ifc.fetch_map(symbol[:-4])
            if candles is None:
                candles = fetch_klines(symbol, interval, limit)
            data = build_ironflow_map_heatmap(raw, candles, symbol, rng)
        except Exception:  # noqa: BLE001
            data = None

    # 2.6) 币安真实强平事件：覆盖 Hyperliquid 没上架的山寨币（数据自服务启动后累计）
    if not data:
        try:
            ev = force_events(symbol)
            if ev:
                if candles is None:
                    candles = fetch_klines(symbol, interval, limit)
                data = build_forceorder_heatmap(ev, candles, symbol, rng)
        except Exception:  # noqa: BLE001
            data = None

    # 2.7) OI 分布：用免费的全市场持仓量快照（1 credit 覆盖 369 个市场），
    #      按真实 OI + 资金费率推算清算带，覆盖逐币档位配额不够时的山寨币
    if not data and market:
        try:
            stats = ifc.market_stats(symbol[:-4])
            if stats and stats.get("oi", 0) > 0:
                if candles is None:
                    candles = fetch_klines(symbol, interval, limit)
                data = build_oi_heatmap(stats, candles, symbol, rng)
        except Exception:  # noqa: BLE001
            data = None

    # 3) 以上真实来源都不可用 -> 回退到公开 K 线估算模型
    if not data:
        try:
            if candles is None:
                candles = fetch_klines(symbol, interval, limit)
            data = build_liquidation_model(candles)
        except Exception as exc:  # noqa: BLE001
            return jsonify({"error": f"清算热力图生成失败: {exc}"}), 502
        if not data:
            return jsonify({"error": "K线数据不足，暂时无法生成热力图"}), 503

    data["symbol"] = symbol
    data["range"] = rng
    data["interval"] = interval
    data["fallback"] = data.get("model") != "coinglass"
    with _heatmap_lock:
        if len(_heatmap_cache) > 120:
            _heatmap_cache.clear()
        _heatmap_cache[key] = {"ts": now, "data": data}
    return jsonify(data)


# ---------------------------------------------------------------------------
# 预警检测：全部基于公开 K 线的技术信号，仅作风险提示，不构成投资建议
# ---------------------------------------------------------------------------

def _taker_flow(candles, n):
    """统计最近 n 根 K 线的主动买入 / 卖出金额（USDT），数据来自币安 taker 成交。"""
    seg = candles[-n:]
    qv = sum(c.get("qv") or 0.0 for c in seg)
    tbq = sum(c.get("tbq") or 0.0 for c in seg)
    if qv <= 0:
        return None
    return {
        "vol": round(qv, 2),
        "buy": round(tbq, 2),
        "sell": round(qv - tbq, 2),
        "net": round(tbq - (qv - tbq), 2),
        "buyPct": round(tbq / qv * 100, 1),
    }


def _flow_verdict(flow, up=True):
    """把资金数据翻译成一句人话：这波涨跌是钱推的，还是虚的。"""
    if not flow:
        return None
    pct, net = flow["buyPct"], flow["net"]
    if up:
        if net > 0 and pct >= 57:
            return "钱是真进来了"
        if net > 0:
            return "小幅流入"
        if pct >= 50:
            return "净流出，靠空头回补涨的"
        return "拉高出货嫌疑"
    if net < 0 and pct <= 43:
        return "钱在往外走"
    if net < 0:
        return "小幅流出"
    return "跌但有人在接"


def detect_pump(candles, base):
    """拉升异动检测：短周期快速上涨 + 成交量放大。"""
    signals = []
    if len(candles) < 6:
        return signals
    closes = [c["c"] for c in candles]
    vols = [c["v"] for c in candles]
    last = closes[-1]
    avg_vol = sum(vols[:-1]) / len(vols[:-1]) or 1

    # 5 分钟级（用 15m K 线的最近 1 根近似）：最近一根涨幅
    recent = candles[-1]
    recent_chg = (recent["c"] - recent["o"]) / recent["o"] * 100 if recent["o"] else 0
    vol_ratio = recent["v"] / avg_vol if avg_vol else 1
    flow15 = _taker_flow(candles, 1)
    flow1h = _taker_flow(candles, 4)
    if recent_chg >= 3 and vol_ratio >= 1.5:
        signals.append({
            "type": "pump", "level": "15m", "base": base,
            "change": round(recent_chg, 2), "volRatio": round(vol_ratio, 2),
            "flow": flow15, "flowWin": "15m", "why": _flow_verdict(flow15),
            "desc": (f"15分钟拉升 {recent_chg:.2f}%，成交 {flow15['vol']/1e4:.0f} 万 USDT，量能 {vol_ratio:.1f} 倍。"
                     if flow15 else f"15分钟拉升 {recent_chg:.2f}%，量能放大至 {vol_ratio:.1f} 倍。"),
        })

    # 1 小时级：最近 4 根（1h K 线）累计涨幅
    if len(closes) >= 5:
        chg_4 = (closes[-1] - closes[-5]) / closes[-5] * 100 if closes[-5] else 0
        recent_vols = vols[-4:]
        avg_prev = sum(vols[:-4]) / len(vols[:-4]) if len(vols) > 4 else avg_vol
        vr = (sum(recent_vols) / 4) / avg_prev if avg_prev else 1
        if chg_4 >= 5 and vr >= 1.3:
            signals.append({
                "type": "pump", "level": "1h", "base": base,
                "change": round(chg_4, 2), "volRatio": round(vr, 2),
                "flow": flow1h, "flowWin": "1h", "why": _flow_verdict(flow1h),
                "desc": (f"1小时涨 {chg_4:.2f}%，成交 {flow1h['vol']/1e4:.0f} 万 USDT，量能 {vr:.1f} 倍。"
                         if flow1h else f"1小时涨 {chg_4:.2f}%，量能 {vr:.1f} 倍。"),
            })
    return signals


def detect_distribution(candles, base):
    """出货（派发）风险检测：放量滞涨、长上影、量价背离、连续放量阴线。"""
    signals = []
    n = len(candles)
    if n < 8:
        return signals
    closes = [c["c"] for c in candles]
    highs = [c["h"] for c in candles]
    lows = [c["l"] for c in candles]
    opens = [c["o"] for c in candles]
    vols = [c["v"] for c in candles]

    avg_vol = sum(vols[:-1]) / (n - 1) or 1
    last = candles[-1]

    # 1) 放量滞涨：最近一根量能显著放大，但价格涨幅很小甚至收阴
    body = (last["c"] - last["o"]) / last["o"] * 100 if last["o"] else 0
    vol_ratio = last["v"] / avg_vol if avg_vol else 1
    if vol_ratio >= 2.2 and body < 1.0:
        signals.append({
            "type": "distribution", "level": "放量滞涨", "base": base,
            "volRatio": round(vol_ratio, 2), "change": round(body, 2),
            "desc": f"成交量放大至均量 {vol_ratio:.1f} 倍，但价格仅变动 {body:.2f}%（滞涨），警惕对倒派发。",
        })

    # 2) 长上影线冲高回落：上影长度占整根 K 线振幅 > 55%
    rng = last["h"] - last["l"]
    if rng > 0:
        upper = (last["h"] - max(last["o"], last["c"])) / rng
        if upper >= 0.55 and vol_ratio >= 1.3:
            signals.append({
                "type": "distribution", "level": "冲高回落", "base": base,
                "volRatio": round(vol_ratio, 2), "change": round(upper * 100, 2),
                "desc": f"长上影线占振幅 {upper*100:.0f}%，冲高后快速回落，上方抛压明显。",
            })

    # 3) 量价背离：价格近 8 根创出新高，但最近量能低于前一波高点量能
    if n >= 8:
        recent_high = max(highs[-4:])
        prev_high = max(highs[-8:-4])
        recent_vol = sum(vols[-4:]) / 4
        prev_vol = sum(vols[-8:-4]) / 4
        if recent_high > prev_high and recent_vol < prev_vol * 0.75:
            signals.append({
                "type": "distribution", "level": "量价背离", "base": base,
                "volRatio": round(recent_vol / prev_vol, 2) if prev_vol else 0,
                "change": round((recent_high - prev_high) / prev_high * 100, 2),
                "desc": "价格创出新高，但量能明显萎缩，上涨动能衰减，存在诱多风险。",
            })

    # 4) 连续放量阴线：最近 3 根中有 2 根以上阴线且量能高于均量
    recent3 = candles[-3:]
    down_cnt = sum(1 for c in recent3 if c["c"] < c["o"])
    vol_up_cnt = sum(1 for c in recent3 if c["v"] > avg_vol * 1.2)
    if n >= 4 and closes[-4]:
        drop = (closes[-1] - closes[-4]) / closes[-4] * 100
        if down_cnt >= 2 and vol_up_cnt >= 2 and drop < 0:
            signals.append({
                "type": "distribution", "level": "放量下跌", "base": base,
                "change": round(drop, 2), "volRatio": round(sum(c["v"] for c in recent3) / (3 * avg_vol), 2),
                "desc": f"近3根K线中 {down_cnt} 根收阴且伴随放量，累计下跌 {drop:.2f}%，短线资金流出迹象。",
            })

    flow = _taker_flow(candles, 1)
    verdict = _flow_verdict(flow, up=False)
    for s in signals:
        s["flow"] = flow
        s["flowWin"] = "1h"
        s["why"] = verdict
    return signals


# ---------------------------------------------------------------------------
# 主流币独立检测：BTC / ETH / SOL 波动远小于其他合约品种，用单独阈值判断买卖力量
# ---------------------------------------------------------------------------
MAJOR_SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
_major_cache = {"data": None, "ts": 0.0}
_major_lock = threading.Lock()


def analyze_major(symbol):
    """对单个主流币做独立买进/出货评分（0-100），基于 15m 与 1h 量价结构。"""
    k15 = fetch_klines(symbol, "15m", 40, with_taker=True)
    k1h = fetch_klines(symbol, "1h", 40, with_taker=True)
    if len(k15) < 20 or len(k1h) < 20:
        return None
    base = symbol[:-4]
    price = k15[-1]["c"]

    def avg(seq):
        seq = list(seq)
        return sum(seq) / len(seq) if seq else 0.0

    # 15 分钟动能
    chg15 = (k15[-1]["c"] - k15[-1]["o"]) / k15[-1]["o"] * 100 if k15[-1]["o"] else 0.0
    vr15 = k15[-1]["v"] / (avg(k["v"] for k in k15[-9:-1]) or 1)

    # 1 小时动能
    c1 = [k["c"] for k in k1h]
    v1 = [k["v"] for k in k1h]
    chg1h = (c1[-1] - c1[-5]) / c1[-5] * 100 if len(c1) >= 5 and c1[-5] else 0.0
    vr1h = avg(v1[-4:]) / (avg(v1[-12:-4]) or 1)

    # 主动买入占比：最近 8 根 1h 的 taker buy 量占总量
    tb = [k.get("tb", 0.0) for k in k1h[-8:]]
    tv = [k["v"] for k in k1h[-8:]]
    total_v = sum(tv) or 1
    buy_ratio = sum(tb) / total_v * 100

    ma20 = avg(c1[-20:])
    vs_ma = (price - ma20) / ma20 * 100 if ma20 else 0.0

    last = k1h[-1]
    body = (last["c"] - last["o"]) / last["o"] * 100 if last["o"] else 0.0
    rng = last["h"] - last["l"]
    upper = (last["h"] - max(last["o"], last["c"])) / rng if rng > 0 else 0.0
    down3 = sum(1 for k in k1h[-3:] if k["c"] < k["o"])

    # 下跌幅度（正数表示在跌）
    drop1h = -chg1h if chg1h < 0 else 0.0
    drop15 = -chg15 if chg15 < 0 else 0.0

    buy, sell = 0.0, 0.0
    buy_reasons, sell_reasons = [], []

    # 买进（建仓）信号
    if chg15 >= 0.45 and vr15 >= 1.25:
        buy += 26
        buy_reasons.append("15分钟放量上涨 %.2f%%，量比 %.1fx" % (chg15, vr15))
    elif chg15 >= 0.22 and vr15 >= 1.1:
        buy += 13
    if chg1h >= 0.9 and vr1h >= 1.1:
        buy += 24
        buy_reasons.append("1小时累计上涨 %.2f%%，量能放大至 %.1fx" % (chg1h, vr1h))
    if buy_ratio >= 56:
        buy += 20
        buy_reasons.append("主动买入占比 %.0f%%，资金偏多" % buy_ratio)
    if vs_ma > 0:
        buy += 12
        if len(buy_reasons) < 3:
            buy_reasons.append("价格站上 1 小时 MA20（+%.2f%%）" % vs_ma)
    if down3 == 0 and chg1h > 0:
        buy += 8

    # 出货（派发）信号
    # 放量下跌：资金出逃，属于派发，必须先于“回调”被识别出来
    if drop1h >= 0.8 and vr1h >= 1.4:
        sell += 30
        sell_reasons.append("1小时放量下跌 %.2f%%，量比 %.1fx，资金出逃迹象明显" % (drop1h, vr1h))
    elif drop1h >= 0.5 and vr1h >= 1.15:
        sell += 14
        sell_reasons.append("1小时下跌 %.2f%% 且量比 %.1fx，抛压偏重" % (drop1h, vr1h))
    if vr1h >= 1.8 and abs(body) <= 0.35:
        sell += 28
        sell_reasons.append("1小时放量滞涨，量比 %.1fx 但价格仅动 %.2f%%" % (vr1h, body))
    if upper >= 0.5 and vr1h >= 1.15:
        sell += 22
        sell_reasons.append("长上影占振幅 %.0f%%，冲高回落抛压重" % (upper * 100))
    if buy_ratio <= 44:
        sell += 22
        sell_reasons.append("主动买入仅 %.0f%%，主动卖盘占优" % buy_ratio)
    if vs_ma < 0:
        sell += 10
    if down3 >= 2:
        sell += 10
        if len(sell_reasons) < 3:
            sell_reasons.append("近 3 小时出现 %d 根阴线，短线走弱" % down3)

    buy = min(100, round(buy))
    sell = min(100, round(sell))

    if buy >= 55 and buy >= sell + 10 and chg1h > -0.3:
        signal, strength, reasons = "buy", buy, buy_reasons
    elif sell >= 55 and sell >= buy + 10:
        signal, strength, reasons = "sell", sell, sell_reasons
    else:
        # 回调必须同时满足：温和回落 + 缩量 + 卖盘不主导 + 无长上影派发。
        # 任何一条不满足，都不许叫“回调”，一律归入“下跌”或“观望”。
        mild_drop = 0.15 <= drop1h < 0.6
        quiet_vol = vr1h < 1.1
        no_sell_pressure = buy_ratio >= 45
        no_upper_shadow = not (upper >= 0.45 and vr1h >= 1.15)
        small_red = (down3 >= 1 and chg15 < 0 and drop1h < 0.5
                     and not (drop15 >= 0.5 and vr15 >= 1.2))
        calm = (mild_drop or small_red) and quiet_vol and no_sell_pressure and no_upper_shadow

        if calm:
            signal, strength = "pullback", max(15, sell)
            reasons = []
            if vr1h < 0.9:
                reasons.append("1小时回落 %.2f%%，量能萎缩至 %.1fx，属缩量回踩" % (drop1h, vr1h))
            else:
                reasons.append("1小时回落 %.2f%%，量比 %.1fx，抛压不重" % (drop1h, vr1h))
            if vs_ma < 0:
                reasons.append("价格位于 1 小时 MA20 下方 %.2f%%，短线偏弱，未见放量派发" % abs(vs_ma))
            elif down3 >= 2:
                reasons.append("近 3 小时 %d 根阴线，属正常回踩，主力未见离场" % down3)
            else:
                reasons.append("主动买入 %.0f%%，资金未见明显离场" % buy_ratio)
        elif drop1h >= 0.2 or (drop15 >= 0.5 and vr15 >= 1.15) or (down3 >= 2 and chg1h < 0):
            # 下跌：确实在跌，但形态还没到派发（出货）确认标准
            signal = "down"
            strength = min(100, round(max(sell, drop1h * 35, drop15 * 45)))
            reasons = []
            if drop1h >= 0.8:
                reasons.append("1小时下跌 %.2f%%，量比 %.1fx" % (drop1h, vr1h))
            elif drop15 >= 0.5:
                reasons.append("15分钟下跌 %.2f%%，量比 %.1fx" % (drop15, vr15))
            else:
                reasons.append("近 3 小时 %d 根阴线，1小时累计 %.2f%%" % (down3, chg1h))
            if buy_ratio < 45 or (upper >= 0.45 and vr1h >= 1.15):
                reasons.append("短线走弱，卖压开始占优，尚未达到派发确认标准")
            else:
                reasons.append("短线走弱，但未出现放量滞涨或长上影等派发形态")
        else:
            signal, strength = "neutral", max(buy, sell)
            reasons = ["量价结构暂不极端，主力方向不明，等待放量确认"]

    if not reasons:
        reasons = ["量价平稳，暂无明显资金异动"]

    with _all_lock:
        row = _all_tickers.get(symbol) or {}
    return {
        "symbol": symbol,
        "base": base,
        "price": price,
        "chg": row.get("chg"),
        "dayChg": day_change(symbol, price),
        "signal": signal,
        "strength": strength,
        "buyScore": buy,
        "sellScore": sell,
        "reasons": reasons[:3],
        "metrics": {
            "chg15": round(chg15, 2), "vr15": round(vr15, 2),
            "chg1h": round(chg1h, 2), "vr1h": round(vr1h, 2),
            "buyRatio": round(buy_ratio, 1),
            "vsMa20": round(vs_ma, 2),
        },
        "ts": int(time.time() * 1000),
    }


def refresh_majors():
    """并行刷新 BTC / ETH / SOL 三个主流币的独立检测结果。"""
    out = []
    with ThreadPoolExecutor(max_workers=3) as pool:
        futures = {pool.submit(analyze_major, s): s for s in MAJOR_SYMBOLS}
        for fut in as_completed(futures):
            try:
                d = fut.result()
            except Exception:  # noqa: BLE001
                d = None
            if d:
                out.append(d)
    order = {s: i for i, s in enumerate(MAJOR_SYMBOLS)}
    out.sort(key=lambda x: order.get(x["symbol"], 9))
    if out:
        with _major_lock:
            _major_cache["data"] = out
            _major_cache["ts"] = time.time()
    return out


def _major_worker():
    time.sleep(8)  # 错开启动高峰
    while True:
        try:
            refresh_majors()
        except Exception:  # noqa: BLE001
            pass
        time.sleep(25)


def start_major_thread():
    threading.Thread(target=_major_worker, name="major-scan", daemon=True).start()


@app.route("/api/majors")
def api_majors():
    with _major_lock:
        data = _major_cache["data"]
        ts = _major_cache["ts"]
    if not data:
        try:
            data = refresh_majors()
            ts = time.time()
        except Exception as exc:  # noqa: BLE001
            return jsonify({"error": f"主流币检测失败: {exc}"}), 502
    return jsonify({"data": data, "cacheAge": int(time.time() - ts), "ts": int(time.time() * 1000)})


def scan_alerts():
    """扫描全部在线币种（合约 + 纯现货），聚合拉升与出货信号。"""
    all_rows = fetch_tickers()  # 币安全部在线 USDT 交易对（合约 + 纯现货）
    total = len(all_rows)

    # 候选筛选：只要有波动或有一定成交额，就拉 K 线做形态检测（不设数量上限）
    candidates = [r for r in all_rows
                  if abs(r["change"]) >= 0.8 or r["vol"] >= 2_000_000]

    results = {
        "pump": [], "distribution": [],
        "scanned": len(candidates),
        "total": total,
        "ts": int(time.time() * 1000),
    }

    def work(row):
        sym = row["symbol"]
        out = {"pump": [], "distribution": [], "futures": bool(row.get("futures"))}
        try:
            # 15m K 线用于拉升异动（detect_pump 至少需 6 根）
            k15 = fetch_klines(sym, "15m", 8, with_taker=True)
            out["pump"] = detect_pump(k15, row["base"])
            # 1h K 线用于出货风险（detect_distribution 至少需 8 根）
            k1h = fetch_klines(sym, "1h", 10, with_taker=True)
            out["distribution"] = detect_distribution(k1h, row["base"])
        except Exception:  # noqa: BLE001
            pass
        return out

    with ThreadPoolExecutor(max_workers=ALERT_WORKERS) as pool:
        futures = [pool.submit(work, row) for row in candidates]
        for fut in as_completed(futures):
            try:
                out = fut.result()
            except Exception:  # noqa: BLE001
                continue
            for sig in out["pump"] + out["distribution"]:
                sig["futures"] = out["futures"]
            results["pump"].extend(out["pump"])
            results["distribution"].extend(out["distribution"])

    # 按信号强度排序：拉升看涨幅，出货看量比
    results["pump"].sort(key=lambda s: s.get("change", 0), reverse=True)
    results["distribution"].sort(key=lambda s: s.get("volRatio", 0), reverse=True)
    results["pump"] = results["pump"][:30]
    results["distribution"] = results["distribution"][:30]
    return results


def _alert_worker():
    """后台常驻：周期性全量扫描预警，前端只读缓存，避免请求阻塞。"""
    while True:
        force = _alert_force["v"]
        _alert_force["v"] = False
        try:
            data = scan_alerts()
            with _alert_lock:
                _alert_cache["data"] = data
                _alert_cache["ts"] = time.time()
        except Exception:  # noqa: BLE001
            pass
        time.sleep(2 if force else ALERT_TTL)


def _alert_thread_delayed():
    time.sleep(40)  # 启动时错开当日基准计算，避免 API 限流竞争
    _alert_worker()


def start_alert_thread():
    threading.Thread(target=_alert_thread_delayed, name="alert-scan", daemon=True).start()


@app.route("/api/alerts")
def api_alerts():
    force = request.args.get("force") == "1"
    if force:
        _alert_force["v"] = True  # 通知后台线程立即重扫
    with _alert_lock:
        data = _alert_cache["data"]
        ts = _alert_cache["ts"]
    if data is None:
        # 首次访问且后台尚未完成首扫：同步扫一次，保证可用
        try:
            data = scan_alerts()
            ts = time.time()
            with _alert_lock:
                _alert_cache["data"] = data
                _alert_cache["ts"] = ts
        except Exception as exc:  # noqa: BLE001
            return jsonify({"error": f"预警扫描失败: {exc}"}), 502
    out = dict(data)
    out["scanning"] = force
    out["cacheAge"] = int(time.time() - ts)
    return jsonify(out)


@app.route("/api/holdings-alert", methods=["POST"])
def api_holdings_alert():
    """对用户持仓币种做出货/拉升信号检测。请求体: {"symbols": ["ETHUSDT", ...]}"""
    try:
        body = request.get_json(force=True) or {}
    except Exception:  # noqa: BLE001
        body = {}
    symbols = body.get("symbols", [])
    if not isinstance(symbols, list):
        return jsonify({"error": "symbols 必须是数组"}), 400
    # 规范化并限制数量，防止滥用；已停止交易的旧币不再请求旧 K 线。
    clean = []
    unavailable = {}
    for s in symbols[:50]:
        s = str(s).upper().strip()
        if not s.endswith("USDT") or s in clean or s in unavailable:
            continue
        with _spot_status_lock:
            status = _spot_status.get(s)
        if status and status != "TRADING":
            base = s[:-4]
            alias = SYMBOL_ALIASES.get(base)
            unavailable[s] = {
                "distribution": [], "pump": [], "tradable": False,
                "alias": alias, "aliasTradable": is_tradable(alias + "USDT") if alias else False,
            }
        else:
            clean.append(s)
    if not clean:
        return jsonify({"ok": True, "data": unavailable})

    key = ",".join(sorted(clean))
    now = time.time()
    with _holding_lock:
        cached = _holding_cache.get(key)
        if cached and now - cached["ts"] < HOLDING_TTL:
            return jsonify({"ok": True, "data": cached["data"], "cached": True})

    def check(sym):
        result = {"distribution": [], "pump": []}
        base = sym[:-4]
        try:
            k1h = fetch_klines(sym, "1h", 10, with_taker=True)
            result["distribution"] = detect_distribution(k1h, base)
        except Exception:  # noqa: BLE001
            pass
        try:
            k15 = fetch_klines(sym, "15m", 8, with_taker=True)
            result["pump"] = detect_pump(k15, base)
        except Exception:  # noqa: BLE001
            pass
        return sym, result

    data = dict(unavailable)
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(check, s) for s in clean]
        for fut in as_completed(futures):
            try:
                sym, result = fut.result()
                data[sym] = result
            except Exception:  # noqa: BLE001
                continue

    with _holding_lock:
        # 简单容量控制
        if len(_holding_cache) > 50:
            _holding_cache.clear()
        _holding_cache[key] = {"data": data, "ts": now}
    return jsonify({"ok": True, "data": data, "cached": False})


@app.route("/api/live", methods=["GET", "POST"])
def api_live():
    """返回实时价格：WebSocket 缓存为主，REST ticker 全量兜底，保证每个币都有价格。"""
    symbols = request.args.get("symbols")
    if not symbols and request.is_json:
        body = request.get_json(silent=True) or {}
        values = body.get("symbols")
        if isinstance(values, list):
            symbols = ",".join(str(s) for s in values)
    wanted = set(symbols.split(",")) if symbols else None
    # 未指定币种时保持旧接口行为；指定时只复制需要的价格，降低每秒序列化开销。
    with _live_lock:
        live = dict(_live_prices) if wanted is None else {
            s: _live_prices[s] for s in wanted if s in _live_prices
        }
    with _all_lock:
        rest_all = dict(_all_tickers) if wanted is None else {
            s: _all_tickers[s] for s in wanted if s in _all_tickers
        }
    merged = dict(rest_all)
    merged.update(live)
    # 请求了但没有行情的币（持仓里的旧币、已下架币）也补一条状态记录，
    # 前端据此显示“已停止交易/已更名”，而不是误报加载失败。
    if wanted:
        for sym in wanted:
            if sym in merged:
                continue
            with _spot_status_lock:
                st = _spot_status.get(sym)
            if not st:
                continue
            merged[sym] = {"symbol": sym, "price": None, "chg": None,
                           "status": st, "tradable": st == "TRADING"}
    # 为每个币种附带当日涨幅、交易状态和历史更名信息。
    for sym, info in merged.items():
        info["dayChg"] = day_change(sym, info.get("price"))
        with _spot_status_lock:
            status = _spot_status.get(sym)
        if status:
            info["status"] = status
            info["tradable"] = status == "TRADING"
        base = sym[:-4] if sym.endswith("USDT") else sym
        alias = SYMBOL_ALIASES.get(base)
        if alias:
            alias_sym = alias + "USDT"
            with _spot_status_lock:
                alias_status = _spot_status.get(alias_sym)
            info["aliasBase"] = alias
            info["aliasSymbol"] = alias_sym
            info["aliasTradable"] = alias_status == "TRADING" if alias_status else None
    return jsonify({
        "ok": bool(live), "data": merged,
        "liveCount": len(live), "ts": int(time.time() * 1000),
        "spotStatusLoaded": bool(_spot_status),
    })


# ---------------------------------------------------------------------------
# 付费访问：1 小时试用 + Solana USDT 链上核验 + 按设备永久解锁
#
# 设计要点：
#  - 解锁绑定「浏览器设备标识 + 访问 IP」；同一设备付费一次后永久使用。
#  - 新设备、新浏览器标识或 IP 变化都会生成新的访问记录，需要重新付费。
#  - 每笔链上交易签名只能解锁一个设备，不能多人共用。
#  - 状态保存在项目目录外的 JSON 文件中，更新软件不会覆盖。
# ---------------------------------------------------------------------------
TRIAL_SEC = 60 * 60                     # 免费试用 1 小时
TRIAL_VER = 3                           # 试用规则版本：调长试用后老设备重新计时一次
TRIAL_IP_WINDOW = 24 * 3600             # 同 IP 试用配额统计窗口（秒）
TRIAL_IP_MAX = 6                        # 同一 IP 在窗口内最多新建几个试用（防脚本刷）
TRIAL_IP_BURST_SEC = 600                # 同一 IP 两次新建试用最小间隔（拦住微信切浏览器连续试用）
PAY_ADDRESS = "G61f9iSqmj1tgMRo7ZuZXj45a886jKLwQ8fubqWXRKM3"
USDT_MINT = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"
USDT_ATA = "4jr72Eoc5DagedYwVBkXNmRgaFGpVqtiMZxsR9pJiiF9"  # 由 PAY_ADDRESS + USDT_MINT 本地推导
PAY_AMOUNT = 100                        # 应付 USDT
VERIFY_THROTTLE = 10                    # 同一访客链上核验最小间隔（秒）
SOL_RPCS = [
    "https://solana-rpc.publicnode.com",
    "https://api.mainnet-beta.solana.com",
]

_STATE_DIR = os.environ.get("BINANCE_MONITOR_STATE_DIR", "/workspace/.binance-monitor-state")
PAYWALL_FILE = os.path.join(_STATE_DIR, "access_state.json")
_paywall = {"clients": {}, "used_sigs": {}}
_paywall_lock = threading.Lock()


def _request_ip():
    """优先取代理透传的真实客户端 IP，并兼容常见的单值请求头。"""
    forwarded = request.headers.get("X-Forwarded-For", "")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return (request.headers.get("X-Real-IP") or request.remote_addr or "unknown").strip()


def _device_key(cid):
    """设备标识与 IP 共同决定访问记录；文件里只保存哈希，不保存原始 IP。"""
    ip = _request_ip()
    raw = cid + "|" + ip
    return hashlib.sha256(raw.encode("utf-8")).hexdigest(), hashlib.sha256(ip.encode("utf-8")).hexdigest()


def _client_fp():
    """前端上报的设备指纹（UA/屏幕/时区/语言等），用于识别清缓存或换浏览器的同一台设备。"""
    fp = request.args.get("fp") or request.headers.get("X-Client-Fp") or ""
    return fp.strip()[:240]


def _fp_hash(fp):
    return hashlib.sha256(("fp|" + fp).encode("utf-8")).hexdigest() if fp else None


def _load_paywall():
    try:
        candidates = [PAYWALL_FILE, os.path.join(os.path.dirname(os.path.abspath(__file__)), "access_state.json")]
        for path in candidates:
            if not os.path.exists(path):
                continue
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
            if not isinstance(d, dict):
                continue
            _paywall["clients"] = d.get("clients", {}) or {}
            _paywall["used_sigs"] = d.get("used_sigs", {}) or {}
            _save_paywall()
            break
    except Exception:  # noqa: BLE001
        pass


def _save_paywall():
    """原子保存，避免更新或重启时写到一半导致永久解锁状态损坏。"""
    try:
        os.makedirs(os.path.dirname(PAYWALL_FILE), exist_ok=True)
        tmp = PAYWALL_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(_paywall, f, ensure_ascii=False, indent=2)
        os.replace(tmp, PAYWALL_FILE)
    except Exception:  # noqa: BLE001
        pass


def _sol_rpc(method, params, timeout=12):
    """逐个尝试公共 RPC，返回第一个含 result 的响应，否则 None。"""
    for ep in SOL_RPCS:
        try:
            r = requests.post(
                ep,
                json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                timeout=timeout,
            )
            j = r.json()
            if isinstance(j, dict) and "result" in j:
                return j
        except Exception:  # noqa: BLE001
            continue
    return None


def _usdt_delta(meta, owner=PAY_ADDRESS):
    """从交易 meta 中计算目标地址 USDT 净变动（最小单位，1 USDT = 1e6）。"""
    def total(balances):
        s = 0
        for b in balances or []:
            if b.get("mint") != USDT_MINT:
                continue
            if owner and b.get("owner") != owner:
                continue
            try:
                s += int(b.get("uiTokenAmount", {}).get("amount", 0))
            except (TypeError, ValueError):
                continue
        return s
    if not isinstance(meta, dict):
        return 0
    return total(meta.get("postTokenBalances")) - total(meta.get("preTokenBalances"))


def _find_payment(first_seen):
    """链上查找该设备首次访问之后向收款地址净转入 >= 100 USDT 的交易。

    返回 dict: {found, sig, amount, blockTime, detail}
    """
    j = _sol_rpc("getSignaturesForAddress", [USDT_ATA, {"limit": 100}])
    if not j:
        return {"found": False, "detail": "无法连接 Solana RPC，请稍后重试"}
    sigs = j.get("result") or []
    for item in sigs:
        sig = item.get("signature")
        bt = item.get("blockTime") or 0
        # 只认首次访问之后（放宽 60 秒时钟误差）的交易
        if bt and bt < first_seen - 60:
            continue
        txj = _sol_rpc("getTransaction", [
            sig,
            {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0},
        ])
        if not txj or not txj.get("result"):
            continue
        meta = txj["result"].get("meta") or {}
        delta = _usdt_delta(meta)
        if delta >= PAY_AMOUNT * 1_000_000:
            return {
                "found": True, "sig": sig,
                "amount": round(delta / 1_000_000, 2), "blockTime": bt,
                "detail": "已确认收款",
            }
    return {"found": False, "detail": "尚未检测到符合条件的付款交易"}


def _trial_start(c, now):
    """返回试用起点；规则版本变化时（如试用时长调整）为老记录重置一次。"""
    if c.get("noTrial"):
        # 已用完 IP 配额的记录不参与版本重置，避免每次改规则都白送一次试用
        return c.get("trialStart", c["first_seen"]), False
    if c.get("trialV") != TRIAL_VER:
        c["trialV"] = TRIAL_VER
        c["trialStart"] = now
        return now, True
    return c.get("trialStart", c["first_seen"]), False


def _get_or_create_client(cid, now):
    """取或创建访问记录。

    三重识别，优先复用已有记录，避免同一台手机在微信 / 浏览器 / App 里各拿一次试用：
      1. 完全命中 key（cid + IP）
      2. 设备指纹命中 → 视为同一台设备，沿用原试用起点
      3. 同 IP 在 TRIAL_IP_WINDOW 内新建次数达到 TRIAL_IP_MAX → 不再发放新试用
    """
    key, ip_hash = _device_key(cid)
    fp_h = _fp_hash(_client_fp())
    with _paywall_lock:
        c = _paywall["clients"].get(key)
        if c is not None:
            start, changed = _trial_start(c, now)
            if changed:
                _save_paywall()
            out = dict(c)
            out["trialStart"] = start
            if fp_h and not c.get("fp_hash"):
                c["fp_hash"] = fp_h
                _save_paywall()
            return out

        # 1) 指纹命中：同一 IP 下换了浏览器或清了 localStorage，视为同一台设备
        #    必须同时比对 IP，否则大量同型号手机（UA/分辨率相同）会被误判成同一台
        if fp_h:
            for v in list(_paywall["clients"].values()):
                if v.get("unlocked") or v.get("fp_hash") != fp_h or v.get("ip_hash") != ip_hash:
                    continue
                out = dict(v)
                out["cid"] = cid
                out["ip_hash"] = ip_hash
                out["trialStart"] = v.get("trialStart", v.get("first_seen", now))
                _paywall["clients"][key] = dict(out)
                _save_paywall()
                return out

        # 2) 同 IP 配额：突发窗口拦住「微信里试用完，立刻切浏览器再来一次」
        recent = 0
        burst = 0
        for v in _paywall["clients"].values():
            if v.get("ip_hash") != ip_hash:
                continue
            age = now - v.get("first_seen", 0)
            if age <= TRIAL_IP_WINDOW:
                recent += 1
            if age <= TRIAL_IP_BURST_SEC:
                burst += 1

        if burst >= 1 or recent >= TRIAL_IP_MAX:
            c = {
                "cid": cid, "ip_hash": ip_hash, "fp_hash": fp_h, "first_seen": now,
                "trialStart": now - TRIAL_SEC - 1, "trialV": TRIAL_VER,
                "unlocked": False, "last_check": 0, "result": None, "noTrial": True,
            }
        else:
            c = {
                "cid": cid, "ip_hash": ip_hash, "fp_hash": fp_h, "first_seen": now,
                "trialStart": now, "trialV": TRIAL_VER,
                "unlocked": False, "last_check": 0, "result": None,
            }
        _paywall["clients"][key] = c
        _save_paywall()
        return dict(c)


def _access_state(cid):
    """返回当前设备（浏览器标识 + IP + 指纹）的访问状态。"""
    now = time.time()
    key, ip_hash = _device_key(cid)
    c = _get_or_create_client(cid, now)
    elapsed = now - c["trialStart"]
    unlocked = bool(c["unlocked"])
    return {
        "cid": cid,
        "serverNow": int(now * 1000),
        "firstSeen": int(c["first_seen"] * 1000),
        "trialSec": TRIAL_SEC,
        "remainingSec": TRIAL_SEC if unlocked else max(0, int(TRIAL_SEC - elapsed)),
        "unlocked": unlocked,
        "deviceBound": True,
        "pay": {
            "address": PAY_ADDRESS,
            "amount": PAY_AMOUNT,
            "mint": USDT_MINT,
            "chain": "Solana",
            "uri": f"solana:{PAY_ADDRESS}?amount={PAY_AMOUNT}&spl-token={USDT_MINT}"
                   f"&label=USDT-M%20Futures%20Monitor&message=Pay%20100%20USDT%20to%20unlock",
            "explorer": f"https://solscan.io/account/{PAY_ADDRESS}",
        },
    }


def _require_access():
    """数据接口统一门控：返回 None 表示放行，否则返回 (响应, 状态码)。"""
    cid = request.args.get("cid") or request.headers.get("X-Client-Id") or ""
    now = time.time()
    # 首屏的行情请求可能早于 /api/access 到达，这里同样走统一建记录逻辑，避免误判锁屏
    c = _get_or_create_client(cid, now)
    if c.get("unlocked"):
        return None
    if now - c["trialStart"] <= TRIAL_SEC:
        return None
    return jsonify({
        "locked": True, "reason": "expired",
        "message": "免费试用已结束，请完成付款后解锁",
    }), 402


@app.before_request
def _paywall_gate():
    p = request.path
    if p in ("/", "/api/access", "/api/pay/verify", "/api/health") or p.startswith("/static/"):
        return None
    if p.startswith("/api/"):
        return _require_access()
    return None


@app.route("/api/access")
def api_access():
    cid = request.args.get("cid") or request.headers.get("X-Client-Id") or ""
    if not cid:
        cid = "c" + str(int(time.time() * 1000)) + "_" + os.urandom(6).hex()
    return jsonify(_access_state(cid))


@app.route("/api/pay/verify")
def api_pay_verify():
    cid = request.args.get("cid") or request.headers.get("X-Client-Id") or ""
    key, _ = _device_key(cid)
    now = time.time()
    with _paywall_lock:
        c = _paywall["clients"].get(key)
        if c is None:
            return jsonify({"ok": False, "error": "无效的访问标识"}), 400
        if c.get("unlocked"):
            return jsonify({"ok": True, "unlocked": True, "deviceBound": True, "message": "本设备已永久解锁"})
        last = c.get("last_check", 0)
        cached = c.get("result")
        if cached and now - last < VERIFY_THROTTLE:
            out = dict(cached)
            out["nextCheckSec"] = max(0, int(VERIFY_THROTTLE - (now - last)))
            out["ok"] = True
            return jsonify(out)

    # 只认该设备首次访问之后的付款，且交易签名不能跨设备复用。
    result = _find_payment(c["first_seen"])
    with _paywall_lock:
        c = _paywall["clients"].get(key, {})
        if c.get("unlocked"):
            return jsonify({"ok": True, "unlocked": True, "deviceBound": True, "message": "本设备已永久解锁"})
        sig = result.get("sig")
        if result.get("found") and sig:
            if sig in _paywall["used_sigs"]:
                result = {"found": False, "detail": "该付款已用于其他设备，请使用新的付款交易"}
            else:
                c["unlocked"] = True
                c["payment_sig"] = sig
                c["unlocked_at"] = int(time.time())
                _paywall["used_sigs"][sig] = key
        c["last_check"] = now
        c["result"] = dict(result)
        _save_paywall()
    out = dict(result)
    out["ok"] = True
    out["unlocked"] = bool(c.get("unlocked"))
    out["deviceBound"] = True
    out["nextCheckSec"] = VERIFY_THROTTLE
    return jsonify(out)


@app.route("/api/health")
def health():
    with _live_lock:
        live_count = len(_live_prices)
    with _futures_lock:
        fut = dict(_futures_meta)
    return jsonify({
        "ok": True, "source": BASE_URL, "livePrices": live_count,
        "futuresCount": fut["count"], "futuresSource": fut["source"],
    })


if __name__ == "__main__":
    _load_paywall()             # 加载付费访问状态（试用/解锁记录）
    start_spot_status_thread()  # 加载币安当前交易状态，过滤旧代码与已下架币
    start_futures_thread()      # 启动即加载合约清单（须在 WS/预警前，筛选依赖它）
    start_all_ticker_thread()   # 启动全市场 ticker 兜底刷新（持仓币价格保障）
    start_flow_thread()         # 全市场资金流扫描（主力买入/卖出 USDT 金额）
    start_heatmap_prewarm_thread()  # 热门币真实清算档位预热（有限免费额度按成交额分配）
    start_ws_thread()           # 启动实时价格订阅
    start_force_thread()        # 订阅币安公开强平流（覆盖全部 U 本位合约）
    threading.Thread(target=_day_base_worker, name="day-base", daemon=True).start()  # 当日涨幅基准（跨日重算）
    start_alert_thread()        # 启动全量预警后台扫描
    start_accum_thread()        # 启动建仓结构扫描（4h 级别）
    start_major_thread()        # BTC / ETH / SOL 独立买进与出货检测
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
