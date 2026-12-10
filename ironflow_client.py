"""Ironflow 真实清算数据客户端（免费额度，无需 API key）。

数据源：Hyperliquid 永续合约上真实发生的清算事件，按价格档位聚合。
接口：https://api.ironflow.sh/v1/analytics/liquidation-levels

免 key 可用：每个币种返回最近 24h 清算最密集的若干价格档位
（含方向、笔数、清算量）。覆盖 BTC/ETH/SOL 等主流币，约 17 个。

与 CoinGlass 的区别：
  - CoinGlass 给「未来预测清算强度」的密集热力网格（仅 BTC 免费）
  - Ironflow 给「过去 24h 真实已发生清算」的价位档位（多币种免费）
两者都是真实来源，前端用 model 字段区分标注。
"""

import hashlib
import json
import os
import time

import requests

_API = "https://api.ironflow.sh/v1/analytics/liquidation-levels"
_HEADERS = {
    "Accept": "application/json",
    "User-Agent": "Mozilla/5.0 (compatible; BinanceMonitor/1.0)",
}

# 币安 USDT 基础币 -> Hyperliquid 永续市场名（大多数直接同名）
# 只列实测确认有数据的主流币，避免无谓请求
_SUPPORTED = {
    "BTC", "ETH", "SOL", "HYPE", "BNB", "DOGE", "XRP", "ADA",
    "AVAX", "LINK", "SUI", "LTC", "NEAR", "ARB", "UNI", "AAVE", "BCH",
}

# 进程内缓存：避免对免费接口高频请求（数据本身按小时更新）
_cache = {}
_CACHE_TTL = 300  # 5 分钟


def supported(base):
    """该基础币是否有 Ironflow 真实清算数据。"""
    return base.upper() in _SUPPORTED


def fetch_levels(base, timeout=12):
    """拉取某币最近 24h 真实清算价位档位。

    返回 {"levels": [{"price":float,"side":"buy"/"sell","count":int,
                      "size":float}], "bucket":float, "ts":int}；
    失败或无数据抛异常，由调用方回退。
    """
    base = base.upper()
    if base not in _SUPPORTED:
        raise ValueError("该币无 Ironflow 清算数据")
    now = time.time()
    cached = _cache.get(base)
    if cached and now - cached["ts"] < _CACHE_TTL:
        return cached["data"]
    disk = _disk_get("lv|" + base, _CACHE_TTL)
    if disk:
        _cache[base] = {"ts": now, "data": disk}
        return disk
    if quota_blocked():
        if cached:
            return cached["data"]
        raise ValueError("Ironflow 免费配额已用尽，稍后自动恢复")

    try:
        resp = requests.get(
            _API,
            params={"market": base + "-PERP", "bucket_size": "auto"},
            headers=_HEADERS,
            timeout=timeout,
        )
        resp.raise_for_status()
    except requests.RequestException as exc:
        _note_402(exc)
        raise
    body = resp.json()
    rows = body.get("data") or []
    levels = []
    for r in rows:
        try:
            levels.append({
                "price": float(r["price_bucket"]),
                "side": r.get("side", ""),
                "count": int(r.get("count") or 0),
                "size": float(r.get("total_size") or 0),
            })
        except (KeyError, TypeError, ValueError):
            continue
    if not levels:
        raise ValueError("该币暂无真实清算数据")
    data = {
        "levels": levels,
        "bucket": float(body.get("bucket_size") or 0),
        "ts": int(now),
    }
    _cache[base] = {"ts": now, "data": data}
    _disk_set("lv|" + base, data)
    return data


# ============ 全市场清算地图（未平仓清算档位，覆盖 Hyperliquid 全部市场） ============
# /v1/liquidations/map 免 key 返回「距标记价 10% 内金额最大的 10 个清算档位」，
# 数据来源是 Hyperliquid 逐仓位的真实强平价，覆盖 369 个市场（含 kPEPE/kBONK 等千倍币），
# 比 liquidation-levels（只覆盖有人真实爆仓的少数币）覆盖面大得多。

_MAP_API = "https://api.ironflow.sh/v1/liquidations/map"
_MARKETS_API = "https://api.ironflow.sh/v1/liquidations/map/markets"
_CANDLES_API = "https://api.ironflow.sh/v1/candles"
_SNAPSHOT_API = "https://api.ironflow.sh/v1/markets/snapshot"
_map_cache = {}
_MAP_CACHE_TTL = 86400  # 免 key 只有 100 credits/天（每币 5 次），缓存一整天，配额重置后再刷新
_markets_cache = {"ts": 0, "names": set()}
_MARKETS_TTL = 1800
# 全市场快照只要 1 credit，却覆盖全部 369 个市场（OI / 资金费率 / 24h 量）
_snap_cache = {"ts": 0, "data": {}}
_SNAPSHOT_TTL = 21600  # 6 小时：1 credit 换全市场 OI，配额耗尽时靠它兜底
_credits = {"left": None, "ts": 0.0}

# 免 key 配额耗尽（HTTP 402）后进入冷却，避免反复打无效请求拖慢接口
_block_until = 0.0
_BLOCK_SEC = 1800


def quota_blocked():
    return time.time() < _block_until


def _note_402(exc):
    """识别 402（配额耗尽）并设置冷却窗口。

    冷却 6 小时而不是 30 分钟：免费额度按天重置，频繁试探只会拖慢接口，
    期间用过期缓存 / OI 模型兜底。
    """
    global _block_until
    resp = getattr(exc, "response", None)
    if resp is not None and resp.status_code == 402:
        _block_until = time.time() + 6 * 3600
        return True
    return False


def _note_credits(resp):
    """从响应头记录当日剩余额度，用于避免把配额浪费在低优先级请求上。"""
    try:
        left = resp.headers.get("x-credits-daily-remaining")
        if left is not None:
            _credits["left"] = int(float(left))
            _credits["ts"] = time.time()
    except (TypeError, ValueError):
        pass


def credits_left():
    """当日剩余额度；未知时返回 None（不阻止请求）。"""
    return _credits["left"]


def budget_ok(cost=5, reserve=10):
    """额度是否还够一次请求（预留 reserve 给用户主动打开的币）。"""
    left = credits_left()
    return left is None or left >= cost + reserve


def _disk_path(key):
    base = os.environ.get("BINANCE_MONITOR_STATE_DIR", "/workspace/.binance-monitor-state")
    folder = os.path.join(base, "ironflow")
    try:
        os.makedirs(folder, exist_ok=True)
    except OSError:
        return None
    return os.path.join(folder, hashlib.sha1(key.encode("utf-8")).hexdigest() + ".json")


def _disk_get(key, ttl, allow_stale=False):
    """进程重启后仍能复用，避免发布/重启白白消耗每日 100 次免 key 配额。

    allow_stale=True 时忽略过期时间：配额已耗尽的情况下，旧快照也比没有强。
    """
    path = _disk_path(key)
    if not path or not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            obj = json.load(f)
        if allow_stale or time.time() - float(obj.get("ts") or 0) < ttl:
            return obj.get("data")
    except (OSError, ValueError):
        pass
    return None


def _disk_set(key, data):
    path = _disk_path(key)
    if not path:
        return
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"ts": time.time(), "data": data}, f)
    except OSError:
        pass


def markets(force=False):
    """Hyperliquid 清算地图支持的市场名集合（不含 -PERP 后缀）。"""
    now = time.time()
    if not force and _markets_cache["names"] and now - _markets_cache["ts"] < _MARKETS_TTL:
        return _markets_cache["names"]
    try:
        resp = requests.get(_MARKETS_API, headers=_HEADERS, timeout=15)
        resp.raise_for_status()
        rows = (resp.json() or {}).get("markets") or []
        names = {str(r.get("market", "")).replace("-PERP", "").upper()
                 for r in rows if r.get("market")}
        if names:
            _markets_cache.update({"ts": now, "names": names})
    except Exception:  # noqa: BLE001 - 拉不到市场表时退回旧的静态白名单
        pass
    return _markets_cache["names"]


def fetch_snapshot(force=False, timeout=30):
    """全市场快照：一次请求（1 credit）拿到所有 Hyperliquid 永续的 OI / 资金费率 / 24h 量。

    这是覆盖山寨币的关键：逐币清算档位每次要 5 credits（免费额度每天只够 20 个币），
    而快照 1 credit 就能拿到 369 个市场的真实持仓量，用于构建「按真实 OI 加权」的
    清算分布（比只用 K 线成交量估算更接近真实爆仓规模）。
    返回 {market: {mark, oi, vol, funding, chg24}}；失败抛异常。
    """
    now = time.time()
    if not force and _snap_cache["data"] and now - _snap_cache["ts"] < _SNAPSHOT_TTL:
        return _snap_cache["data"]
    disk = _disk_get("snapshot", _SNAPSHOT_TTL)
    if disk:
        _snap_cache.update({"ts": now, "data": disk})
        return disk
    if quota_blocked() or not budget_ok(cost=1, reserve=0):
        stale = _snap_cache["data"] or _disk_get("snapshot", _SNAPSHOT_TTL, allow_stale=True)
        if stale:
            _snap_cache.update({"ts": now, "data": stale})
            return stale
        raise ValueError("Ironflow 免费配额已用尽，次日自动恢复")

    try:
        resp = requests.get(_SNAPSHOT_API, headers=_HEADERS, timeout=timeout)
        resp.raise_for_status()
    except requests.RequestException as exc:
        _note_402(exc)
        raise
    _note_credits(resp)

    out = {}
    for m in (resp.json() or {}).get("data") or []:
        if str(m.get("market_class") or "").lower() != "perp":
            continue
        sym = str(m.get("display_symbol") or "").replace("-PERP", "").upper()
        if not sym:
            continue
        try:
            out[sym] = {
                "mark": float(m.get("mark_price") or 0),
                "oi": float(m.get("open_interest_usd") or 0),
                "vol": float(m.get("volume_24h_usd") or 0),
                "funding": float(m.get("funding_rate") or 0),
                "chg24": float(m.get("change_24h_pct") or 0) * 100,
            }
        except (TypeError, ValueError):
            continue
    if not out:
        raise ValueError("全市场快照为空")
    _snap_cache.update({"ts": now, "data": out})
    _disk_set("snapshot", out)
    return out


def market_stats(base):
    """某币的 Hyperliquid 市场快照（mark/oi/funding），无对应市场时返回 None。"""
    base = (base or "").upper()
    market = to_market(base)
    if not market:
        return None
    name = market.replace("-PERP", "").upper()
    try:
        snap = fetch_snapshot()
    except Exception:  # noqa: BLE001 - 快照失败时交给上层回退
        return None
    st = snap.get(name)
    if not st:
        return None
    out = dict(st)
    out["market"] = market
    return out


def to_market(base):
    """币安基础币 -> Hyperliquid 市场名；无对应市场时返回 None。

    千倍币在 Hyperliquid 上以 k 前缀命名（1000PEPE -> kPEPE、1MNEIRO -> kNEIRO）。
    """
    base = (base or "").upper()
    names = markets()
    if not names:
        return base + "-PERP" if base in _SUPPORTED else None
    if base in names:
        return base + "-PERP"
    for pre in ("1000", "1M"):
        if base.startswith(pre):
            k = ("k" + base[len(pre):]).upper()
            if k in names:
                return k + "-PERP"
    # 反向：Hyperliquid 用 k 前缀表示千倍合约（KPEPE/KSHIB），币安已直接用原币名（PEPE/SHIB）
    if ("K" + base) in names:
        return "K" + base + "-PERP"
    return None


def fetch_map(base, timeout=15):
    """拉取某币的清算地图（真实逐仓位强平价位档）。

    返回 {"levels":[{"lo","hi","long_usd","short_usd"}], "mark":float, "bucket":float}；
    无对应市场或数据为空时抛异常，由调用方回退。
    """
    base = (base or "").upper()
    market = to_market(base)
    if not market:
        raise ValueError("该币无 Hyperliquid 清算地图")
    now = time.time()
    cached = _map_cache.get(base)
    if cached and now - cached["ts"] < _MAP_CACHE_TTL:
        return cached["data"]
    disk = _disk_get("map2|" + base, _MAP_CACHE_TTL)
    if disk:
        _map_cache[base] = {"ts": now, "data": disk}
        return disk
    # 配额耗尽期间：内存或磁盘里的过期档位也照用，避免用户看到空白/退化成估算
    if quota_blocked() or not budget_ok(cost=5, reserve=0):
        stale = cached["data"] if cached else _disk_get("map2|" + base, _MAP_CACHE_TTL, allow_stale=True)
        if stale:
            _map_cache[base] = {"ts": now, "data": stale}
            return stale
        raise ValueError("Ironflow 免费配额已用尽（100 次/天），次日自动恢复")

    try:
        resp = requests.get(_MAP_API, params={"market": market}, headers=_HEADERS, timeout=timeout)
        resp.raise_for_status()
    except requests.RequestException as exc:
        _note_402(exc)
        raise
    _note_credits(resp)
    body = resp.json() or {}
    levels = []
    for r in body.get("levels") or []:
        try:
            lo = float(r["price_lo"])
            hi = float(r["price_hi"])
            long_usd = float(r.get("long_usd") or 0)
            short_usd = float(r.get("short_usd") or 0)
        except (KeyError, TypeError, ValueError):
            continue
        if lo <= 0 or hi <= 0:
            continue
        if long_usd <= 0 and short_usd <= 0:
            continue
        levels.append({"lo": lo, "hi": hi, "long_usd": long_usd, "short_usd": short_usd})
    if not levels:
        raise ValueError("该币清算地图暂无数据")
    # 千倍合约（KPEPE）与币安单币价格换算，避免价格轴错位
    scale = _price_scale(base, market)
    if scale != 1.0:
        for lv in levels:
            lv["lo"] = lv["lo"] * scale
            lv["hi"] = lv["hi"] * scale
    data = {
        "levels": levels,
        "mark": float(body.get("mark_px") or 0) * scale,
        "bucket": float(body.get("bucket_size") or 0) * scale,
        "market": market,
        "ts": int(now),
    }
    _map_cache[base] = {"ts": now, "data": data}
    _disk_set("map2|" + base, data)
    return data


def _price_scale(base, market):
    """Hyperliquid 千倍合约与币安单币价格之间的换算倍数。

    Hyperliquid 用 KPEPE（1000 PEPE）报价，币安合约已改成 PEPEUSDT（单币）。
    若不换算，价格轴会横跨 1000 倍，热力全部挤在顶端、爆仓点位百分比离谱。
    """
    m = (market or "").replace("-PERP", "").upper()
    b = (base or "").upper()
    if not m or not b:
        return 1.0
    # 币安本身是千倍符号（1000PEPE）时，价格口径与 kPEPE 相同，无需换算
    if b.startswith("1000") or b.startswith("1M"):
        return 1.0
    if m.startswith("K") and m[1:] == b:
        return 0.001
    return 1.0


def cached_map(base):
    """该币是否已有可用的清算档位缓存（避免预热重复扣额度）。"""
    now = time.time()
    c = _map_cache.get(base)
    if c and now - c["ts"] < _MAP_CACHE_TTL:
        return True
    return bool(_disk_get("map2|" + base, _MAP_CACHE_TTL))


_candle_cache = {}
_CANDLE_TTL = 120


def fetch_candles(base, interval="15m", limit=96, timeout=15):
    """拉取 Hyperliquid 市场 K 线，作为币安现货没有该符号时的兜底。

    返回与 app.fetch_klines 相同的结构 [{t,o,h,l,c,v}]；失败抛异常。
    """
    base = (base or "").upper()
    market = to_market(base)
    if not market:
        raise ValueError("该币无 Hyperliquid K 线")
    key = "%s|%s|%d" % (base, interval, limit)
    now = time.time()
    cached = _candle_cache.get(key)
    if cached and now - cached["ts"] < _CANDLE_TTL:
        return cached["data"]

    resp = requests.get(
        _CANDLES_API,
        params={"market": market, "interval": interval, "limit": limit},
        headers=_HEADERS,
        timeout=timeout,
    )
    resp.raise_for_status()
    rows = (resp.json() or {}).get("data") or []
    scale = _price_scale(base, market)
    out = []
    for r in rows:
        try:
            out.append({
                "t": int(r["timestamp"]),
                "o": float(r["open"]) * scale,
                "h": float(r["high"]) * scale,
                "l": float(r["low"]) * scale,
                "c": float(r["close"]) * scale,
                "v": float(r.get("volume") or 0) / scale if scale else 0.0,
            })
        except (KeyError, TypeError, ValueError):
            continue
    if len(out) < 8:
        raise ValueError("该币 K 线数据不足")
    out.sort(key=lambda k: k["t"])
    _candle_cache[key] = {"ts": now, "data": out[-limit:]}
    return _candle_cache[key]["data"]
