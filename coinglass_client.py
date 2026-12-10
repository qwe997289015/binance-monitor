"""CoinGlass 清算热力图数据客户端。

使用 CoinGlass 网站前端公开使用的清算热力图接口：
  https://fapi.coinglass.com/api/index/v2/liqHeatMap

请求参数 data 是前端动态签名：
  AES-256-ECB(key, PKCS7) of "{unix_seconds},{TOTP}"  -> base64

响应体同样经过 CoinGlass 的双层 AES-ECB + gzip 加密，这里一并解密。
接口每 30 秒更新一次，调用方应做同等时长的缓存。
"""

import base64
import gzip
import hashlib
import hmac
import json
import struct
import time
from urllib.parse import urlparse

import requests
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad, unpad

_SIGN_KEY = b"1f68efd73f8d4921acc0dead41dd39bc"
_TOTP_SECRET = "I65VU7K5ZQL7WB4E"
_API = "https://fapi.coinglass.com/api/index/v2/liqHeatMap"

# 与 CoinGlass 官网一致的范围 -> K线参数
RANGES = {
    "24h": {"interval": 5, "limit": 288},
    "3d": {"interval": 15, "limit": 288},
    "7d": {"interval": 30, "limit": 336},
    "30d": {"interval": "h2", "limit": 372},
}

_LEGACY_KEYS = {
    "55": "170b070da9654622",
    "66": "d6537d845a964081",
    "77": "863f08689c97435b",
}


def _totp(ts=None, step=30, digits=6):
    """RFC6238 TOTP / SHA1 / 6 位，与前端 otplib 的行为一致。"""
    ts = int(time.time()) if ts is None else int(ts)
    secret = _TOTP_SECRET + "=" * ((8 - len(_TOTP_SECRET) % 8) % 8)
    key = base64.b32decode(secret)
    counter = struct.pack(">Q", int(ts // step))
    digest = hmac.new(key, counter, hashlib.sha1).digest()
    offset = digest[-1] & 15
    code = struct.unpack(">I", digest[offset:offset + 4])[0] & 0x7FFFFFFF
    return str(code % (10 ** digits)).zfill(digits)


def make_data_param():
    """生成接口的动态签名参数。"""
    ts = int(time.time())
    raw = ("%d,%s" % (ts, _totp(ts))).encode("utf-8")
    return base64.b64encode(
        AES.new(_SIGN_KEY, AES.MODE_ECB).encrypt(pad(raw, 16))
    ).decode("ascii")


def _derive_key0(v, url, cache_ts, time_header):
    if v == "0":
        constant = cache_ts
    elif v == "1":
        constant = urlparse(url).path or url.split("?")[0]
    elif v == "2":
        constant = time_header
    else:
        constant = _LEGACY_KEYS.get(v)
    if not constant:
        raise ValueError("unsupported CoinGlass encryption v=%s" % v)
    return base64.b64encode(constant.encode("utf-8")).decode("ascii")[:16]


def _decrypt_response(text, headers, url, cache_ts):
    outer = json.loads(text)
    payload = base64.b64decode(outer["data"])
    token = base64.b64decode(headers["user"])
    key0 = _derive_key0(
        headers["v"], url, cache_ts, headers.get("time", "")
    ).encode("ascii")

    step1 = unpad(AES.new(key0, AES.MODE_ECB).decrypt(token), 16)
    actual_key = gzip.decompress(step1).decode("ascii")

    step2 = unpad(AES.new(actual_key.encode("ascii"), AES.MODE_ECB).decrypt(payload), 16)
    return json.loads(gzip.decompress(step2).decode("utf-8"))


def fetch_heatmap(symbol, rng="24h", timeout=15):
    """拉取指定币对的清算热力图原始数据。

    symbol 形如 Binance_BTCUSDT；失败时抛异常，由调用方决定是否回退估算模型。
    """
    params_range = RANGES.get(rng, RANGES["24h"])
    cache_ts = str(int(time.time() * 1000))
    params = {
        "merge": "true",
        "symbol": symbol,
        "interval": params_range["interval"],
        "limit": params_range["limit"],
        "data": make_data_param(),
    }
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8,zh;q=0.7",
        "cache-ts-v2": cache_ts,
        "encryption": "true",
        "language": "en",
        "Origin": "https://www.coinglass.com",
        "Referer": "https://www.coinglass.com/",
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
        ),
    }
    resp = requests.get(_API, params=params, headers=headers, timeout=timeout)
    resp.raise_for_status()
    if resp.headers.get("user") and resp.headers.get("v"):
        data = _decrypt_response(resp.text, resp.headers, _API, cache_ts)
    else:
        data = resp.json()
    if not isinstance(data, dict):
        raise ValueError("CoinGlass 返回格式异常")
    if data.get("code") not in (None, "0", 0):
        raise ValueError(data.get("msg") or "CoinGlass 接口返回错误")
    if not data.get("y") or not data.get("liq") or not data.get("prices"):
        raise ValueError("该币暂无 CoinGlass 清算数据")
    return data
