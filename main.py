# -*- coding: utf-8 -*-
import asyncio
import base64
import csv
import html
import io
import json
import logging
import os
import re
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import redis
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from telegram import Bot, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import BadRequest
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# --- لاگ‌ها ---
logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s", level=logging.INFO
)
logger = logging.getLogger(__name__)

# --- متغیرهای محیطی (پشتیبانی از هر دو نام متغیر در Railway) ---
TELEGRAM_BOT_TOKEN = (
    os.getenv("TELEGRAM_BOT_TOKEN")
    or os.getenv("BOT_TOKEN")
    or "توکن_ربات_اسنپ_را_اینجا_بگذارید"
).strip()

allowed_users_env = os.getenv("ALLOWED_USER_IDS") or os.getenv("ADMIN_IDS") or ""
ALLOWED_USER_IDS = [
    int(x.strip()) for x in re.split(r"[,\s]+", allowed_users_env) if x.strip().isdigit()
]

REDIS_URL = os.getenv("REDIS_URL")
PORT = int(os.getenv("PORT", 8000))
DEFAULT_ENV_PROXY = (os.getenv("SNAPP_PROXY") or os.getenv("PROXY_URL") or "").strip()

REDIS_PREFIX = "snapp:license:"
PARTNER_PREFIX = "snapp:partner:"
PROXY_CONFIG_KEY = "snapp:settings:proxy"
LAST_BATCH_PREFIX = "snapp:last_batch:"

# --- اندپوینت‌های رسمی وب‌اپلیکیشن مسافر اسنپ ---
SNAPP_CONFIG_URL = "https://app.snapp.taxi/api/api-base/v2/passenger/config"
SNAPP_BALANCE_URL = "https://app.snapp.taxi/api/api-base/v2/passenger/balance"
SNAPP_UNSEEN_VOUCHERS_URL = "https://app.snapp.taxi/api/v1/promotion-center/unseen"
SNAPP_VOUCHER_LIST_URL = "https://app.snapp.taxi/api/v1/promotion-center/list"
SNAPP_HOMEPAGE_URL = "https://app.snapp.taxi/api/superapp/homepage/personalized/v2/content"
SNAPP_PRO_SIDEMENU_URL = "https://app.snapp.taxi/api/subscription/pro/v1/profile/side-menu"
SNAPP_CLUB_POINT_URL = "https://snapp-club.snapp.ir/api/v1/user/point"

HTTP_EXECUTOR = ThreadPoolExecutor(max_workers=80)
ACTIVE_SCANS = {}  # user_id -> {'cancel': asyncio.Event, 'task': asyncio.Task, 'started_at': float}
REQUEST_LOG_BUFFER = deque(maxlen=60)
import threading
_proxy_cycle_lock = threading.Lock()

_proxy_rr_index = 0

# --- اتصال به ردیس ---
redis_client = None


def get_redis():
    global redis_client
    if redis_client is not None:
        try:
            redis_client.ping()
            return redis_client
        except Exception:
            redis_client = None

    if REDIS_URL:
        try:
            redis_client = redis.from_url(REDIS_URL, decode_responses=True)
            redis_client.ping()
            logger.info("✅ اتصال به ردیس برقرار شد.")
            return redis_client
        except Exception as e:
            logger.error(f"❌ خطا در اتصال به ردیس: {e}")
    return None


get_redis()


# --- ابزارهای کمکی امن برای تلگرام (جلوگیری از خطای Parse و طول پیام) ---
def esc(val) -> str:
    return html.escape(str(val if val is not None else ""))


def truncate_tg(text: str, limit: int = 3950) -> str:
    if len(text) <= limit:
        return text
    return text[:limit] + "\n\n<i>... (ادامه در فایل گزارش قابل مشاهده است)</i>"


async def safe_reply_html(message, text: str, reply_markup=None):
    txt = truncate_tg(text)
    try:
        return await message.reply_text(txt, reply_markup=reply_markup, parse_mode="HTML")
    except BadRequest as e:
        logger.warning(f"HTML reply fallback: {e}")
        plain = re.sub(r"<[^>]+>", "", txt)
        return await message.reply_text(truncate_tg(plain), reply_markup=reply_markup)


async def safe_edit_html(query, text: str, reply_markup=None):
    txt = truncate_tg(text)
    try:
        return await query.edit_message_text(txt, reply_markup=reply_markup, parse_mode="HTML")
    except BadRequest as e:
        err_l = str(e).lower()
        if "message is not modified" in err_l:
            return None
        logger.warning(f"HTML edit fallback: {e}")
        try:
            plain = re.sub(r"<[^>]+>", "", txt)
            return await query.edit_message_text(truncate_tg(plain), reply_markup=reply_markup)
        except Exception:
            return None


def safe_int(val, default: int = 0) -> int:
    try:
        if val is None or isinstance(val, bool):
            return default
        return int(float(str(val).strip()))
    except Exception:
        return default


# ======================== مدیریت و نرمال‌سازی پروکسی ========================
def normalize_proxy_url(raw: str) -> str:
    """
    تبدیل فرمت‌های مختلف پروکسی به URL استاندارد:
    - http://user:pass@ip:port
    - https://user:pass@ip:port
    - socks5://user:pass@ip:port
    - ip:port:user:pass
    - user:pass:ip:port (تشخیص خودکار اگر بخش دوم عدد نباشد)
    - user:pass@ip:port
    - ip:port
    """
    s = (raw or "").strip()
    if not s or s.startswith("#"):
        return ""

    # اگر فرمت پروتکل‌دار دارد
    if "://" in s:
        parsed = urllib.parse.urlparse(s)
        scheme = parsed.scheme.lower()
        if scheme not in ("http", "https", "socks5", "socks5h", "socks4"):
            return ""
        if not parsed.hostname or not parsed.port:
            return ""
        return s

    # user:pass@ip:port
    if "@" in s:
        candidate = f"http://{s}"
        parsed = urllib.parse.urlparse(candidate)
        if parsed.hostname and parsed.port:
            return candidate
        return ""

    parts = s.split(":")
    if len(parts) == 2:
        host, port = parts[0].strip(), parts[1].strip()
        if host and port.isdigit():
            return f"http://{host}:{port}"
        return ""

    if len(parts) == 4:
        p0, p1, p2, p3 = [p.strip() for p in parts]
        # ip:port:user:pass
        if p1.isdigit() and not p3.isdigit():
            return f"http://{urllib.parse.quote(p2)}:{urllib.parse.quote(p3)}@{p0}:{p1}"
        # user:pass:ip:port
        if p3.isdigit():
            return f"http://{urllib.parse.quote(p0)}:{urllib.parse.quote(p1)}@{p2}:{p3}"

    return ""


def mask_proxy_url(proxy_url: str) -> str:
    """مخفی کردن رمز عبور پروکسی برای نمایش امن در ربات."""
    if not proxy_url:
        return "مستقیم (بدون پروکسی)"
    try:
        parsed = urllib.parse.urlparse(proxy_url)
        scheme = parsed.scheme or "http"
        host = parsed.hostname or ""
        port = f":{parsed.port}" if parsed.port else ""
        if parsed.username:
            return f"{scheme}://{parsed.username}:***@{host}{port}"
        return f"{scheme}://{host}{port}"
    except Exception:
        return proxy_url


def extract_proxies_from_text(text: str) -> list:
    found = []
    seen = set()
    for line in (text or "").splitlines():
        norm = normalize_proxy_url(line)
        if norm and norm not in seen:
            seen.add(norm)
            found.append(norm)
    return found


def default_proxy_config() -> dict:
    proxies = extract_proxies_from_text(DEFAULT_ENV_PROXY) if DEFAULT_ENV_PROXY else []
    return {
        "enabled": bool(proxies),
        "mode": "single" if len(proxies) == 1 else ("rotate" if len(proxies) > 1 else "off"),
        "proxies": proxies,
        "timeout": 6,
        "concurrency": 25,
        "fallback_direct": False,
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def get_proxy_config() -> dict:
    db = get_redis()
    cfg = default_proxy_config()
    if not db:
        return cfg
    raw = db.get(PROXY_CONFIG_KEY)
    if not raw:
        return cfg
    try:
        saved = json.loads(raw)
        if isinstance(saved, dict):
            cfg.update(saved)
            cfg["proxies"] = [p for p in (cfg.get("proxies") or []) if isinstance(p, str) and p.strip()]
            cfg["timeout"] = max(2, min(30, safe_int(cfg.get("timeout"), 6)))
            cfg["concurrency"] = max(1, min(80, safe_int(cfg.get("concurrency"), 25)))
            if cfg.get("mode") not in ("off", "single", "rotate"):
                cfg["mode"] = "single" if cfg["proxies"] else "off"
            if not cfg["proxies"]:
                cfg["enabled"] = False
                cfg["mode"] = "off"
    except Exception as e:
        logger.error(f"Error reading proxy config: {e}")
    return cfg


def save_proxy_config(cfg: dict) -> dict:
    cfg["timeout"] = max(2, min(30, safe_int(cfg.get("timeout"), 6)))
    cfg["concurrency"] = max(1, min(80, safe_int(cfg.get("concurrency"), 25)))
    cfg["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    if not cfg.get("proxies"):
        cfg["enabled"] = False
        cfg["mode"] = "off"
    db = get_redis()
    if db:
        db.set(PROXY_CONFIG_KEY, json.dumps(cfg, ensure_ascii=False))
    return cfg


def pick_proxy_for_request(cfg: dict = None) -> str:
    """انتخاب پروکسی بر اساس تنظیمات فعال (تک‌پروکسی یا چرخشی)."""
    global _proxy_rr_index
    if cfg is None:
        cfg = get_proxy_config()
    if not cfg.get("enabled") or cfg.get("mode") == "off":
        return ""
    proxies = cfg.get("proxies") or []
    if not proxies:
        return ""
    if cfg.get("mode") == "single" or len(proxies) == 1:
        return proxies[0]
    if _proxy_cycle_lock:
        with _proxy_cycle_lock:
            p = proxies[_proxy_rr_index % len(proxies)]
            _proxy_rr_index = (_proxy_rr_index + 1) % max(1, len(proxies))
            return p
    return proxies[0]


# --- تولید لایسنس با پیشوند دقیق Snapp و کد اشتراک همکار ---
def generate_snapp_license() -> str:
    return f"Snapp-{str(uuid.uuid4())[:8].upper()}-{str(uuid.uuid4())[:8].upper()}"


def generate_partner_code() -> str:
    return f"SUB-{str(uuid.uuid4())[:6].upper()}"


def normalize_license_key(raw_key: str) -> str:
    cleaned = (raw_key or "").strip()
    if cleaned.lower().startswith("snapp-"):
        return f"Snapp-{cleaned[6:].upper()}"
    if cleaned.lower().startswith("tapsi-"):
        return f"TAPSI-{cleaned[6:].upper()}"
    return cleaned


def find_redis_key_for_license(raw_key: str):
    db = get_redis()
    if not db:
        return None, None
    norm_key = normalize_license_key(raw_key)
    candidates = [
        f"{REDIS_PREFIX}{norm_key}",
        f"{REDIS_PREFIX}{raw_key.strip()}",
        f"{REDIS_PREFIX}{raw_key.strip().upper()}",
    ]
    for rk in candidates:
        val = db.get(rk)
        if val:
            return rk, val
    return None, None


def get_partner_record(partner_code: str):
    db = get_redis()
    if not db or not partner_code:
        return None, None
    clean_code = partner_code.strip().upper()
    rk = f"{PARTNER_PREFIX}{clean_code}"
    raw = db.get(rk)
    if not raw:
        return None, None
    try:
        return rk, json.loads(raw)
    except Exception:
        return None, None


def fetch_all_partners() -> list:
    db = get_redis()
    if not db:
        return []
    keys = db.keys(f"{PARTNER_PREFIX}*")
    if not keys:
        return []
    partners = []
    try:
        for raw in db.mget(keys):
            if raw:
                try:
                    partners.append(json.loads(raw))
                except Exception:
                    pass
    except Exception:
        pass
    partners.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return partners


def normalize_iran_phone(raw_phone: str) -> str:
    if not raw_phone:
        return ""
    digits = re.sub(r"\D", "", str(raw_phone))
    if digits.startswith("989") and len(digits) == 12:
        return "0" + digits[2:]
    if digits.startswith("00989") and len(digits) == 14:
        return "0" + digits[4:]
    if digits.startswith("9") and len(digits) == 10:
        return "0" + digits
    if digits.startswith("09") and len(digits) == 11:
        return digits
    return ""


def extract_phone_from_local_storage(local_storage_str: str, provided_phone: str = "unknown") -> str:
    norm_provided = normalize_iran_phone(provided_phone)
    if norm_provided:
        return norm_provided

    if not local_storage_str:
        return "نامشخص"

    priority_keys = ("cellphone", "phone", "mobile", "phone_number", "phoneNumber", "username", "msisdn", "user_phone")
    try:
        parsed = json.loads(local_storage_str)
        if isinstance(parsed, dict):
            for k, v in parsed.items():
                if any(pk in str(k).lower() for pk in priority_keys):
                    candidate = normalize_iran_phone(str(v))
                    if candidate:
                        return candidate
                if isinstance(v, str) and (v.startswith("{") or v.startswith("[")):
                    try:
                        inner = json.loads(v)
                        if isinstance(inner, dict):
                            for ik, iv in inner.items():
                                if any(pk in str(ik).lower() for pk in priority_keys):
                                    candidate = normalize_iran_phone(str(iv))
                                    if candidate:
                                        return candidate
                    except Exception:
                        pass
    except Exception:
        pass

    matches = re.findall(r"(?:\+98|0098|98|0)?(9\d{9})\b", local_storage_str)
    if matches:
        return "0" + matches[0]

    return provided_phone if provided_phone and provided_phone != "unknown" else "نامشخص"


def extract_queries_from_input(raw_text: str) -> list:
    """
    استخراج هوشمند کلیدهای لایسنس (Snapp-... / TAPSI-...) یا شماره‌های موبایل ایران
    از متن یا محتوای فایل ارسالی کاربر.
    """
    if not raw_text:
        return []
    tokens = []
    seen = set()

    # ۱. استخراج تمام کلیدهای لایسنس
    for m in re.findall(r"(?:snapp|tapsi)-[A-Za-z0-9]{4,}-[A-Za-z0-9]{4,}", raw_text, flags=re.IGNORECASE):
        norm = normalize_license_key(m)
        if norm.lower() not in seen:
            seen.add(norm.lower())
            tokens.append(norm)

    # ۲. اگر کلید لایسنس در خطی نبود، شماره موبایل‌ها را استخراج کن
    for line in raw_text.splitlines():
        if re.search(r"(?:snapp|tapsi)-[A-Za-z0-9]{4,}-[A-Za-z0-9]{4,}", line, flags=re.IGNORECASE):
            continue
        for pm in re.findall(r"(?:\+98|0098|98|0)?(9\d{9})\b", line):
            phone = "0" + pm
            if phone not in seen:
                seen.add(phone)
                tokens.append(phone)

    return tokens


# ======================== استخراج هوشمند توکن و بررسی کوپن‌ها و امتیازات اسنپ ========================
def decode_jwt_payload(jwt_token: str) -> dict:
    try:
        parts = jwt_token.split(".")
        if len(parts) != 3:
            return {}
        payload_b64 = parts[1]
        padding = "=" * ((4 - len(payload_b64) % 4) % 4)
        raw_bytes = base64.urlsafe_b64decode(payload_b64 + padding)
        return json.loads(raw_bytes.decode("utf-8", errors="ignore"))
    except Exception:
        return {}


def extract_auth_info_from_storage(local_storage_str: str) -> dict:
    info = {
        "access_token": "",
        "refresh_token": "",
        "fullname": "",
        "stored_points": None,
        "jwt_exp": 0,
        "is_jwt_expired": False,
    }
    if not local_storage_str:
        return info

    jwt_candidates = re.findall(
        r"eyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}",
        local_storage_str,
    )

    best_token = ""
    best_exp = -1
    for cand in jwt_candidates:
        payload = decode_jwt_payload(cand)
        aud = payload.get("aud", [])
        tenant = payload.get("tenant_id", "")
        exp = safe_int(payload.get("exp"), 0)
        if "passenger" in str(aud) or tenant == "snapp-ir" or exp > best_exp:
            best_token = cand
            best_exp = exp

    if best_token:
        info["access_token"] = best_token
        if best_exp > 0:
            info["jwt_exp"] = best_exp
            info["is_jwt_expired"] = datetime.now(timezone.utc).timestamp() > best_exp

    rt_match = re.search(r"v2\.[A-Za-z0-9_\-+=]{20,}", local_storage_str)
    if rt_match:
        info["refresh_token"] = rt_match.group(0)

    def _walk_obj(obj):
        if isinstance(obj, dict):
            for k, v in obj.items():
                kl = str(k).lower()
                if isinstance(v, str):
                    v_clean = v.strip()
                    if v_clean.lower().startswith("bearer "):
                        v_clean = v_clean[7:].strip()
                    if not info["access_token"] and kl in ("access_token", "accesstoken", "token", "id_token", "auth_token"):
                        if len(v_clean) > 25:
                            info["access_token"] = v_clean
                    elif not info["refresh_token"] and kl in ("refresh_token", "refreshtoken"):
                        info["refresh_token"] = v_clean
                    elif not info["fullname"] and kl in ("fullname", "full_name", "passenger_name"):
                        info["fullname"] = v_clean
                    elif (v_clean.startswith("{") or v_clean.startswith("[")) and len(v_clean) > 2:
                        try:
                            _walk_obj(json.loads(v_clean))
                        except Exception:
                            pass
                elif isinstance(v, (int, float)) and not isinstance(v, bool):
                    if kl in ("points", "club_points", "loyalty_points", "user_points", "score", "club_score"):
                        info["stored_points"] = int(v)
                elif isinstance(v, (dict, list)):
                    _walk_obj(v)
        elif isinstance(obj, list):
            for item in obj:
                _walk_obj(item)

    try:
        parsed = json.loads(local_storage_str)
        _walk_obj(parsed)
    except Exception:
        pass

    return info


def _record_request_log(method: str, url: str, status: int, latency_ms: int, proxy_url: str, note: str = ""):
    short_path = urllib.parse.urlparse(url).path or url
    ts = datetime.now().strftime("%H:%M:%S")
    p_masked = mask_proxy_url(proxy_url)
    entry = f"[{ts}] {method} {short_path} -> HTTP {status} ({latency_ms}ms) | {p_masked}" + (f" | {note}" if note else "")
    REQUEST_LOG_BUFFER.appendleft(entry)
    logger.info(f"🌐 {entry}")



async def _get_pooled_async_client(clients_pool: dict, proxy_url: str, timeout: int):
    import httpx
    key = (proxy_url or "", int(timeout))
    client = clients_pool.get(key)
    if client is not None:
        return client
    t_obj = httpx.Timeout(float(timeout), connect=min(float(timeout), 4.0))
    limits = httpx.Limits(max_connections=160, max_keepalive_connections=80, keepalive_expiry=30.0)
    kwargs = {"timeout": t_obj, "verify": False, "follow_redirects": True, "limits": limits}
    if proxy_url:
        try:
            client = httpx.AsyncClient(proxy=proxy_url, **kwargs)
        except TypeError:
            client = httpx.AsyncClient(proxies=proxy_url, **kwargs)
    else:
        client = httpx.AsyncClient(**kwargs)
    clients_pool[key] = client
    return client


async def _async_http_json_request(
    url: str,
    method: str = "GET",
    headers: dict = None,
    body_dict: dict = None,
    timeout: int = 6,
    proxy_url: str = "",
    clients_pool: dict = None,
):
    """درخواست غیرمسدودکننده و پرسرعت HTTP با اتصال پایدار (Keep-Alive Pool)."""
    req_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Linux; Android 13; SM-S918B) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/137.0.0.0 Mobile Safari/537.36"
        ),
        "Accept": "application/json, text/plain, */*",
        "Origin": "https://app.snapp.taxi",
        "Referer": "https://app.snapp.taxi/",
        "locale": "fa-IR",
    }
    if headers:
        req_headers.update(headers)
    if body_dict is not None:
        req_headers.setdefault("Content-Type", "application/json")

    start_ts = time.monotonic()
    try:
        import httpx
        owned_client = None
        if clients_pool is not None:
            client = await _get_pooled_async_client(clients_pool, proxy_url, timeout)
        else:
            t_obj = httpx.Timeout(float(timeout), connect=min(float(timeout), 4.0))
            kwargs = {"timeout": t_obj, "verify": False, "follow_redirects": True}
            if proxy_url:
                try:
                    owned_client = httpx.AsyncClient(proxy=proxy_url, **kwargs)
                except TypeError:
                    owned_client = httpx.AsyncClient(proxies=proxy_url, **kwargs)
            else:
                owned_client = httpx.AsyncClient(**kwargs)
            client = owned_client

        try:
            if method.upper() == "POST":
                resp = await client.post(url, headers=req_headers, json=body_dict)
            else:
                resp = await client.get(url, headers=req_headers)
            ms = int((time.monotonic() - start_ts) * 1000)
            raw_snip = (resp.text or "").strip().replace("\n", " ")[:120]
            try:
                js = resp.json()
                if not isinstance(js, dict):
                    js = {"data": js}
            except Exception:
                js = {}
            err_msg = "" if resp.status_code == 200 else f"HTTP {resp.status_code}: {raw_snip[:60]}"
            _record_request_log(method, url, resp.status_code, ms, proxy_url, note=(err_msg[:70] if err_msg else "OK"))
            return resp.status_code, js, err_msg
        finally:
            if owned_client is not None:
                await owned_client.aclose()
    except ImportError:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            HTTP_EXECUTOR, _http_json_request, url, method, headers, body_dict, timeout, proxy_url
        )
    except Exception as e:
        ms = int((time.monotonic() - start_ts) * 1000)
        err_s = str(e)
        _record_request_log(method, url, 0, ms, proxy_url, note=err_s[:80])
        return 0, {}, err_s


def _http_json_request(
    url: str,
    method: str = "GET",
    headers: dict = None,
    body_dict: dict = None,
    timeout: int = 10,
    proxy_url: str = "",
):
    """
    ارسال درخواست HTTP/HTTPS با پشتیبانی کامل از پروکسی‌های احراز هویت‌دار (HTTP/HTTPS/SOCKS5)
    همراه با ثبت لاگ کامل درخواست و پاسخ.
    خروجی: (status_code, json_dict, error_str)
    """
    req_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Linux; Android 13; SM-S918B) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/137.0.0.0 Mobile Safari/537.36"
        ),
        "Accept": "application/json, text/plain, */*",
        "Origin": "https://app.snapp.taxi",
        "Referer": "https://app.snapp.taxi/",
        "locale": "fa-IR",
    }
    if headers:
        req_headers.update(headers)

    if body_dict is not None:
        req_headers.setdefault("Content-Type", "application/json")

    start_ts = time.monotonic()

    # اولویت با httpx (همراه python-telegram-bot نصب است و CONNECT پروکسی با یوزر/پسورد را دقیق انجام می‌دهد)
    try:
        import httpx

        t_obj = httpx.Timeout(timeout, connect=min(timeout, 8.0))
        client_kwargs = {"timeout": t_obj, "verify": False, "follow_redirects": True}
        if proxy_url:
            try:
                client = httpx.Client(proxy=proxy_url, **client_kwargs)
            except TypeError:
                client = httpx.Client(proxies=proxy_url, **client_kwargs)
        else:
            client = httpx.Client(**client_kwargs)

        with client:
            if method.upper() == "POST":
                resp = client.post(url, headers=req_headers, json=body_dict)
            else:
                resp = client.get(url, headers=req_headers)
            ms = int((time.monotonic() - start_ts) * 1000)
            raw_snip = (resp.text or "").strip().replace("\n", " ")[:120]
            try:
                js = resp.json()
                if not isinstance(js, dict):
                    js = {"data": js}
            except Exception:
                js = {}
            err_msg = "" if resp.status_code == 200 else f"HTTP {resp.status_code}: {raw_snip[:60]}"
            _record_request_log(method, url, resp.status_code, ms, proxy_url, note=(err_msg[:70] if err_msg else "OK"))
            return resp.status_code, js, err_msg
    except ImportError:
        pass
    except Exception as e:
        ms = int((time.monotonic() - start_ts) * 1000)
        err_s = str(e)
        _record_request_log(method, url, 0, ms, proxy_url, note=err_s[:80])
        return 0, {}, err_s

    # فالبک به urllib استاندارد (در صورت نبود httpx)
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE

    handlers = [urllib.request.HTTPSHandler(context=ctx)]
    if proxy_url:
        handlers.append(urllib.request.ProxyHandler({"http": proxy_url, "https": proxy_url}))

    data_bytes = json.dumps(body_dict).encode("utf-8") if body_dict is not None else None
    opener = urllib.request.build_opener(*handlers)
    req = urllib.request.Request(url, data=data_bytes, headers=req_headers, method=method)

    try:
        with opener.open(req, timeout=timeout) as resp:
            ms = int((time.monotonic() - start_ts) * 1000)
            raw_text = resp.read().decode("utf-8", errors="replace")
            try:
                js = json.loads(raw_text)
                if not isinstance(js, dict):
                    js = {"data": js}
            except Exception:
                js = {}
            _record_request_log(method, url, resp.status, ms, proxy_url, note="OK")
            return resp.status, js, ""
    except urllib.error.HTTPError as he:
        ms = int((time.monotonic() - start_ts) * 1000)
        try:
            err_text = he.read().decode("utf-8", errors="replace")
            js = json.loads(err_text)
        except Exception:
            err_text = ""
            js = {}
        err_msg = f"HTTP {he.code}: {err_text.strip()[:60]}"
        _record_request_log(method, url, he.code, ms, proxy_url, note=err_msg[:70])
        return he.code, js, err_msg
    except Exception as e:
        ms = int((time.monotonic() - start_ts) * 1000)
        err_s = str(e)
        _record_request_log(method, url, 0, ms, proxy_url, note=err_s[:80])
        return 0, {}, err_s


def _sync_test_proxy(proxy_url: str, timeout: int = 10) -> dict:
    start = time.monotonic()
    status, _, err = _http_json_request(
        SNAPP_UNSEEN_VOUCHERS_URL,
        method="GET",
        headers={
            "X-App-Version": "5.8.1",
            "X-App-Name": "passenger-pwa",
            "locale": "fa-IR",
        },
        timeout=timeout,
        proxy_url=proxy_url,
    )
    elapsed_ms = int((time.monotonic() - start) * 1000)
    # برای سرور اسنپ، پاسخ 401/403/200/400 یعنی اتصال به اسنپ از طریق پروکسی برقرار شده است
    ok = status in (200, 400, 401, 403, 404, 405)
    return {
        "proxy": proxy_url,
        "masked": mask_proxy_url(proxy_url),
        "ok": ok,
        "status": status,
        "latency_ms": elapsed_ms,
        "error": "" if ok else (err or f"HTTP {status}"),
    }


def _format_duration_days(seconds_val) -> str:
    try:
        sec = safe_int(seconds_val, 0)
        if sec <= 0:
            return ""
        days = sec // 86400
        if days > 0:
            return f"{days} روز"
        hours = max(1, sec // 3600)
        return f"{hours} ساعت"
    except Exception:
        return ""


def parse_voucher_list_payload(vouchers_raw: list, promo_messages_raw: list = None) -> dict:
    parsed_vouchers = []
    cab_count = 0
    food_count = 0
    shop_count = 0
    club_vouchers_count = 0
    max_cab_discount = 0
    max_any_discount = 0

    for v in vouchers_raw or []:
        if not isinstance(v, dict):
            continue
        if not v.get("is_active", True):
            continue

        title = (v.get("title") or "").strip()
        content = (v.get("content") or "").strip()
        extra_info = (v.get("extra_info") or "").strip()
        code = (v.get("promotion_code") or "").strip()
        venture_title = (v.get("venture_title") or "سرویس اسنپ").strip()
        discount_price = safe_int(v.get("discount_price"), 0)
        remain_uses = safe_int(v.get("remain_use_times"), 1)
        max_uses = safe_int(v.get("max_use_times"), 1)
        is_cab = bool(v.get("is_cab", False))
        categories = v.get("categories") if isinstance(v.get("categories"), list) else []
        v_type = safe_int(v.get("type"), 0)

        badges = []
        expiry_badge = ""
        is_club = (10 in categories) or (v_type == 12)
        is_new = False
        is_food = False
        is_shop = False

        for b in (v.get("badges") if isinstance(v.get("badges"), list) else []):
            if isinstance(b, dict):
                b_txt = (b.get("text") or "").strip()
                if b_txt:
                    badges.append(b_txt)
                    if any(w in b_txt for w in ("قابل استفاده", "روز", "مهلت", "ساعت")):
                        expiry_badge = b_txt
                    if "کلاب" in b_txt:
                        is_club = True
                    if "جدید" in b_txt:
                        is_new = True

        if not expiry_badge:
            dur_str = _format_duration_days(v.get("remain_date_duration"))
            if dur_str:
                expiry_badge = f"تا {dur_str} دیگر"

        if is_cab or 1 in categories:
            is_cab = True
            cab_count += 1
            if discount_price > max_cab_discount:
                max_cab_discount = discount_price
        elif 2 in categories:
            is_food = True
            food_count += 1
        elif 6 in categories or 4 in categories:
            is_shop = True
            shop_count += 1

        if discount_price > max_any_discount:
            max_any_discount = discount_price

        if is_club:
            club_vouchers_count += 1

        parsed_vouchers.append({
            "id": v.get("id"),
            "title": title,
            "content": content,
            "extra_info": extra_info,
            "promotion_code": code,
            "venture_title": venture_title,
            "discount_price": discount_price,
            "remain_use_times": remain_uses,
            "max_use_times": max_uses,
            "expiry_text": expiry_badge or "نامشخص",
            "is_cab": is_cab,
            "is_food": is_food,
            "is_shop": is_shop,
            "is_club": is_club,
            "is_new": is_new,
            "badges": badges,
        })

    parsed_promos = []
    for pm in promo_messages_raw or []:
        if not isinstance(pm, dict):
            continue
        deep_link = pm.get("deep_link") if isinstance(pm.get("deep_link"), dict) else {}
        parsed_promos.append({
            "title": (pm.get("title") or "").strip(),
            "discount": (pm.get("discount") or "").strip(),
            "usable_time": (pm.get("usableTime") or "").strip(),
            "venture": (deep_link.get("venture_name") or "").strip(),
        })

    return {
        "vouchers": parsed_vouchers,
        "total_vouchers": len(parsed_vouchers),
        "cab_vouchers_count": cab_count,
        "food_vouchers_count": food_count,
        "shop_vouchers_count": shop_count,
        "club_vouchers_count": club_vouchers_count,
        "max_cab_discount": max_cab_discount,
        "max_any_discount": max_any_discount,
        "promotion_messages": parsed_promos,
    }


def _extract_vouchers_and_promos(vlist_json: dict):
    """استخراج منعطف لیست کوپن‌ها و پیام‌های تخفیف از ساختارهای مختلف پاسخ اسنپ."""
    if not isinstance(vlist_json, dict):
        return [], []
    data = vlist_json.get("data")
    vouchers_raw = []
    promos_raw = []
    if isinstance(data, dict):
        vouchers_raw = (
            data.get("vouchers")
            or data.get("items")
            or data.get("promotions")
            or data.get("list")
            or []
        )
        promos_raw = data.get("promotion_message") or data.get("promotion_messages") or []
    elif isinstance(data, list):
        vouchers_raw = data
    if not vouchers_raw and isinstance(vlist_json.get("vouchers"), list):
        vouchers_raw = vlist_json.get("vouchers")
    return vouchers_raw if isinstance(vouchers_raw, list) else [], promos_raw if isinstance(promos_raw, list) else []


def _sync_inspect_snapp_account(local_storage_str: str, proxy_cfg: dict = None) -> dict:
    if proxy_cfg is None:
        proxy_cfg = get_proxy_config()
    timeout = safe_int(proxy_cfg.get("timeout"), 10)
    fallback_direct = bool(proxy_cfg.get("fallback_direct", False))
    is_rotating = bool(proxy_cfg.get("enabled") and proxy_cfg.get("mode") == "rotate" and len(proxy_cfg.get("proxies") or []) > 1)
    selected_proxy = pick_proxy_for_request(proxy_cfg)

    auth_info = extract_auth_info_from_storage(local_storage_str)
    token = auth_info.get("access_token", "")
    checked_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    req_logs = []

    result = {
        "checked_at": checked_at,
        "has_token": bool(token),
        "token_valid": False,
        "status_code": "no_token",  # ok | expired | no_token | network_error
        "status_text": "بدون توکن",
        "proxy_used": mask_proxy_url(selected_proxy),
        "voucher_api_status": 0,
        "request_logs": req_logs,
        "fullname": auth_info.get("fullname") or "نامشخص",
        "cellphone": "",
        "user_id": "",
        "universal_id": "",
        "referral_code": "",
        "credit_rial": 0,
        "credit_toman": 0,
        "credit_display": "۰ ریال",
        "snapp_pay_eligible": False,
        "snapp_pay_registered": False,
        "is_pro": False,
        "pro_expire_date": "",
        "total_distance_km": 0.0,
        "total_duration_min": 0,
        "club_points": auth_info.get("stored_points"),
        "club_enabled": False,
        "unseen_vouchers_count": 0,
        "total_vouchers": 0,
        "cab_vouchers_count": 0,
        "food_vouchers_count": 0,
        "shop_vouchers_count": 0,
        "club_vouchers_count": 0,
        "max_cab_discount": 0,
        "max_any_discount": 0,
        "vouchers": [],
        "promotion_messages": [],
    }

    if not token:
        result["status_text"] = "❌ فاقد توکن Bearer در LocalStorage"
        req_logs.append("توکن Bearer در LocalStorage پیدا نشد")
        return result

    if auth_info.get("is_jwt_expired"):
        result["status_code"] = "expired"
        result["status_text"] = "⚠️ توکن منقضی شده (نیاز به ورود مجدد)"

    pwa_headers = {
        "locale": "fa-IR",
        "App-Version": "pwa",
        "x-app-version": "v18.50.1",
        "x-app-name": "passenger-pwa",
        "Content-Type": "application/json",
        "Authorization": f"Bearer {token}",
    }

    voucher_headers = {
        "Accept": "application/json, text/plain, */*",
        "App-Version": "pwa",
        "X-App-Version": "5.8.1",
        "X-App-Name": "passenger-pwa",
        "locale": "fa-IR",
        "Authorization": f"Bearer {token}",
    }

    def _do_req(label: str, url: str, method: str = "GET", headers: dict = None, body: dict = None):
        nonlocal selected_proxy
        max_tries = 3 if is_rotating else 1
        st, js, er = 0, {}, ""
        for attempt in range(max_tries):
            st, js, er = _http_json_request(
                url, method=method, headers=headers, body_dict=body, timeout=timeout, proxy_url=selected_proxy
            )
            if st in (200, 401):
                break
            if st in (0, 407, 429, 502, 503, 504) and attempt + 1 < max_tries:
                selected_proxy = pick_proxy_for_request(proxy_cfg)
                result["proxy_used"] = mask_proxy_url(selected_proxy)
                continue
            break

        if st == 0 and selected_proxy and fallback_direct:
            st, js, er = _http_json_request(
                url, method=method, headers=headers, body_dict=body, timeout=timeout, proxy_url=""
            )
            if st != 0:
                selected_proxy = ""
                result["proxy_used"] = "مستقیم (Fallback)"

        req_logs.append(f"{label}: HTTP {st}" + (f" ({er[:38]})" if er and st != 200 else ""))
        return st, js, er

    # ۱. استعلام لیست کامل کوپن‌های تخفیف (اولویت اول برای سرعت و دقت چکر تخفیف)
    vlist_status, vlist_json, vlist_err = _do_req(
        "voucher-list",
        SNAPP_VOUCHER_LIST_URL,
        method="GET",
        headers=voucher_headers,
    )
    result["voucher_api_status"] = vlist_status

    if vlist_status == 200:
        result["token_valid"] = True
        result["status_code"] = "ok"
        result["status_text"] = "🟢 فعال و معتبر"
        vouchers_raw, promos_raw = _extract_vouchers_and_promos(vlist_json)
        parsed_v = parse_voucher_list_payload(vouchers_raw, promos_raw)
        result.update(parsed_v)
        req_logs.append(f"کوپن‌های یافت‌شده: {parsed_v['total_vouchers']} (سفر: {parsed_v['cab_vouchers_count']})")
    elif vlist_status == 401:
        result["status_code"] = "expired"
        result["status_text"] = "🔴 توکن منقضی یا نامعتبر (401)"
        return result
    elif vlist_status == 0:
        result["status_code"] = "network_error"
        result["status_text"] = f"⚠️ خطای شبکه/پروکسی ({(vlist_err or 'timeout')[:42]})"
        return result

    # ۲. استعلام کانفیگ و پروفایل مسافر
    cfg_status, cfg_json, cfg_err = _do_req(
        "config",
        SNAPP_CONFIG_URL,
        method="POST",
        headers=pwa_headers,
        body={
            "locale": "fa-IR",
            "device_type": 6,
            "version_code": 2,
            "os_version": "Android",
            "device_name": "Chrome",
            "referrer": 0,
        },
    )

    if cfg_status == 200 and isinstance(cfg_json.get("data"), dict):
        result["token_valid"] = True
        result["status_code"] = "ok"
        result["status_text"] = "🟢 فعال و معتبر"
        cdata = cfg_json["data"]
        prof = cdata.get("profile") or {}
        if prof.get("fullname"):
            result["fullname"] = prof.get("fullname")
        if prof.get("cellphone"):
            result["cellphone"] = normalize_iran_phone(prof.get("cellphone")) or prof.get("cellphone")
        result["user_id"] = str(prof.get("user_id") or "")
        result["universal_id"] = str(prof.get("universal_id") or "")
        result["referral_code"] = str(prof.get("referral_code") or "")

        credit_val = safe_int(prof.get("credit"), 0)
        result["credit_rial"] = credit_val
        result["credit_toman"] = credit_val // 10
        result["credit_display"] = f"{credit_val:,} ریال ({credit_val // 10:,} تومان)"

        dist_m = safe_int(prof.get("total_distance"), 0)
        result["total_distance_km"] = round(dist_m / 1000.0, 1)
        result["total_duration_min"] = safe_int(prof.get("total_duration"), 0)

        for pk in ("points", "club_points", "loyalty_points", "score"):
            if prof.get(pk) is not None:
                result["club_points"] = prof.get(pk)
            elif isinstance(prof.get("meta"), dict) and prof["meta"].get(pk) is not None:
                result["club_points"] = prof["meta"].get(pk)

        cw = cdata.get("credit_wallet_info") or {}
        result["snapp_pay_eligible"] = bool(cw.get("eligible", False))
        result["snapp_pay_registered"] = bool(cw.get("registered", False))

        pro_sub = (cdata.get("subscriptions") or {}).get("pro") or {}
        result["is_pro"] = bool(pro_sub.get("is_pro", False))
        exp_ts = safe_int(pro_sub.get("expiration_date"), 0)
        if exp_ts > 0:
            try:
                result["pro_expire_date"] = datetime.fromtimestamp(exp_ts).strftime("%Y-%m-%d")
            except Exception:
                result["pro_expire_date"] = str(exp_ts)

        camps = cdata.get("campaigns") or {}
        if camps.get("backend.loyalty.missionbased.rollout") or camps.get("client.club.productsearch"):
            result["club_enabled"] = True

    elif cfg_status == 401 and not result["token_valid"]:
        result["status_code"] = "expired"
        result["status_text"] = "🔴 توکن منقضی یا نامعتبر (401)"
        return result
    elif not result["token_valid"] and cfg_status in (403, 429):
        result["status_code"] = "network_error"
        result["status_text"] = f"⛔️ محدودیت آی‌پی/پروکسی (HTTP {cfg_status})"
        return result

    # ۳. استعلام موجودی کیف پول و تعداد دیده‌نشده (فقط در صورت معتبر بودن توکن)
    if result["token_valid"]:
        bal_status, bal_json, _ = _do_req(
            "balance",
            SNAPP_BALANCE_URL,
            method="POST",
            headers=pwa_headers,
            body={"place": "sidemenu-topup"},
        )
        if bal_status == 200 and isinstance(bal_json.get("data"), dict):
            bdata = bal_json["data"]
            b_rial = safe_int(bdata.get("balance"), result["credit_rial"])
            result["credit_rial"] = b_rial
            result["credit_toman"] = b_rial // 10
            result["credit_display"] = f"{b_rial:,} ریال ({b_rial // 10:,} تومان)"

        club_headers = {
            "authorization": f"Bearer {token}",
            "content-type": "application/json",
            "locale": "fa-IR",
            "x-app-name": "snapp-club-pwa",
            "x-app-version": "undefined",
            "Origin": "https://snapp-club.snapp.ir",
            "Referer": "https://snapp-club.snapp.ir/",
        }
        club_status, club_json, _ = _do_req(
            "club-point",
            SNAPP_CLUB_POINT_URL,
            method="GET",
            headers=club_headers,
        )
        if club_status == 200 and isinstance(club_json.get("data"), dict) and club_json["data"].get("point") is not None:
            result["club_points"] = safe_int(club_json["data"].get("point"), 0)
            result["club_enabled"] = True

        pro_status, pro_json, _ = _do_req(
            "pro-status",
            SNAPP_PRO_SIDEMENU_URL,
            method="GET",
            headers=pwa_headers,
        )
        if pro_status == 200 and isinstance(pro_json.get("data"), dict):
            pdata = pro_json["data"]
            if str(pdata.get("status", "")).lower() == "ispro":
                result["is_pro"] = True
                if pdata.get("formatted_expiration_date"):
                    result["pro_expire_date"] = str(pdata["formatted_expiration_date"])

    if not result["token_valid"] and result["status_code"] not in ("expired", "network_error"):
        result["status_code"] = "network_error"
        result["status_text"] = f"⚠️ پاسخ نامشخص (voucher={vlist_status}, config={cfg_status})"

    return result


async def inspect_snapp_account_rewards(
    local_storage_str: str,
    proxy_cfg: dict = None,
    check_mode: str = "vouchers",
    existing_rewards: dict = None,
    clients_pool: dict = None,
) -> dict:
    """
    بررسی پرسرعت و جداگانه اکانت اسنپ (بدون استعلام اسنپ‌پرو):
    - check_mode="vouchers": فقط ۱ درخواست به promotion-center/list
    - check_mode="club": فقط ۱ درخواست به snapp-club.snapp.ir/api/v1/user/point
    - check_mode="full": هر دو درخواست به‌صورت همزمان (برای استعلام تکی)
    """
    if proxy_cfg is None:
        proxy_cfg = get_proxy_config()
    timeout = safe_int(proxy_cfg.get("timeout"), 6)
    fallback_direct = bool(proxy_cfg.get("fallback_direct", False))
    is_rotating = bool(
        proxy_cfg.get("enabled")
        and proxy_cfg.get("mode") == "rotate"
        and len(proxy_cfg.get("proxies") or []) > 1
    )
    selected_proxy = pick_proxy_for_request(proxy_cfg)

    auth_info = extract_auth_info_from_storage(local_storage_str)
    token = auth_info.get("access_token", "")
    checked_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    req_logs = []

    base = dict(existing_rewards) if isinstance(existing_rewards, dict) else {}
    result = {
        "checked_at": checked_at,
        "check_mode": check_mode,
        "has_token": bool(token),
        "token_valid": False,
        "status_code": "no_token",
        "status_text": "بدون توکن",
        "proxy_used": mask_proxy_url(selected_proxy),
        "voucher_api_status": base.get("voucher_api_status", 0),
        "club_api_status": base.get("club_api_status", 0),
        "request_logs": req_logs,
        "fullname": auth_info.get("fullname") or base.get("fullname") or "نامشخص",
        "cellphone": base.get("cellphone", ""),
        "user_id": base.get("user_id", ""),
        "universal_id": base.get("universal_id", ""),
        "referral_code": base.get("referral_code", ""),
        "credit_rial": base.get("credit_rial", 0),
        "credit_toman": base.get("credit_toman", 0),
        "credit_display": base.get("credit_display", "۰ ریال"),
        "snapp_pay_eligible": base.get("snapp_pay_eligible", False),
        "snapp_pay_registered": base.get("snapp_pay_registered", False),
        "is_pro": False,
        "pro_expire_date": "",
        "total_distance_km": base.get("total_distance_km", 0.0),
        "total_duration_min": base.get("total_duration_min", 0),
        "club_points": base.get("club_points", auth_info.get("stored_points")),
        "club_enabled": base.get("club_enabled", False),
        "unseen_vouchers_count": base.get("unseen_vouchers_count", 0),
        "total_vouchers": base.get("total_vouchers", 0),
        "cab_vouchers_count": base.get("cab_vouchers_count", 0),
        "food_vouchers_count": base.get("food_vouchers_count", 0),
        "shop_vouchers_count": base.get("shop_vouchers_count", 0),
        "club_vouchers_count": base.get("club_vouchers_count", 0),
        "max_cab_discount": base.get("max_cab_discount", 0),
        "max_any_discount": base.get("max_any_discount", 0),
        "vouchers": base.get("vouchers", []),
        "promotion_messages": base.get("promotion_messages", []),
    }

    if not token:
        result["status_text"] = "❌ فاقد توکن Bearer در LocalStorage"
        req_logs.append("توکن Bearer در LocalStorage پیدا نشد")
        return result

    voucher_headers = {
        "Accept": "application/json, text/plain, */*",
        "App-Version": "pwa",
        "X-App-Version": "5.8.1",
        "X-App-Name": "passenger-pwa",
        "locale": "fa-IR",
        "Authorization": f"Bearer {token}",
    }
    club_headers = {
        "authorization": f"Bearer {token}",
        "content-type": "application/json",
        "locale": "fa-IR",
        "x-app-name": "snapp-club-pwa",
        "x-app-version": "undefined",
        "Origin": "https://snapp-club.snapp.ir",
        "Referer": "https://snapp-club.snapp.ir/",
    }

    async def _do_req(label: str, url: str, headers: dict):
        nonlocal selected_proxy
        max_tries = 2 if is_rotating else 1
        st, js, er = 0, {}, ""
        for attempt in range(max_tries):
            st, js, er = await _async_http_json_request(
                url,
                method="GET",
                headers=headers,
                timeout=timeout,
                proxy_url=selected_proxy,
                clients_pool=clients_pool,
            )
            if st in (200, 401):
                break
            if st in (0, 407, 429, 502, 503, 504) and attempt + 1 < max_tries:
                selected_proxy = pick_proxy_for_request(proxy_cfg)
                result["proxy_used"] = mask_proxy_url(selected_proxy)
                continue
            break

        if st == 0 and selected_proxy and fallback_direct:
            st, js, er = await _async_http_json_request(
                url,
                method="GET",
                headers=headers,
                timeout=timeout,
                proxy_url="",
                clients_pool=clients_pool,
            )
            if st != 0:
                selected_proxy = ""
                result["proxy_used"] = "مستقیم (Fallback)"

        req_logs.append(f"{label}: HTTP {st}" + (f" ({er[:38]})" if er and st != 200 else ""))
        return st, js, er

    async def _check_vouchers():
        st, js, er = await _do_req("voucher-list", SNAPP_VOUCHER_LIST_URL, voucher_headers)
        result["voucher_api_status"] = st
        if st == 200:
            result["token_valid"] = True
            result["status_code"] = "ok"
            result["status_text"] = "🟢 فعال و معتبر"
            vouchers_raw, promos_raw = _extract_vouchers_and_promos(js)
            parsed_v = parse_voucher_list_payload(vouchers_raw, promos_raw)
            result.update(parsed_v)
            req_logs.append(f"کوپن: {parsed_v['total_vouchers']} (تاکسی: {parsed_v['cab_vouchers_count']})")
        elif st == 401:
            result["status_code"] = "expired"
            result["status_text"] = "🔴 توکن منقضی یا نامعتبر (401)"
        elif st == 0:
            result["status_code"] = "network_error"
            result["status_text"] = f"⚠️ خطای شبکه/پروکسی ({(er or 'timeout')[:42]})"
        else:
            result["status_code"] = "network_error"
            result["status_text"] = f"⚠️ خطای سرور/پروکسی (HTTP {st})"

    async def _check_club():
        st, js, er = await _do_req("club-point", SNAPP_CLUB_POINT_URL, club_headers)
        result["club_api_status"] = st
        if st == 200 and isinstance(js.get("data"), dict) and js["data"].get("point") is not None:
            pts = safe_int(js["data"].get("point"), 0)
            result["token_valid"] = True
            result["status_code"] = "ok"
            result["status_text"] = "🟢 فعال و معتبر"
            result["club_points"] = pts
            result["club_enabled"] = True
            req_logs.append(f"امتیاز کلاب: {pts:,}")
        elif st == 200:
            result["token_valid"] = True
            result["status_code"] = "ok"
            result["status_text"] = "🟢 فعال (بدون امتیاز کلاب)"
            result["club_points"] = 0
        elif st == 401:
            if not result["token_valid"]:
                result["status_code"] = "expired"
                result["status_text"] = "🔴 توکن منقضی یا نامعتبر (401)"
        elif st == 0:
            if not result["token_valid"]:
                result["status_code"] = "network_error"
                result["status_text"] = f"⚠️ خطای شبکه/پروکسی ({(er or 'timeout')[:42]})"
        else:
            if not result["token_valid"]:
                result["status_code"] = "network_error"
                result["status_text"] = f"⚠️ خطای کلاب/پروکسی (HTTP {st})"

    if check_mode == "vouchers":
        await _check_vouchers()
    elif check_mode == "club":
        await _check_club()
    else:
        await asyncio.gather(_check_vouchers(), _check_club())

    return result


def sort_records_by_rewards(records: list) -> list:
    return sorted(
        records,
        key=lambda r: (
            (r.get("rewards") or {}).get("cab_vouchers_count", 0),
            (r.get("rewards") or {}).get("max_cab_discount", 0),
            (r.get("rewards") or {}).get("total_vouchers", 0),
            (r.get("rewards") or {}).get("credit_toman", 0),
        ),
        reverse=True,
    )


def format_single_account_rewards_text(record: dict) -> str:
    lic = record.get("license_key", "-")
    phone = record.get("phone_number", "نامشخص")
    pname = record.get("partner_name", "نامشخص")
    created = record.get("created_at", "-")
    rw = record.get("rewards") or {}

    fullname = rw.get("fullname") or "نامشخص"
    status_text = rw.get("status_text") or "بررسی نشده"
    proxy_used = rw.get("proxy_used") or "مستقیم"
    credit_disp = rw.get("credit_display") or "۰ ریال"
    is_pro = "🌟 فعال" + (f" (تا {rw.get('pro_expire_date')})" if rw.get("pro_expire_date") else "") if rw.get("is_pro") else "ندارد"
    snapp_pay = "✅ فعال" if rw.get("snapp_pay_registered") else ("🟡 واجد شرایط" if rw.get("snapp_pay_eligible") else "غیرفعال")
    dist_km = rw.get("total_distance_km", 0)
    club_pts = rw.get("club_points")
    club_v_cnt = rw.get("club_vouchers_count", 0)
    pts_str = f"{club_pts:,} امتیاز" if club_pts is not None else f"فعال ({club_v_cnt} جایزه کلاب | {dist_km} کیلومتر سفر)"

    total_v = rw.get("total_vouchers", 0)
    cab_v = rw.get("cab_vouchers_count", 0)
    food_v = rw.get("food_vouchers_count", 0)
    shop_v = rw.get("shop_vouchers_count", 0)
    unseen_v = rw.get("unseen_vouchers_count", 0)
    checked_at = rw.get("checked_at", "-")

    lines = [
        "━━━━━━━━━━━━━━━━━━━━━━",
        "🎁 <b>گزارش امتیاز، کیف‌پول و کوپن‌های تخفیف اسنپ</b>",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"🔑 لایسنس: <code>{esc(lic)}</code>",
        f"📱 شماره: <code>{esc(phone)}</code>",
        f"👤 نام صاحب حساب: <code>{esc(fullname)}</code>",
        f"📡 وضعیت نشست: <b>{esc(status_text)}</b>",
        f"🛡 پروکسی استفاده‌شده: <code>{esc(proxy_used)}</code>",
        f"💰 موجودی کیف‌پول: <code>{esc(credit_disp)}</code>",
        f"👑 اشتراک اسنپ‌پرو: <code>{esc(is_pro)}</code>",
        f"💳 سرویس اسنپ‌پی: <code>{esc(snapp_pay)}</code>",
        f"⭐️ اسنپ‌کلاب / امتیاز: <code>{esc(pts_str)}</code>",
        f"🎫 مجموع کوپن‌های فعال: <code>{total_v}</code> عدد (دیده‌نشده: <code>{unseen_v}</code>)",
        f"   ├ 🚕 سفر و باکس: <code>{cab_v}</code> | 🍔 غذا: <code>{food_v}</code> | 🛍 فروشگاه: <code>{shop_v}</code>",
        f"   └ 🏆 جوایز اسنپ‌کلاب: <code>{club_v_cnt}</code>",
        f"🕒 آخرین استعلام: <code>{esc(checked_at)}</code>",
        "━━━━━━━━━━━━━━━━━━━━━━",
    ]

    vouchers = rw.get("vouchers") or []
    if not vouchers:
        lines.append("📭 هیچ کوپن تخفیف فعالی در این حساب یافت نشد.")
    else:
        lines.append(f"📋 <b>لیست کوپن‌های تخفیف فعال ({len(vouchers)} مورد):</b>\n")
        for idx, v in enumerate(vouchers[:15], start=1):
            v_title = v.get("title", "کوپن تخفیف")
            v_code = v.get("promotion_code") or "خودکار"
            v_venture = v.get("venture_title", "اسنپ")
            v_exp = v.get("expiry_text", "-")
            v_uses = f"{v.get('remain_use_times', 1)} بار"
            v_price = safe_int(v.get("discount_price"), 0)
            price_tag = f" | سقف: {v_price:,} ت" if v_price > 0 else ""
            if v.get("is_club"):
                cat_tag = " 🏆[اسنپ‌کلاب]"
            elif v.get("is_cab"):
                cat_tag = " 🚕[سفر]"
            elif v.get("is_food"):
                cat_tag = " 🍔[غذا]"
            elif v.get("is_shop"):
                cat_tag = " 🛍[فروشگاه]"
            else:
                cat_tag = ""
            new_tag = " 🆕" if v.get("is_new") else ""

            lines.append(
                f"{idx}. 🏷 <b>{esc(v_venture)}</b>{cat_tag}{new_tag}\n"
                f"   📝 {esc(v_title)}\n"
                f"   🎟 کد: <code>{esc(v_code)}</code>{price_tag} | 🔄 <code>{esc(v_uses)}</code> | ⏳ {esc(v_exp)}"
            )
        if len(vouchers) > 15:
            lines.append(f"\n<i>... و {len(vouchers) - 15} کوپن دیگر (در فایل گزارش کامل قابل مشاهده است).</i>")

    promos = rw.get("promotion_messages") or []
    if promos:
        lines.append(f"\n📣 <b>پیشنهادهای تخفیف ({len(promos)} مورد):</b>")
        for pm in promos[:5]:
            lines.append(f"  • {esc(pm.get('title') or pm.get('venture') or 'تخفیف')}: {esc(pm.get('discount', ''))} {esc(pm.get('usable_time', ''))}")

    rlogs = rw.get("request_logs") or []
    if rlogs:
        lines.append("\n📡 <b>لاگ درخواست‌ها:</b>")
        for rl in rlogs[:6]:
            lines.append(f"  <code>{esc(rl)}</code>")

    lines.append(f"\n👤 ثبت‌کننده: <code>{esc(pname)}</code> | 📅 ثبت: <code>{esc(created)}</code>")
    return "\n".join(lines)


def fetch_all_snapp_records() -> list:
    db = get_redis()
    if not db:
        return []
    keys = db.keys(f"{REDIS_PREFIX}*")
    if not keys:
        return []

    records = []
    try:
        raw_values = db.mget(keys)
        for raw in raw_values:
            if not raw:
                continue
            try:
                records.append(json.loads(raw))
            except Exception:
                continue
    except Exception as e:
        logger.error(f"Error fetching records: {e}")

    records.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return records


def resolve_records_by_queries(queries: list, all_records: list = None):
    """تطبیق لیست لایسنس یا شماره با رکوردهای دیتابیس."""
    if all_records is None:
        all_records = fetch_all_snapp_records()

    by_lic = {}
    by_phone = {}
    for r in all_records:
        lk = (r.get("license_key") or "").strip().lower()
        if lk:
            by_lic[lk] = r
        ph = normalize_iran_phone(r.get("phone_number", ""))
        if ph:
            by_phone.setdefault(ph, []).append(r)

    matched = []
    seen_lics = set()
    not_found = []

    for q in queries:
        ql = q.strip().lower()
        if ql in by_lic:
            rec = by_lic[ql]
            if rec.get("license_key") not in seen_lics:
                seen_lics.add(rec.get("license_key"))
                matched.append(rec)
            continue
        nq = normalize_iran_phone(q)
        if nq and nq in by_phone:
            for rec in by_phone[nq]:
                if rec.get("license_key") not in seen_lics:
                    seen_lics.add(rec.get("license_key"))
                    matched.append(rec)
            continue
        not_found.append(q)

    return matched, not_found


def sort_records_by_club(records: list) -> list:
    return sorted(
        records,
        key=lambda r: (
            safe_int((r.get("rewards") or {}).get("club_points"), -1),
            1 if (r.get("rewards") or {}).get("token_valid") else 0,
        ),
        reverse=True,
    )


def _flush_redis_batch(db, items: list):
    if not db or not items:
        return
    try:
        pipe = db.pipeline(transaction=False)
        for lic_key, payload_str in items:
            pipe.set(f"{REDIS_PREFIX}{lic_key}", payload_str)
        pipe.execute()
    except Exception as e:
        logger.error(f"Error flushing Redis batch: {e}")


async def scan_records_rewards(
    records: list,
    progress_cb=None,
    cancel_event: asyncio.Event = None,
    check_mode: str = "vouchers",
) -> list:
    """اسکن فوق‌سریع و قابل‌توقف با اتصال پایدار (httpx AsyncClient) و ذخیره دسته‌ای در Redis."""
    db = get_redis()
    proxy_cfg = get_proxy_config()
    concurrency = safe_int(proxy_cfg.get("concurrency"), 25)
    sem = asyncio.Semaphore(concurrency)
    total = len(records)
    stats = {"done": 0, "valid": 0, "with_coupons": 0, "with_club": 0, "expired": 0, "net_err": 0}
    stats_lock = asyncio.Lock()
    pending_redis = []
    results = []
    clients_pool = {}

    async def _worker(rec: dict):
        if cancel_event and cancel_event.is_set():
            return None
        async with sem:
            if cancel_event and cancel_event.is_set():
                return None
            storage_str = rec.get("local_storage", "{}")
            rw = await inspect_snapp_account_rewards(
                storage_str,
                proxy_cfg=proxy_cfg,
                check_mode=check_mode,
                existing_rewards=rec.get("rewards"),
                clients_pool=clients_pool,
            )
            rec["rewards"] = rw
            lic_key = rec.get("license_key")
            flush_chunk = None
            async with stats_lock:
                if db and lic_key:
                    pending_redis.append((lic_key, json.dumps(rec, ensure_ascii=False)))
                    if len(pending_redis) >= 50:
                        flush_chunk = list(pending_redis)
                        pending_redis.clear()
                stats["done"] += 1
                if rw.get("token_valid"):
                    stats["valid"] += 1
                if rw.get("total_vouchers", 0) > 0:
                    stats["with_coupons"] += 1
                if safe_int(rw.get("club_points"), 0) > 0:
                    stats["with_club"] += 1
                if rw.get("status_code") == "expired":
                    stats["expired"] += 1
                if rw.get("status_code") == "network_error":
                    stats["net_err"] += 1
                cur = stats["done"]
                snap = dict(stats)
            if flush_chunk:
                await asyncio.to_thread(_flush_redis_batch, db, flush_chunk)
            if progress_cb:
                try:
                    await progress_cb(cur, total, snap)
                except Exception:
                    pass
            return rec

    tasks = [asyncio.create_task(_worker(r)) for r in records]
    try:
        for fut in asyncio.as_completed(tasks):
            try:
                res = await fut
                if res is not None:
                    results.append(res)
            except Exception as e:
                logger.debug(f"Scan worker error: {e}")
            if cancel_event and cancel_event.is_set():
                for t in tasks:
                    if not t.done():
                        t.cancel()
                break
    finally:
        if pending_redis:
            await asyncio.to_thread(_flush_redis_batch, db, list(pending_redis))
            pending_redis.clear()
        for c in list(clients_pool.values()):
            try:
                await c.aclose()
            except Exception:
                pass
        clients_pool.clear()

    if check_mode == "club":
        return sort_records_by_club(results)
    return sort_records_by_rewards(results)


def build_scan_logs_txt(records: list, title: str, not_found: list = None) -> str:
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    stats = compute_rewards_summary(records)
    lines = [
        "======================================================================",
        f"   فایل لاگ کامل عملیات: {title}",
        f"   زمان پایان: {now_str}",
        f"   کل بررسی‌شده: {stats['total']} | معتبر: {stats['valid_tokens']} | کوپن‌دار: {stats['with_any']} | سفر/تاکسی: {stats['with_cab']}",
        f"   منقضی: {stats['expired_tokens']} | خطای شبکه/پروکسی: {stats['net_errors']} | بدون توکن: {stats['no_tokens']}",
        "======================================================================\n",
    ]
    for idx, r in enumerate(records, start=1):
        lic = r.get("license_key", "-")
        ph = r.get("phone_number", "نامشخص")
        rw = r.get("rewards") or {}
        st = rw.get("status_text", "بررسی نشده")
        px = rw.get("proxy_used", "-")
        v_st = rw.get("voucher_api_status", 0)
        tot_v = rw.get("total_vouchers", 0)
        cab_v = rw.get("cab_vouchers_count", 0)
        pts = rw.get("club_points")
        pts_s = f"{pts:,}" if pts is not None else "-"
        lines.append(
            f"[{idx}] {lic} | {ph} | وضعیت: {st} | پروکسی: {px} | voucher_HTTP: {v_st} | کوپن: {tot_v} (تاکسی: {cab_v}) | امتیاز کلاب: {pts_s}"
        )
        for rl in rw.get("request_logs") or []:
            lines.append(f"      -> {rl}")
        lines.append("-" * 68)

    if not_found:
        lines.append(f"\n--- موارد یافت‌نشده در دیتابیس ({len(not_found)}) ---")
        for nf in not_found:
            lines.append(f"  - {nf}")

    if REQUEST_LOG_BUFFER:
        lines.append("\n======================================================================")
        lines.append(f"   آخرین درخواست‌های ثبت‌شده HTTP ({len(REQUEST_LOG_BUFFER)} مورد):")
        lines.append("======================================================================")
        for entry in list(REQUEST_LOG_BUFFER):
            lines.append(f"  {entry}")

    return "\n".join(lines)


def kb_scan_progress() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🛑 توقف اسکن و دریافت نتایج تا الان", callback_data="snapp_scan_stop")]
    ])


# ======================== ذخیره و بازیابی آخرین بررسی لیست/فایل ========================
def save_last_batch(user_id: int, license_keys: list, not_found: list):
    db = get_redis()
    if not db:
        return
    payload = {
        "license_keys": license_keys,
        "not_found": not_found,
        "saved_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    db.set(f"{LAST_BATCH_PREFIX}{user_id}", json.dumps(payload, ensure_ascii=False))


def load_last_batch_records(user_id: int):
    db = get_redis()
    if not db:
        return [], [], ""
    raw = db.get(f"{LAST_BATCH_PREFIX}{user_id}")
    if not raw:
        return [], [], ""
    try:
        payload = json.loads(raw)
        lics = payload.get("license_keys") or []
        not_found = payload.get("not_found") or []
        saved_at = payload.get("saved_at", "")
        matched, _ = resolve_records_by_queries(lics)
        return sort_records_by_rewards(matched), not_found, saved_at
    except Exception:
        return [], [], ""


# ======================== سازنده گزارش‌های چندحالته و مرتب ========================
def filter_records_by_mode(records: list, mode: str) -> list:
    """
    حالت‌های فیلتر گزارش:
    - all: همه اکانت‌ها
    - with_coupons: فقط اکانت‌های دارای حداقل یک کوپن
    - cab: فقط اکانت‌های دارای کوپن سفر/باکس
    - food_shop: فقط اکانت‌های دارای کوپن غذا یا فروشگاه
    - club: فقط اکانت‌های دارای جایزه اسنپ‌کلاب
    """
    if mode == "cab":
        return [r for r in records if (r.get("rewards") or {}).get("cab_vouchers_count", 0) > 0]
    if mode == "with_coupons":
        return [r for r in records if (r.get("rewards") or {}).get("total_vouchers", 0) > 0]
    if mode == "food_shop":
        return [
            r for r in records
            if ((r.get("rewards") or {}).get("food_vouchers_count", 0)
                + (r.get("rewards") or {}).get("shop_vouchers_count", 0)) > 0
        ]
    if mode == "club_points":
        return sort_records_by_club(
            [r for r in records if safe_int((r.get("rewards") or {}).get("club_points"), 0) > 0]
        )
    if mode == "club":
        return [r for r in records if (r.get("rewards") or {}).get("club_vouchers_count", 0) > 0]
    return list(records)


def filter_vouchers_by_mode(vouchers: list, mode: str) -> list:
    if mode == "cab":
        return [v for v in vouchers if v.get("is_cab")]
    if mode == "food_shop":
        return [v for v in vouchers if v.get("is_food") or v.get("is_shop")]
    if mode == "club":
        return [v for v in vouchers if v.get("is_club")]
    return list(vouchers)


def compute_rewards_summary(records: list) -> dict:
    total = len(records)
    scanned = sum(1 for r in records if r.get("rewards"))
    valid_tokens = sum(1 for r in records if (r.get("rewards") or {}).get("token_valid"))
    expired_tokens = sum(1 for r in records if (r.get("rewards") or {}).get("status_code") == "expired")
    net_errors = sum(1 for r in records if (r.get("rewards") or {}).get("status_code") == "network_error")
    no_tokens = sum(1 for r in records if (r.get("rewards") or {}).get("status_code") == "no_token")
    with_any = sum(1 for r in records if (r.get("rewards") or {}).get("total_vouchers", 0) > 0)
    with_cab = sum(1 for r in records if (r.get("rewards") or {}).get("cab_vouchers_count", 0) > 0)
    with_food_shop = sum(
        1 for r in records
        if ((r.get("rewards") or {}).get("food_vouchers_count", 0)
            + (r.get("rewards") or {}).get("shop_vouchers_count", 0)) > 0
    )
    with_club = sum(1 for r in records if (r.get("rewards") or {}).get("club_vouchers_count", 0) > 0)
    pro_users = sum(1 for r in records if (r.get("rewards") or {}).get("is_pro"))
    total_vouchers = sum((r.get("rewards") or {}).get("total_vouchers", 0) for r in records)
    total_cab = sum((r.get("rewards") or {}).get("cab_vouchers_count", 0) for r in records)
    total_balance = sum((r.get("rewards") or {}).get("credit_toman", 0) for r in records)
    empty_valid = max(0, valid_tokens - with_any)

    return {
        "total": total,
        "scanned": scanned,
        "valid_tokens": valid_tokens,
        "expired_tokens": expired_tokens,
        "net_errors": net_errors,
        "no_tokens": no_tokens,
        "with_any": with_any,
        "with_cab": with_cab,
        "with_food_shop": with_food_shop,
        "with_club": with_club,
        "empty_valid": empty_valid,
        "pro_users": pro_users,
        "total_vouchers": total_vouchers,
        "total_cab": total_cab,
        "total_balance": total_balance,
    }


def build_rewards_txt_report(records: list, mode: str = "all", title_prefix: str = "", not_found: list = None) -> str:
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    filtered = sort_records_by_rewards(filter_records_by_mode(records, mode))
    stats = compute_rewards_summary(records)

    mode_titles = {
        "all": "گزارش جامع امتیازات، کیف‌پول و کوپن‌های تخفیف اسنپ",
        "with_coupons": "گزارش مرتب‌شده اکانت‌های دارای کوپن تخفیف (همه دسته‌ها)",
        "cab": "گزارش ویژه اکانت‌های دارای تخفیف سفر / باکس / بایک اسنپ",
        "food_shop": "گزارش ویژه اکانت‌های دارای تخفیف غذا و فروشگاه اسنپ",
        "club": "گزارش ویژه اکانت‌های دارای جایزه اسنپ‌کلاب",
    }
    header = (f"{title_prefix} - " if title_prefix else "") + mode_titles.get(mode, mode_titles["all"])

    lines = [
        "======================================================================",
        f"   {header}",
        f"   تاریخ گزارش: {now_str}",
        f"   تعداد کل بررسی‌شده: {stats['total']} | خروجی این فیلتر: {len(filtered)}",
        f"   نشست معتبر: {stats['valid_tokens']} | منقضی: {stats['expired_tokens']} | خطای شبکه/پروکسی: {stats['net_errors']}",
        f"   دارای کوپن: {stats['with_any']} | سفر/باکس: {stats['with_cab']} | غذا/فروشگاه: {stats['with_food_shop']} | اسنپ‌پرو: {stats['pro_users']}",
        f"   مجموع کوپن‌های کشف‌شده: {stats['total_vouchers']} (سفر: {stats['total_cab']})",
        f"   مجموع موجودی کیف‌پول: {stats['total_balance']:,} تومان",
        "======================================================================\n",
    ]

    if not filtered:
        lines.append("هیچ اکانتی مطابق با این فیلتر یافت نشد.")
    else:
        for idx, r in enumerate(filtered, start=1):
            lic = r.get("license_key", "-")
            phone = r.get("phone_number", "نامشخص")
            pname = r.get("partner_name", "-")
            rw = r.get("rewards") or {}
            fullname = rw.get("fullname", "نامشخص")
            status_txt = rw.get("status_text", "بررسی نشده")
            credit_disp = rw.get("credit_display", "۰ ریال")
            is_pro = "بله" if rw.get("is_pro") else "خیر"
            snapp_pay = "فعال" if rw.get("snapp_pay_registered") else "غیرفعال"
            proxy_used = rw.get("proxy_used", "مستقیم")
            vouchers = filter_vouchers_by_mode(rw.get("vouchers") or [], mode)

            lines.append(f"[{idx}] لایسنس: {lic} | شماره: {phone} | نام: {fullname}")
            lines.append(f"    وضعیت: {status_txt} | پروکسی: {proxy_used}")
            lines.append(
                f"    موجودی: {credit_disp} | اسنپ‌پرو: {is_pro} | اسنپ‌پی: {snapp_pay} | "
                f"کوپن: {rw.get('total_vouchers', 0)} (سفر: {rw.get('cab_vouchers_count', 0)}) | سازنده: {pname}"
            )
            if vouchers:
                lines.append("    --- کوپن‌ها ---")
                for v_idx, v in enumerate(vouchers, start=1):
                    v_venture = v.get("venture_title", "اسنپ")
                    v_title = v.get("title", "")
                    v_code = v.get("promotion_code") or "خودکار"
                    v_price = safe_int(v.get("discount_price"), 0)
                    v_uses = v.get("remain_use_times", 1)
                    v_exp = v.get("expiry_text", "-")
                    tags = []
                    if v.get("is_cab"):
                        tags.append("سفر")
                    if v.get("is_food"):
                        tags.append("غذا")
                    if v.get("is_shop"):
                        tags.append("فروشگاه")
                    if v.get("is_club"):
                        tags.append("اسنپ‌کلاب")
                    tag_str = f" [{'/'.join(tags)}]" if tags else ""
                    lines.append(
                        f"      {v_idx}) [{v_venture}]{tag_str} {v_title}\n"
                        f"         کد: {v_code} | سقف: {v_price:,} | دفعات: {v_uses} | مهلت: {v_exp}"
                    )
            else:
                lines.append("    --- فاقد کوپن تخفیف فعال ---")
            lines.append("-" * 70)

    if not_found:
        lines.append("\n======================================================================")
        lines.append(f"   موارد یافت‌نشده در دیتابیس ({len(not_found)} مورد):")
        lines.append("======================================================================")
        for nf in not_found:
            lines.append(f"  - {nf}")

    return "\n".join(lines)


def build_rewards_csv_bytes(records: list, mode: str = "all") -> bytes:
    filtered = sort_records_by_rewards(filter_records_by_mode(records, mode))
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow([
        "ردیف",
        "کلید لایسنس",
        "شماره موبایل",
        "نام صاحب حساب",
        "وضعیت توکن",
        "پروکسی",
        "موجودی کیف‌پول (تومان)",
        "اشتراک اسنپ‌پرو",
        "اسنپ‌پی",
        "امتیاز کلاب / مسافت (km)",
        "کل کوپن‌های فعال",
        "کوپن سفر/باکس",
        "بیشترین سقف سفر",
        "کوپن غذا",
        "کوپن فروشگاه",
        "جایزه اسنپ‌کلاب",
        "کوپن دیده‌نشده",
        "جزئیات و کدهای تخفیف",
        "سازنده (همکار)",
        "زمان آخرین بررسی",
    ])
    for idx, r in enumerate(filtered, start=1):
        rw = r.get("rewards") or {}
        v_list = filter_vouchers_by_mode(rw.get("vouchers") or [], mode)
        v_summaries = []
        for v in v_list:
            v_code = v.get("promotion_code") or "خودکار"
            v_summaries.append(f"[{v.get('venture_title')}: {v.get('title')} (کد: {v_code} | {v.get('expiry_text')})]")

        pts_val = rw.get("club_points")
        pts_col = f"{pts_val} امتیاز" if pts_val is not None else f"{rw.get('total_distance_km', 0)} km"

        writer.writerow([
            idx,
            r.get("license_key", ""),
            r.get("phone_number", "نامشخص"),
            rw.get("fullname", "نامشخص"),
            rw.get("status_text", "بررسی نشده"),
            rw.get("proxy_used", "مستقیم"),
            rw.get("credit_toman", 0),
            "فعال" if rw.get("is_pro") else "ندارد",
            "فعال" if rw.get("snapp_pay_registered") else "غیرفعال",
            pts_col,
            rw.get("total_vouchers", 0),
            rw.get("cab_vouchers_count", 0),
            rw.get("max_cab_discount", 0),
            rw.get("food_vouchers_count", 0),
            rw.get("shop_vouchers_count", 0),
            rw.get("club_vouchers_count", 0),
            rw.get("unseen_vouchers_count", 0),
            " | ".join(v_summaries) if v_summaries else "بدون کوپن",
            r.get("partner_name", "-"),
            rw.get("checked_at", "-"),
        ])
    return output.getvalue().encode("utf-8-sig")


def build_rewards_json_bytes(records: list, mode: str = "all", not_found: list = None) -> bytes:
    filtered = sort_records_by_rewards(filter_records_by_mode(records, mode))
    export_items = []
    for r in filtered:
        rw = r.get("rewards") or {}
        export_items.append({
            "license_key": r.get("license_key", ""),
            "phone_number": r.get("phone_number", "نامشخص"),
            "partner_name": r.get("partner_name", "-"),
            "created_at": r.get("created_at", ""),
            "rewards": {
                **{k: v for k, v in rw.items() if k != "vouchers"},
                "vouchers": filter_vouchers_by_mode(rw.get("vouchers") or [], mode),
            },
        })
    payload = {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "mode": mode,
        "summary": compute_rewards_summary(records),
        "accounts": export_items,
        "not_found": not_found or [],
    }
    return json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")


def build_license_keys_txt(records: list, mode: str = "with_coupons") -> str:
    filtered = sort_records_by_rewards(filter_records_by_mode(records, mode))
    return "\n".join(r.get("license_key", "") for r in filtered if r.get("license_key"))


def build_summary_html(records: list, heading: str, not_found: list = None) -> str:
    stats = compute_rewards_summary(records)
    proxy_cfg = get_proxy_config()
    p_badge = (
        f"🟢 فعال ({'چرخشی' if proxy_cfg.get('mode') == 'rotate' else 'تک'} | {len(proxy_cfg.get('proxies', []))} پروکسی)"
        if proxy_cfg.get("enabled") else "⚪️ خاموش (اتصال مستقیم)"
    )

    lines = [
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"🎁 <b>{esc(heading)}</b>",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"🛡 وضعیت پروکسی: <b>{esc(p_badge)}</b>",
        f"🗂 تعداد کل: <code>{stats['total']}</code> (بررسی‌شده: <code>{stats['scanned']}</code>)",
        f"🟢 معتبر: <code>{stats['valid_tokens']}</code> | 🔴 منقضی: <code>{stats['expired_tokens']}</code> | ⚠️ خطای شبکه: <code>{stats['net_errors']}</code>",
        f"👑 اسنپ‌پرو: <code>{stats['pro_users']}</code> | 💰 مجموع کیف‌پول: <code>{stats['total_balance']:,} تومان</code>",
        "──────────────────────",
        f"🎫 دارای کوپن تخفیف: <code>{stats['with_any']}</code> اکانت",
        f"🚕 تخفیف سفر/باکس: <code>{stats['with_cab']}</code> اکانت",
        f"🍔🛍 تخفیف غذا/فروشگاه: <code>{stats['with_food_shop']}</code> اکانت",
        f"🏆 جوایز اسنپ‌کلاب: <code>{stats['with_club']}</code> اکانت",
        f"📭 معتبر بدون کوپن: <code>{stats['empty_valid']}</code> اکانت",
        f"🔢 مجموع کل کوپن‌ها: <code>{stats['total_vouchers']}</code> عدد (سفر: <code>{stats['total_cab']}</code>)",
    ]
    if not_found:
        lines.append(f"❓ یافت‌نشده در دیتابیس: <code>{len(not_found)}</code> مورد")

    top_accounts = sort_records_by_rewards([r for r in records if (r.get("rewards") or {}).get("total_vouchers", 0) > 0])[:8]
    if top_accounts:
        lines.append("\n🔥 <b>برترین اکانت‌های دارای تخفیف:</b>")
        for idx, r in enumerate(top_accounts, start=1):
            rw = r.get("rewards") or {}
            lic = r.get("license_key", "-")
            ph = r.get("phone_number", "نامشخص")
            tot_v = rw.get("total_vouchers", 0)
            cab_v = rw.get("cab_vouchers_count", 0)
            pro_tag = "👑" if rw.get("is_pro") else ""
            lines.append(
                f"{idx}. {pro_tag}<code>{esc(ph)}</code> ➔ <code>{esc(lic)}</code>\n"
                f"   └ 🎫 <code>{tot_v}</code> (🚕 <code>{cab_v}</code>) | 💰 <code>{rw.get('credit_toman', 0):,} ت</code>"
            )

    return "\n".join(lines)


def build_inline_coupon_list_html(records: list, mode: str = "with_coupons", limit: int = 15) -> str:
    filtered = sort_records_by_rewards(filter_records_by_mode(records, mode))
    mode_lbl = {
        "with_coupons": "اکانت‌های دارای کوپن تخفیف",
        "cab": "اکانت‌های دارای تخفیف سفر/باکس",
        "food_shop": "اکانت‌های دارای تخفیف غذا و فروشگاه",
        "club": "اکانت‌های دارای جایزه اسنپ‌کلاب",
    }.get(mode, "اکانت‌ها")

    lines = [
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"🎫 <b>{esc(mode_lbl)} ({len(filtered)} از {len(records)} اکانت)</b>",
        "━━━━━━━━━━━━━━━━━━━━━━\n",
    ]
    if not filtered:
        lines.append("📭 هیچ اکانتی با این فیلتر یافت نشد.")
        return "\n".join(lines)

    for idx, r in enumerate(filtered[:limit], start=1):
        lic = r.get("license_key", "-")
        phone = r.get("phone_number", "نامشخص")
        rw = r.get("rewards") or {}
        fname = rw.get("fullname", "نامشخص")
        tot_v = rw.get("total_vouchers", 0)
        cab_v = rw.get("cab_vouchers_count", 0)
        club_v = rw.get("club_vouchers_count", 0)
        cred = rw.get("credit_toman", 0)
        pro_badge = "👑پرو | " if rw.get("is_pro") else ""

        v_list = filter_vouchers_by_mode(rw.get("vouchers") or [], mode)[:3]
        top_titles = [
            f"{esc(v.get('venture_title', ''))}(<code>{esc(v.get('promotion_code') or 'خودکار')}</code>)"
            for v in v_list
        ]
        v_preview = " ، ".join(top_titles) if top_titles else "-"
        lines.append(
            f"{idx}. 📱 <code>{esc(phone)}</code> ({esc(fname)}) ➔ <code>{esc(lic)}</code>\n"
            f"   ├ {pro_badge}💰 <code>{cred:,} ت</code> | 🎫 کل: <code>{tot_v}</code> (🚕 <code>{cab_v}</code> | 🏆 <code>{club_v}</code>)\n"
            f"   └ 🏷 {v_preview}\n"
        )
    if len(filtered) > limit:
        lines.append(f"<i>💡 برای مشاهده تمام {len(filtered)} مورد، یکی از خروجی‌های TXT یا CSV را انتخاب کنید.</i>")
    return "\n".join(lines)


# ======================== کیبوردهای ربات ========================
def kb_snapp_admin() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🎟 چکر کوپن‌ها", callback_data="snapp_menu_vouchers"),
            InlineKeyboardButton("🏆 چکر امتیاز کلاب", callback_data="snapp_menu_club"),
        ],
        [
            InlineKeyboardButton("📂 دیتابیس و خروجی‌ها", callback_data="snapp_menu_database"),
            InlineKeyboardButton("🛡 تنظیمات پروکسی", callback_data="snapp_proxy_menu"),
        ],
        [
            InlineKeyboardButton("👥 سهمیه دوستان", callback_data="snapp_partners"),
            InlineKeyboardButton("📊 آمار کلی", callback_data="snapp_stats"),
        ],
        [
            InlineKeyboardButton("📜 لاگ درخواست‌ها", callback_data="snapp_view_logs"),
            InlineKeyboardButton("❓ راهنما", callback_data="snapp_help"),
        ],
    ])


def kb_vouchers_menu(scope: str = "db") -> InlineKeyboardMarkup:
    prefix = "snapp_out_batch_" if scope == "batch" else "snapp_out_db_"
    rows = []
    if scope == "db":
        rows.append([
            InlineKeyboardButton("⚡ اسکن کل دیتابیس", callback_data="snapp_scan_all_vouchers"),
            InlineKeyboardButton("📋 چک لیست / فایل", callback_data="snapp_batch_vouchers_prompt"),
        ])
    else:
        rows.append([
            InlineKeyboardButton("🔄 اسکن مجدد لیست", callback_data="snapp_batch_rescan_vouchers"),
            InlineKeyboardButton("📋 ارسال لیست جدید", callback_data="snapp_batch_vouchers_prompt"),
        ])

    rows.extend([
        [
            InlineKeyboardButton("👁 نمایش کوپن‌دارها", callback_data=f"{prefix}inline_with_coupons"),
            InlineKeyboardButton("🚕 نمایش تخفیف سفر", callback_data=f"{prefix}inline_cab"),
        ],
        [
            InlineKeyboardButton("📄 فایل کوپن‌دارها", callback_data=f"{prefix}txt_with_coupons"),
            InlineKeyboardButton("🚕 فایل تخفیف سفر", callback_data=f"{prefix}txt_cab"),
        ],
        [
            InlineKeyboardButton("🔑 کلیدهای کوپن‌دار", callback_data=f"{prefix}keys_with_coupons"),
            InlineKeyboardButton("🔑 کلیدهای سفر", callback_data=f"{prefix}keys_cab"),
        ],
        [
            InlineKeyboardButton("📊 اکسل (CSV)", callback_data=f"{prefix}csv_all"),
            InlineKeyboardButton("🔙 پنل اصلی", callback_data="snapp_home"),
        ],
    ])
    return InlineKeyboardMarkup(rows)


def kb_club_menu(scope: str = "db") -> InlineKeyboardMarkup:
    prefix = "snapp_out_batch_" if scope == "batch" else "snapp_out_db_"
    rows = []
    if scope == "db":
        rows.append([
            InlineKeyboardButton("⚡ اسکن کل دیتابیس", callback_data="snapp_scan_all_club"),
            InlineKeyboardButton("📋 چک لیست / فایل", callback_data="snapp_batch_club_prompt"),
        ])
    else:
        rows.append([
            InlineKeyboardButton("🔄 اسکن مجدد لیست", callback_data="snapp_batch_rescan_club"),
            InlineKeyboardButton("📋 ارسال لیست جدید", callback_data="snapp_batch_club_prompt"),
        ])

    rows.extend([
        [
            InlineKeyboardButton("📄 گزارش امتیازدارها (TXT)", callback_data=f"{prefix}txt_club_points"),
            InlineKeyboardButton("🔑 کلیدهای امتیازدار", callback_data=f"{prefix}keys_club_points"),
        ],
        [
            InlineKeyboardButton("📊 اکسل (CSV)", callback_data=f"{prefix}csv_all"),
            InlineKeyboardButton("📦 فایل JSON", callback_data=f"{prefix}json_all"),
        ],
        [
            InlineKeyboardButton("📜 لاگ درخواست‌ها", callback_data="snapp_view_logs"),
            InlineKeyboardButton("🔙 پنل اصلی", callback_data="snapp_home"),
        ],
    ])
    return InlineKeyboardMarkup(rows)


def kb_database_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📋 لیست لایسنس و شماره", callback_data="snapp_list_inline"),
            InlineKeyboardButton("📄 گزارش متنی (TXT)", callback_data="snapp_export_pairs"),
        ],
        [
            InlineKeyboardButton("🔑 فقط کلیدها", callback_data="snapp_export_keys"),
            InlineKeyboardButton("📱 فقط شماره‌ها", callback_data="snapp_export_phones"),
        ],
        [
            InlineKeyboardButton("📊 اکسل (CSV)", callback_data="snapp_export_csv"),
            InlineKeyboardButton("📦 بکاپ (JSON)", callback_data="snapp_export_json"),
        ],
        [
            InlineKeyboardButton("🗑 پاک‌سازی دیتابیس", callback_data="snapp_clear_confirm"),
            InlineKeyboardButton("🔙 پنل اصلی", callback_data="snapp_home"),
        ],
    ])


def kb_rewards_submenu(scope: str = "db", check_mode: str = "vouchers") -> InlineKeyboardMarkup:
    if check_mode == "club":
        return kb_club_menu(scope=scope)
    return kb_vouchers_menu(scope=scope)


def kb_proxy_menu(cfg: dict) -> InlineKeyboardMarkup:
    toggle_txt = "🔴 خاموش کردن" if cfg.get("enabled") else "🟢 روشن کردن"
    fb_txt = "Fallback: روشن" if cfg.get("fallback_direct") else "Fallback: خاموش"
    mode = cfg.get("mode", "off")
    mode_single_txt = "✅ تک‌پروکسی" if mode == "single" else "تک‌پروکسی"
    mode_rotate_txt = "✅ چرخشی" if mode == "rotate" else "چرخشی"

    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton(toggle_txt, callback_data="snapp_proxy_toggle"),
            InlineKeyboardButton("🧪 تست اتصال", callback_data="snapp_proxy_test"),
        ],
        [
            InlineKeyboardButton(mode_single_txt, callback_data="snapp_proxy_mode_single"),
            InlineKeyboardButton(mode_rotate_txt, callback_data="snapp_proxy_mode_rotate"),
        ],
        [
            InlineKeyboardButton("➕ جایگزینی لیست", callback_data="snapp_proxy_set_prompt"),
            InlineKeyboardButton("📥 افزودن پروکسی", callback_data="snapp_proxy_add_prompt"),
        ],
        [
            InlineKeyboardButton("⏱ -1s", callback_data="snapp_proxy_timeout_down"),
            InlineKeyboardButton("⏱ +1s", callback_data="snapp_proxy_timeout_up"),
            InlineKeyboardButton("⚡ -5", callback_data="snapp_proxy_conc_down"),
            InlineKeyboardButton("⚡ +5", callback_data="snapp_proxy_conc_up"),
        ],
        [
            InlineKeyboardButton(fb_txt, callback_data="snapp_proxy_toggle_fallback"),
            InlineKeyboardButton("🗑 پاک‌سازی", callback_data="snapp_proxy_clear"),
            InlineKeyboardButton("🔙 پنل اصلی", callback_data="snapp_home"),
        ],
    ])


def kb_cancel_input() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("❌ انصراف و بازگشت", callback_data="snapp_cancel_input")]
    ])


def kb_back_to_main() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔙 بازگشت به پنل مدیریت", callback_data="snapp_home")]
    ])


def is_admin(user_id: int) -> bool:
    if not ALLOWED_USER_IDS:
        return True
    return user_id in ALLOWED_USER_IDS


def get_welcome_text() -> str:
    db = get_redis()
    records = fetch_all_snapp_records()
    partners = fetch_all_partners()
    proxy_cfg = get_proxy_config()
    with_coupons = sum(1 for r in records if (r.get("rewards") or {}).get("total_vouchers", 0) > 0)
    total_coupons = sum((r.get("rewards") or {}).get("total_vouchers", 0) for r in records)
    db_badge = "🟢 متصل" if db else "🔴 قطع (متغیر REDIS_URL را بررسی کنید)"
    p_badge = (
        f"🟢 فعال ({len(proxy_cfg.get('proxies', []))} پروکسی | {'چرخشی' if proxy_cfg.get('mode') == 'rotate' else 'تک'})"
        if proxy_cfg.get("enabled") else "⚪️ خاموش"
    )
    return (
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "🚀 <b>پنل مدیریت حرفه‌ای لایسنس، کوپن و سهمیه اسنپ</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"📡 دیتابیس ردیس: <b>{esc(db_badge)}</b>\n"
        f"🛡 پروکسی چکر تخفیف: <b>{esc(p_badge)}</b>\n"
        f"🗄 مجموع لایسنس‌های ثبت‌شده: <code>{len(records)}</code>\n"
        f"🎁 اکانت‌های دارای کوپن: <code>{with_coupons}</code> (<code>{total_coupons}</code> کوپن فعال)\n"
        f"👥 کدهای اشتراک دوستان: <code>{len(partners)}</code>\n\n"
        "از منوی زیر عملیات مورد نظر خود را انتخاب کنید:"
    )


def get_proxy_menu_text(cfg: dict) -> str:
    proxies = cfg.get("proxies") or []
    status_str = "🟢 فعال" if cfg.get("enabled") else "⚪️ خاموش (اتصال مستقیم)"
    mode_map = {"off": "خاموش", "single": "تک‌پروکسی", "rotate": "چرخشی (Round-Robin)"}
    fb_str = "فعال" if cfg.get("fallback_direct") else "غیرفعال"

    lines = [
        "━━━━━━━━━━━━━━━━━━━━━━",
        "🛡 <b>تنظیمات پروکسی چکر تخفیف اسنپ</b>",
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"📡 وضعیت: <b>{status_str}</b>",
        f"🔀 حالت انتخاب: <b>{mode_map.get(cfg.get('mode', 'off'), 'خاموش')}</b>",
        f"🔢 تعداد پروکسی‌های ذخیره‌شده: <code>{len(proxies)}</code>",
        f"⏱ تایم‌اوت هر درخواست: <code>{cfg.get('timeout', 12)}</code> ثانیه",
        f"⚡ تعداد بررسی همزمان: <code>{cfg.get('concurrency', 5)}</code>",
        f"↩️ اتصال مستقیم در صورت خطای پروکسی: <b>{fb_str}</b>",
        f"🕒 آخرین تغییر: <code>{esc(cfg.get('updated_at', '-'))}</code>",
        "──────────────────────",
    ]
    if proxies:
        lines.append("📋 <b>نمونه پروکسی‌های فعال:</b>")
        for i, p in enumerate(proxies[:8], start=1):
            lines.append(f"  {i}. <code>{esc(mask_proxy_url(p))}</code>")
        if len(proxies) > 8:
            lines.append(f"  <i>... و {len(proxies) - 8} پروکسی دیگر</i>")
    else:
        lines.append("📭 هنوز پروکسی ثبت نشده است.")

    lines.append(
        "\n💡 <b>فرمت‌های پشتیبانی‌شده:</b>\n"
        "<code>http://user:pass@ip:port</code>\n"
        "<code>ip:port:user:pass</code>\n"
        "<code>socks5://user:pass@ip:port</code>\n"
        "<code>ip:port</code>"
    )
    return "\n".join(lines)


async def send_output_file(message, records: list, action_key: str, scope: str = "db", not_found: list = None):
    now_tag = datetime.now().strftime("%Y%m%d_%H%M%S")
    prefix = "Batch" if scope == "batch" else "DB"

    if action_key.startswith("inline_"):
        mode = action_key.replace("inline_", "", 1)
        html_txt = build_inline_coupon_list_html(records, mode=mode, limit=18)
        await safe_reply_html(message, html_txt, reply_markup=kb_rewards_submenu(scope=scope, check_mode=("club" if "club" in action_key else "vouchers")))
        return

    if action_key.startswith("txt_"):
        mode = action_key.replace("txt_", "", 1)
        content = build_rewards_txt_report(
            records,
            mode=mode,
            title_prefix=("لیست ارسالی" if scope == "batch" else "کل دیتابیس"),
            not_found=(not_found if scope == "batch" else None),
        )
        cnt = len(filter_records_by_mode(records, mode))
        doc = io.BytesIO(content.encode("utf-8"))
        doc.name = f"Snapp_{prefix}_{mode}_{now_tag}.txt"
        await message.reply_document(
            doc,
            caption=f"📄 <b>گزارش متنی مرتب‌شده ({esc(mode)})</b>\n🔢 تعداد اکانت‌ها: <code>{cnt}</code>",
            parse_mode="HTML",
        )
        return

    if action_key.startswith("keys_"):
        mode = action_key.replace("keys_", "", 1)
        keys_txt = build_license_keys_txt(records, mode=mode)
        cnt = len([ln for ln in keys_txt.splitlines() if ln.strip()])
        if not keys_txt:
            await safe_reply_html(message, "📭 هیچ لایسنسی مطابق با این فیلتر یافت نشد.")
            return
        doc = io.BytesIO(keys_txt.encode("utf-8"))
        doc.name = f"Snapp_{prefix}_Keys_{mode}_{now_tag}.txt"
        await message.reply_document(
            doc,
            caption=f"🔑 <b>لیست خام لایسنس‌ها ({esc(mode)})</b>\n🔢 تعداد: <code>{cnt}</code>",
            parse_mode="HTML",
        )
        return

    if action_key.startswith("csv_"):
        mode = action_key.replace("csv_", "", 1)
        csv_bytes = build_rewards_csv_bytes(records, mode=mode)
        doc = io.BytesIO(csv_bytes)
        doc.name = f"Snapp_{prefix}_Rewards_{now_tag}.csv"
        await message.reply_document(
            doc,
            caption=f"📊 <b>فایل اکسل (CSV) کامل امتیازات و تخفیف‌ها</b>\n🔢 تعداد ردیف: <code>{len(records)}</code>",
            parse_mode="HTML",
        )
        return

    if action_key.startswith("json_"):
        mode = action_key.replace("json_", "", 1)
        json_bytes = build_rewards_json_bytes(records, mode=mode, not_found=(not_found if scope == "batch" else None))
        doc = io.BytesIO(json_bytes)
        doc.name = f"Snapp_{prefix}_Rewards_{now_tag}.json"
        await message.reply_document(
            doc,
            caption=f"📦 <b>خروجی ساختاریافته JSON چکر تخفیف</b>\n🔢 تعداد اکانت: <code>{len(records)}</code>",
            parse_mode="HTML",
        )
        return


# ======================== اجرای بررسی دسته‌جمعی روی لیست/فایل ========================
async def execute_batch_check(message, user_id: int, raw_text: str, check_mode: str = "vouchers"):
    if user_id in ACTIVE_SCANS and not ACTIVE_SCANS[user_id]["task"].done():
        await safe_reply_html(
            message,
            "⚠️ یک اسکن دیگر هم‌اکنون در حال اجراست. ابتدا آن را متوقف کنید.",
            reply_markup=kb_scan_progress(),
        )
        return

    queries = extract_queries_from_input(raw_text)
    if not queries:
        await safe_reply_html(
            message,
            "⚠️ هیچ کلید لایسنس معتبر (<code>Snapp-...</code>) یا شماره موبایلی در متن/فایل پیدا نشد.\n"
            "لطفاً دوباره ارسال کنید.",
            reply_markup=kb_cancel_input(),
        )
        return

    matched, not_found = resolve_records_by_queries(queries)
    if not matched:
        sample_nf = "\n".join(f"• <code>{esc(x)}</code>" for x in not_found[:10])
        await safe_reply_html(
            message,
            f"❌ هیچ‌کدام از <code>{len(queries)}</code> مورد ارسالی در دیتابیس یافت نشد.\n\n{sample_nf}",
            reply_markup=kb_snapp_admin(),
        )
        return

    proxy_cfg = get_proxy_config()
    p_info = (
        f"پروکسی ({len(proxy_cfg.get('proxies', []))} مورد | همزمانی {proxy_cfg.get('concurrency', 10)} | تایم‌اوت {proxy_cfg.get('timeout', 10)}s)"
        if proxy_cfg.get("enabled")
        else f"اتصال مستقیم (همزمانی {proxy_cfg.get('concurrency', 10)})"
    )
    progress_msg = await safe_reply_html(
        message,
        f"⏳ <b>{'🏆 بررسی سریع امتیاز کلاب' if check_mode == 'club' else '🎟 بررسی سریع کوپن‌های'} <code>{len(matched)}</code> اکانت آغاز شد...</b>\n"
        f"🛡 مسیر: <b>{esc(p_info)}</b>\n"
        f"❓ یافت‌نشده در دیتابیس: <code>{len(not_found)}</code>",
        reply_markup=kb_scan_progress(),
    )

    cancel_event = asyncio.Event()
    started_at = time.monotonic()

    async def _runner():
        last_edit_ts = 0.0

        async def _progress(done, total, snap):
            nonlocal last_edit_ts
            now = time.monotonic()
            if done < total and done != 1 and now - last_edit_ts < 3.0:
                return
            last_edit_ts = now
            pct = int((done / max(1, total)) * 100)
            filled = int((pct / 100) * 10)
            bar = "▓" * filled + "░" * (10 - filled)
            elapsed = max(1, int(now - started_at))
            speed = int((done / elapsed) * 60)
            try:
                await progress_msg.edit_text(
                    f"⏳ <b>در حال بررسی لیست ارسالی...</b>\n\n"
                    f"📊 پیشرفت: <code>{done}/{total}</code> ({pct}%) — ⏱ {elapsed}s\n"
                    f"<code>[{bar}]</code> ({speed} اکانت/دقیقه)\n"
                    f"🟢 معتبر: <code>{snap['valid']}</code> | {'🏆 امتیازدار' if check_mode == 'club' else '🎫 کوپن‌دار'}: <code>{snap['with_club'] if check_mode == 'club' else snap['with_coupons']}</code> | "
                    f"🔴 منقضی: <code>{snap['expired']}</code> | ⚠️ خطا: <code>{snap['net_err']}</code>\n"
                    f"🛡 مسیر: <b>{esc(p_info)}</b>",
                    reply_markup=kb_scan_progress(),
                    parse_mode="HTML",
                )
            except Exception:
                pass

        try:
            updated = await scan_records_rewards(matched, progress_cb=_progress, cancel_event=cancel_event, check_mode=check_mode)
            save_last_batch(user_id, [r.get("license_key") for r in updated if r.get("license_key")], not_found)
            title = "نتیجه بررسی (متوقف‌شده توسط کاربر)" if cancel_event.is_set() else "نتیجه بررسی لیست / فایل لایسنس‌ها"
            summary_html = build_summary_html(updated, heading=title, not_found=not_found) + "\n\n⬇️ <b>حالت خروجی دلخواه را انتخاب کنید:</b>"
            try:
                await progress_msg.edit_text(
                    truncate_tg(summary_html),
                    reply_markup=kb_rewards_submenu(scope="batch", check_mode=check_mode),
                    parse_mode="HTML",
                )
            except Exception:
                await safe_reply_html(message, summary_html, reply_markup=kb_rewards_submenu(scope="batch", check_mode=check_mode))
            try:
                log_txt = build_scan_logs_txt(updated, title=title, not_found=not_found)
                log_doc = io.BytesIO(log_txt.encode("utf-8"))
                log_doc.name = f"Snapp_Batch_{'Club' if check_mode == 'club' else 'Vouchers'}_Logs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
                await message.reply_document(
                    log_doc,
                    caption=f"📜 <b>فایل لاگ کامل بررسی ({len(updated)} اکانت)</b>",
                    parse_mode="HTML",
                )
            except Exception as le:
                logger.error(f"Failed sending batch log file: {le}")
        finally:
            ACTIVE_SCANS.pop(user_id, None)

    task = asyncio.create_task(_runner())
    ACTIVE_SCANS[user_id] = {"cancel": cancel_event, "task": task, "started_at": started_at}


async def start_background_db_scan(message, user_id: int, records: list, check_mode: str = "vouchers"):
    if user_id in ACTIVE_SCANS and not ACTIVE_SCANS[user_id]["task"].done():
        await safe_reply_html(
            message,
            "⚠️ یک اسکن هم‌اکنون در حال اجراست. برای لغو آن دکمه زیر را بزنید یا <code>/stop_scan</code> بفرستید.",
            reply_markup=kb_scan_progress(),
        )
        return

    proxy_cfg = get_proxy_config()
    p_info = (
        f"پروکسی ({len(proxy_cfg.get('proxies', []))} مورد | همزمانی {proxy_cfg.get('concurrency', 10)} | تایم‌اوت {proxy_cfg.get('timeout', 10)}s)"
        if proxy_cfg.get("enabled")
        else f"اتصال مستقیم (همزمانی {proxy_cfg.get('concurrency', 10)})"
    )
    progress_msg = await safe_reply_html(
        message,
        f"⏳ <b>{'🏆 اسکن سریع امتیاز کلاب' if check_mode == 'club' else '🎟 اسکن سریع کوپن‌های'} <code>{len(records)}</code> اکانت آغاز شد...</b>\n"
        f"🛡 مسیر: <b>{esc(p_info)}</b>\n\n"
        "💡 در حین اسکن، بقیه دکمه‌ها و دستورات ربات همچنان آزاد هستند.",
        reply_markup=kb_scan_progress(),
    )

    cancel_event = asyncio.Event()
    started_at = time.monotonic()

    async def _runner():
        last_edit_ts = 0.0

        async def _progress(done, total, snap):
            nonlocal last_edit_ts
            now = time.monotonic()
            if done < total and done != 1 and now - last_edit_ts < 3.0:
                return
            last_edit_ts = now
            pct = int((done / max(1, total)) * 100)
            filled = int((pct / 100) * 10)
            bar = "▓" * filled + "░" * (10 - filled)
            elapsed = max(1, int(now - started_at))
            speed = int((done / elapsed) * 60)
            try:
                await progress_msg.edit_text(
                    f"⏳ <b>اسکن آنلاین دیتابیس در حال انجام است...</b>\n\n"
                    f"📊 پیشرفت: <code>{done}/{total}</code> ({pct}%) — ⏱ {elapsed}s\n"
                    f"<code>[{bar}]</code> ({speed} اکانت/دقیقه)\n"
                    f"🟢 معتبر: <code>{snap['valid']}</code> | {'🏆 امتیازدار' if check_mode == 'club' else '🎫 کوپن‌دار'}: <code>{snap['with_club'] if check_mode == 'club' else snap['with_coupons']}</code> | "
                    f"🔴 منقضی: <code>{snap['expired']}</code> | ⚠️ خطا: <code>{snap['net_err']}</code>\n"
                    f"🛡 مسیر: <b>{esc(p_info)}</b>",
                    reply_markup=kb_scan_progress(),
                    parse_mode="HTML",
                )
            except Exception:
                pass

        try:
            updated = await scan_records_rewards(records, progress_cb=_progress, cancel_event=cancel_event, check_mode=check_mode)
            title = "نتیجه اسکن دیتابیس (متوقف‌شده توسط کاربر)" if cancel_event.is_set() else "نتیجه اسکن کامل دیتابیس اسنپ"
            summary = build_summary_html(updated, title) + "\n\n⬇️ <b>حالت خروجی مورد نظر را انتخاب کنید:</b>"
            try:
                await progress_msg.edit_text(
                    truncate_tg(summary),
                    reply_markup=kb_rewards_submenu(scope="db", check_mode=check_mode),
                    parse_mode="HTML",
                )
            except Exception:
                await safe_reply_html(message, summary, reply_markup=kb_rewards_submenu(scope="db", check_mode=check_mode))
            try:
                log_txt = build_scan_logs_txt(updated, title=title)
                log_doc = io.BytesIO(log_txt.encode("utf-8"))
                log_doc.name = f"Snapp_DB_{'Club' if check_mode == 'club' else 'Vouchers'}_Logs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
                await message.reply_document(
                    log_doc,
                    caption=f"📜 <b>فایل لاگ کامل اسکن دیتابیس ({len(updated)} اکانت)</b>",
                    parse_mode="HTML",
                )
            except Exception as le:
                logger.error(f"Failed sending db log file: {le}")
        finally:
            ACTIVE_SCANS.pop(user_id, None)

    task = asyncio.create_task(_runner())
    ACTIVE_SCANS[user_id] = {"cancel": cancel_event, "task": task, "started_at": started_at}


async def logs_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    await safe_reply_html(update.effective_message, get_request_logs_html(), reply_markup=kb_back_to_main())


def get_request_logs_html() -> str:
    if not REQUEST_LOG_BUFFER:
        return "📭 هنوز هیچ درخواست HTTP ثبت نشده است."
    lines = [
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"📜 <b>لاگ آخرین درخواست‌های چکر اسنپ ({len(REQUEST_LOG_BUFFER)} مورد اخیر)</b>",
        "━━━━━━━━━━━━━━━━━━━━━━\n",
    ]
    for item in list(REQUEST_LOG_BUFFER)[:25]:
        lines.append(f"• <code>{esc(item)}</code>")
    return "\n".join(lines)


async def stop_scan_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    uid = update.effective_user.id
    active = ACTIVE_SCANS.get(uid)
    if active and not active["task"].done():
        active["cancel"].set()
        await safe_reply_html(update.effective_message, "🛑 دستور توقف اسکن ارسال شد؛ تا چند لحظه دیگر نتایج تا اینجا نمایش داده می‌شود...")
    else:
        await safe_reply_html(update.effective_message, "ℹ️ در حال حاضر هیچ اسکنی در حال اجرا نیست.")


# ======================== هندلرهای دستورات تلگرام ========================
async def start_snapp_bot(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user:
        return
    uid = update.effective_user.id
    if not is_admin(uid):
        await safe_reply_html(
            update.effective_message,
            f"⛔️ شما دسترسی ادمین ندارید.\nآیدی عددی شما جهت ثبت در متغیر <code>ALLOWED_USER_IDS</code>:\n<code>{uid}</code>",
        )
        return
    context.user_data.pop("awaiting_input", None)
    await safe_reply_html(update.effective_message, get_welcome_text(), reply_markup=kb_snapp_admin())


async def proxy_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    cfg = get_proxy_config()
    await safe_reply_html(update.effective_message, get_proxy_menu_text(cfg), reply_markup=kb_proxy_menu(cfg))


async def set_proxy_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    if not context.args:
        await safe_reply_html(
            update.effective_message,
            "⚠️ <b>راهنمای تنظیم پروکسی:</b>\n"
            "<code>/set_proxy http://user:pass@ip:port</code>\n"
            "یا:\n"
            "<code>/set_proxy ip:port:user:pass</code>",
        )
        return
    norm = normalize_proxy_url(" ".join(context.args))
    if not norm:
        await safe_reply_html(update.effective_message, "❌ فرمت پروکسی نامعتبر است.")
        return
    cfg = get_proxy_config()
    cfg["proxies"] = [norm]
    cfg["enabled"] = True
    cfg["mode"] = "single"
    save_proxy_config(cfg)
    await safe_reply_html(
        update.effective_message,
        f"✅ پروکسی تنظیم و فعال شد:\n<code>{esc(mask_proxy_url(norm))}</code>",
        reply_markup=kb_proxy_menu(cfg),
    )


async def proxy_off_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    cfg = get_proxy_config()
    cfg["enabled"] = False
    cfg["mode"] = "off"
    save_proxy_config(cfg)
    await safe_reply_html(update.effective_message, "⚪️ پروکسی خاموش شد (اتصال مستقیم).", reply_markup=kb_proxy_menu(cfg))


async def test_proxy_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    await run_proxy_test(update.effective_message)


async def run_proxy_test(message):
    cfg = get_proxy_config()
    proxies = cfg.get("proxies") or []
    if not proxies:
        await safe_reply_html(message, "📭 هیچ پروکسی برای تست ثبت نشده است.", reply_markup=kb_proxy_menu(cfg))
        return

    sample = proxies[:15]
    wait_msg = await safe_reply_html(message, f"🧪 در حال تست اتصال <code>{len(sample)}</code> پروکسی به سرور اسنپ...")
    loop = asyncio.get_running_loop()
    tasks = [loop.run_in_executor(HTTP_EXECUTOR, _sync_test_proxy, p, cfg.get("timeout", 10)) for p in sample]
    results = await asyncio.gather(*tasks)

    ok_cnt = sum(1 for r in results if r["ok"])
    lines = [
        "━━━━━━━━━━━━━━━━━━━━━━",
        f"🧪 <b>نتیجه تست پروکسی‌ها روی اسنپ ({ok_cnt}/{len(results)} سالم)</b>",
        "━━━━━━━━━━━━━━━━━━━━━━\n",
    ]
    for i, r in enumerate(results, start=1):
        if r["ok"]:
            lines.append(f"{i}. 🟢 <code>{esc(r['masked'])}</code> — <code>{r['latency_ms']}ms</code> (HTTP {r['status']})")
        else:
            lines.append(f"{i}. 🔴 <code>{esc(r['masked'])}</code> — {esc(r['error'][:45])}")

    try:
        await wait_msg.edit_text(truncate_tg("\n".join(lines)), reply_markup=kb_proxy_menu(cfg), parse_mode="HTML")
    except Exception:
        await safe_reply_html(message, "\n".join(lines), reply_markup=kb_proxy_menu(cfg))


async def add_user_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    db = get_redis()
    if not db:
        await safe_reply_html(update.effective_message, "❌ دیتابیس ردیس متصل نیست!")
        return

    if len(context.args) < 2:
        await safe_reply_html(
            update.effective_message,
            "⚠️ <b>راهنمای ساخت کد اشتراک:</b>\n<code>/add_user نام_دوست تعداد_مجاز</code>\nمثال: <code>/add_user Ali 50</code>",
        )
        return

    name = context.args[0].strip()
    try:
        limit = int(context.args[1].strip())
        if limit <= 0:
            raise ValueError()
    except ValueError:
        await safe_reply_html(update.effective_message, "⚠️ تعداد مجاز باید یک عدد صحیح مثبت باشد.")
        return

    code = generate_partner_code()
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    partner_data = {
        "code": code,
        "name": name,
        "limit": limit,
        "used": 0,
        "active": True,
        "created_at": now_str,
    }
    db.set(f"{PARTNER_PREFIX}{code}", json.dumps(partner_data, ensure_ascii=False))

    msg = (
        "✅ <b>کد اشتراک اختصاصی ساخته شد!</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"👤 نام کاربر: <code>{esc(name)}</code>\n"
        f"🔑 کد اشتراک: <code>{esc(code)}</code>\n"
        f"🎯 سقف مجاز: <code>{limit}</code> عدد\n"
        f"📊 مصرف شده: <code>0 / {limit}</code>"
    )
    await safe_reply_html(update.effective_message, msg)


async def set_limit_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    db = get_redis()
    if len(context.args) < 2:
        await safe_reply_html(update.effective_message, "⚠️ راهنما: <code>/set_limit SUB-XXXXXX 100</code>")
        return

    code = context.args[0].strip().upper()
    try:
        new_limit = int(context.args[1].strip())
        if new_limit < 0:
            raise ValueError()
    except ValueError:
        await safe_reply_html(update.effective_message, "⚠️ سقف جدید باید یک عدد صحیح باشد.")
        return

    rk, pdata = get_partner_record(code)
    if not rk or not pdata:
        await safe_reply_html(update.effective_message, f"❌ کد اشتراک <code>{esc(code)}</code> یافت نشد.")
        return

    pdata["limit"] = new_limit
    pdata["active"] = True
    db.set(rk, json.dumps(pdata, ensure_ascii=False))
    await safe_reply_html(
        update.effective_message,
        f"✅ سقف مجاز کاربر <code>{esc(pdata.get('name'))}</code> (<code>{esc(code)}</code>) به <code>{new_limit}</code> تغییر یافت.\n"
        f"📊 وضعیت فعلی: <code>{pdata.get('used', 0)} / {new_limit}</code>",
    )


async def block_user_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    db = get_redis()
    if not context.args:
        await safe_reply_html(update.effective_message, "⚠️ راهنما: <code>/block_user SUB-XXXXXX</code>")
        return

    code = context.args[0].strip().upper()
    rk, pdata = get_partner_record(code)
    if not rk or not pdata:
        await safe_reply_html(update.effective_message, f"❌ کد اشتراک <code>{esc(code)}</code> یافت نشد.")
        return

    pdata["active"] = False
    db.set(rk, json.dumps(pdata, ensure_ascii=False))
    await safe_reply_html(
        update.effective_message,
        f"🚫 دسترسی کد اشتراک <code>{esc(code)}</code> متعلق به <code>{esc(pdata.get('name'))}</code> مسدود شد.",
    )


async def check_rewards_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    if not context.args:
        await safe_reply_html(
            update.effective_message,
            "⚠️ <b>راهنمای بررسی آنلاین کوپن‌ها:</b>\n"
            "• <code>/check Snapp-XXXX-XXXX</code>\n"
            "• <code>/check 09123456789</code>\n"
            "• <code>/check_all</code> (اسکن کل دیتابیس)",
        )
        return

    query_str = " ".join(context.args).strip()
    if len(context.args) > 1 or "\n" in query_str:
        await execute_batch_check(update.effective_message, update.effective_user.id, query_str)
        return

    matched, _ = resolve_records_by_queries([query_str])
    if not matched:
        await safe_reply_html(update.effective_message, f"❌ هیچ لایسنسی برای <code>{esc(query_str)}</code> یافت نشد.")
        return

    wait_msg = await safe_reply_html(
        update.effective_message,
        f"⏳ در حال استعلام آنلاین امتیازها و کوپن‌ها ({len(matched[:3])} اکانت)...",
    )

    db = get_redis()
    proxy_cfg = get_proxy_config()
    for item in matched[:3]:
        rw = await inspect_snapp_account_rewards(item.get("local_storage", "{}"), proxy_cfg=proxy_cfg)
        item["rewards"] = rw
        if rw.get("cellphone") and item.get("phone_number") in ("", "unknown", "نامشخص", None):
            item["phone_number"] = rw["cellphone"]
        lic = item.get("license_key")
        if db and lic:
            db.set(f"{REDIS_PREFIX}{lic}", json.dumps(item, ensure_ascii=False))
        await safe_reply_html(update.effective_message, format_single_account_rewards_text(item))

    try:
        await wait_msg.delete()
    except Exception:
        pass


async def check_all_rewards_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    records = fetch_all_snapp_records()
    if not records:
        await safe_reply_html(update.effective_message, "⚠️ دیتابیس خالی است!")
        return
    await start_background_db_scan(update.effective_message, update.effective_user.id, records)


async def get_license_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    if not context.args:
        await safe_reply_html(
            update.effective_message,
            "⚠️ <b>راهنمای جستجو:</b>\n<code>/get Snapp-XXXX-XXXX</code> یا <code>/get 09123456789</code>",
        )
        return

    query_str = context.args[0].strip()
    norm_q_phone = normalize_iran_phone(query_str)
    records = fetch_all_snapp_records()
    matched = [
        r for r in records
        if r.get("license_key", "").lower() == query_str.lower()
        or r.get("phone_number", "") == query_str
        or (norm_q_phone and r.get("phone_number", "") == norm_q_phone)
        or r.get("partner_code", "").lower() == query_str.lower()
    ]

    if not matched:
        await safe_reply_html(update.effective_message, f"❌ هیچ رکوردی برای <code>{esc(query_str)}</code> یافت نشد.")
        return

    for item in matched[:5]:
        lic = item.get("license_key", "-")
        phone = item.get("phone_number", "نامشخص")
        created = item.get("created_at", "-")
        partner_name = item.get("partner_name", "نامشخص")
        storage_str = item.get("local_storage", "{}")
        rw = item.get("rewards") or {}
        v_cnt = rw.get("total_vouchers", 0)
        credit_disp = rw.get("credit_display", "بررسی نشده")

        doc = io.BytesIO(storage_str.encode("utf-8"))
        doc.name = f"{lic}_{phone}.json"
        caption = (
            "🔍 <b>اطلاعات لایسنس یافت‌شده:</b>\n\n"
            f"🔑 لایسنس: <code>{esc(lic)}</code>\n"
            f"📱 شماره: <code>{esc(phone)}</code>\n"
            f"👤 نام حساب: <code>{esc(rw.get('fullname', 'نامشخص'))}</code>\n"
            f"💰 اعتبار کیف‌پول: <code>{esc(credit_disp)}</code>\n"
            f"🎫 تعداد کوپن فعال: <code>{v_cnt}</code> عدد\n"
            f"👤 سازنده: <code>{esc(partner_name)}</code>\n"
            f"⏰ زمان ثبت: <code>{esc(created)}</code>\n"
            f"🎁 استعلام زنده: <code>/check {esc(lic)}</code>\n"
            f"🗑 حذف سریع: <code>/delete {esc(lic)}</code>"
        )
        await update.effective_message.reply_document(doc, caption=caption, parse_mode="HTML")


async def delete_snapp_license(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user or not is_admin(update.effective_user.id):
        return
    if not context.args:
        await safe_reply_html(update.effective_message, "⚠️ راهنما: <code>/delete Snapp-XXXX-XXXX</code>")
        return

    target = context.args[0].strip()
    db = get_redis()
    rk, _ = find_redis_key_for_license(target)
    if rk and db and db.delete(rk):
        await safe_reply_html(update.effective_message, f"✅ لایسنس <code>{esc(target)}</code> حذف شد.")
    else:
        await safe_reply_html(update.effective_message, f"⚠️ لایسنس <code>{esc(target)}</code> یافت نشد.")


# ======================== هندلرهای دریافت متن و فایل از کاربر ========================
async def handle_text_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user:
        return
    if not is_admin(update.effective_user.id):
        return
    mode = context.user_data.get("awaiting_input")
    if not mode:
        return

    raw_text = (update.effective_message.text or "").strip()
    context.user_data.pop("awaiting_input", None)

    if mode in ("batch_licenses", "batch_vouchers"):
        await execute_batch_check(update.effective_message, update.effective_user.id, raw_text, check_mode="vouchers")
    elif mode == "batch_club":
        await execute_batch_check(update.effective_message, update.effective_user.id, raw_text, check_mode="club")
    elif mode in ("proxy_set", "proxy_add"):
        found = extract_proxies_from_text(raw_text)
        if not found:
            await safe_reply_html(
                update.effective_message,
                "❌ هیچ پروکسی معتبری شناسایی نشد. فرمت‌ها:\n"
                "<code>http://user:pass@ip:port</code>\n"
                "<code>ip:port:user:pass</code>\n"
                "<code>socks5://user:pass@ip:port</code>",
                reply_markup=kb_proxy_menu(get_proxy_config()),
            )
            return
        cfg = get_proxy_config()
        if mode == "proxy_set":
            cfg["proxies"] = found
        else:
            existing = list(cfg.get("proxies") or [])
            for p in found:
                if p not in existing:
                    existing.append(p)
            cfg["proxies"] = existing
        cfg["enabled"] = True
        cfg["mode"] = "rotate" if len(cfg["proxies"]) > 1 else "single"
        save_proxy_config(cfg)
        await safe_reply_html(
            update.effective_message,
            f"✅ <code>{len(found)}</code> پروکسی پردازش شد.\n"
            f"📦 مجموع پروکسی‌های فعال: <code>{len(cfg['proxies'])}</code>",
            reply_markup=kb_proxy_menu(cfg),
        )


async def handle_document_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_message or not update.effective_user:
        return
    if not is_admin(update.effective_user.id):
        return
    mode = context.user_data.get("awaiting_input")
    if not mode:
        return

    doc = update.effective_message.document
    if not doc:
        return

    if doc.file_size and doc.file_size > 5 * 1024 * 1024:
        await safe_reply_html(update.effective_message, "⚠️ حجم فایل بیش از حد مجاز است (حداکثر ۵ مگابایت).")
        return

    tg_file = await context.bot.get_file(doc.file_id)
    raw_bytes = await tg_file.download_as_bytearray()
    try:
        text = raw_bytes.decode("utf-8-sig", errors="replace")
    except Exception:
        text = raw_bytes.decode("latin-1", errors="replace")

    context.user_data.pop("awaiting_input", None)

    if mode in ("batch_licenses", "batch_vouchers"):
        await execute_batch_check(update.effective_message, update.effective_user.id, text, check_mode="vouchers")
    elif mode == "batch_club":
        await execute_batch_check(update.effective_message, update.effective_user.id, text, check_mode="club")
    elif mode in ("proxy_set", "proxy_add"):
        found = extract_proxies_from_text(text)
        if not found:
            await safe_reply_html(
                update.effective_message,
                "❌ هیچ پروکسی معتبری در فایل یافت نشد.",
                reply_markup=kb_proxy_menu(get_proxy_config()),
            )
            return
        cfg = get_proxy_config()
        if mode == "proxy_set":
            cfg["proxies"] = found
        else:
            existing = list(cfg.get("proxies") or [])
            for p in found:
                if p not in existing:
                    existing.append(p)
            cfg["proxies"] = existing
        cfg["enabled"] = True
        cfg["mode"] = "rotate" if len(cfg["proxies"]) > 1 else "single"
        save_proxy_config(cfg)
        await safe_reply_html(
            update.effective_message,
            f"✅ <code>{len(found)}</code> پروکسی از فایل ذخیره شد.\n"
            f"📦 مجموع پروکسی‌های فعال: <code>{len(cfg['proxies'])}</code>",
            reply_markup=kb_proxy_menu(cfg),
        )


# ======================== کال‌بک‌های منوی شیشه‌ای ========================
async def snapp_callbacks(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not is_admin(query.from_user.id):
        if query:
            await query.answer(f"⛔️ دسترسی غیرمجاز. آیدی شما: {query.from_user.id}", show_alert=True)
        return

    db = get_redis()
    if not db:
        await query.answer("❌ دیتابیس ردیس متصل نیست! متغیر REDIS_URL را بررسی کنید.", show_alert=True)
        return

    data_cb = query.data
    uid = query.from_user.id
    now_tag = datetime.now().strftime("%Y%m%d_%H%M%S")

    if data_cb == "snapp_view_logs":
        await query.answer()
        await safe_edit_html(query, get_request_logs_html(), reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🔄 بروزرسانی لاگ", callback_data="snapp_view_logs")], [InlineKeyboardButton("🔙 پنل اصلی", callback_data="snapp_home")]]))
        return

    if data_cb == "snapp_scan_stop":
        active = ACTIVE_SCANS.get(uid)
        if active and not active["task"].done():
            active["cancel"].set()
            await query.answer("🛑 در حال توقف اسکن...", show_alert=False)
        else:
            await query.answer("هیچ اسکنی در حال اجرا نیست.", show_alert=True)
        return

    if data_cb == "snapp_cancel_input":
        context.user_data.pop("awaiting_input", None)
        await query.answer("لغو شد.")
        await safe_edit_html(query, get_welcome_text(), reply_markup=kb_snapp_admin())
        return

    if data_cb == "snapp_home":
        context.user_data.pop("awaiting_input", None)
        await query.answer()
        await safe_edit_html(query, get_welcome_text(), reply_markup=kb_snapp_admin())
        return

    # --- منوی پروکسی ---
    if data_cb == "snapp_proxy_menu":
        await query.answer()
        cfg = get_proxy_config()
        await safe_edit_html(query, get_proxy_menu_text(cfg), reply_markup=kb_proxy_menu(cfg))
        return

    if data_cb == "snapp_proxy_toggle":
        cfg = get_proxy_config()
        if not cfg.get("proxies") and not cfg.get("enabled"):
            await query.answer("⚠️ ابتدا حداقل یک پروکسی اضافه کنید.", show_alert=True)
            return
        cfg["enabled"] = not cfg.get("enabled")
        if cfg["enabled"] and cfg.get("mode") == "off":
            cfg["mode"] = "rotate" if len(cfg["proxies"]) > 1 else "single"
        save_proxy_config(cfg)
        await query.answer("وضعیت پروکسی تغییر کرد.")
        await safe_edit_html(query, get_proxy_menu_text(cfg), reply_markup=kb_proxy_menu(cfg))
        return

    if data_cb == "snapp_proxy_toggle_fallback":
        cfg = get_proxy_config()
        cfg["fallback_direct"] = not cfg.get("fallback_direct", False)
        save_proxy_config(cfg)
        await query.answer("تنظیم Fallback تغییر کرد.")
        await safe_edit_html(query, get_proxy_menu_text(cfg), reply_markup=kb_proxy_menu(cfg))
        return

    if data_cb in ("snapp_proxy_mode_single", "snapp_proxy_mode_rotate"):
        cfg = get_proxy_config()
        if not cfg.get("proxies"):
            await query.answer("⚠️ ابتدا لیست پروکسی را وارد کنید.", show_alert=True)
            return
        cfg["mode"] = "single" if data_cb.endswith("single") else "rotate"
        cfg["enabled"] = True
        save_proxy_config(cfg)
        await query.answer("حالت پروکسی بروزرسانی شد.")
        await safe_edit_html(query, get_proxy_menu_text(cfg), reply_markup=kb_proxy_menu(cfg))
        return

    if data_cb in ("snapp_proxy_set_prompt", "snapp_proxy_add_prompt"):
        is_replace = data_cb == "snapp_proxy_set_prompt"
        context.user_data["awaiting_input"] = "proxy_set" if is_replace else "proxy_add"
        await query.answer()
        action_lbl = "جایگزینی کل لیست پروکسی" if is_replace else "افزودن پروکسی به لیست فعلی"
        await safe_edit_html(
            query,
            f"🛡 <b>{action_lbl}</b>\n\n"
            "پروکسی‌ها را به صورت <b>متن</b> (هر خط یک پروکسی) یا <b>فایل .txt</b> ارسال کنید:\n\n"
            "<code>http://user:pass@ip:port</code>\n"
            "<code>ip:port:user:pass</code>\n"
            "<code>socks5://user:pass@ip:port</code>\n"
            "<code>ip:port</code>",
            reply_markup=kb_cancel_input(),
        )
        return

    if data_cb == "snapp_proxy_clear":
        cfg = get_proxy_config()
        cfg["proxies"] = []
        cfg["enabled"] = False
        cfg["mode"] = "off"
        save_proxy_config(cfg)
        await query.answer("لیست پروکسی پاک شد.", show_alert=True)
        await safe_edit_html(query, get_proxy_menu_text(cfg), reply_markup=kb_proxy_menu(cfg))
        return

    if data_cb in ("snapp_proxy_timeout_up", "snapp_proxy_timeout_down"):
        cfg = get_proxy_config()
        delta = 1 if data_cb.endswith("_up") else -1
        cfg["timeout"] = max(2, min(30, safe_int(cfg.get("timeout"), 6) + delta))
        save_proxy_config(cfg)
        await query.answer(f"تایم‌اوت: {cfg['timeout']} ثانیه")
        await safe_edit_html(query, get_proxy_menu_text(cfg), reply_markup=kb_proxy_menu(cfg))
        return

    if data_cb in ("snapp_proxy_conc_up", "snapp_proxy_conc_down"):
        cfg = get_proxy_config()
        delta = 5 if data_cb.endswith("_up") else -5
        cfg["concurrency"] = max(1, min(80, safe_int(cfg.get("concurrency"), 25) + delta))
        save_proxy_config(cfg)
        await query.answer(f"همزمانی: {cfg['concurrency']}")
        await safe_edit_html(query, get_proxy_menu_text(cfg), reply_markup=kb_proxy_menu(cfg))
        return

    if data_cb == "snapp_proxy_test":
        await query.answer("🧪 تست پروکسی آغاز شد...")
        await run_proxy_test(query.message)
        return

    # --- دریافت لیست یا فایل لایسنس برای بررسی جداگانه کوپن یا امتیاز کلاب ---
    if data_cb in ("snapp_batch_prompt", "snapp_batch_vouchers_prompt", "snapp_batch_club_prompt"):
        is_club_mode = data_cb == "snapp_batch_club_prompt"
        context.user_data["awaiting_input"] = "batch_club" if is_club_mode else "batch_vouchers"
        await query.answer()
        hdr = "🏆 <b>بررسی سریع امتیاز کلاب (لیست یا فایل)</b>" if is_club_mode else "🎟 <b>بررسی سریع کوپن‌های تخفیف (لیست یا فایل)</b>"
        await safe_edit_html(
            query,
            f"{hdr}\n\n"
            "لطفاً لیست کلیدهای لایسنس (<code>Snapp-XXXX-XXXX</code>) یا شماره موبایل‌ها را به یکی از دو روش زیر بفرستید:\n"
            "1️⃣ ارسال مستقیم به صورت <b>متن</b> (هر خط یک لایسنس/شماره)\n"
            "2️⃣ ارسال <b>فایل .txt یا .csv</b>\n\n"
            "⚡ در این حالت فقط ۱ درخواست سبک به ازای هر اکانت ارسال می‌شود و سرعت بسیار بالاست.",
            reply_markup=kb_cancel_input(),
        )
        return

    if data_cb in ("snapp_batch_rescan", "snapp_batch_rescan_vouchers", "snapp_batch_rescan_club"):
        records_b, not_found_b, _ = load_last_batch_records(uid)
        if not records_b:
            await query.answer("لیست قبلی یافت نشد؛ دوباره ارسال کنید.", show_alert=True)
            return
        c_mode = "club" if data_cb == "snapp_batch_rescan_club" else "vouchers"
        await query.answer("⚡ بررسی سریع آغاز شد...")
        raw_q = "\n".join(r.get("license_key", "") for r in records_b) + ("\n" + "\n".join(not_found_b) if not_found_b else "")
        await execute_batch_check(query.message, uid, raw_q, check_mode=c_mode)
        return

    # --- خروجی‌های چندحالته برای آخرین لیست/فایل کاربر ---
    if data_cb.startswith("snapp_out_batch_"):
        action_key = data_cb.replace("snapp_out_batch_", "", 1)
        records_b, not_found_b, _ = load_last_batch_records(uid)
        if not records_b:
            await query.answer("⚠️ لیست قبلی یافت نشد!", show_alert=True)
            return
        await query.answer("⏳ در حال آماده‌سازی خروجی...")
        await send_output_file(query.message, records_b, action_key, scope="batch", not_found=not_found_b)
        return

    records = fetch_all_snapp_records()

    # --- خروجی‌های چندحالته برای دیتابیس ---
    if data_cb.startswith("snapp_out_db_"):
        if not records:
            await query.answer("⚠️ دیتابیس خالی است!", show_alert=True)
            return
        action_key = data_cb.replace("snapp_out_db_", "", 1)
        if not any(r.get("rewards") for r in records):
            await query.answer("⏳ ابتدا اسکن آنلاین در پس‌زمینه شروع می‌شود...")
            await start_background_db_scan(query.message, uid, records)
            return
        await query.answer("⏳ در حال آماده‌سازی خروجی...")
        await send_output_file(query.message, records, action_key, scope="db")
        return

    if data_cb in ("snapp_rewards_menu", "snapp_menu_vouchers"):
        await query.answer()
        summary = build_summary_html(records, "🎟 چکر کوپن‌های تخفیف اسنپ")
        await safe_edit_html(query, summary, reply_markup=kb_vouchers_menu(scope="db"))
        return

    if data_cb == "snapp_menu_club":
        await query.answer()
        with_pts = sum(1 for r in records if safe_int((r.get("rewards") or {}).get("club_points"), 0) > 0)
        total_pts = sum(safe_int((r.get("rewards") or {}).get("club_points"), 0) for r in records)
        club_msg = (
            "🏆 <b>چکر امتیاز کلاب اسنپ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📦 کل اکانت‌های دیتابیس: <code>{len(records)}</code>\n"
            f"⭐ اکانت‌های دارای امتیاز: <code>{with_pts}</code>\n"
            f"💎 مجموع امتیاز ثبت‌شده: <code>{total_pts:,}</code>\n\n"
            "⬇️ عملیات مورد نظر را انتخاب کنید:"
        )
        await safe_edit_html(query, club_msg, reply_markup=kb_club_menu(scope="db"))
        return

    if data_cb == "snapp_menu_database":
        await query.answer()
        db_msg = (
            "📂 <b>مدیریت دیتابیس و خروجی‌ها</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📦 تعداد کل لایسنس‌های ذخیره‌شده: <code>{len(records)}</code>\n\n"
            "⬇️ فرمت خروجی یا عملیات مورد نظر را انتخاب کنید:"
        )
        await safe_edit_html(query, db_msg, reply_markup=kb_database_menu())
        return

    if data_cb in ("snapp_scan_all_rewards", "snapp_scan_all_vouchers", "snapp_scan_all_club"):
        if not records:
            await query.answer("⚠️ دیتابیس خالی است!", show_alert=True)
            return
        c_mode = "club" if data_cb == "snapp_scan_all_club" else "vouchers"
        await query.answer("⚡ اسکن سریع در پس‌زمینه آغاز شد...")
        await start_background_db_scan(query.message, uid, records, check_mode=c_mode)
        return

    if data_cb == "snapp_stats":
        await query.answer()
        total = len(records)
        known_phones = {
            r.get("phone_number")
            for r in records
            if r.get("phone_number") and r.get("phone_number") not in ("unknown", "نامشخص")
        }
        today_prefix = datetime.now().strftime("%Y-%m-%d")
        today_count = sum(1 for r in records if str(r.get("created_at", "")).startswith(today_prefix))
        latest_time = records[0].get("created_at", "-") if records else "بدون رکورد"
        partners = fetch_all_partners()
        with_coupons = sum(1 for r in records if (r.get("rewards") or {}).get("total_vouchers", 0) > 0)
        total_vouchers = sum((r.get("rewards") or {}).get("total_vouchers", 0) for r in records)

        text = (
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "📊 <b>گزارش آماری دیتابیس اسنپ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"🗂 کل لایسنس‌های موجود: <code>{total}</code>\n"
            f"📱 شماره‌های یکتای شناسایی‌شده: <code>{len(known_phones)}</code>\n"
            f"🎁 اکانت‌های دارای کوپن تخفیف: <code>{with_coupons}</code> (<code>{total_vouchers}</code> کوپن)\n"
            f"📅 لایسنس‌های ثبت‌شده امروز: <code>{today_count}</code>\n"
            f"👥 همکاران/دوستان تعریف‌شده: <code>{len(partners)}</code>\n"
            f"🕓 آخرین ثبت: <code>{esc(latest_time)}</code>\n"
        )
        await safe_edit_html(query, text, reply_markup=kb_back_to_main())
        return

    if data_cb == "snapp_partners":
        await query.answer()
        partners = fetch_all_partners()
        lines = [
            "━━━━━━━━━━━━━━━━━━━━━━",
            "👥 <b>مدیریت سهمیه دوستان و همکاران</b>",
            "━━━━━━━━━━━━━━━━━━━━━━\n",
        ]
        if not partners:
            lines.append("هنوز هیچ کد اشتراکی نساخته‌اید.\n")
        else:
            for idx, p in enumerate(partners, start=1):
                status_icon = "🟢 فعال" if p.get("active", True) else "🔴 مسدود"
                used = p.get("used", 0)
                limit = p.get("limit", 0)
                rem = max(0, limit - used)
                lines.append(
                    f"{idx}. 👤 <b>{esc(p.get('name'))}</b> (<code>{esc(p.get('code'))}</code>)\n"
                    f"   ├ وضعیت: {status_icon}\n"
                    f"   └ مصرف‌شده: <code>{used} / {limit}</code> (باقی‌مانده: <code>{rem}</code>)\n"
                )
        lines.append("📌 <b>دستورات:</b>")
        lines.append("➕ <code>/add_user Ali 50</code>")
        lines.append("🔄 <code>/set_limit SUB-XXXXXX 100</code>")
        lines.append("🚫 <code>/block_user SUB-XXXXXX</code>")
        await safe_edit_html(query, "\n".join(lines), reply_markup=kb_back_to_main())
        return

    if data_cb == "snapp_list_inline":
        if not records:
            await query.answer("⚠️ دیتابیس خالی است!", show_alert=True)
            return
        await query.answer()
        preview_limit = 30
        lines = [
            "━━━━━━━━━━━━━━━━━━━━━━",
            f"📋 <b>لیست لایسنس‌ها و شماره‌ها ({min(len(records), preview_limit)} مورد اخیر از {len(records)})</b>",
            "━━━━━━━━━━━━━━━━━━━━━━\n",
        ]
        for idx, r in enumerate(records[:preview_limit], start=1):
            lic = r.get("license_key", "-")
            phone = r.get("phone_number", "نامشخص")
            pname = r.get("partner_name", "")
            rw = r.get("rewards") or {}
            v_cnt = rw.get("total_vouchers", 0)
            ptag = f" ({esc(pname)})" if pname else ""
            vtag = f" | 🎫<code>{v_cnt}</code>" if v_cnt > 0 else ""
            lines.append(f"{idx}. 📱 <code>{esc(phone)}</code> ➔ <code>{esc(lic)}</code>{ptag}{vtag}")
        if len(records) > preview_limit:
            lines.append(f"\n<i>💡 برای مشاهده تمام {len(records)} مورد، فایل TXT را دریافت کنید.</i>")
        await safe_edit_html(query, "\n".join(lines), reply_markup=kb_back_to_main())
        return

    if data_cb == "snapp_export_pairs":
        if not records:
            await query.answer("⚠️ دیتابیس خالی است!", show_alert=True)
            return
        await query.answer("⏳ در حال ساخت فایل گزارش...")
        lines = [
            "==========================================",
            "   گزارش لایسنس‌های اسنپ به همراه شماره   ",
            f"   تاریخ خروجی: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
            f"   تعداد کل: {len(records)}",
            "==========================================\n",
        ]
        for idx, r in enumerate(records, start=1):
            lic = r.get("license_key", "-")
            phone = r.get("phone_number", "نامشخص")
            pname = r.get("partner_name", "-")
            created = r.get("created_at", "-")
            rw = r.get("rewards") or {}
            v_cnt = rw.get("total_vouchers", 0)
            cred = rw.get("credit_toman", 0)
            lines.append(
                f"[{idx}] شماره: {phone} | لایسنس: {lic} | کوپن فعال: {v_cnt} | موجودی: {cred:,} تومان | سازنده: {pname} | زمان: {created}"
            )
        doc = io.BytesIO("\n".join(lines).encode("utf-8"))
        doc.name = f"Snapp_License_Phone_Report_{now_tag}.txt"
        await query.message.reply_document(
            doc,
            caption=f"📄 <b>گزارش لایسنس + شماره</b>\n🔢 تعداد: <code>{len(records)}</code>",
            parse_mode="HTML",
        )
        return

    if data_cb == "snapp_export_keys":
        if not records:
            await query.answer("⚠️ دیتابیس خالی است!", show_alert=True)
            return
        await query.answer("⏳ در حال استخراج...")
        keys_only = [r.get("license_key", "") for r in records if r.get("license_key")]
        doc = io.BytesIO("\n".join(keys_only).encode("utf-8"))
        doc.name = f"Snapp_Only_Licenses_{now_tag}.txt"
        await query.message.reply_document(
            doc,
            caption=f"🔑 <b>لیست خام کلیدهای لایسنس</b>\n🔢 تعداد: <code>{len(keys_only)}</code>",
            parse_mode="HTML",
        )
        return

    if data_cb == "snapp_export_phones":
        if not records:
            await query.answer("⚠️ دیتابیس خالی است!", show_alert=True)
            return
        await query.answer("⏳ در حال استخراج...")
        phones_list = []
        for r in records:
            p = r.get("phone_number", "")
            if p and p not in ("unknown", "نامشخص") and p not in phones_list:
                phones_list.append(p)
        content = "\n".join(phones_list) if phones_list else "هیچ شماره مشخصی ثبت نشده است."
        doc = io.BytesIO(content.encode("utf-8"))
        doc.name = f"Snapp_Phones_{now_tag}.txt"
        await query.message.reply_document(
            doc,
            caption=f"📱 <b>لیست شماره‌های یکتا</b>\n🔢 تعداد: <code>{len(phones_list)}</code>",
            parse_mode="HTML",
        )
        return

    if data_cb == "snapp_export_csv":
        if not records:
            await query.answer("⚠️ دیتابیس خالی است!", show_alert=True)
            return
        await query.answer("⏳ در حال تولید CSV...")
        doc = io.BytesIO(build_rewards_csv_bytes(records, mode="all"))
        doc.name = f"Snapp_Report_{now_tag}.csv"
        await query.message.reply_document(
            doc,
            caption=f"📊 <b>فایل اکسل (CSV) گزارش کامل</b>\n🔢 تعداد: <code>{len(records)}</code>",
            parse_mode="HTML",
        )
        return

    if data_cb == "snapp_export_json":
        if not records:
            await query.answer("⚠️ دیتابیس خالی است!", show_alert=True)
            return
        await query.answer("⏳ در حال آماده‌سازی بکاپ JSON...")
        doc = io.BytesIO(json.dumps(records, ensure_ascii=False, indent=2).encode("utf-8"))
        doc.name = f"Snapp_Full_Backup_{now_tag}.json"
        await query.message.reply_document(
            doc,
            caption=f"📦 <b>بکاپ کامل دیتابیس (شامل LocalStorage)</b>\n🔢 تعداد: <code>{len(records)}</code>",
            parse_mode="HTML",
        )
        return

    if data_cb == "snapp_help":
        await query.answer()
        help_text = (
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            "🔍 <b>راهنمای دستورات مدیریتی، پروکسی و چکر تخفیف</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n\n"
            "1️⃣ <b>تنظیمات پروکسی:</b>\n"
            "<code>/proxy</code> — باز کردن منوی پروکسی\n"
            "<code>/set_proxy http://user:pass@ip:port</code>\n"
            "<code>/proxy_off</code> — خاموش کردن پروکسی\n"
            "<code>/test_proxy</code> — تست اتصال پروکسی‌ها\n\n"
            "2️⃣ <b>بررسی تخفیف و امتیاز:</b>\n"
            "<code>/check Snapp-XXXX-XXXX</code>\n"
            "<code>/check 09123456789</code>\n"
            "<code>/check_all</code> — اسکن کل دیتابیس\n"
            "یا دکمه «🔎 بررسی لیست یا فایل لایسنس» در منوی اصلی\n\n"
            "3️⃣ <b>سهمیه‌بندی همکاران:</b>\n"
            "<code>/add_user Ali 50</code>\n"
            "<code>/set_limit SUB-XXXXXX 120</code>\n"
            "<code>/block_user SUB-XXXXXX</code>\n\n"
            "4️⃣ <b>جستجو و حذف:</b>\n"
            "<code>/get Snapp-XXXX-XXXX</code>\n"
            "<code>/delete Snapp-XXXX-XXXX</code>"
        )
        await safe_edit_html(query, help_text, reply_markup=kb_back_to_main())
        return

    if data_cb == "snapp_clear_confirm":
        await query.answer()
        confirm_kb = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("✅ بله، کل دیتابیس پاک شود", callback_data="snapp_clear_execute"),
                InlineKeyboardButton("❌ انصراف", callback_data="snapp_home"),
            ]
        ])
        await safe_edit_html(
            query,
            "⚠️ <b>هشدار جدی:</b>\n\n"
            f"آیا از حذف تمامی <code>{len(records)}</code> لایسنس ذخیره‌شده اطمینان دارید؟\n"
            "پیشنهاد می‌شود پیش از حذف، یک بکاپ JSON تهیه کنید.",
            reply_markup=confirm_kb,
        )
        return

    if data_cb == "snapp_clear_execute":
        keys = db.keys(f"{REDIS_PREFIX}*")
        deleted_count = db.delete(*keys) if keys else 0
        await query.answer(f"✅ {deleted_count} لایسنس حذف شد.", show_alert=True)
        await safe_edit_html(query, get_welcome_text(), reply_markup=kb_snapp_admin())
        return


# ======================== راه‌اندازی ربات داخل چرخه حیات FastAPI ========================
tg_application = None


@asynccontextmanager
async def lifespan(app_instance: FastAPI):
    global tg_application
    if not ALLOWED_USER_IDS:
        logger.warning("⚠️ ALLOWED_USER_IDS خالی است؛ همه کاربران تلگرام دسترسی ادمین خواهند داشت!")

    if TELEGRAM_BOT_TOKEN and TELEGRAM_BOT_TOKEN != "توکن_ربات_اسنپ_را_اینجا_بگذارید":
        try:
            tg_application = Application.builder().token(TELEGRAM_BOT_TOKEN).concurrent_updates(True).build()
            tg_application.add_handler(CommandHandler("start", start_snapp_bot))
            tg_application.add_handler(CommandHandler("admin", start_snapp_bot))
            tg_application.add_handler(CommandHandler("proxy", proxy_cmd))
            tg_application.add_handler(CommandHandler("set_proxy", set_proxy_cmd))
            tg_application.add_handler(CommandHandler("proxy_off", proxy_off_cmd))
            tg_application.add_handler(CommandHandler("test_proxy", test_proxy_cmd))
            tg_application.add_handler(CommandHandler("add_user", add_user_cmd))
            tg_application.add_handler(CommandHandler("set_limit", set_limit_cmd))
            tg_application.add_handler(CommandHandler("block_user", block_user_cmd))
            tg_application.add_handler(CommandHandler("check", check_rewards_cmd))
            tg_application.add_handler(CommandHandler("check_all", check_all_rewards_cmd))
            tg_application.add_handler(CommandHandler("stop_scan", stop_scan_cmd))
            tg_application.add_handler(CommandHandler("logs", logs_cmd))
            tg_application.add_handler(CommandHandler("get", get_license_cmd))
            tg_application.add_handler(CommandHandler("delete", delete_snapp_license))
            tg_application.add_handler(CallbackQueryHandler(snapp_callbacks, pattern="^snapp_"))
            tg_application.add_handler(MessageHandler(filters.Document.ALL, handle_document_input))
            tg_application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_input))

            await tg_application.initialize()
            await tg_application.bot.delete_webhook(drop_pending_updates=True)
            await tg_application.start()
            await tg_application.updater.start_polling(drop_pending_updates=True)
            logger.info("🤖 ربات مدیریت اسنپ (اصلاح‌شده + پروکسی + چکر چندحالته لیست/فایل) استارت شد!")
        except Exception as e:
            logger.error(f"❌ خطا در استارت ربات تلگرام: {e}")
    else:
        logger.critical("❌ متغیر TELEGRAM_BOT_TOKEN یا BOT_TOKEN در Railway تنظیم نشده است!")

    yield

    if tg_application:
        try:
            await tg_application.updater.stop()
            await tg_application.stop()
            await tg_application.shutdown()
        except Exception:
            pass


# ======================== وب‌سرور FastAPI ========================
class SnappData(BaseModel):
    cookies: str = "empty"
    local_storage: str
    phone_number: str = "unknown"
    partner_code: str = ""


app = FastAPI(title="Snapp License, Quota & Rewards API", docs_url=None, redoc_url=None, lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/snapp/partner-status/{partner_code}")
async def check_partner_status(partner_code: str):
    rk, pdata = get_partner_record(partner_code)
    if not rk or not pdata:
        raise HTTPException(status_code=404, detail="کد اشتراک یافت نشد")
    used = safe_int(pdata.get("used"), 0)
    limit = safe_int(pdata.get("limit"), 0)
    return {
        "success": True,
        "name": pdata.get("name", "همکار"),
        "code": pdata.get("code"),
        "active": bool(pdata.get("active", True)),
        "used": used,
        "limit": limit,
        "remaining": max(0, limit - used),
    }


@app.post("/api/snapp/create-license")
@app.post("/api/tapsi/create-license")
async def create_snapp_license(data: SnappData):
    db = get_redis()
    if not db:
        raise HTTPException(status_code=503, detail="Database unavailable")

    partner_code = (data.partner_code or "").strip().upper()
    if not partner_code:
        raise HTTPException(
            status_code=403,
            detail="بدون وارد کردن کد اشتراک امکان صدور لایسنس وجود ندارد. ابتدا کد اشتراک خود را در بالای برنامه ثبت کنید.",
        )

    rk, pdata = get_partner_record(partner_code)
    if not rk or not pdata:
        raise HTTPException(status_code=403, detail="کد اشتراک وارد شده معتبر نیست.")
    if not pdata.get("active", True):
        raise HTTPException(status_code=403, detail="این کد اشتراک توسط مدیریت غیرفعال شده است.")

    used = safe_int(pdata.get("used"), 0)
    limit = safe_int(pdata.get("limit"), 0)
    if used >= limit:
        raise HTTPException(
            status_code=403,
            detail=f"سهمیه ساخت لایسنس شما به پایان رسیده است ({used}/{limit}).",
        )

    raw_storage = (data.local_storage or "").strip()
    if not raw_storage or raw_storage == "{}":
        raise HTTPException(status_code=400, detail="LocalStorage خالی است؛ ابتدا وارد حساب اسنپ شوید.")

    license_key = generate_snapp_license()
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    detected_phone = extract_phone_from_local_storage(raw_storage, data.phone_number)

    rewards_info = await inspect_snapp_account_rewards(raw_storage)
    if rewards_info.get("cellphone") and detected_phone in ("", "unknown", "نامشخص"):
        detected_phone = rewards_info["cellphone"]

    try:
        storage_obj = json.loads(raw_storage)
        storage_keys_count = len(storage_obj) if isinstance(storage_obj, dict) else 1
    except Exception:
        storage_keys_count = 1

    partner_name = pdata.get("name", "همکار")
    redis_data = {
        "license_key": license_key,
        "phone_number": detected_phone,
        "local_storage": raw_storage,
        "cookies": data.cookies or "empty",
        "storage_keys_count": storage_keys_count,
        "partner_code": partner_code,
        "partner_name": partner_name,
        "created_at": now_str,
        "rewards": rewards_info,
    }

    # ذخیره لایسنس قبل از کسر سهمیه تا در صورت خطای دیتابیس سهمیه هدر نرود
    try:
        db.set(f"{REDIS_PREFIX}{license_key}", json.dumps(redis_data, ensure_ascii=False))
    except Exception as e:
        logger.error(f"Redis save error: {e}")
        raise HTTPException(status_code=500, detail="Database save error")

    used += 1
    pdata["used"] = used
    db.set(rk, json.dumps(pdata, ensure_ascii=False))
    quota_used = used
    quota_limit = limit
    quota_remaining = max(0, limit - used)

    if TELEGRAM_BOT_TOKEN and TELEGRAM_BOT_TOKEN != "توکن_ربات_اسنپ_را_اینجا_بگذارید":
        bot = tg_application.bot if tg_application else Bot(token=TELEGRAM_BOT_TOKEN)
        fullname = rewards_info.get("fullname", "نامشخص")
        credit_disp = rewards_info.get("credit_display", "۰ ریال")
        tot_v = rewards_info.get("total_vouchers", 0)
        cab_v = rewards_info.get("cab_vouchers_count", 0)
        club_v = rewards_info.get("club_vouchers_count", 0)
        pro_str = "🌟 فعال" if rewards_info.get("is_pro") else "ندارد"

        voucher_lines = []
        for v in (rewards_info.get("vouchers") or [])[:5]:
            v_code = v.get("promotion_code") or "خودکار"
            voucher_lines.append(f"  • {esc(v.get('venture_title'))}: {esc(v.get('title'))} (<code>{esc(v_code)}</code>)")
        vouchers_preview = "\n".join(voucher_lines) if voucher_lines else "  • بدون کوپن فعال"

        for admin_id in ALLOWED_USER_IDS:
            try:
                msg = (
                    "━━━━━━━━━━━━━━━━━━━━━━\n"
                    "🟢 <b>لایسنس جدید اسنپ صادر و بررسی شد!</b>\n"
                    "━━━━━━━━━━━━━━━━━━━━━━\n\n"
                    f"🔑 لایسنس: <code>{esc(license_key)}</code>\n"
                    f"📱 شماره موبایل: <code>{esc(detected_phone)}</code>\n"
                    f"👤 نام حساب: <code>{esc(fullname)}</code>\n"
                    f"💰 موجودی کیف‌پول: <code>{esc(credit_disp)}</code>\n"
                    f"👑 اشتراک اسنپ‌پرو: <code>{esc(pro_str)}</code>\n"
                    f"🎫 کوپن‌های فعال: <code>{tot_v}</code> عدد (🚕 سفر: <code>{cab_v}</code> | 🏆 کلاب: <code>{club_v}</code>)\n"
                    f"{vouchers_preview}\n\n"
                    f"👤 سازنده: <code>{esc(partner_name)}</code> (<code>{esc(partner_code)}</code>)\n"
                    f"📊 سهمیه مصرف‌شده: <code>{quota_used}/{quota_limit}</code> (باقی‌مانده: <code>{quota_remaining}</code>)\n"
                    f"⏰ زمان ثبت: <code>{esc(now_str)}</code>\n"
                    f"🔎 جزئیات کامل: <code>/check {esc(license_key)}</code>"
                )
                await bot.send_message(chat_id=admin_id, text=msg, parse_mode="HTML")
            except Exception as e:
                logger.error(f"Failed to notify admin {admin_id}: {e}")

    return JSONResponse(
        content={
            "success": True,
            "license_key": license_key,
            "phone_number": detected_phone,
            "fullname": rewards_info.get("fullname", ""),
            "credit_toman": rewards_info.get("credit_toman", 0),
            "total_vouchers": rewards_info.get("total_vouchers", 0),
            "cab_vouchers_count": rewards_info.get("cab_vouchers_count", 0),
            "partner_name": partner_name,
            "quota_used": quota_used,
            "quota_limit": quota_limit,
            "quota_remaining": quota_remaining,
            "message": "Snapp license created and rewards checked successfully",
        }
    )


@app.get("/api/snapp/check-rewards/{license_key}")
async def api_check_license_rewards(license_key: str):
    db = get_redis()
    if not db:
        raise HTTPException(status_code=503, detail="Database unavailable")

    rk, raw = find_redis_key_for_license(license_key)
    if not rk or not raw:
        raise HTTPException(status_code=404, detail="لایسنس یافت نشد")

    record = json.loads(raw)
    rw = await inspect_snapp_account_rewards(record.get("local_storage", "{}"))
    record["rewards"] = rw
    db.set(rk, json.dumps(record, ensure_ascii=False))
    return {"success": True, "license_key": record.get("license_key"), "phone_number": record.get("phone_number"), "rewards": rw}


@app.get("/api/snapp/get-license/{license_key}")
@app.get("/api/tapsi/get-license/{license_key}")
async def get_snapp_license(license_key: str):
    clean_key = (license_key or "").strip()
    if not (clean_key.lower().startswith("snapp-") or clean_key.lower().startswith("tapsi-")):
        raise HTTPException(status_code=400, detail="فرمت لایسنس نامعتبر است (باید با Snapp- شروع شود)")
    db = get_redis()
    if not db:
        raise HTTPException(status_code=503, detail="Database unavailable")

    _, raw = find_redis_key_for_license(clean_key)
    if not raw:
        raise HTTPException(status_code=404, detail="لایسنس مورد نظر یافت نشد یا منقضی شده است")

    return JSONResponse(content={"success": True, "data": json.loads(raw)})


@app.get("/health")
async def health_check():
    db = get_redis()
    db_status = "connected" if db else "disconnected"
    bot_status = "running" if tg_application else "stopped"
    proxy_cfg = get_proxy_config()
    return {
        "status": "ok",
        "service": "snapp-license-manager",
        "database": db_status,
        "bot": bot_status,
        "proxy_enabled": bool(proxy_cfg.get("enabled")),
        "proxy_count": len(proxy_cfg.get("proxies") or []),
    }


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info")
