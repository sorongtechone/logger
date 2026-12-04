"""
Riser Online User Monitor — Vercel Serverless Function

Endpoint:
  GET /api              → scan window default (5 menit), output JSON
  GET /api?minutes=10   → window kustom
  GET /api?format=table → output teks tabel (plain text)
"""

import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

import requests
from flask import Flask, request, jsonify, Response
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ==========================================
# KONFIGURASI
# ==========================================

FIREBASE_URL = os.environ.get(
    "RISER_FIREBASE_URL",
    "https://riserchat-b8295-default-rtdb."
    "asia-southeast1.firebasedatabase.app",
).rstrip("/")

DEFAULT_WINDOW_MINUTES = 5
FETCH_WORKERS = 20

TYPING_PREFIX = "SecretTyping_"
CHAT_PREFIX = "SecretChat_"

WIB = timezone(timedelta(hours=7))

# ==========================================
# FLASK APP
# ==========================================

app = Flask(__name__)

# Session global — di-reuse antar request dalam instance yang sama
_session = None

def get_session():
    global _session
    if _session is None:
        s = requests.Session()
        retry = Retry(
            total=3, backoff_factor=1,
            status_forcelist=(500, 502, 503, 504),
            allowed_methods=frozenset(["GET"]),
        )
        adapter = HTTPAdapter(
            max_retries=retry,
            pool_connections=FETCH_WORKERS,
            pool_maxsize=FETCH_WORKERS,
        )
        s.mount("http://", adapter)
        s.mount("https://", adapter)
        s.headers["Accept-Encoding"] = "gzip, deflate"
        _session = s
    return _session

# ==========================================
# HELPERS (sama seperti versi CLI)
# ==========================================

def is_typing_server(key):
    return isinstance(key, str) and key.startswith(TYPING_PREFIX)


def typing_id_of(key):
    return key[len(TYPING_PREFIX):]


def chat_key_from_typing(typing_key):
    return CHAT_PREFIX + typing_id_of(typing_key)


def ts_to_float(ts):
    if ts is None:
        return 0.0
    if isinstance(ts, (int, float)):
        f = float(ts)
        if f > 100_000_000_000:
            f /= 1000
        return f
    try:
        f = float(ts)
        if f > 100_000_000_000:
            f /= 1000
        return f
    except (ValueError, TypeError):
        try:
            dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        except Exception:
            return 0.0


def extract_activity_ts(obj):
    if not isinstance(obj, dict):
        return 0.0
    for k in (
        "Timestamp", "timestamp",
        "LastSeen", "lastSeen", "last_seen",
        "UpdatedAt", "updated_at", "Updated",
        "Time", "time",
    ):
        if k in obj:
            f = ts_to_float(obj[k])
            if f > 0:
                return f
    return 0.0


def extract_user_name(obj):
    if not isinstance(obj, dict):
        return ""
    for k in (
        "Sender", "Name", "Username", "UserName",
        "Nickname", "UserId", "Uid", "UID",
    ):
        v = obj.get(k)
        if isinstance(v, str) and v.strip():
            return v.strip()
    if len(obj) == 1:
        v = list(obj.values())[0]
        if isinstance(v, str) and v.strip():
            return v.strip()
    return ""


def format_ts_wib(ts):
    try:
        f = ts_to_float(ts)
        if f == 0:
            return "-"
        return datetime.fromtimestamp(f, tz=WIB).strftime("%Y-%m-%d %H:%M:%S WIB")
    except (ValueError, TypeError, OSError):
        return str(ts)


def human_ago(dt):
    if dt is None:
        return "-"
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    now = datetime.now(timezone.utc)
    total_sec = int((now - dt).total_seconds())
    if total_sec < 0:
        return "baru saja"
    if total_sec < 60:
        return f"{total_sec} detik lalu"
    if total_sec < 3600:
        return f"{total_sec // 60} menit lalu"
    h = total_sec // 3600
    m = (total_sec % 3600) // 60
    if h < 24:
        return f"{h} jam lalu" if m == 0 else f"{h} jam {m} menit lalu"
    d = h // 24
    h_remain = h % 24
    return f"{d} hari lalu" if h_remain == 0 else f"{d} hari {h_remain} jam lalu"


def extract_message_text(msg):
    if not isinstance(msg, dict):
        return ""
    for key in ("Message", "Text", "Content", "Body", "Msg"):
        v = msg.get(key)
        if isinstance(v, str) and v.strip():
            return v
    return ""


def short_text(s, max_len=80):
    s = " ".join(str(s).split())
    if len(s) > max_len:
        return s[: max_len - 1] + "…"
    return s


def fetch_last_chat(server_key, session):
    url = f"{FIREBASE_URL}/{server_key}.json"
    try:
        r = session.get(url, timeout=(20, 60))
        if r.status_code != 200:
            return None, 0.0, None
        data = r.json()
        if not isinstance(data, dict) or not data:
            return None, 0.0, None

        best_ts = -1.0
        best_msg = None
        for mid, msg in data.items():
            if not isinstance(msg, dict):
                continue
            f = ts_to_float(msg.get("Timestamp"))
            if f > best_ts:
                best_ts = f
                best_msg = msg
        if best_msg is None:
            return None, 0.0, None

        text = extract_message_text(best_msg)
        sender = best_msg.get("Sender", "") or ""
        if best_msg.get("IsSystem") is True:
            sender = "[SISTEM]"
        return short_text(text, 80), max(best_ts, 0.0), str(sender)
    except Exception:
        return None, 0.0, None


def collect_servers(window_minutes: int, session: requests.Session):
    now = datetime.now(timezone.utc)
    cutoff_ts = (now - timedelta(minutes=window_minutes)).timestamp()

    url = FIREBASE_URL + "/.json?shallow=true"
    r = session.get(url, timeout=(20, 60))
    r.raise_for_status()
    data = r.json() or {}

    typing_keys = [k for k in data.keys() if is_typing_server(k)]
    if not typing_keys:
        return []

    results = []

    def fetch_one(typing_key):
        chat_key = chat_key_from_typing(typing_key)
        url_t = f"{FIREBASE_URL}/{typing_key}.json"
        try:
            resp = session.get(url_t, timeout=(20, 60))
            if resp.status_code != 200:
                return None
            d = resp.json()
            if not isinstance(d, dict) or not d:
                return None

            count = 0
            newest_ts = 0.0
            has_any_ts = False
            names = []
            for v in d.values():
                if not isinstance(v, dict):
                    continue
                count += 1
                f = extract_activity_ts(v)
                if f > 0:
                    has_any_ts = True
                    if f > newest_ts:
                        newest_ts = f
                nm = extract_user_name(v)
                if nm:
                    names.append(nm)

            if count == 0:
                return None
            if not has_any_ts or newest_ts == 0:
                newest_ts = time.time()
            if newest_ts < cutoff_ts:
                return None

            seen = set()
            uniq = []
            for n in names:
                if n not in seen:
                    seen.add(n)
                    uniq.append(n)

            newest_dt = datetime.fromtimestamp(newest_ts, tz=timezone.utc)
            last_text, last_ts, last_sender = fetch_last_chat(chat_key, session)

            return {
                "key": chat_key,
                "online_count": count,
                "newest_dt": newest_dt,
                "online_names": uniq,
                "last_text": last_text,
                "last_ts": last_ts,
                "last_sender": last_sender,
            }
        except Exception:
            return None

    with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as pool:
        futures = {pool.submit(fetch_one, tk): tk for tk in typing_keys}
        for fut in as_completed(futures):
            res = fut.result()
            if res:
                results.append(res)

    def sort_key(x):
        if x["last_ts"] > 0:
            return x["last_ts"]
        return x["newest_dt"].timestamp()

    results.sort(key=sort_key, reverse=True)
    return results


def build_json_payload(results, window_minutes):
    return {
        "generated_at_wib": datetime.now(WIB).strftime("%Y-%m-%d %H:%M:%S WIB"),
        "window_minutes": window_minutes,
        "count": len(results),
        "servers": [
            {
                "server": info["key"],
                "online_count": info["online_count"],
                "online_names": info["online_names"],
                "last_chat": info.get("last_text"),
                "last_sender": info.get("last_sender"),
                "last_ts": info.get("last_ts"),
                "last_time_wib": format_ts_wib(info.get("last_ts") or 0),
            }
            for info in results
        ],
    }


def build_table_text(results, window_minutes):
    lines = []
    now_wib = datetime.now(WIB).strftime("%Y-%m-%d %H:%M:%S WIB")
    lines.append("=" * 120)
    lines.append(f"  Riser Online User Monitor — window {window_minutes} menit  |  {now_wib}")
    lines.append(f"  {len(results)} server dengan user online")
    lines.append("=" * 120)

    if not results:
        lines.append("  (tidak ada server dengan user online di window ini)")
        lines.append("=" * 120)
        return "\n".join(lines)

    for i, info in enumerate(results, 1):
        names = info.get("online_names") or []
        users_str = ", ".join(names) if names else "(tanpa nama)"
        users_str = short_text(users_str, 120)

        last_text = info.get("last_text")
        if last_text:
            sender = info.get("last_sender") or ""
            chat_str = f"{sender}: {last_text}" if sender else last_text
            chat_str = short_text(chat_str, 120)
        else:
            chat_str = "(belum ada chat)"

        last_ts = info.get("last_ts") or 0.0
        time_str = format_ts_wib(last_ts) if last_ts > 0 else "-"
        ago = human_ago(datetime.fromtimestamp(last_ts, tz=timezone.utc)) if last_ts > 0 else "-"

        lines.append(f"[{i}] {info['key']}")
        lines.append(f"    Online     : {info['online_count']} user")
        lines.append(f"    User       : {users_str}")
        lines.append(f"    Chat akhir : {chat_str}")
        lines.append(f"    Waktu      : {time_str}  ({ago})")
        lines.append("-" * 120)

    lines.append("=" * 120)
    return "\n".join(lines)

# ==========================================
# ROUTES
# ==========================================

@app.route("/api", methods=["GET"])
@app.route("/api/index", methods=["GET"])
def scan():
    try:
        minutes = int(request.args.get("minutes", DEFAULT_WINDOW_MINUTES))
    except (ValueError, TypeError):
        minutes = DEFAULT_WINDOW_MINUTES
    minutes = max(1, minutes)

    fmt = request.args.get("format", "json").lower()

    try:
        session = get_session()
        results = collect_servers(minutes, session)

        if fmt == "table":
            return Response(
                build_table_text(results, minutes),
                mimetype="text/plain; charset=utf-8",
            )

        return jsonify(build_json_payload(results, minutes))
    except Exception as e:
        return jsonify({"error": str(e), "type": type(e).__name__}), 500


@app.route("/", methods=["GET"])
def root():
    return jsonify({
        "service": "Riser Online User Monitor",
        "endpoints": {
            "/api": "JSON output, default window 5 menit",
            "/api?minutes=10": "JSON output, window 10 menit",
            "/api?format=table": "Teks tabel (plain text)",
        },
    })
