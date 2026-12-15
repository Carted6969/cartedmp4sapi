import json
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from threading import Lock
from urllib.parse import quote, unquote, urlparse

import httpx
import websocket
from flask import Flask, Response, jsonify, request
from werkzeug.middleware.proxy_fix import ProxyFix

app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)
app.json.sort_keys = False

BASE_UPSTREAM = "https://oneforalldownloader.com"
WS_UPSTREAM = "wss://oneforalldownloader.com/socket.io/?EIO=4&transport=websocket"
UA = (
    "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"
)
BASE_HEADERS = {
    "User-Agent": UA,
    "Accept-Language": "en-US,en;q=0.9",
    "Origin": BASE_UPSTREAM,
    "Referer": f"{BASE_UPSTREAM}/",
    "Sec-Fetch-Site": "same-origin",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Dest": "empty",
}
JSON_HEADERS = {
    **BASE_HEADERS,
    "Accept": "application/json, text/plain, */*",
    "Content-Type": "application/json",
}
POLL_HEADERS = {
    **BASE_HEADERS,
    "Accept": "*/*",
}

YT_RE = re.compile(
    r"(?:youtube\.com/(?:watch\?(?:.*&)?v=|shorts/|embed/|live/)|youtu\.be/)([a-zA-Z0-9_-]{11})"
)
ID_RE = re.compile(r"^[a-zA-Z0-9_-]{11}$")
SAFE_NAME_RE = re.compile(r"[^a-zA-Z0-9._\- ()]+")
RETRY_CODES = frozenset((429, 502, 503, 504))


class _TTLCache:
    __slots__ = ("_data", "_lock", "_maxsize", "_ttl")

    def __init__(self, maxsize, ttl):
        self._data = {}
        self._lock = Lock()
        self._maxsize = maxsize
        self._ttl = ttl

    def get(self, key):
        now = time.monotonic()
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return None
            val, exp = entry
            if now >= exp:
                del self._data[key]
                return None
            return val

    def set(self, key, val):
        now = time.monotonic()
        with self._lock:
            if key in self._data:
                del self._data[key]
            elif len(self._data) >= self._maxsize:
                del self._data[next(iter(self._data))]
            self._data[key] = (val, now + self._ttl)


_LIMITS = httpx.Limits(max_connections=32, max_keepalive_connections=16)
DL_CLIENT = httpx.Client(
    http2=True,
    limits=_LIMITS,
    headers={"User-Agent": UA, "Referer": f"{BASE_UPSTREAM}/"},
    timeout=httpx.Timeout(connect=6.0, read=30.0, write=10.0, pool=6.0),
)
EXECUTOR = ThreadPoolExecutor(max_workers=4)

# Cache verified downloads (10 min) and /preview metadata (4 min)
RESULT_CACHE = _TTLCache(maxsize=256, ttl=600)
PREVIEW_CACHE = _TTLCache(maxsize=256, ttl=240)


def new_client():
    return httpx.Client(
        http2=True,
        limits=httpx.Limits(max_connections=8, max_keepalive_connections=4),
        headers={"User-Agent": UA},
        timeout=httpx.Timeout(connect=6.0, read=60.0, write=10.0, pool=6.0),
    )


def parse_target(raw_url):
    raw_url = raw_url.strip()
    m = YT_RE.search(raw_url)
    if m:
        yt_id = m.group(1)
        return yt_id, f"https://www.youtube.com/watch?v={yt_id}", True
    if ID_RE.match(raw_url):
        return raw_url, f"https://www.youtube.com/watch?v={raw_url}", True
    return None, raw_url, False


def make_proxy_url(base, server_path):
    return f"{base}/proxy?target={quote(server_path, safe='')}"


def pick_video_quality(preview_data, requested_q):
    heights = sorted({
        int(f["height"])
        for f in (preview_data.get("formats") or [])
        if isinstance(f, dict) and str(f.get("height", "")).isdigit()
    })
    if not heights:
        return str(requested_q or "1080")
    if requested_q and requested_q.isdigit():
        rq = int(requested_q)
        if rq in heights:
            return str(rq)
        under = [h for h in heights if h <= rq]
        if under:
            return str(under[-1])
    for pref in (1080, 720, 480, 360):
        if pref in heights:
            return str(pref)
    return str(heights[-1])


def is_download_valid(url):
    try:
        with DL_CLIENT.stream(
            "GET",
            url,
            headers={"Referer": f"{BASE_UPSTREAM}/", "Range": "bytes=0-15"},
            follow_redirects=True,
            timeout=httpx.Timeout(connect=5.0, read=8.0, write=5.0, pool=5.0),
        ) as r:
            if r.status_code not in (200, 206):
                return False
            ct = (r.headers.get("content-type") or "").lower()
            if ct.startswith(("text/html", "application/json")):
                return False
            if r.status_code == 206:
                r.read()
            return True
    except Exception:
        return False


def resolve_download_url(item, fmt):
    for key in ("download_url", "file_url", "download_link", "direct_url", "public_url"):
        val = item.get(key)
        if isinstance(val, str) and val.strip():
            v = val.strip()
            if v.startswith("/"):
                v = BASE_UPSTREAM + v
            if v.startswith("http") and "oneforalldownloader.com" in v:
                return v

    filename = str(item.get("filename") or "").strip()
    if not filename:
        return None
    for prefix in ("/downloads/", "downloads/", "/"):
        if filename.startswith(prefix):
            filename = filename[len(prefix):]

    folder = str(item.get("folder") or "").strip().strip("/")
    rel = f"{folder}/{filename}" if folder else filename
    enc = quote(rel, safe="/")

    prefixes = ("audio_download", "download") if fmt == "mp3" else ("download", "audio_download")
    candidates = [f"{BASE_UPSTREAM}/{p}/{enc}" for p in prefixes]

    # Probe both URL paths in parallel
    futs = [EXECUTOR.submit(is_download_valid, u) for u in candidates]
    for url, fut in zip(candidates, futs):
        try:
            if fut.result(timeout=9):
                return url
        except Exception:
            pass
    return candidates[0]


def _ts():
    return str(int(time.time() * 1000))


def post_upstream_json(client, endpoint, payload, read_timeout, deadline, max_tries=2):
    last_err = f"Failed calling {endpoint}"
    for attempt in range(max_tries):
        rem = deadline - time.monotonic()
        if rem <= 3.0:
            break
        rt = min(float(read_timeout), max(5.0, rem - 2.0))
        try:
            r = client.post(
                f"{BASE_UPSTREAM}{endpoint}",
                headers=JSON_HEADERS,
                json=payload,
                timeout=httpx.Timeout(connect=6.0, read=rt, write=15.0, pool=6.0),
            )
            if r.status_code in RETRY_CODES and attempt + 1 < max_tries:
                last_err = f"HTTP {r.status_code} from {endpoint}"
                time.sleep(1.0 * (attempt + 1))
                continue
            r.raise_for_status()
            return json.loads(r.text), None
        except httpx.TimeoutException:
            last_err = f"{endpoint} timed out after {int(rt)}s"
        except Exception as e:
            last_err = str(e)
        if attempt + 1 < max_tries and time.monotonic() + 4.0 < deadline:
            time.sleep(1.0)
    return None, last_err


def _is_match(item, target_uuid, yt_id, target_url):
    if not isinstance(item, dict):
        return False
    if target_uuid and str(item.get("uuid") or "") == target_uuid:
        return True
    if yt_id:
        mk = str(item.get("media_key") or "")
        u = str(item.get("url") or "")
        if yt_id in mk or yt_id in u:
            return True
    elif target_url and str(item.get("url") or "").strip() == target_url:
        return True
    return False


def _find_match(obj, target_uuid, yt_id, target_url):
    if isinstance(obj, dict):
        if _is_match(obj, target_uuid, yt_id, target_url):
            return obj
        for v in obj.values():
            if _is_match(v, target_uuid, yt_id, target_url):
                return v
    elif isinstance(obj, list):
        for v in obj:
            if _is_match(v, target_uuid, yt_id, target_url):
                return v
    return None


def _has_file(item):
    return bool(item.get("filename") or item.get("download_url") or item.get("file_url"))


def _handle_sio_packet(pkt, state, emit_fn):
    """Returns (done_item, error_msg, updated_flag)."""
    if not pkt.startswith("42"):
        return None, None, False
    try:
        arr = json.loads(pkt[2:])
    except Exception:
        return None, None, False
    if not isinstance(arr, list) or not arr:
        return None, None, False

    ev_name = str(arr[0]).lower()
    ev_data = arr[1] if len(arr) > 1 else None
    if isinstance(ev_data, str):
        try:
            ev_data = json.loads(ev_data)
        except Exception:
            pass

    if ev_name in ("all", "done") and isinstance(ev_data, dict):
        done_match = _find_match(
            ev_data.get("done", ev_data), state["uuid"], state["yt_id"], state["url"]
        )
        if done_match and _has_file(done_match):
            return done_match, None, True
        q_match = _find_match(ev_data.get("queue"), state["uuid"], state["yt_id"], state["url"])
        if q_match:
            state["last"] = q_match
        return None, None, False

    if not _is_match(ev_data, state["uuid"], state["yt_id"], state["url"]):
        return None, None, False

    ev_uuid = str(ev_data.get("uuid") or "")
    if ev_uuid and ev_uuid != state["uuid"]:
        state["uuid"] = ev_uuid
        emit_fn("subscribe", {"uuid": ev_uuid})

    state["last"] = ev_data
    status = str(ev_data.get("status") or "").lower()
    err_msg = ev_data.get("error")

    if err_msg or ev_name in ("error", "canceled") or status in ("error", "failed", "canceled"):
        return None, str(err_msg or ev_data.get("msg") or f"Job {status or ev_name}"), True

    if (ev_name == "completed" or status in ("finished", "completed", "done")) and _has_file(ev_data):
        return ev_data, None, True

    return None, None, False

def ws_open(cookies_header=""):
    hdrs = [f"User-Agent: {UA}"]
    if cookies_header:
        hdrs.append(f"Cookie: {cookies_header}")
    ws = websocket.create_connection(
        WS_UPSTREAM,
        timeout=10,
        origin=BASE_UPSTREAM,
        header=hdrs,
    )
    buffered = []
    first = ws.recv()
    if not isinstance(first, str) or not first.startswith("0"):
        ws.close()
        raise RuntimeError("Invalid Engine.IO WebSocket open packet")
    ws.send("40")
    for _ in range(6):
        msg = ws.recv()
        if not isinstance(msg, str):
            continue
        if msg == "2":
            ws.send("3")
        elif msg.startswith("40"):
            return ws, buffered
        elif msg.startswith("42"):
            buffered.append(msg)
    return ws, buffered


def ws_emit(ws, event_name, payload=None):
    body = "42" + json.dumps([event_name] if payload is None else [event_name, payload])
    try:
        ws.send(body)
        return True
    except Exception:
        return False


def wait_via_ws(ws, buffered, cookies_header, state, deadline):
    def emit_fn(ev, data=None):
        ws_emit(ws, ev, data)

    # Check any packets received during handshake
    for pkt in buffered:
        done, err, finished = _handle_sio_packet(pkt, state, emit_fn)
        if finished:
            return done, err

    backoff = 0.6
    while time.monotonic() < deadline:
        rem = deadline - time.monotonic()
        if rem <= 0:
            break
        try:
            ws.settimeout(min(15.0, max(1.0, rem)))
            pkt = ws.recv()
            if not isinstance(pkt, str):
                continue
            backoff = 0.6
            if pkt == "2":
                ws.send("3")
                continue
            done, err, finished = _handle_sio_packet(pkt, state, emit_fn)
            if finished:
                return done, err
        except websocket.WebSocketTimeoutException:
            continue
        except Exception:
            try:
                ws.close()
            except Exception:
                pass
            if time.monotonic() + backoff >= deadline:
                break
            time.sleep(backoff)
            backoff = min(backoff * 2.0, 4.0)
            try:
                ws, new_buf = ws_open(cookies_header)
                ws_emit(ws, "subscribe", {"uuid": state["uuid"]})
                ws_emit(ws, "resync")
                for bp in new_buf:
                    done, err, finished = _handle_sio_packet(bp, state, emit_fn)
                    if finished:
                        return done, err
            except Exception:
                continue

    return None, _timeout_msg(state)


def sio_poll_connect(client, deadline):
    last_err = "Socket.IO polling handshake failed"
    for _ in range(3):
        rem = deadline - time.monotonic()
        if rem <= 2.0:
            break
        try:
            r = client.get(
                f"{BASE_UPSTREAM}/socket.io/",
                params={"EIO": "4", "transport": "polling", "t": _ts()},
                headers=POLL_HEADERS,
                timeout=httpx.Timeout(connect=5.0, read=min(10.0, rem), write=5.0, pool=5.0),
            )
            if r.status_code == 200 and r.text.startswith("0"):
                sid = json.loads(r.text[1:])["sid"]
                r2 = client.post(
                    f"{BASE_UPSTREAM}/socket.io/",
                    params={"EIO": "4", "transport": "polling", "t": _ts(), "sid": sid},
                    headers={**POLL_HEADERS, "Content-Type": "text/plain;charset=UTF-8"},
                    content="40",
                    timeout=httpx.Timeout(connect=5.0, read=8.0, write=5.0, pool=5.0),
                )
                if r2.status_code == 200:
                    return sid
            last_err = f"Socket.IO handshake HTTP {r.status_code}"
        except Exception as e:
            last_err = str(e)
        time.sleep(0.5)
    raise RuntimeError(last_err)


def sio_poll_emit(client, sid, event_name, payload=None):
    body = "42" + json.dumps([event_name] if payload is None else [event_name, payload])
    try:
        r = client.post(
            f"{BASE_UPSTREAM}/socket.io/",
            params={"EIO": "4", "transport": "polling", "t": _ts(), "sid": sid},
            headers={**POLL_HEADERS, "Content-Type": "text/plain;charset=UTF-8"},
            content=body,
            timeout=httpx.Timeout(connect=5.0, read=8.0, write=5.0, pool=5.0),
        )
        return r.status_code == 200
    except Exception:
        return False


def wait_via_polling(client, sid, state, deadline):
    def emit_fn(ev, data=None):
        sio_poll_emit(client, sid, ev, data)

    backoff = 0.6
    while time.monotonic() < deadline:
        rem = deadline - time.monotonic()
        if rem <= 0:
            break
        try:
            r = client.get(
                f"{BASE_UPSTREAM}/socket.io/",
                params={"EIO": "4", "transport": "polling", "t": _ts(), "sid": sid},
                headers=POLL_HEADERS,
                timeout=httpx.Timeout(connect=5.0, read=min(15.0, max(2.0, rem)), write=5.0, pool=5.0),
            )
            if r.status_code != 200:
                time.sleep(backoff)
                backoff = min(backoff * 2.0, 4.0)
                sid = sio_poll_connect(client, deadline)
                sio_poll_emit(client, sid, "subscribe", {"uuid": state["uuid"]})
                sio_poll_emit(client, sid, "resync")
                continue
            backoff = 0.6
            for raw in r.text.split("\x1e"):
                pkt = raw.strip()
                if not pkt or pkt == "6":
                    continue
                if pkt == "2":
                    try:
                        client.post(
                            f"{BASE_UPSTREAM}/socket.io/",
                            params={"EIO": "4", "transport": "polling", "t": _ts(), "sid": sid},
                            headers={**POLL_HEADERS, "Content-Type": "text/plain;charset=UTF-8"},
                            content="3",
                            timeout=5.0,
                        )
                    except Exception:
                        pass
                    continue
                done, err, finished = _handle_sio_packet(pkt, state, emit_fn)
                if finished:
                    return done, err
        except httpx.TimeoutException:
            continue
        except Exception:
            time.sleep(backoff)
            backoff = min(backoff * 2.0, 4.0)
            try:
                sid = sio_poll_connect(client, deadline)
                sio_poll_emit(client, sid, "subscribe", {"uuid": state["uuid"]})
                sio_poll_emit(client, sid, "resync")
            except Exception:
                continue

    return None, _timeout_msg(state)


def _timeout_msg(state):
    last = state.get("last")
    if isinstance(last, dict):
        st = last.get("status") or "queued"
        pct = last.get("percent")
        extra = f" ({pct}%)" if pct is not None else ""
        return f"Timed out waiting for conversion (last status: {st}{extra})"
    return "Timed out waiting for oneforalldownloader.com"


@app.route("/")
def health():
    return jsonify({"status": "ok", "backend": "oneforalldownloader-h2-ws"})


@app.route("/ping")
def ping_upstream():
    t0 = time.monotonic()
    ws_ok = False
    try:
        ws, _ = ws_open()
        ws.close()
        ws_ok = True
    except Exception:
        ws_ok = False
    try:
        r = DL_CLIENT.get(
            f"{BASE_UPSTREAM}/socket.io/",
            params={"EIO": "4", "transport": "polling", "t": _ts()},
            headers=POLL_HEADERS,
            timeout=10.0,
        )
        return jsonify({
            "ok": r.status_code == 200,
            "ws_ok": ws_ok,
            "http_version": r.http_version,
            "status": r.status_code,
            "ms": int((time.monotonic() - t0) * 1000),
        }), (200 if r.status_code == 200 else 502)
    except Exception as e:
        return jsonify({
            "ok": False,
            "ws_ok": ws_ok,
            "ms": int((time.monotonic() - t0) * 1000),
            "error": str(e),
        }), 502


@app.route("/proxy")
def proxy_file():
    target = (request.args.get("target") or "").strip()
    if not target:
        return jsonify({"error": "Missing target"}), 400

    parsed = urlparse(target)
    host = (parsed.hostname or "").lower()
    if parsed.scheme not in ("http", "https") or not (
        host == "oneforalldownloader.com" or host.endswith(".oneforalldownloader.com")
    ):
        return jsonify({"error": "Invalid host"}), 403

    stream_ctx = None
    try:
        stream_ctx = DL_CLIENT.stream(
            "GET",
            target,
            headers={"Referer": f"{BASE_UPSTREAM}/", "Accept-Encoding": "identity"},
            follow_redirects=True,
        )
        r = stream_ctx.__enter__()
        if r.status_code != 200:
            status = r.status_code
            stream_ctx.__exit__(None, None, None)
            return jsonify({"error": "Upstream rejected download", "status": status}), 502

        ct = r.headers.get("content-type", "application/octet-stream")
        cl = r.headers.get("content-length")
        if ct.lower().startswith(("text/html", "application/json")):
            preview = r.read()[:250].decode("utf-8", errors="replace")
            stream_ctx.__exit__(None, None, None)
            return jsonify({
                "error": "Upstream returned an expired or invalid file",
                "content_type": ct,
                "upstream_body": preview,
            }), 502

        raw_name = unquote(parsed.path.rsplit("/", 1)[-1]) or "download.mp4"
        safe_name = SAFE_NAME_RE.sub("_", raw_name).strip() or "download.mp4"

        out_headers = {
            "Content-Type": ct,
            "Content-Disposition": f'attachment; filename="{safe_name}"',
            "Cache-Control": "private, max-age=600",
        }
        if cl:
            out_headers["Content-Length"] = cl

        def generate(ctx=stream_ctx, resp=r):
            try:
                for chunk in resp.iter_bytes(chunk_size=131072):
                    if chunk:
                        yield chunk
            finally:
                ctx.__exit__(None, None, None)

        return Response(generate(), headers=out_headers)
    except Exception as e:
        if stream_ctx is not None:
            try:
                stream_ctx.__exit__(None, None, None)
            except Exception:
                pass
        return jsonify({"error": str(e)}), 502


@app.route("/download")
def get_video():
    raw_url = request.args.get("url") or request.args.get("youtube_id")
    if not raw_url:
        return jsonify({"success": False, "error": "Missing url"}), 400

    base = request.host_url.rstrip("/")
    youtube_id, target_url, is_youtube = parse_target(raw_url)
    fmt = request.args.get("format", "mp4").lower().strip()
    if fmt not in ("mp4", "mp3"):
        fmt = "mp4"
    req_q = (request.args.get("quality") or "").strip()

    # 180s default budget (runs inside Vercel Hobby's 300s Fluid Compute limit)
    try:
        budget = max(20.0, min(260.0, float(request.args.get("timeout") or 180.0)))
    except Exception:
        budget = 180.0
    deadline = time.monotonic() + budget

    used_q = (
        req_q if (fmt == "mp3" and req_q in ("64", "128", "192", "256", "320"))
        else ("192" if fmt == "mp3" else (req_q if req_q.isdigit() else "1080"))
    )
    add_format = "mp3" if fmt == "mp3" else "mp4"

    cache_key = (youtube_id or target_url, fmt, used_q)
    mem_hit = RESULT_CACHE.get(cache_key)
    if mem_hit is not None and is_download_valid(mem_hit["server_path"]):
        return jsonify({
            "success": True,
            "cached": True,
            "data": {**mem_hit, "proxy_url": make_proxy_url(base, mem_hit["server_path"])},
        })

    step = "preview"
    ws = None
    with new_client() as client:
        try:
            # 1. Fetch /preview FIRST (with 75s timeout & 4-min cache) so WS doesn't sit idle
            prev_key = youtube_id or target_url
            preview = PREVIEW_CACHE.get(prev_key)
            if preview is None:
                preview, prev_err = post_upstream_json(
                    client,
                    "/preview",
                    {"url": target_url, "playlist_item_limit": 100},
                    read_timeout=75,
                    deadline=deadline,
                    max_tries=2,
                )
                if not isinstance(preview, dict):
                    return jsonify({
                        "success": False,
                        "step": step,
                        "error": prev_err or "Preview failed",
                    }), 502
                PREVIEW_CACHE.set(prev_key, preview)

            job_uuid = str(preview.get("uuid") or uuid.uuid4()).strip()
            title = str(preview.get("title") or youtube_id or "video").strip()

            if fmt != "mp3":
                avail = [str(x).lower() for x in (preview.get("available_video_formats") or [])]
                add_format = "mp4" if "mp4" in avail else "any"
                used_q = pick_video_quality(preview, req_q or "1080")

            # 2. Connect live WebSocket AFTER /preview (falls back to HTTP/2 polling if blocked)
            step = "socket_connect"
            cookies_hdr = "; ".join(f"{k}={v}" for k, v in client.cookies.items())
            buffered = []
            sid = None
            try:
                ws, buffered = ws_open(cookies_hdr)
                ws_emit(ws, "subscribe", {"uuid": job_uuid})
            except Exception:
                ws = None
                sid = sio_poll_connect(client, deadline)
                sio_poll_emit(client, sid, "subscribe", {"uuid": job_uuid})

            # 3. Enqueue with full preview_info so /add returns immediately
            step = "add"
            add_payload = {
                "url": target_url,
                "quality": used_q,
                "format": add_format,
                "folder": "",
                "custom_name_prefix": "",
                "playlist_strict_mode": False,
                "playlist_item_limit": 100,
                "uuid": job_uuid,
                "preview_info": preview,
            }
            add_res, add_err = post_upstream_json(
                client,
                "/add",
                add_payload,
                read_timeout=35,
                deadline=deadline,
                max_tries=1,
            )
            if add_err and "timed out" not in add_err.lower():
                return jsonify({"success": False, "step": step, "error": add_err}), 502
            if isinstance(add_res, dict) and add_res.get("status") not in (None, "ok"):
                return jsonify({
                    "success": False,
                    "step": step,
                    "error": "Failed to queue download",
                    "details": add_res,
                }), 502

            if ws is not None:
                ws_emit(ws, "subscribe", {"uuid": job_uuid})
                ws_emit(ws, "resync")
            else:
                sio_poll_emit(client, sid, "subscribe", {"uuid": job_uuid})
                sio_poll_emit(client, sid, "resync")

            # 4. Wait for completion push
            step = "wait_complete"
            state = {"uuid": job_uuid, "yt_id": youtube_id, "url": target_url, "last": None}
            if ws is not None:
                done_item, err = wait_via_ws(ws, buffered, cookies_hdr, state, deadline)
            else:
                done_item, err = wait_via_polling(client, sid, state, deadline)

            if err or not done_item:
                return jsonify({"success": False, "step": step, "error": err or "Conversion failed"}), 502

            dl_url = resolve_download_url(done_item, fmt)
            if not dl_url:
                return jsonify({
                    "success": False,
                    "step": "resolve_url",
                    "error": "Download completed without a file URL",
                    "details": done_item,
                }), 502

            if done_item.get("title"):
                title = str(done_item["title"]).strip()
            elif done_item.get("filename") and title == (youtube_id or "video"):
                title = re.sub(r"\.[^.]+$", "", str(done_item["filename"])).replace("_", " ").strip()

            result_data = {
                "title": title,
                "filename": done_item.get("filename") or "",
                "server_path": dl_url,
                "quality": used_q,
                "youtube_id": youtube_id if is_youtube else None,
            }
            RESULT_CACHE.set(cache_key, result_data)

            return jsonify({
                "success": True,
                "cached": False,
                "data": {**result_data, "proxy_url": make_proxy_url(base, dl_url)},
            })
        except Exception as e:
            return jsonify({"success": False, "step": step, "error": str(e)}), 502
        finally:
            if ws is not None:
                try:
                    ws.close()
                except Exception:
                    pass


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False, threaded=True)
