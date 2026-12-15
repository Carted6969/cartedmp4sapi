import json
import re
import time
import uuid
from threading import Lock
from urllib.parse import quote, unquote, urlparse

import requests
from flask import Flask, Response, jsonify, request
from requests.adapters import HTTPAdapter
from werkzeug.middleware.proxy_fix import ProxyFix

app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)
app.json.sort_keys = False

BASE_UPSTREAM = "https://oneforalldownloader.com"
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


_ADAPTER = HTTPAdapter(pool_connections=16, pool_maxsize=16)
DL_SESSION = requests.Session()
DL_SESSION.mount("https://", _ADAPTER)
DL_SESSION.mount("http://", _ADAPTER)
DL_SESSION.headers.update({"User-Agent": UA, "Referer": f"{BASE_UPSTREAM}/"})

RESULT_CACHE = _TTLCache(maxsize=256, ttl=600)


def new_session():
    s = requests.Session()
    s.mount("https://", _ADAPTER)
    s.mount("http://", _ADAPTER)
    s.headers.update({"User-Agent": UA})
    return s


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


def is_download_valid(url, session=None):
    sess = session or DL_SESSION
    try:
        with sess.get(
            url,
            headers={"Referer": f"{BASE_UPSTREAM}/", "Range": "bytes=0-15"},
            stream=True,
            allow_redirects=True,
            timeout=(4, 8),
        ) as r:
            if r.status_code not in (200, 206):
                return False
            ct = (r.headers.get("Content-Type") or "").lower()
            if ct.startswith(("text/html", "application/json")):
                return False
            if r.status_code == 206:
                _ = r.content
            return True
    except requests.RequestException:
        return False


def resolve_download_url(item, fmt, session):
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
    for url in candidates:
        if is_download_valid(url, session=session):
            return url
    return candidates[0]


def _ts():
    return str(int(time.time() * 1000))


def sio_connect(session, deadline, max_tries=2):
    last_err = "Socket.IO handshake failed"
    for _ in range(max_tries):
        rem = deadline - time.monotonic()
        if rem <= 1:
            break
        try:
            r = session.get(
                f"{BASE_UPSTREAM}/socket.io/",
                params={"EIO": "4", "transport": "polling", "t": _ts()},
                headers=POLL_HEADERS,
                timeout=(4, min(8.0, rem)),
            )
            if r.status_code == 200 and r.text.startswith("0"):
                sid = json.loads(r.text[1:])["sid"]
                r2 = session.post(
                    f"{BASE_UPSTREAM}/socket.io/",
                    params={"EIO": "4", "transport": "polling", "t": _ts(), "sid": sid},
                    headers={**POLL_HEADERS, "Content-Type": "text/plain;charset=UTF-8"},
                    data="40",
                    timeout=(4, 8),
                )
                if r2.status_code == 200:
                    return sid
                last_err = f"Socket.IO connect status {r2.status_code}"
            else:
                last_err = f"Socket.IO handshake status {r.status_code}"
        except Exception as e:
            last_err = str(e)
        time.sleep(0.4)
    raise RuntimeError(last_err)


def sio_emit(session, sid, event_name, payload=None):
    body = "42" + json.dumps([event_name] if payload is None else [event_name, payload])
    try:
        r = session.post(
            f"{BASE_UPSTREAM}/socket.io/",
            params={"EIO": "4", "transport": "polling", "t": _ts(), "sid": sid},
            headers={**POLL_HEADERS, "Content-Type": "text/plain;charset=UTF-8"},
            data=body,
            timeout=(4, 8),
        )
        return r.status_code == 200
    except Exception:
        return False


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

def wait_for_job(session, sid, target_uuid, yt_id, target_url, deadline):
    last_item = None
    active_uuid = target_uuid

    while time.monotonic() < deadline:
        rem = deadline - time.monotonic()
        if rem <= 0:
            break
        try:
            r = session.get(
                f"{BASE_UPSTREAM}/socket.io/",
                params={"EIO": "4", "transport": "polling", "t": _ts(), "sid": sid},
                headers=POLL_HEADERS,
                timeout=(4, min(14.0, max(2.0, rem))),
            )
        except requests.Timeout:
            continue
        except requests.RequestException:
            sid = sio_connect(session, deadline)
            sio_emit(session, sid, "subscribe", {"uuid": active_uuid})
            sio_emit(session, sid, "resync")
            continue

        if r.status_code != 200:
            sid = sio_connect(session, deadline)
            sio_emit(session, sid, "subscribe", {"uuid": active_uuid})
            sio_emit(session, sid, "resync")
            continue

        for pkt in r.text.split("\x1e"):
            pkt = pkt.strip()
            if not pkt or pkt == "6":
                continue
            if pkt == "2":
                try:
                    session.post(
                        f"{BASE_UPSTREAM}/socket.io/",
                        params={"EIO": "4", "transport": "polling", "t": _ts(), "sid": sid},
                        headers={**POLL_HEADERS, "Content-Type": "text/plain;charset=UTF-8"},
                        data="3",
                        timeout=(3, 5),
                    )
                except Exception:
                    pass
                continue
            if not pkt.startswith("42"):
                continue

            try:
                arr = json.loads(pkt[2:])
            except Exception:
                continue
            if not isinstance(arr, list) or not arr:
                continue

            ev_name = str(arr[0]).lower()
            ev_data = arr[1] if len(arr) > 1 else None
            if isinstance(ev_data, str):
                try:
                    ev_data = json.loads(ev_data)
                except Exception:
                    pass

            if ev_name in ("all", "done") and isinstance(ev_data, dict):
                done_match = _find_match(ev_data.get("done", ev_data), active_uuid, yt_id, target_url)
                if done_match and (done_match.get("filename") or done_match.get("download_url")):
                    return done_match, None
                q_match = _find_match(ev_data.get("queue"), active_uuid, yt_id, target_url)
                if q_match:
                    last_item = q_match
                continue

            if not _is_match(ev_data, active_uuid, yt_id, target_url):
                continue

            # If server assigned its own UUID on /add, lock onto it
            ev_uuid = str(ev_data.get("uuid") or "")
            if ev_uuid and ev_uuid != active_uuid:
                active_uuid = ev_uuid
                sio_emit(session, sid, "subscribe", {"uuid": active_uuid})

            last_item = ev_data
            status = str(ev_data.get("status") or "").lower()
            err_msg = ev_data.get("error")

            if err_msg or ev_name in ("error", "canceled") or status in ("error", "failed", "canceled"):
                return None, str(err_msg or ev_data.get("msg") or f"Job {status or ev_name}")

            if ev_name == "completed" or status in ("finished", "completed", "done"):
                if ev_data.get("filename") or ev_data.get("download_url") or ev_data.get("file_url"):
                    return ev_data, None

    if last_item:
        st = last_item.get("status") or "queued"
        pct = last_item.get("percent")
        extra = f" ({pct}%)" if pct is not None else ""
        return None, f"Timed out waiting for conversion (last status: {st}{extra})"
    return None, "Timed out waiting for oneforalldownloader.com"


@app.route("/")
def health():
    return jsonify({"status": "ok", "backend": "oneforalldownloader"})


@app.route("/ping")
def ping_upstream():
    t0 = time.monotonic()
    try:
        r = DL_SESSION.get(
            f"{BASE_UPSTREAM}/socket.io/",
            params={"EIO": "4", "transport": "polling", "t": _ts()},
            headers=POLL_HEADERS,
            timeout=(4, 8),
        )
        return jsonify({
            "ok": r.status_code == 200,
            "status": r.status_code,
            "ms": int((time.monotonic() - t0) * 1000),
            "preview": r.text[:120],
        }), (200 if r.status_code == 200 else 502)
    except Exception as e:
        return jsonify({
            "ok": False,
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

    r = None
    try:
        r = DL_SESSION.get(target, stream=True, allow_redirects=True, timeout=(5, 30))
        if r.status_code != 200:
            status = r.status_code
            r.close()
            return jsonify({"error": "Upstream rejected download", "status": status}), 502

        ct = r.headers.get("Content-Type", "application/octet-stream")
        cl = r.headers.get("Content-Length")
        if ct.lower().startswith(("text/html", "application/json")):
            preview = r.text[:250]
            r.close()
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

        def generate(resp=r):
            try:
                for chunk in resp.iter_content(chunk_size=131072):
                    if chunk:
                        yield chunk
            finally:
                resp.close()

        return Response(generate(), headers=out_headers)
    except Exception as e:
        if r is not None:
            r.close()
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

    try:
        budget = max(15.0, min(55.0, float(request.args.get("timeout") or 52.0)))
    except Exception:
        budget = 52.0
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

    session = new_session()
    step = "socket_connect"
    try:
        # 1. Fast Socket.IO connect first (fails in <=8s if Vercel IP is blocked)
        sid = sio_connect(session, deadline)

        # 2. Fast path: try POST /add directly without waiting for /preview
        step = "add_direct"
        job_uuid = str(uuid.uuid4())
        title = youtube_id or "video"
        sio_emit(session, sid, "subscribe", {"uuid": job_uuid})

        add_payload = {
            "url": target_url,
            "quality": used_q,
            "format": add_format,
            "folder": "",
            "custom_name_prefix": "",
            "playlist_strict_mode": False,
            "playlist_item_limit": 100,
            "uuid": job_uuid,
        }
        ar = session.post(
            f"{BASE_UPSTREAM}/add",
            headers=JSON_HEADERS,
            json=add_payload,
            timeout=(5, 18),
        )

        need_preview = False
        add_res = {}
        if ar.status_code == 200:
            try:
                add_res = ar.json()
            except Exception:
                add_res = {}
            if add_res.get("status") != "ok":
                need_preview = True
        else:
            need_preview = True

        # 3. Fallback: only call /preview if direct /add was rejected
        if need_preview:
            step = "preview"
            pr = session.post(
                f"{BASE_UPSTREAM}/preview",
                headers=JSON_HEADERS,
                json={"url": target_url, "playlist_item_limit": 100},
                timeout=(5, min(35.0, max(10.0, deadline - time.monotonic() - 8.0))),
            )
            pr.raise_for_status()
            preview = pr.json()
            job_uuid = str(preview.get("uuid") or job_uuid).strip()
            title = str(preview.get("title") or title).strip()

            if fmt != "mp3":
                avail = [str(x).lower() for x in (preview.get("available_video_formats") or [])]
                add_format = "mp4" if "mp4" in avail else "any"
                used_q = pick_video_quality(preview, req_q or "1080")

            step = "add"
            sio_emit(session, sid, "subscribe", {"uuid": job_uuid})
            add_payload.update({
                "quality": used_q,
                "format": add_format,
                "uuid": job_uuid,
                "preview_info": preview,
            })
            ar2 = session.post(
                f"{BASE_UPSTREAM}/add",
                headers=JSON_HEADERS,
                json=add_payload,
                timeout=(5, 18),
            )
            ar2.raise_for_status()
            add_res = ar2.json()
            if add_res.get("status") != "ok":
                return jsonify({"success": False, "step": step, "error": "Failed to queue download", "details": add_res}), 502

        sio_emit(session, sid, "subscribe", {"uuid": job_uuid})

        # 4. Wait for Socket.IO completion
        step = "wait_complete"
        done_item, err = wait_for_job(session, sid, job_uuid, youtube_id, target_url, deadline)
        if err or not done_item:
            return jsonify({"success": False, "step": step, "error": err or "Conversion failed"}), 502

        dl_url = resolve_download_url(done_item, fmt, session)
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


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False, threaded=True)
