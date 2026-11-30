import re
import time
from concurrent.futures import ThreadPoolExecutor
from http.cookiejar import DefaultCookiePolicy
from threading import Lock
from urllib.parse import quote, unquote, urlparse

import requests
from flask import Flask, Response, jsonify, request
from requests.adapters import HTTPAdapter
from werkzeug.middleware.proxy_fix import ProxyFix

app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)
app.json.sort_keys = False

UA = "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/154.0.0.0 Mobile Safari/537.36"

HEADERS = {
    "accept": "*/*",
    "content-type": "application/json",
    "origin": "https://cnvmp3.com",
    "referer": "https://cnvmp3.com/v55",
}

DL_HEADERS = {
    "referer": "https://cnvmp3.com/",
    "accept-encoding": "identity",
}

RETRY_STATUSES = frozenset((502, 503, 504, 520, 522, 524))

YT_RE = re.compile(
    r"(?:youtube\.com/(?:watch\?(?:.*&)?v=|shorts/|embed/|live/)|youtu\.be/)([a-zA-Z0-9_-]{11})"
)
ID_RE = re.compile(r"^[a-zA-Z0-9_-]{11}$")
UNSAFE_TITLE_RE = re.compile(r"[#?&|/<>:\"\\*]+")
SPACE_RE = re.compile(r"\s+")
SAFE_NAME_RE = re.compile(r"[^a-zA-Z0-9._\- ()]+")


class _NoCookies(DefaultCookiePolicy):
    def set_ok(self, cookie, request):
        return False

    def return_ok(self, cookie, request):
        return False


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


# Reusable stateless HTTP pool & worker threads (persist across warm instances)
SESSION = requests.Session()
SESSION.cookies.set_policy(_NoCookies())
_ADAPTER = HTTPAdapter(pool_connections=16, pool_maxsize=16)
SESSION.mount("https://", _ADAPTER)
SESSION.mount("http://", _ADAPTER)
SESSION.headers.update({"user-agent": UA})

EXECUTOR = ThreadPoolExecutor(max_workers=6)
META_CACHE = _TTLCache(maxsize=512, ttl=21600)   # 6 hours
RESULT_CACHE = _TTLCache(maxsize=256, ttl=900)   # 15 minutes


def parse_target(raw_url):
    raw_url = raw_url.strip()
    m = YT_RE.search(raw_url)
    if m:
        yt_id = m.group(1)
        return yt_id, f"https://www.youtube.com/watch?v={yt_id}", True
    if ID_RE.match(raw_url):
        return raw_url, f"https://www.youtube.com/watch?v={raw_url}", True
    return None, raw_url, False


def fallback_title(target_url, youtube_id):
    if youtube_id:
        return youtube_id
    host = (urlparse(target_url).hostname or "video").replace("www.", "").split(".")[0]
    return f"{host}_{int(time.time())}"


def sanitize_title_for_cnv(title, fallback):
    cleaned = SPACE_RE.sub(" ", UNSAFE_TITLE_RE.sub(" ", title)).strip()
    return cleaned[:100] or fallback


def sanitize_minecnv_url(target):
    if "file=" not in target:
        return target
    prefix, raw_file = target.split("file=", 1)
    encoded_file = quote(unquote(raw_file), safe="/")
    return f"{prefix}file={encoded_file}"


def post_cnv(endpoint, payload, timeout=20, retries=2):
    url = f"https://cnvmp3.com/{endpoint}"
    for attempt in range(retries + 1):
        try:
            r = SESSION.post(url, headers=HEADERS, json=payload, timeout=(4, timeout))
            if r.status_code in RETRY_STATUSES and attempt < retries:
                r.close()
                time.sleep(0.5)
                continue
            r.raise_for_status()
            return r.json()
        except requests.RequestException:
            if attempt < retries:
                time.sleep(0.5)
                continue
            raise


def is_download_valid(server_path):
    url = sanitize_minecnv_url(server_path)
    try:
        with SESSION.get(
            url,
            headers={**DL_HEADERS, "Range": "bytes=0-15"},
            stream=True,
            allow_redirects=False,
            timeout=(3, 6),
        ) as r:
            if r.status_code not in (200, 206):
                return False
            ct = (r.headers.get("Content-Type") or "").lower()
            if ct.startswith(("text/", "application/json")):
                return False
            if r.status_code == 206:
                _ = r.content  # Drain 16 bytes so the keep-alive socket returns to the pool
                cr = r.headers.get("Content-Range", "")
                if "/" in cr:
                    total = cr.rsplit("/", 1)[-1].strip()
                    if total.isdigit() and int(total) < 1024:
                        return False
            else:
                cl = r.headers.get("Content-Length")
                if cl and cl.isdigit() and int(cl) < 1024:
                    return False
            return True
    except requests.RequestException:
        return False


def check_cache_entry(youtube_id, format_value, quality):
    try:
        cached = post_cnv(
            "check_database.php",
            {
                "youtube_id": youtube_id,
                "quality": quality,
                "formatValue": format_value,
            },
            timeout=5,
            retries=0,
        )
        if isinstance(cached, dict) and cached.get("success") is True and "data" in cached:
            sp = cached["data"].get("server_path", "")
            if sp and is_download_valid(sp):
                return cached["data"]
    except requests.RequestException:
        pass
    return None


def fetch_yt_title(target_url, youtube_id, fallback):
    cached = META_CACHE.get(youtube_id)
    if cached is not None:
        return cached
    try:
        meta = post_cnv("get_video_data.php", {"url": target_url, "token": "1234"}, timeout=15, retries=1)
        if isinstance(meta, dict) and meta.get("success") and meta.get("title"):
            title = meta["title"]
            META_CACHE.set(youtube_id, title)
            return title
    except requests.RequestException:
        pass
    return fallback


def save_to_cnv_db(youtube_id, server_path, quality, title, format_value):
    try:
        post_cnv(
            "insert_to_database.php",
            {
                "youtube_id": youtube_id,
                "server_path": server_path,
                "quality": quality,
                "title": title,
                "formatValue": format_value,
            },
            timeout=4,
            retries=0,
        )
    except Exception:
        pass


def make_proxy_url(base, server_path):
    return f"{base}/proxy?target={quote(sanitize_minecnv_url(server_path), safe='')}"


@app.route("/")
def health():
    return jsonify({"status": "ok"})


@app.route("/proxy")
def proxy_file():
    target = request.args.get("target")
    if not target:
        return jsonify({"error": "Missing target"}), 400

    safe_target = sanitize_minecnv_url(target)
    parsed = urlparse(safe_target)
    host = (parsed.hostname or "").lower()
    if parsed.scheme not in ("http", "https") or not (host == "minecnv.com" or host.endswith(".minecnv.com")):
        return jsonify({"error": "Invalid host"}), 403

    r = None
    try:
        r = SESSION.get(
            safe_target,
            headers=DL_HEADERS,
            stream=True,
            allow_redirects=False,
            timeout=(4, 25),
        )

        if r.status_code != 200:
            status = r.status_code
            loc = r.headers.get("Location")
            r.close()
            return jsonify({"error": "Upstream rejected download", "status": status, "location": loc}), 502

        ct = (r.headers.get("Content-Type") or "").lower()
        cl = r.headers.get("Content-Length")
        if ct.startswith(("text/", "application/json")) or (cl and cl.isdigit() and int(cl) < 1024):
            preview = r.text[:300]
            r.close()
            return jsonify({
                "error": "Upstream returned an expired or invalid file",
                "content_type": ct,
                "upstream_body": preview,
            }), 502

        raw_name = unquote(target.split("file=", 1)[1]).lstrip("/") if "file=" in target else "download.mp4"
        safe_name = SAFE_NAME_RE.sub("_", raw_name).strip() or "download.mp4"

        out_headers = {
            "Content-Type": r.headers.get("Content-Type", "application/octet-stream"),
            "Content-Disposition": f'attachment; filename="{safe_name}"',
            "Cache-Control": "private, max-age=1800",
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
    format_value = 1 if fmt == "mp3" else 0
    qualities = (0, 320, 128) if format_value == 1 else (1080, 720)
    current_step = "init"

    try:
        # 1. Fast in-memory hit for recently verified conversions
        if is_youtube:
            mem_hit = RESULT_CACHE.get((youtube_id, format_value))
            if mem_hit is not None:
                data = {**mem_hit, "proxy_url": make_proxy_url(base, mem_hit["server_path"])}
                resp = jsonify({"success": True, "cached": True, "data": data})
                resp.headers["Cache-Control"] = "public, s-maxage=300, stale-while-revalidate=600"
                return resp

        fb_title = fallback_title(target_url, youtube_id)
        meta_fut = None

        # 2. Check all qualities in CnvMP3 DB concurrently while pre-fetching title
        if is_youtube:
            current_step = "check_database.php"
            if META_CACHE.get(youtube_id) is None:
                meta_fut = EXECUTOR.submit(fetch_yt_title, target_url, youtube_id, fb_title)

            cache_futs = [
                EXECUTOR.submit(check_cache_entry, youtube_id, format_value, q)
                for q in qualities
            ]
            for fut in cache_futs:
                hit = fut.result()
                if hit is not None:
                    RESULT_CACHE.set((youtube_id, format_value), hit)
                    data = {**hit, "proxy_url": make_proxy_url(base, hit["server_path"])}
                    resp = jsonify({"success": True, "cached": True, "data": data})
                    resp.headers["Cache-Control"] = "public, s-maxage=300, stale-while-revalidate=600"
                    return resp

        # 3. Resolve title (already fetched in parallel for YouTube)
        if is_youtube:
            title = META_CACHE.get(youtube_id)
            if title is None:
                title = meta_fut.result() if meta_fut is not None else fb_title
        else:
            title = fb_title

        cnv_title = sanitize_title_for_cnv(title, fb_title)

        # 4. Convert video
        current_step = "download_video_ucep.php"
        dl_link = None
        used_q = qualities[0]
        last_res = {}

        for q in qualities:
            last_res = post_cnv(
                "download_video_ucep.php",
                {
                    "url": target_url,
                    "quality": q,
                    "title": cnv_title,
                    "formatValue": format_value,
                },
                timeout=60,
                retries=2,
            )
            if isinstance(last_res, dict) and last_res.get("success") is True and last_res.get("download_link"):
                dl_link = last_res["download_link"]
                used_q = q
                break
            if isinstance(last_res, dict) and last_res.get("errorType") == 4:
                break

        if not dl_link:
            return jsonify({"success": False, "step": current_step, "error": "Conversion failed", "details": last_res}), 502

        result_data = {
            "title": title,
            "server_path": dl_link,
            "quality": str(used_q),
            "youtube_id": youtube_id,
        }

        if is_youtube:
            RESULT_CACHE.set((youtube_id, format_value), result_data)
            EXECUTOR.submit(save_to_cnv_db, youtube_id, dl_link, used_q, cnv_title, format_value)

        resp = jsonify({
            "success": True,
            "cached": False,
            "data": {**result_data, "proxy_url": make_proxy_url(base, dl_link)},
        })
        resp.headers["Cache-Control"] = "public, s-maxage=300, stale-while-revalidate=600"
        return resp
    except Exception as e:
        return jsonify({"success": False, "step": current_step, "error": str(e)}), 502


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False, threaded=True)
