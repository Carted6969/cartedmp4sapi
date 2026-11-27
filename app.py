import re
import time
from urllib.parse import quote, unquote, urlparse
from flask import Flask, request, jsonify, Response, stream_with_context
from werkzeug.middleware.proxy_fix import ProxyFix
import requests

app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)

HEADERS = {
    "accept": "*/*",
    "content-type": "application/json",
    "origin": "https://cnvmp3.com",
    "referer": "https://cnvmp3.com/v55",
    "user-agent": "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/154.0.0.0 Mobile Safari/537.36",
}

DL_HEADERS = {
    "referer": "https://cnvmp3.com/",
    "user-agent": HEADERS["user-agent"],
}

YT_RE = re.compile(
    r"(?:youtube\.com/(?:watch\?(?:.*&)?v=|shorts/|embed/|live/)|youtu\.be/)([a-zA-Z0-9_-]{11})"
)
ID_RE = re.compile(r"^[a-zA-Z0-9_-]{11}$")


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


def post_cnv(session, endpoint, payload, timeout=20, retries=2):
    for attempt in range(retries + 1):
        try:
            r = session.post(
                f"https://cnvmp3.com/{endpoint}",
                headers=HEADERS,
                json=payload,
                timeout=(5, timeout),
            )
            if r.status_code in (502, 503, 504, 520, 522, 524) and attempt < retries:
                time.sleep(1)
                continue
            r.raise_for_status()
            return r.json()
        except requests.RequestException:
            if attempt < retries:
                time.sleep(1)
                continue
            raise


def make_proxy_url(server_path):
    base = request.host_url.rstrip("/")
    return f"{base}/proxy?target={quote(server_path, safe='')}"


@app.route("/")
def health():
    return jsonify({"status": "ok"})


@app.route("/proxy")
def proxy_file():
    target = request.args.get("target")
    if not target:
        return jsonify({"error": "Missing target"}), 400

    host = (urlparse(target).hostname or "").lower()
    if not (host == "minecnv.com" or host.endswith(".minecnv.com")):
        return jsonify({"error": "Invalid host"}), 403

    r = requests.get(target, headers=DL_HEADERS, stream=True, allow_redirects=False, timeout=(5, 30))

    if r.status_code != 200:
        r.close()
        return jsonify({
            "error": "Upstream rejected download",
            "status": r.status_code,
            "location": r.headers.get("Location"),
        }), 502

    raw_name = unquote(target.split("file=")[-1]).lstrip("/") or "download.mp4"
    safe_name = re.sub(r"[^a-zA-Z0-9._\- ()]", "_", raw_name).strip() or "download.mp4"

    out_headers = {
        "Content-Type": r.headers.get("Content-Type", "application/octet-stream"),
        "Content-Disposition": f'attachment; filename="{safe_name}"',
    }
    if "Content-Length" in r.headers:
        out_headers["Content-Length"] = r.headers["Content-Length"]

    def generate():
        try:
            for chunk in r.iter_content(chunk_size=65536):
                if chunk:
                    yield chunk
        finally:
            r.close()

    return Response(stream_with_context(generate()), headers=out_headers)


@app.route("/download")
def get_video():
    raw_url = request.args.get("url") or request.args.get("youtube_id")
    if not raw_url:
        return jsonify({"success": False, "error": "Missing url"}), 400

    youtube_id, target_url, is_youtube = parse_target(raw_url)
    fmt = request.args.get("format", "mp4").lower().strip()
    format_value = 1 if fmt == "mp3" else 0
    qualities = [0, 320, 128] if format_value == 1 else [1080, 720]
    session = requests.Session()
    current_step = "init"

    try:
        # 1. Check cache (YouTube only, fail-fast)
        if is_youtube:
            current_step = "check_database.php"
            try:
                for q in qualities:
                    cached = post_cnv(session, "check_database.php", {
                        "youtube_id": youtube_id,
                        "quality": q,
                        "formatValue": format_value,
                    }, timeout=6, retries=0)
                    if isinstance(cached, dict) and cached.get("success") is True and "data" in cached:
                        sp = cached["data"].get("server_path", "")
                        cached["data"]["proxy_url"] = make_proxy_url(sp)
                        cached["cached"] = True
                        return jsonify(cached)
            except requests.RequestException:
                pass

        # 2. Fetch title (YouTube only; fall back gracefully if it fails)
        title = fallback_title(target_url, youtube_id)
        if is_youtube:
            current_step = "get_video_data.php"
            try:
                meta = post_cnv(session, "get_video_data.php", {"url": target_url, "token": "1234"}, timeout=20, retries=1)
                if isinstance(meta, dict) and meta.get("success") and meta.get("title"):
                    title = meta["title"]
            except requests.RequestException:
                pass

        # 3. Convert video
        current_step = "download_video_ucep.php"
        dl_link = None
        used_q = qualities[0]
        last_res = {}

        for q in qualities:
            last_res = post_cnv(session, "download_video_ucep.php", {
                "url": target_url,
                "quality": q,
                "title": title,
                "formatValue": format_value,
            }, timeout=60, retries=2)
            if isinstance(last_res, dict) and last_res.get("success") is True and last_res.get("download_link"):
                dl_link = last_res["download_link"]
                used_q = q
                break

        if not dl_link:
            return jsonify({"success": False, "step": current_step, "error": "Conversion failed", "details": last_res}), 502

        # 4. Save to CnvMP3 cache (YouTube only, non-blocking)
        if is_youtube:
            try:
                post_cnv(session, "insert_to_database.php", {
                    "youtube_id": youtube_id,
                    "server_path": dl_link,
                    "quality": used_q,
                    "title": title,
                    "formatValue": format_value,
                }, timeout=8, retries=0)
            except Exception:
                pass

        return jsonify({
            "success": True,
            "cached": False,
            "data": {
                "title": title,
                "server_path": dl_link,
                "proxy_url": make_proxy_url(dl_link),
                "quality": str(used_q),
                "youtube_id": youtube_id,
            },
        })
    except Exception as e:
        return jsonify({"success": False, "step": current_step, "error": str(e)}), 502


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False, threaded=True)
