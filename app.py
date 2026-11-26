import re
from urllib.parse import quote, urlparse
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


def extract_id(val):
    m = re.search(r"(?:v=|youtu\.be/|shorts/|embed/)([a-zA-Z0-9_-]{11})", val)
    return m.group(1) if m else val.strip()


def post_cnv(session, endpoint, payload, timeout=20):
    r = session.post(f"https://cnvmp3.com/{endpoint}", headers=HEADERS, json=payload, timeout=timeout)
    r.raise_for_status()
    return r.json()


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

    r = requests.get(target, headers=DL_HEADERS, stream=True, allow_redirects=False, timeout=30)

    if r.status_code != 200:
        r.close()
        return jsonify({
            "error": "Upstream rejected download",
            "status": r.status_code,
            "location": r.headers.get("Location"),
        }), 502

    raw_name = target.split("file=")[-1].lstrip("/") or "download.mp4"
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

    youtube_id = extract_id(raw_url)
    yt_url = f"https://www.youtube.com/watch?v={youtube_id}"
    fmt = request.args.get("format", "mp4").lower().strip()
    format_value = 1 if fmt == "mp3" else 0
    qualities = [0, 320, 128] if format_value == 1 else [1080, 720]
    session = requests.Session()

    try:
        for q in qualities:
            cached = post_cnv(session, "check_database.php", {
                "youtube_id": youtube_id,
                "quality": q,
                "formatValue": format_value,
            })
            if isinstance(cached, dict) and cached.get("success") is True and "data" in cached:
                sp = cached["data"].get("server_path", "")
                cached["data"]["proxy_url"] = make_proxy_url(sp)
                cached["cached"] = True
                return jsonify(cached)

        meta = post_cnv(session, "get_video_data.php", {"url": yt_url, "token": "1234"})
        if not isinstance(meta, dict) or not meta.get("success"):
            return jsonify({"success": False, "error": "Metadata failed", "details": meta}), 502

        title = meta.get("title", youtube_id)
        dl_link = None
        used_q = qualities[0]
        last_res = {}

        for q in qualities:
            last_res = post_cnv(session, "download_video_ucep.php", {
                "url": yt_url,
                "quality": q,
                "title": title,
                "formatValue": format_value,
            }, timeout=60)
            if isinstance(last_res, dict) and last_res.get("success") is True and last_res.get("download_link"):
                dl_link = last_res["download_link"]
                used_q = q
                break

        if not dl_link:
            return jsonify({"success": False, "error": "Conversion failed", "details": last_res}), 502

        try:
            post_cnv(session, "insert_to_database.php", {
                "youtube_id": youtube_id,
                "server_path": dl_link,
                "quality": used_q,
                "title": title,
                "formatValue": format_value,
            }, timeout=10)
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
        return jsonify({"success": False, "error": str(e)}), 502


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False, threaded=True)
