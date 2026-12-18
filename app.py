import os
import re
import time
import uuid
import asyncio
from urllib.parse import quote
from aiohttp import web
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import FileReferenceExpiredError
from telethon.tl.types import DocumentAttributeFilename, DocumentAttributeVideo

API_ID = int(os.environ.get("API_ID", "0").strip() or "0")
API_HASH = os.environ.get("API_HASH", "").strip()
SESSION_STRING = os.environ.get("SESSION_STRING", "").strip()
ACCESS_PIN = os.environ.get("ACCESS_PIN", "1234").strip()
PORT = int(os.environ.get("PORT", "8080").strip() or "8080")

# Speed & Bandwidth Tuning
CHUNK_SIZE = 524288  # 512 KB (fast MTProto aligned chunk)
RANGE_WINDOW = 4 * 1024 * 1024  # 4 MB max per 206 response (saves wasted buffer)
PREFETCH_CHUNKS = 2  # Background prefetch for smoother playback
IDLE_DISCONNECT_SEC = 600  # Disconnect Telegram after 10 min inactivity
MAX_STORED_LINKS = 2000
MAX_CONCURRENT_STREAMS = int(os.environ.get("MAX_CONCURRENT_STREAMS", "3").strip() or "3")
MAX_STREAMS_PER_IP = int(os.environ.get("MAX_STREAMS_PER_IP", "2").strip() or "2")

BOT_UA_KEYWORDS = (
    "bot", "crawler", "spider", "whatsapp", "telegram",
    "facebookexternalhit", "facebot", "twitterbot", "discordbot",
    "slackbot", "preview", "curl", "wget", "python-requests", "httpclient",
)

VIDEOS = {}
STATS = {
    "started_at": time.time(),
    "total_bytes": 0,
    "blocked_bots": 0,
}

client = None
connect_lock = asyncio.Lock()
stream_lock = asyncio.Lock()
last_activity = time.time()
last_dialogs_sync = 0.0
active_streams = 0
active_by_ip = {}


def get_client_ip(request: web.Request) -> str:
    xff = request.headers.get("X-Forwarded-For", "")
    if xff:
        return xff.split(",")[0].strip()
    return request.remote or "unknown"


def is_bot_request(request: web.Request) -> bool:
    ua = (request.headers.get("User-Agent") or "").lower()
    if not ua:
        return True
    return any(k in ua for k in BOT_UA_KEYWORDS)


def check_pin(pin: str) -> bool:
    if not ACCESS_PIN:
        return True
    return (pin or "").strip() == ACCESS_PIN


def cleanup_expired():
    now = time.time()
    expired = [k for k, v in VIDEOS.items() if now >= v["expires_at"]]
    for k in expired:
        VIDEOS.pop(k, None)


def parse_tg_link(link: str):
    clean = link.strip().split("?")[0].rstrip("/")
    m = re.search(r"t\.me/c/(\d+)/\d+/(\d+)$", clean)
    if m:
        return int("-100" + m.group(1)), int(m.group(2))
    m = re.search(r"t\.me/c/(\d+)/(\d+)$", clean)
    if m:
        return int("-100" + m.group(1)), int(m.group(2))
    m = re.search(r"t\.me/([A-Za-z0-9_]+)/\d+/(\d+)$", clean)
    if m and m.group(1).lower() != "c":
        return m.group(1), int(m.group(2))
    m = re.search(r"t\.me/([A-Za-z0-9_]+)/(\d+)$", clean)
    if m and m.group(1).lower() != "c":
        return m.group(1), int(m.group(2))
    return None, None


async def ensure_connected():
    global last_activity
    last_activity = time.time()
    if client.is_connected():
        return
    async with connect_lock:
        if not client.is_connected():
            await client.connect()
            if not await client.is_user_authorized():
                raise RuntimeError("SESSION_STRING invalid ya expire hai.")
            print("[TG] Connected to Telegram")


async def idle_watcher():
    while True:
        await asyncio.sleep(60)
        cleanup_expired()
        if (
            active_streams == 0
            and client is not None
            and client.is_connected()
            and (time.time() - last_activity > IDLE_DISCONNECT_SEC)
        ):
            async with connect_lock:
                if active_streams == 0 and client.is_connected():
                    try:
                        await client.disconnect()
                        print("[TG] Idle disconnect (saving Railway credits)")
                    except Exception:
                        pass


async def fetch_message(chat_id, msg_id):
    global last_dialogs_sync
    await ensure_connected()
    try:
        return await client.get_messages(chat_id, ids=msg_id)
    except ValueError:
        if time.time() - last_dialogs_sync > 300:
            await client.get_dialogs(limit=None)
            last_dialogs_sync = time.time()
            return await client.get_messages(chat_id, ids=msg_id)
        raise


def get_file_meta(msg):
    doc = msg.document
    file_size = doc.size
    mime_type = doc.mime_type or "video/mp4"
    file_name = "video_stream.mp4"

    for attr in doc.attributes:
        if isinstance(attr, DocumentAttributeFilename) and attr.file_name:
            file_name = attr.file_name
        elif isinstance(attr, DocumentAttributeVideo) and mime_type == "application/octet-stream":
            mime_type = "video/mp4"

    lower_name = file_name.lower()
    if mime_type == "application/octet-stream":
        if lower_name.endswith(".mkv"):
            mime_type = "video/x-matroska"
        elif lower_name.endswith(".webm"):
            mime_type = "video/webm"
        else:
            mime_type = "video/mp4"

    return file_size, mime_type, file_name


def serialize_link(vid_id: str, item: dict) -> dict:
    rem = max(0, int(item["expires_at"] - time.time()))
    return {
        "id": vid_id,
        "name": item["name"],
        "size_mb": round(item["size"] / (1024 * 1024), 2),
        "mime": item["mime"],
        "stream_url": f"/stream/{vid_id}",
        "expires_in_sec": rem,
        "expiry_mins": item["expiry_mins"],
        "used_mb": round(item["bytes_sent"] / (1024 * 1024), 2),
        "hits": item["hits"],
    }


async def health_check(request):
    return web.Response(text="OK", headers={"X-Robots-Tag": "noindex, nofollow"})


async def api_load_video(request):
    global last_activity
    cleanup_expired()
    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid JSON request."}, status=400)

    if not check_pin(body.get("pin")):
        return web.json_response({"ok": False, "error": "Galat PIN. Sahi Access PIN dalein."}, status=401)

    link = (body.get("link") or "").strip()
    chat_id, msg_id = parse_tg_link(link)
    if not chat_id:
        return web.json_response(
            {"ok": False, "error": "Link galat hai. Format: https://t.me/c/123456789/45"},
            status=400,
        )

    try:
        expiry_mins = int(body.get("expiry_mins", 60))
    except (TypeError, ValueError):
        expiry_mins = 60
    expiry_mins = max(5, min(1440, expiry_mins))  # 5 min to 24 hr

    last_activity = time.time()
    try:
        msg = await fetch_message(chat_id, msg_id)
    except Exception as e:
        return web.json_response(
            {"ok": False, "error": f"Channel access nahi mila (pehle join karein): {e}"},
            status=400,
        )

    if not msg or not msg.document:
        return web.json_response(
            {"ok": False, "error": "Is message mein koi video ya file nahi hai."},
            status=404,
        )

    file_size, mime_type, file_name = get_file_meta(msg)
    vid_id = uuid.uuid4().hex[:12]
    now = time.time()

    if len(VIDEOS) >= MAX_STORED_LINKS:
        VIDEOS.pop(next(iter(VIDEOS)))

    VIDEOS[vid_id] = {
        "chat_id": chat_id,
        "msg_id": msg_id,
        "msg": msg,
        "fetched_at": now,
        "created_at": now,
        "expires_at": now + (expiry_mins * 60),
        "expiry_mins": expiry_mins,
        "name": file_name,
        "size": file_size,
        "mime": mime_type,
        "bytes_sent": 0,
        "hits": 0,
    }

    return web.json_response({"ok": True, "item": serialize_link(vid_id, VIDEOS[vid_id])})


async def api_list_links(request):
    cleanup_expired()
    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid request."}, status=400)

    if not check_pin(body.get("pin")):
        return web.json_response({"ok": False, "error": "Galat PIN."}, status=401)

    items = [serialize_link(vid_id, item) for vid_id, item in reversed(list(VIDEOS.items()))]
    return web.json_response({"ok": True, "items": items})


async def api_revoke_link(request):
    cleanup_expired()
    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid request."}, status=400)

    if not check_pin(body.get("pin")):
        return web.json_response({"ok": False, "error": "Galat PIN."}, status=401)

    target = (body.get("id") or "").strip()
    if target == "all":
        count = len(VIDEOS)
        VIDEOS.clear()
        return web.json_response({"ok": True, "removed": count})

    removed = 1 if VIDEOS.pop(target, None) is not None else 0
    return web.json_response({"ok": True, "removed": removed})


async def api_stats(request):
    cleanup_expired()
    try:
        body = await request.json()
    except Exception:
        return web.json_response({"ok": False, "error": "Invalid request."}, status=400)

    if not check_pin(body.get("pin")):
        return web.json_response({"ok": False, "error": "Galat PIN."}, status=401)

    return web.json_response({
        "ok": True,
        "stats": {
            "total_mb": round(STATS["total_bytes"] / (1024 * 1024), 2),
            "active_links": len(VIDEOS),
            "active_streams": active_streams,
            "max_streams": MAX_CONCURRENT_STREAMS,
            "max_per_ip": MAX_STREAMS_PER_IP,
            "blocked_bots": STATS["blocked_bots"],
            "tg_connected": bool(client and client.is_connected()),
            "uptime_sec": int(time.time() - STATS["started_at"]),
        },
    })


async def stream_handler(request):
    global active_streams, last_activity

    if is_bot_request(request):
        STATS["blocked_bots"] += 1
        return web.Response(status=403, text="Forbidden")

    cleanup_expired()
    vid_id = request.match_info.get("vid_id")
    item = VIDEOS.get(vid_id)
    if not item or time.time() >= item["expires_at"]:
        VIDEOS.pop(vid_id, None)
        return web.Response(status=410, text="Link expire ya revoke ho chuka hai.")

    ip = get_client_ip(request)
    is_head = request.method == "HEAD"
    slot_acquired = False

    if not is_head:
        async with stream_lock:
            if active_streams >= MAX_CONCURRENT_STREAMS:
                return web.Response(status=429, text="Server busy hai (max stream limit). Thodi der baad try karein.")
            if active_by_ip.get(ip, 0) >= MAX_STREAMS_PER_IP:
                return web.Response(status=429, text="Ek saath zyada connections blocked hain (IDM band karein).")
            active_streams += 1
            active_by_ip[ip] = active_by_ip.get(ip, 0) + 1
            slot_acquired = True
            last_activity = time.time()

    try:
        if time.time() - item["fetched_at"] > 900:
            try:
                refreshed = await fetch_message(item["chat_id"], item["msg_id"])
                if refreshed and refreshed.document:
                    item["msg"] = refreshed
                    item["fetched_at"] = time.time()
            except Exception:
                pass

        file_size, mime_type, file_name = get_file_meta(item["msg"])
        range_header = request.headers.get("Range")

        start = 0
        end = file_size - 1
        is_range = False

        if range_header:
            m = re.match(r"bytes=(\d*)-(\d*)", range_header.strip())
            if m:
                is_range = True
                s_str, e_str = m.groups()
                if s_str and e_str:
                    start, end = int(s_str), int(e_str)
                elif s_str:
                    start = int(s_str)
                    end = start + RANGE_WINDOW - 1
                elif e_str:
                    suffix = int(e_str)
                    start = max(0, file_size - suffix)
                    end = file_size - 1

            # Cap 206 range window so browsers don't waste bandwidth pre-buffering
            end = min(end, start + RANGE_WINDOW - 1, file_size - 1)

        if start < 0 or start >= file_size or start > end:
            return web.Response(status=416, headers={"Content-Range": f"bytes */{file_size}"})

        content_length = end - start + 1
        status_code = 206 if is_range else 200

        safe_ascii = re.sub(r"[^A-Za-z0-9._ -]", "_", file_name).strip() or "video.mp4"
        encoded_name = quote(file_name)

        headers = {
            "Content-Type": mime_type,
            "Accept-Ranges": "bytes",
            "Content-Length": str(content_length),
            "Content-Disposition": f'inline; filename="{safe_ascii}"; filename*=UTF-8\'\'{encoded_name}',
            "Cache-Control": "private, no-store",
            "X-Robots-Tag": "noindex, nofollow",
        }
        if is_range:
            headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"

        resp = web.StreamResponse(status=status_code, headers=headers)
        await resp.prepare(request)

        if is_head:
            return resp

        if start == 0:
            item["hits"] += 1

        await ensure_connected()
        aligned_offset = (start // CHUNK_SIZE) * CHUNK_SIZE
        initial_skip = start - aligned_offset
        bytes_sent = 0

        for attempt in range(2):
            queue = asyncio.Queue(maxsize=PREFETCH_CHUNKS)
            stop_event = asyncio.Event()
            need_bytes = initial_skip + content_length
            cur_skip = initial_skip

            async def producer():
                produced = 0
                try:
                    doc = item["msg"].document
                    async for chunk in client.iter_download(
                        doc,
                        offset=aligned_offset,
                        request_size=CHUNK_SIZE,
                        file_size=file_size,
                    ):
                        if stop_event.is_set() or time.time() >= item["expires_at"]:
                            break
                        await queue.put(("data", chunk))
                        produced += len(chunk)
                        if produced >= need_bytes:
                            break
                    await queue.put(("eof", None))
                except FileReferenceExpiredError as exc:
                    await queue.put(("expired", exc))
                except asyncio.CancelledError:
                    pass
                except Exception as exc:
                    await queue.put(("err", exc))

            prod_task = asyncio.create_task(producer())
            retry_needed = False

            try:
                while True:
                    kind, payload = await queue.get()
                    if kind == "eof":
                        break
                    if kind == "expired":
                        if attempt == 0 and bytes_sent == 0:
                            retry_needed = True
                        break
                    if kind == "err":
                        print(f"[STREAM ERR] {payload}")
                        break

                    if time.time() >= item["expires_at"] or vid_id not in VIDEOS:
                        break

                    chunk = payload
                    if cur_skip > 0:
                        if len(chunk) <= cur_skip:
                            cur_skip -= len(chunk)
                            continue
                        chunk = chunk[cur_skip:]
                        cur_skip = 0

                    remaining = content_length - bytes_sent
                    if remaining <= 0:
                        break
                    if len(chunk) > remaining:
                        chunk = chunk[:remaining]

                    await resp.write(chunk)
                    clen = len(chunk)
                    bytes_sent += clen
                    item["bytes_sent"] += clen
                    STATS["total_bytes"] += clen
                    last_activity = time.time()

                    if bytes_sent >= content_length:
                        break
            except (asyncio.CancelledError, ConnectionResetError, BrokenPipeError, OSError):
                break
            finally:
                stop_event.set()
                prod_task.cancel()
                await asyncio.gather(prod_task, return_exceptions=True)

            if retry_needed:
                refreshed = await fetch_message(item["chat_id"], item["msg_id"])
                if refreshed and refreshed.document:
                    item["msg"] = refreshed
                    item["fetched_at"] = time.time()
                    continue
            break

        try:
            await resp.write_eof()
        except Exception:
            pass
        return resp
    finally:
        if slot_acquired:
            async with stream_lock:
                active_streams = max(0, active_streams - 1)
                rem_ip = active_by_ip.get(ip, 1) - 1
                if rem_ip <= 0:
                    active_by_ip.pop(ip, None)
                else:
                    active_by_ip[ip] = rem_ip
                last_activity = time.time()


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no">
<meta name="robots" content="noindex, nofollow">
<meta name="theme-color" content="#050507">
<title>TG Stream</title>
<style>
  :root {
    --bg: #050507;
    --glass: rgba(255, 255, 255, 0.048);
    --glass-strong: rgba(20, 20, 26, 0.78);
    --glass-hover: rgba(255, 255, 255, 0.085);
    --border: rgba(255, 255, 255, 0.1);
    --border-soft: rgba(255, 255, 255, 0.06);
    --text: #f5f5f7;
    --muted: #8e8e93;
    --accent: #0a84ff;
    --accent-soft: rgba(10, 132, 255, 0.18);
    --green: #30d158;
    --green-soft: rgba(48, 209, 88, 0.16);
    --red: #ff453a;
    --red-soft: rgba(255, 69, 58, 0.15);
  }
  * { box-sizing: border-box; margin: 0; padding: 0; -webkit-tap-highlight-color: transparent; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Display", "Segoe UI", Roboto, sans-serif;
    background: var(--bg);
    color: var(--text);
    min-height: 100vh;
    padding-bottom: 100px;
    overflow-x: hidden;
  }
  body::before {
    content: "";
    position: fixed;
    inset: 0;
    z-index: -1;
    background:
      radial-gradient(600px 400px at 10% -5%, rgba(10, 132, 255, 0.16), transparent 65%),
      radial-gradient(500px 380px at 95% 15%, rgba(94, 92, 230, 0.12), transparent 65%),
      radial-gradient(520px 420px at 50% 100%, rgba(48, 209, 88, 0.07), transparent 65%);
    pointer-events: none;
  }

  /* Sharp-edged top-mounted player */
  .player-dock {
    display: none;
    position: sticky;
    top: 0;
    z-index: 40;
    width: 100%;
    background: #000;
    border-bottom: 1px solid var(--border);
  }
  .player-dock.open { display: block; }
  .player-stage {
    width: 100%;
    max-width: 760px;
    margin: 0 auto;
    aspect-ratio: 16 / 9;
    background: #000;
    position: relative;
  }
  .player-stage video {
    width: 100%;
    height: 100%;
    display: block;
    background: #000;
    object-fit: contain;
    border-radius: 0;
  }
  .player-bar {
    background: rgba(12, 12, 16, 0.88);
    backdrop-filter: blur(20px);
    -webkit-backdrop-filter: blur(20px);
    padding: 10px 14px 12px;
  }
  .player-bar-inner { max-width: 720px; margin: 0 auto; }
  .p-head { display: flex; justify-content: space-between; align-items: flex-start; gap: 10px; margin-bottom: 8px; }
  .p-title { font-size: 13px; font-weight: 600; line-height: 1.3; word-break: break-word; }
  .p-sub { font-size: 11px; color: var(--muted); margin-top: 2px; display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }
  .p-pill {
    font-size: 10px;
    font-weight: 600;
    padding: 2px 7px;
    border-radius: 999px;
    background: var(--accent-soft);
    color: #5ac8fa;
    border: 1px solid rgba(90, 200, 250, 0.25);
  }
  .icon-btn {
    width: 32px;
    height: 32px;
    border-radius: 10px;
    border: 1px solid var(--border);
    background: var(--glass);
    color: var(--text);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    cursor: pointer;
    flex-shrink: 0;
  }
  .icon-btn:active { transform: scale(0.94); }
  .p-controls {
    display: flex;
    gap: 6px;
    overflow-x: auto;
    scrollbar-width: none;
    padding-bottom: 2px;
  }
  .p-controls::-webkit-scrollbar { display: none; }
  .chip {
    border: 1px solid var(--border-soft);
    background: var(--glass);
    color: #d1d1d6;
    font-size: 11px;
    font-weight: 600;
    padding: 6px 10px;
    border-radius: 9px;
    cursor: pointer;
    white-space: nowrap;
    text-decoration: none;
    display: inline-flex;
    align-items: center;
    gap: 5px;
    transition: background 0.15s, border-color 0.15s, color 0.15s;
  }
  .chip.active {
    background: var(--accent);
    border-color: var(--accent);
    color: #fff;
  }
  .chip.green { background: var(--green-soft); border-color: rgba(48, 209, 88, 0.35); color: var(--green); }

  /* Layout */
  .wrap { max-width: 720px; margin: 0 auto; padding: 18px 14px 0; }
  .topbar { display: flex; justify-content: space-between; align-items: center; margin-bottom: 16px; }
  .brand { display: flex; align-items: center; gap: 10px; }
  .brand-mark {
    width: 34px;
    height: 34px;
    border-radius: 11px;
    background: linear-gradient(145deg, rgba(10,132,255,0.9), rgba(94,92,230,0.85));
    box-shadow: 0 6px 18px rgba(10, 132, 255, 0.35), inset 0 1px 0 rgba(255,255,255,0.35);
    display: flex;
    align-items: center;
    justify-content: center;
  }
  .brand h1 { font-size: 17px; font-weight: 700; letter-spacing: -0.2px; }
  .brand span { display: block; font-size: 11px; color: var(--muted); font-weight: 500; }
  .status-dot {
    font-size: 11px;
    font-weight: 600;
    color: var(--green);
    background: var(--green-soft);
    border: 1px solid rgba(48, 209, 88, 0.28);
    padding: 5px 10px;
    border-radius: 999px;
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }
  .status-dot::before {
    content: "";
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: var(--green);
  }

  /* Liquid Glass Card */
  .card {
    background: var(--glass);
    backdrop-filter: blur(22px) saturate(160%);
    -webkit-backdrop-filter: blur(22px) saturate(160%);
    border: 1px solid var(--border);
    box-shadow: 0 14px 36px rgba(0, 0, 0, 0.42), inset 0 1px 0 rgba(255, 255, 255, 0.08);
    border-radius: 18px;
    padding: 16px;
    margin-bottom: 14px;
  }
  .label {
    font-size: 11px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.6px;
    color: var(--muted);
    margin-bottom: 8px;
    display: flex;
    justify-content: space-between;
  }
  .field {
    width: 100%;
    background: rgba(10, 10, 14, 0.65);
    border: 1px solid var(--border);
    color: var(--text);
    padding: 13px 14px;
    border-radius: 12px;
    font-size: 14px;
    outline: none;
    transition: border-color 0.15s;
    margin-bottom: 14px;
  }
  .field:focus { border-color: var(--accent); }
  .field::placeholder { color: #636366; }

  .exp-grid {
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 7px;
    margin-bottom: 16px;
  }
  @media (min-width: 520px) { .exp-grid { grid-template-columns: repeat(7, 1fr); } }
  .exp-btn {
    background: rgba(10, 10, 14, 0.55);
    border: 1px solid var(--border-soft);
    color: #c7c7cc;
    padding: 9px 4px;
    border-radius: 11px;
    font-size: 12px;
    font-weight: 600;
    cursor: pointer;
    transition: all 0.15s;
  }
  .exp-btn.active {
    background: var(--accent-soft);
    border-color: var(--accent);
    color: #fff;
  }

  .primary-btn {
    width: 100%;
    border: none;
    border-radius: 13px;
    padding: 13px 16px;
    font-size: 14px;
    font-weight: 600;
    color: #fff;
    background: linear-gradient(135deg, #0a84ff, #3b6cff);
    box-shadow: 0 8px 22px rgba(10, 132, 255, 0.34), inset 0 1px 0 rgba(255, 255, 255, 0.25);
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 8px;
    transition: opacity 0.15s, transform 0.12s;
  }
  .primary-btn:active { transform: scale(0.985); }
  .primary-btn:disabled { opacity: 0.55; cursor: not-allowed; }

  .msg { margin-top: 11px; font-size: 12.5px; color: var(--muted); min-height: 17px; }
  .msg.err { color: var(--red); }
  .msg.ok { color: var(--green); }

  /* Quick Result Card */
  .quick-box { display: none; }
  .quick-box.show { display: block; }
  .quick-actions { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; margin-top: 12px; }
  .act-btn {
    background: rgba(255, 255, 255, 0.06);
    border: 1px solid var(--border);
    color: var(--text);
    text-decoration: none;
    text-align: center;
    padding: 11px 10px;
    border-radius: 12px;
    font-size: 12.5px;
    font-weight: 600;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 6px;
  }
  .act-btn.full { grid-column: 1 / -1; background: var(--green-soft); border-color: rgba(48, 209, 88, 0.32); color: var(--green); }
  .act-btn.danger { background: var(--red-soft); border-color: rgba(255, 69, 58, 0.3); color: var(--red); }

  /* Links List */
  .link-item {
    background: rgba(12, 12, 16, 0.58);
    border: 1px solid var(--border-soft);
    border-radius: 14px;
    padding: 13px;
    margin-bottom: 10px;
  }
  .link-item:last-child { margin-bottom: 0; }
  .li-top { display: flex; justify-content: space-between; gap: 10px; align-items: flex-start; }
  .li-name { font-size: 13.5px; font-weight: 600; word-break: break-word; line-height: 1.3; }
  .li-timer {
    font-size: 11px;
    font-weight: 600;
    color: #5ac8fa;
    background: rgba(90, 200, 250, 0.14);
    border: 1px solid rgba(90, 200, 250, 0.25);
    padding: 3px 8px;
    border-radius: 999px;
    white-space: nowrap;
  }
  .li-meta { font-size: 11.5px; color: var(--muted); margin: 6px 0 10px; }
  .li-btns { display: grid; grid-template-columns: 1fr 1fr auto; gap: 7px; }
  .sm-btn {
    border: 1px solid var(--border);
    background: var(--glass);
    color: var(--text);
    padding: 8px 10px;
    border-radius: 10px;
    font-size: 12px;
    font-weight: 600;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 5px;
  }
  .sm-btn.del { color: var(--red); border-color: rgba(255, 69, 58, 0.28); background: var(--red-soft); padding: 8px 11px; }
  .empty { text-align: center; padding: 28px 12px; color: var(--muted); font-size: 13px; }

  /* Stats Grid */
  .stat-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 10px; margin-bottom: 14px; }
  .stat-tile {
    background: rgba(12, 12, 16, 0.58);
    border: 1px solid var(--border-soft);
    border-radius: 14px;
    padding: 14px;
  }
  .st-val { font-size: 20px; font-weight: 700; letter-spacing: -0.3px; }
  .st-lbl { font-size: 11.5px; color: var(--muted); margin-top: 3px; }

  .view { display: none; }
  .view.active { display: block; }

  /* Floating Separated Bottom Navigation Dock */
  .dock-wrap {
    position: fixed;
    bottom: 16px;
    left: 50%;
    transform: translateX(-50%);
    z-index: 50;
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .dock-pill {
    display: flex;
    align-items: center;
    gap: 4px;
    padding: 6px;
    border-radius: 999px;
    background: var(--glass-strong);
    backdrop-filter: blur(26px) saturate(180%);
    -webkit-backdrop-filter: blur(26px) saturate(180%);
    border: 1px solid rgba(255, 255, 255, 0.14);
    box-shadow: 0 16px 40px rgba(0, 0, 0, 0.6), inset 0 1px 0 rgba(255, 255, 255, 0.14);
  }
  .nav-btn {
    border: none;
    background: transparent;
    color: var(--muted);
    padding: 9px 15px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 600;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    gap: 6px;
    transition: all 0.18s;
  }
  .nav-btn.active {
    background: rgba(255, 255, 255, 0.13);
    color: #fff;
    box-shadow: inset 0 1px 0 rgba(255, 255, 255, 0.18);
  }
  .dock-fab {
    width: 48px;
    height: 48px;
    border-radius: 50%;
    border: 1px solid rgba(255, 255, 255, 0.14);
    background: var(--glass-strong);
    backdrop-filter: blur(26px) saturate(180%);
    -webkit-backdrop-filter: blur(26px) saturate(180%);
    box-shadow: 0 16px 40px rgba(0, 0, 0, 0.6), inset 0 1px 0 rgba(255, 255, 255, 0.14);
    color: var(--text);
    display: flex;
    align-items: center;
    justify-content: center;
    cursor: pointer;
  }
  .dock-fab.set { color: var(--green); border-color: rgba(48, 209, 88, 0.35); }

  /* PIN Modal */
  .modal-bg {
    display: none;
    position: fixed;
    inset: 0;
    z-index: 80;
    background: rgba(0, 0, 0, 0.62);
    backdrop-filter: blur(10px);
    -webkit-backdrop-filter: blur(10px);
    align-items: center;
    justify-content: center;
    padding: 20px;
  }
  .modal-bg.open { display: flex; }
  .modal { width: 100%; max-width: 340px; }
  .modal h2 { font-size: 16px; margin-bottom: 6px; }
  .modal p { font-size: 12.5px; color: var(--muted); margin-bottom: 14px; }
  .modal-row { display: flex; gap: 8px; }
  .modal-row button { flex: 1; }

  .toast {
    position: fixed;
    top: 16px;
    left: 50%;
    transform: translateX(-50%) translateY(-80px);
    z-index: 100;
    background: rgba(24, 24, 30, 0.92);
    border: 1px solid var(--border);
    backdrop-filter: blur(16px);
    color: #fff;
    padding: 9px 16px;
    border-radius: 999px;
    font-size: 12.5px;
    font-weight: 600;
    transition: transform 0.22s ease;
    pointer-events: none;
  }
  .toast.show { transform: translateX(-50%) translateY(0); }
</style>
</head>
<body>

<div id="toast" class="toast"></div>

<section id="playerDock" class="player-dock">
  <div class="player-stage">
    <video id="vid" controls playsinline preload="metadata" controlsList="nodownload"></video>
  </div>
  <div class="player-bar">
    <div class="player-bar-inner">
      <div class="p-head">
        <div>
          <div id="pTitle" class="p-title"></div>
          <div class="p-sub">
            <span id="pMeta"></span>
            <span id="pTimer" class="p-pill"></span>
          </div>
        </div>
        <button class="icon-btn" onclick="stopPlayer()" title="Close & Stop Buffering" aria-label="Close player">
          <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M18 6L6 18M6 6l12 12"/></svg>
        </button>
      </div>
      <div class="p-controls">
        <button class="chip" onclick="seekBy(-10)">-10s</button>
        <button class="chip" onclick="seekBy(10)">+10s</button>
        <button class="chip spd" onclick="setSpeed(1, this)">1x</button>
        <button class="chip spd" onclick="setSpeed(1.25, this)">1.25x</button>
        <button class="chip spd" onclick="setSpeed(1.5, this)">1.5x</button>
        <button class="chip spd" onclick="setSpeed(1.75, this)">1.75x</button>
        <button class="chip spd" onclick="setSpeed(2, this)">2x</button>
        <button class="chip" onclick="togglePiP()">PiP</button>
      </div>
    </div>
  </div>
</section>

<main class="wrap">
  <header class="topbar">
    <div class="brand">
      <div class="brand-mark">
        <svg width="16" height="16" viewBox="0 0 24 24" fill="#fff"><path d="M8 5v14l11-7z"/></svg>
      </div>
      <div>
        <h1>TG Stream</h1>
        <span>Smart Bandwidth Cloud</span>
      </div>
    </div>
    <div class="status-dot">Ready</div>
  </header>

  <!-- STREAM VIEW -->
  <section id="view-home" class="view active">
    <div class="card">
      <div class="label">
        <span>Telegram Video Link</span>
        <span id="pinHint"></span>
      </div>
      <input id="linkInput" class="field" type="url" placeholder="https://t.me/c/123456789/45">

      <div class="label">
        <span>Link Validity (Auto-Expire)</span>
        <span id="expLabel">1 hour</span>
      </div>
      <div class="exp-grid" id="expGrid">
        <button class="exp-btn" data-min="15" onclick="pickExpiry(15, '15 min', this)">15m</button>
        <button class="exp-btn" data-min="30" onclick="pickExpiry(30, '30 min', this)">30m</button>
        <button class="exp-btn" data-min="60" onclick="pickExpiry(60, '1 hour', this)">1h</button>
        <button class="exp-btn" data-min="180" onclick="pickExpiry(180, '3 hours', this)">3h</button>
        <button class="exp-btn" data-min="360" onclick="pickExpiry(360, '6 hours', this)">6h</button>
        <button class="exp-btn" data-min="720" onclick="pickExpiry(720, '12 hours', this)">12h</button>
        <button class="exp-btn" data-min="1440" onclick="pickExpiry(1440, '24 hours', this)">24h</button>
      </div>

      <button id="loadBtn" class="primary-btn" onclick="loadVideo()">
        <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><polygon points="5 3 19 12 5 21 5 3"/></svg>
        Generate Stream Link
      </button>
      <div id="statusMsg" class="msg">Link paste karein aur validity chunein. Play karne tak data save rahega.</div>
    </div>

    <div id="quickBox" class="card quick-box">
      <div class="label">
        <span>Current Link</span>
        <span id="qExpiry"></span>
      </div>
      <div id="qName" class="li-name"></div>
      <div id="qMeta" class="li-meta"></div>
      <div class="quick-actions">
        <a id="mxBtn" class="act-btn full" href="#">Open in MX Player</a>
        <a id="vlcBtn" class="act-btn" href="#">Open in VLC</a>
        <button class="act-btn" onclick="copyText(currentUrl)">Copy Link</button>
      </div>
    </div>
  </section>

  <!-- ACTIVE LINKS VIEW -->
  <section id="view-links" class="view">
    <div class="card">
      <div class="label">
        <span>Active Links</span>
        <button class="chip" onclick="fetchLinks()">Refresh</button>
      </div>
      <div id="linksList" class="empty">Loading active links...</div>
    </div>
  </section>

  <!-- GUARD / STATS VIEW -->
  <section id="view-guard" class="view">
    <div class="card">
      <div class="label">
        <span>Bandwidth Guard</span>
        <button class="chip" onclick="fetchStats()">Refresh</button>
      </div>
      <div class="stat-grid">
        <div class="stat-tile">
          <div id="stData" class="st-val">0 MB</div>
          <div class="st-lbl">Streamed Data</div>
        </div>
        <div class="stat-tile">
          <div id="stStreams" class="st-val">0 / 3</div>
          <div class="st-lbl">Live Streams</div>
        </div>
        <div class="stat-tile">
          <div id="stLinks" class="st-val">0</div>
          <div class="st-lbl">Active Links</div>
        </div>
        <div class="stat-tile">
          <div id="stBots" class="st-val">0</div>
          <div class="st-lbl">Blocked Bots</div>
        </div>
      </div>
      <div class="li-meta" id="stInfo">Telegram state: checking...</div>
      <button class="act-btn danger full" style="width:100%" onclick="revokeAll()">Revoke All Active Links</button>
    </div>
  </section>
</main>

<!-- Floating Separated Dock -->
<nav class="dock-wrap" aria-label="Primary navigation">
  <div class="dock-pill">
    <button class="nav-btn active" data-tab="home" onclick="switchTab('home')">
      <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><polygon points="5 3 19 12 5 21 5 3"/></svg>
      Stream
    </button>
    <button class="nav-btn" data-tab="links" onclick="switchTab('links')">
      <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M10 13a5 5 0 0 0 7.54.54l3-3a5 5 0 0 0-7.07-7.07l-1.72 1.71"/><path d="M14 11a5 5 0 0 0-7.54-.54l-3 3a5 5 0 0 0 7.07 7.07l1.71-1.71"/></svg>
      Links
    </button>
    <button class="nav-btn" data-tab="guard" onclick="switchTab('guard')">
      <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z"/></svg>
      Guard
    </button>
  </div>
  <button id="pinFab" class="dock-fab" onclick="openPinModal()" title="Set Access PIN" aria-label="Set Access PIN">
    <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><rect x="3" y="11" width="18" height="11" rx="2"/><path d="M7 11V7a5 5 0 0 1 10 0v4"/></svg>
  </button>
</nav>

<!-- PIN Modal -->
<div id="pinModal" class="modal-bg">
  <div class="card modal">
    <h2>Access PIN</h2>
    <p>Sirf aapke browser mein save hoga. Railway wale ACCESS_PIN se match hona chahiye.</p>
    <input id="pinField" class="field" type="password" inputmode="numeric" placeholder="Enter PIN">
    <div class="modal-row">
      <button class="act-btn" onclick="closePinModal()">Cancel</button>
      <button class="primary-btn" onclick="savePin()">Save PIN</button>
    </div>
  </div>
</div>

<script>
let selectedExpiry = parseInt(localStorage.getItem("tg_exp") || "60", 10);
let currentUrl = "";
let currentExpAt = 0;
let cachedLinks = [];
let toastTimer = null;

function getPin() { return (localStorage.getItem("tg_stream_pin") || "").trim(); }

function esc(s) {
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

function showToast(text) {
  const el = document.getElementById("toast");
  el.textContent = text;
  el.classList.add("show");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.remove("show"), 2000);
}

function fmtSize(mb) {
  return mb >= 1024 ? (mb / 1024).toFixed(2) + " GB" : mb.toFixed(1) + " MB";
}

function fmtLeft(ms) {
  const sec = Math.max(0, Math.floor((ms - Date.now()) / 1000));
  if (sec <= 0) return "Expired";
  const h = Math.floor(sec / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = sec % 60;
  if (h > 0) return h + "h " + m + "m";
  if (m > 0) return m + "m " + s + "s";
  return s + "s";
}

function syncPinUI() {
  const has = !!getPin();
  document.getElementById("pinFab").classList.toggle("set", has);
  document.getElementById("pinHint").textContent = has ? "PIN saved" : "PIN required";
}

function openPinModal() {
  document.getElementById("pinField").value = getPin();
  document.getElementById("pinModal").classList.add("open");
  setTimeout(() => document.getElementById("pinField").focus(), 50);
}

function closePinModal() {
  document.getElementById("pinModal").classList.remove("open");
}

function savePin() {
  const val = document.getElementById("pinField").value.trim();
  if (!val) { showToast("PIN khali nahi ho sakta"); return; }
  localStorage.setItem("tg_stream_pin", val);
  syncPinUI();
  closePinModal();
  showToast("PIN saved");
}

function pickExpiry(mins, label, el) {
  selectedExpiry = mins;
  localStorage.setItem("tg_exp", String(mins));
  document.getElementById("expLabel").textContent = label;
  document.querySelectorAll(".exp-btn").forEach(b => b.classList.remove("active"));
  if (el) el.classList.add("active");
}

function initExpiry() {
  const btn = document.querySelector('.exp-btn[data-min="' + selectedExpiry + '"]') || document.querySelector('.exp-btn[data-min="60"]');
  const labels = {15:"15 min",30:"30 min",60:"1 hour",180:"3 hours",360:"6 hours",720:"12 hours",1440:"24 hours"};
  if (btn) pickExpiry(parseInt(btn.dataset.min, 10), labels[btn.dataset.min] || "1 hour", btn);
}

function switchTab(name) {
  document.querySelectorAll(".view").forEach(v => v.classList.remove("active"));
  document.querySelectorAll(".nav-btn").forEach(b => b.classList.remove("active"));
  document.getElementById("view-" + name).classList.add("active");
  document.querySelector('.nav-btn[data-tab="' + name + '"]').classList.add("active");
  if (name === "links") fetchLinks();
  if (name === "guard") fetchStats();
}

function openInPlayer(item) {
  const fullUrl = window.location.origin + item.stream_url;
  const hostPath = window.location.host + item.stream_url;
  const proto = window.location.protocol.replace(":", "");

  currentUrl = fullUrl;
  currentExpAt = Date.now() + (item.expires_in_sec * 1000);

  document.getElementById("pTitle").textContent = item.name;
  document.getElementById("pMeta").textContent = fmtSize(item.size_mb) + "  |  " + item.mime;
  document.getElementById("pTimer").textContent = fmtLeft(currentExpAt);
  document.getElementById("playerDock").classList.add("open");

  const v = document.getElementById("vid");
  v.src = fullUrl;
  v.load();
  setSpeed(1, document.querySelector(".spd"));

  document.getElementById("qName").textContent = item.name;
  document.getElementById("qMeta").textContent = fmtSize(item.size_mb) + "  |  Valid for " + item.expiry_mins + " min";
  document.getElementById("qExpiry").textContent = fmtLeft(currentExpAt);
  document.getElementById("mxBtn").href = "intent://" + hostPath + "#Intent;action=android.intent.action.VIEW;type=video/*;scheme=" + proto + ";end";
  document.getElementById("vlcBtn").href = "vlc://" + fullUrl;
  document.getElementById("quickBox").classList.add("show");

  window.scrollTo({ top: 0, behavior: "smooth" });
}

function stopPlayer() {
  const v = document.getElementById("vid");
  v.pause();
  v.removeAttribute("src");
  v.load();
  document.getElementById("playerDock").classList.remove("open");
  showToast("Player stopped");
}

function seekBy(sec) {
  const v = document.getElementById("vid");
  if (!isNaN(v.duration)) {
    v.currentTime = Math.max(0, Math.min(v.duration, v.currentTime + sec));
  }
}

function setSpeed(rate, el) {
  document.getElementById("vid").playbackRate = rate;
  document.querySelectorAll(".spd").forEach(b => b.classList.remove("active"));
  if (el) el.classList.add("active");
}

async function togglePiP() {
  const v = document.getElementById("vid");
  try {
    if (document.pictureInPictureElement) await document.exitPictureInPicture();
    else if (v.requestPictureInPicture) await v.requestPictureInPicture();
  } catch (e) { showToast("PiP supported nahi hai"); }
}

async function loadVideo() {
  const pin = getPin();
  if (!pin) { openPinModal(); return; }

  const input = document.getElementById("linkInput");
  const btn = document.getElementById("loadBtn");
  const msg = document.getElementById("statusMsg");
  const link = input.value.trim();

  if (!link) {
    msg.className = "msg err";
    msg.textContent = "Pehle Telegram video link paste karein.";
    return;
  }

  btn.disabled = true;
  msg.className = "msg";
  msg.textContent = "Video fetch ho raha hai...";

  try {
    const res = await fetch("/api/load", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ pin, link, expiry_mins: selectedExpiry })
    });
    const data = await res.json();
    if (!data.ok) {
      msg.className = "msg err";
      msg.textContent = data.error || "Error aaya.";
      if (res.status === 401) openPinModal();
      return;
    }

    msg.className = "msg ok";
    msg.textContent = "Link ready hai. Upar play karein ya neeche se MX/VLC kholein.";
    openInPlayer(data.item);
    input.value = "";
  } catch (e) {
    msg.className = "msg err";
    msg.textContent = "Server wake ho raha hai. 5-10 sec baad dobara try karein.";
  } finally {
    btn.disabled = false;
  }
}

async function fetchLinks() {
  const pin = getPin();
  const box = document.getElementById("linksList");
  if (!pin) { box.innerHTML = '<div class="empty">Lock button se pehle PIN set karein.</div>'; return; }
  box.innerHTML = '<div class="empty">Loading...</div>';

  try {
    const res = await fetch("/api/links", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ pin })
    });
    const data = await res.json();
    if (!data.ok) {
      box.innerHTML = '<div class="empty">' + esc(data.error) + '</div>';
      if (res.status === 401) openPinModal();
      return;
    }
    const now = Date.now();
    cachedLinks = data.items.map(it => Object.assign({}, it, { expAt: now + it.expires_in_sec * 1000 }));
    renderLinks();
  } catch (e) {
    box.innerHTML = '<div class="empty">Links load nahi hue. Dobara try karein.</div>';
  }
}

function renderLinks() {
  const box = document.getElementById("linksList");
  if (!cachedLinks.length) {
    box.innerHTML = '<div class="empty">Abhi koi active link nahi hai.</div>';
    return;
  }
  box.innerHTML = cachedLinks.map((it, idx) => `
    <div class="link-item">
      <div class="li-top">
        <div class="li-name">${esc(it.name)}</div>
        <span class="li-timer" data-exp="${it.expAt}">${fmtLeft(it.expAt)}</span>
      </div>
      <div class="li-meta">${fmtSize(it.size_mb)} &bull; Used ${fmtSize(it.used_mb)} &bull; ${it.hits} plays</div>
      <div class="li-btns">
        <button class="sm-btn" onclick="playCached(${idx})">Play</button>
        <button class="sm-btn" onclick="copyText(window.location.origin + '${esc(it.stream_url)}')">Copy</button>
        <button class="sm-btn del" onclick="revokeOne('${esc(it.id)}')">Delete</button>
      </div>
    </div>
  `).join("");
}

function playCached(idx) {
  const it = cachedLinks[idx];
  if (!it) return;
  const rem = Math.max(0, Math.floor((it.expAt - Date.now()) / 1000));
  if (rem <= 0) { showToast("Link expire ho chuka hai"); fetchLinks(); return; }
  openInPlayer(Object.assign({}, it, { expires_in_sec: rem }));
  switchTab("home");
}

async function revokeOne(id) {
  const pin = getPin();
  if (!pin) return;
  try {
    const res = await fetch("/api/revoke", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ pin, id })
    });
    const data = await res.json();
    if (data.ok) {
      showToast("Link delete ho gaya");
      fetchLinks();
    }
  } catch (e) { showToast("Error"); }
}

async function revokeAll() {
  const pin = getPin();
  if (!pin) { openPinModal(); return; }
  try {
    const res = await fetch("/api/revoke", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ pin, id: "all" })
    });
    const data = await res.json();
    if (data.ok) {
      stopPlayer();
      showToast(data.removed + " links delete hue");
      fetchStats();
    }
  } catch (e) { showToast("Error"); }
}

async function fetchStats() {
  const pin = getPin();
  if (!pin) { openPinModal(); return; }
  try {
    const res = await fetch("/api/stats", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ pin })
    });
    const data = await res.json();
    if (!data.ok) { if (res.status === 401) openPinModal(); return; }
    const s = data.stats;
    document.getElementById("stData").textContent = fmtSize(s.total_mb);
    document.getElementById("stStreams").textContent = s.active_streams + " / " + s.max_streams;
    document.getElementById("stLinks").textContent = s.active_links;
    document.getElementById("stBots").textContent = s.blocked_bots;
    const mins = Math.floor(s.uptime_sec / 60);
    document.getElementById("stInfo").textContent =
      "Telegram: " + (s.tg_connected ? "Connected" : "Sleeping (auto-wake)") +
      "  |  Limit: " + s.max_per_ip + "/IP  |  Uptime: " + mins + " min";
  } catch (e) { showToast("Stats load nahi hue"); }
}

function copyText(text) {
  if (!text) return;
  if (navigator.clipboard && navigator.clipboard.writeText) {
    navigator.clipboard.writeText(text).then(() => showToast("Link copied"));
  } else {
    const t = document.createElement("textarea");
    t.value = text;
    document.body.appendChild(t);
    t.select();
    document.execCommand("copy");
    document.body.removeChild(t);
    showToast("Link copied");
  }
}

setInterval(() => {
  if (currentExpAt > 0) {
    const txt = fmtLeft(currentExpAt);
    document.getElementById("pTimer").textContent = txt;
    document.getElementById("qExpiry").textContent = txt;
  }
  document.querySelectorAll(".li-timer[data-exp]").forEach(el => {
    el.textContent = fmtLeft(parseInt(el.dataset.exp, 10));
  });
}, 1000);

syncPinUI();
initExpiry();
</script>
</body>
</html>
"""


async def index_handler(request):
    return web.Response(
        text=HTML_PAGE,
        content_type="text/html",
        headers={"X-Robots-Tag": "noindex, nofollow"},
    )


async def main():
    global client
    if not API_ID or not API_HASH or not SESSION_STRING:
        raise RuntimeError("API_ID, API_HASH, aur SESSION_STRING Environment Variables set karein!")

    client = TelegramClient(
        StringSession(SESSION_STRING),
        API_ID,
        API_HASH,
        device_model="TG Cloud Streamer",
        system_version="Linux Cloud",
        app_version="3.0.0",
        lang_code="en",
        system_lang_code="en",
    )

    await ensure_connected()
    me = await client.get_me()
    print(f"[CLOUD READY] Connected as {me.first_name} on port {PORT}")

    watcher_task = asyncio.create_task(idle_watcher())

    app = web.Application()
    app.router.add_get("/", index_handler)
    app.router.add_get("/health", health_check)
    app.router.add_post("/api/load", api_load_video)
    app.router.add_post("/api/links", api_list_links)
    app.router.add_post("/api/revoke", api_revoke_link)
    app.router.add_post("/api/stats", api_stats)
    app.router.add_get("/stream/{vid_id}", stream_handler)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()

    try:
        await asyncio.Event().wait()
    finally:
        watcher_task.cancel()
        await runner.cleanup()
        if client.is_connected():
            await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
