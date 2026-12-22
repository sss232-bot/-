# -*- coding: utf-8 -*-
import asyncio
import hashlib
import html
import json
import os
import re
import socket
import sqlite3
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import urlparse

import edge_tts
from edge_tts.exceptions import EdgeTTSException
from telethon import TelegramClient, events, functions, types
from telethon.errors import FloodWaitError, RPCError

BASE_DIR = Path(__file__).resolve().parent
CONFIG_FILE = BASE_DIR / "config.json"
SUBSCRIBERS_FILE = BASE_DIR / "subscribers.txt"
DB_PATH = BASE_DIR / "forwarder_state.sqlite3"
SESSIONS_DIR = BASE_DIR / "sessions"
VOICE_CACHE_DIR = BASE_DIR / "voice_cache"

SESSIONS_DIR.mkdir(exist_ok=True)
VOICE_CACHE_DIR.mkdir(exist_ok=True)
SUBSCRIBERS_FILE.touch(exist_ok=True)

if not CONFIG_FILE.exists():
    raise SystemExit(f"找不到配置文件：{CONFIG_FILE}")

with CONFIG_FILE.open("r", encoding="utf-8") as f:
    CONFIG = json.load(f)

API_ID = int(CONFIG["api_id"])
API_HASH = str(CONFIG["api_hash"])
SOURCE_GROUP_ID = int(CONFIG.get("source_group_id") or 0)

FIXED_TARGET = str(CONFIG.get("fixed_group_id", "")).strip()
if FIXED_TARGET.casefold() != "me" and FIXED_TARGET:
    FIXED_TARGET = str(int(FIXED_TARGET))

KEYWORDS = tuple(
    str(word).strip()
    for word in CONFIG.get("keywords", [])
    if str(word).strip()
)
WINDOW_SECONDS = max(1, int(CONFIG.get("window_seconds", 2)))
TTS_VOICE = str(CONFIG.get("tts_voice", "zh-CN-XiaoxiaoNeural"))
SESSION_NAME = str(CONFIG.get("session_name", "my_telegram_account"))

SEND_CARD_TO_GROUP = bool(CONFIG.get("send_card_to_group", True))
ENABLE_CALL_ALERT = bool(CONFIG.get("enable_call_alert", True))
CALL_RING_SECONDS = max(3, int(CONFIG.get("call_ring_seconds", 6)))
CALL_COOLDOWN_SECONDS = max(10, int(CONFIG.get("call_cooldown_seconds", 45)))
CALL_TARGET = str(CONFIG.get("call_target", "")).strip()

# 固定转发（可选）
FIXED_FORWARD_CHAT_ID = CONFIG.get("fixed_forward_chat_id")
FIXED_FORWARD_MSG_ID = CONFIG.get("fixed_forward_msg_id")


def detect_local_proxy() -> str:
    for scheme, port in (
        ("socks5", 7890),
        ("socks5", 7897),
        ("socks5", 10808),
        ("socks5", 1080),
        ("http", 10809),
    ):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.3):
                return f"{scheme}://127.0.0.1:{port}"
        except Exception:
            pass
    return ""


def parse_proxy(proxy_str: str):
    p = (proxy_str or "").strip()
    if not p or p.lower() == "auto":
        p = detect_local_proxy()
        if p:
            print(f"🌐 自动检测到本地代理: {p}")
        else:
            print("🌐 未检测到本地代理，使用直连模式")
    if not p:
        return None
    if "://" not in p:
        p = "socks5://" + p
    u = urlparse(p)
    scheme = (u.scheme or "socks5").lower()
    if scheme not in ("socks5", "socks4", "http"):
        scheme = "socks5"
    if not u.hostname or not u.port:
        return None
    if u.username:
        return (scheme, u.hostname, u.port, True, u.username, u.password or "")
    return (scheme, u.hostname, u.port)


PROXY = parse_proxy(str(CONFIG.get("proxy", "auto")))

client = TelegramClient(
    str(SESSIONS_DIR / SESSION_NAME),
    API_ID,
    API_HASH,
    proxy=PROXY,
    timeout=20,
    connection_retries=5,
)

USERNAME_PATTERN = re.compile(r"@([A-Za-z0-9_]{5,32})")
_LAST_CALL_TS = {}

DB = sqlite3.connect(DB_PATH, isolation_level=None)
DB.execute("PRAGMA journal_mode=WAL")
DB.execute("PRAGMA synchronous=NORMAL")

DB.execute("""
    CREATE TABLE IF NOT EXISTS seen_messages (
        chat_id INTEGER NOT NULL,
        msg_id INTEGER NOT NULL,
        PRIMARY KEY (chat_id, msg_id)
    )
""")
DB.execute("""
    CREATE TABLE IF NOT EXISTS windows (
        bucket INTEGER NOT NULL,
        chat_id INTEGER NOT NULL,
        msg_id INTEGER NOT NULL,
        username TEXT,
        matched_kw TEXT DEFAULT '',
        PRIMARY KEY (bucket, chat_id)
    )
""")
DB.execute("""
    CREATE TABLE IF NOT EXISTS outbox (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        bucket INTEGER NOT NULL,
        chat_id INTEGER NOT NULL,
        msg_id INTEGER NOT NULL,
        route TEXT NOT NULL,
        target TEXT NOT NULL,
        matched_kw TEXT DEFAULT '',
        card_done INTEGER NOT NULL DEFAULT 0,
        call_done INTEGER NOT NULL DEFAULT 1,
        voice_done INTEGER NOT NULL DEFAULT 0,
        forward_done INTEGER NOT NULL DEFAULT 0,
        attempts INTEGER NOT NULL DEFAULT 0,
        next_attempt REAL NOT NULL DEFAULT 0,
        UNIQUE (chat_id, msg_id, route, target)
    )
""")
DB.execute("""
    CREATE TABLE IF NOT EXISTS keyword_hits (
        target TEXT NOT NULL,
        kw TEXT NOT NULL,
        hits INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (target, kw)
    )
""")

# 兼容旧版
win_cols = {r[1] for r in DB.execute("PRAGMA table_info(windows)").fetchall()}
if "matched_kw" not in win_cols:
    DB.execute("ALTER TABLE windows ADD COLUMN matched_kw TEXT DEFAULT ''")

out_cols = {r[1] for r in DB.execute("PRAGMA table_info(outbox)").fetchall()}
if "matched_kw" not in out_cols:
    DB.execute("ALTER TABLE outbox ADD COLUMN matched_kw TEXT DEFAULT ''")
if "call_done" not in out_cols:
    DB.execute("ALTER TABLE outbox ADD COLUMN call_done INTEGER NOT NULL DEFAULT 1")
def load_subscribers():
    return {
        line.strip().lstrip("@").casefold()
        for line in SUBSCRIBERS_FILE.read_text(encoding="utf-8").splitlines()
        if line.strip()
    }


def add_delivery(bucket, chat_id, msg_id, route, target, matched_kw):
    card_done = 0 if (route == "private" or SEND_CARD_TO_GROUP) else 1
    should_call = ENABLE_CALL_ALERT and (route == "private" or bool(CALL_TARGET))
    call_done = 0 if should_call else 1
    DB.execute(
        """
        INSERT OR IGNORE INTO outbox
            (bucket, chat_id, msg_id, route, target, matched_kw, card_done, call_done)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (bucket, chat_id, msg_id, route, str(target), matched_kw or "", card_done, call_done),
    )


def close_windows():
    current_bucket = int(time.time()) // WINDOW_SECONDS
    subscribers = load_subscribers()

    DB.execute("BEGIN IMMEDIATE")
    rows = DB.execute(
        """
        SELECT bucket, chat_id, msg_id, username, matched_kw
        FROM windows
        WHERE bucket < ?
        ORDER BY bucket, msg_id
        """,
        (current_bucket,),
    ).fetchall()

    for bucket, chat_id, msg_id, username, matched_kw in rows:
        # 只要消息里出现唯一用户名，就私聊发给他（你标箭头的需求）
        if username:
            add_delivery(bucket, chat_id, msg_id, "private", username, matched_kw)

        if FIXED_TARGET:
            add_delivery(bucket, chat_id, msg_id, "fixed_group", FIXED_TARGET, matched_kw)

        DB.execute(
            "DELETE FROM windows WHERE bucket = ? AND chat_id = ?",
            (bucket, chat_id),
        )

    DB.commit()


async def on_message(event):
    if event.out:
        return

    message = event.message
    text = event.raw_text or ""

    matched_kw = ""
    if KEYWORDS and not message.voice:
        for word in KEYWORDS:
            if word.casefold() in text.casefold():
                matched_kw = word
                break
        if not matched_kw:
            return
    elif message.voice:
        matched_kw = "语音消息"

    usernames = {name.casefold() for name in USERNAME_PATTERN.findall(text)}
    username = next(iter(usernames)) if len(usernames) == 1 else None

    chat_id = event.chat_id or SOURCE_GROUP_ID
    msg_id = message.id
    bucket = int(time.time()) // WINDOW_SECONDS

    DB.execute("BEGIN IMMEDIATE")
    inserted = DB.execute(
        "INSERT OR IGNORE INTO seen_messages (chat_id, msg_id) VALUES (?, ?)",
        (chat_id, msg_id),
    ).rowcount

    if not inserted:
        DB.commit()
        return

    previous = DB.execute(
        "SELECT msg_id FROM windows WHERE bucket = ? AND chat_id = ?",
        (bucket, chat_id),
    ).fetchone()

    if previous is None or msg_id > previous[0]:
        DB.execute(
            """
            INSERT INTO windows (bucket, chat_id, msg_id, username, matched_kw)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(bucket, chat_id) DO UPDATE SET
                msg_id = excluded.msg_id,
                username = excluded.username,
                matched_kw = excluded.matched_kw
            """,
            (bucket, chat_id, msg_id, username, matched_kw),
        )

    DB.commit()


async def resolve_target(route, target):
    if route == "private":
        return await client.get_entity("@" + target)
    if target.casefold() == "me":
        return "me"
    return int(target)


def bump_keyword_hit(target: str, kw: str) -> int:
    key_kw = kw or "默认触发"
    DB.execute(
        """
        INSERT INTO keyword_hits (target, kw, hits) VALUES (?, ?, 1)
        ON CONFLICT(target, kw) DO UPDATE SET hits = hits + 1
        """,
        (str(target), key_kw),
    )
    row = DB.execute(
        "SELECT hits FROM keyword_hits WHERE target = ? AND kw = ?",
        (str(target), key_kw),
    ).fetchone()
    return row[0] if row else 1


async def send_private_card(message, destination, target_label, chat_id, matched_kw):
    source = await client.get_entity(chat_id)
    source_name = (
        getattr(source, "title", None)
        or getattr(source, "username", None)
        or str(chat_id)
    )

    text = (message.raw_text or "").strip() or "媒体/语音消息"
    if len(text) > 800:
        text = text[:800] + "…"

    message_time = message.date.astimezone().strftime("%Y-%m-%d %H:%M:%S")
    source_username = getattr(source, "username", None)

    history_url = ""
    if source_username:
        history_url = f"https://t.me/{source_username}/{message.id}"
    else:
        raw_id = str(abs(int(chat_id)))
        if raw_id.startswith("100"):
            history_url = f"https://t.me/c/{raw_id[3:]}/{message.id}"

    hit_count = bump_keyword_hit(str(target_label), matched_kw)
    kw_display = html.escape(matched_kw or "命中通知")

    if history_url:
        source_html = f'<a href="{html.escape(history_url, quote=True)}">{html.escape(str(source_name))}</a>'
    else:
        source_html = html.escape(str(source_name))

    card = (
        f"🔔 <b>拦截触发:</b> {kw_display}\n"
        f"⬜ <b>来源:</b> {source_html}\n"
        f"⬜ <b>内容:</b> {html.escape(text)}\n"
        f"⬜ <b>时间:</b> {html.escape(message_time)}\n"
        "------------------------\n"
        f"📊 <b>历史记录:</b> {kw_display}({hit_count})"
    )
    await client.send_message(destination, card, parse_mode="html", link_preview=False)


async def ring_user_call(route: str, target_str: str):
    if route == "private":
        call_peer_ref = "@" + target_str.lstrip("@")
    elif CALL_TARGET:
        call_peer_ref = int(CALL_TARGET) if str(CALL_TARGET).lstrip("-").isdigit() else CALL_TARGET
    else:
        return

    key = str(call_peer_ref).casefold()
    now = time.time()
    if now - _LAST_CALL_TS.get(key, 0) < CALL_COOLDOWN_SECONDS:
        return
    _LAST_CALL_TS[key] = now

    try:
        peer = await client.get_input_entity(call_peer_ref)
        print(f"📞 正在尝试响铃 → {call_peer_ref}")

        dh = await client(functions.messages.GetDhConfigRequest(version=0, random_length=256))
        if isinstance(dh, types.messages.DhConfigNotModified):
            dh = await client(functions.messages.GetDhConfigRequest(version=0, random_length=256))
            if isinstance(dh, types.messages.DhConfigNotModified):
                print("⚠️ 无法获取 DH 配置，跳过响铃")
                return

        p_len = len(dh.p)
        p = int.from_bytes(dh.p, "big")
        a = int.from_bytes(os.urandom(p_len), "big")
        g_a = pow(dh.g, a, p).to_bytes(p_len, "big")
        g_a_hash = hashlib.sha256(g_a).digest()

        protocol = types.PhoneCallProtocol(
            min_layer=92,
            max_layer=92,
            udp_p2p=True,
            udp_reflector=True,
            library_versions=["4.0.0", "3.0.0"],
        )
        rand_id = int.from_bytes(os.urandom(4), "big", signed=True)

        res = await client(
            functions.phone.RequestCallRequest(
                user_id=peer,
                random_id=rand_id,
                g_a_hash=g_a_hash,
                protocol=protocol,
                video=False,
            )
        )
        call = res.phone_call
        input_call = types.InputPhoneCall(id=call.id, access_hash=call.access_hash)
        print(f"✅ 已发起响铃，等待 {CALL_RING_SECONDS} 秒后挂断")
        await asyncio.sleep(CALL_RING_SECONDS)

        try:
            await client(
                functions.phone.DiscardCallRequest(
                    peer=input_call,
                    duration=0,
                    reason=types.PhoneCallDiscardReasonHangup(),
                    connection_id=0,
                )
            )
            print(f"📴 已挂断响铃: {call_peer_ref}")
        except Exception:
            pass
    except Exception as e:
        print(f"⚠️ 响铃失败（{call_peer_ref}）: {type(e).__name__}: {e}")


async def ensure_voice(text, cache_path):
    if cache_path.exists():
        return cache_path

    with tempfile.TemporaryDirectory(dir=VOICE_CACHE_DIR) as temp_dir:
        mp3_path = Path(temp_dir) / "speech.mp3"
        ogg_path = Path(temp_dir) / "speech.ogg"

        await edge_tts.Communicate(text, TTS_VOICE).save(str(mp3_path))

        process = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y",
            "-i", str(mp3_path),
            "-vn",
            "-c:a", "libopus",
            "-b:a", "32k",
            "-vbr", "on",
            "-application", "voip",
            "-f", "ogg",
            str(ogg_path),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr = await process.communicate()

        if process.returncode != 0:
            raise RuntimeError(stderr.decode("utf-8", errors="replace"))

        os.replace(ogg_path, cache_path)

    return cache_path


def cleanup_voice(chat_id, msg_id):
    pending = DB.execute(
        """
        SELECT COUNT(*) FROM outbox
        WHERE chat_id = ? AND msg_id = ? AND voice_done = 0
        """,
        (chat_id, msg_id),
    ).fetchone()[0]

    cache_path = VOICE_CACHE_DIR / f"{chat_id}_{msg_id}.ogg"
    if pending == 0 and cache_path.exists():
        cache_path.unlink(missing_ok=True)


def retry_later(row_id, attempts, delay):
    DB.execute(
        """
        UPDATE outbox
        SET attempts = ?, next_attempt = ?
        WHERE id = ?
        """,
        (attempts + 1, time.time() + delay, row_id),
    )


async def delivery_worker():
    while True:
        close_windows()
        now = time.time()

        row = DB.execute(
            """
            SELECT id, bucket, chat_id, msg_id, route, target, matched_kw,
                   card_done, call_done, voice_done, forward_done, attempts
            FROM outbox
            WHERE next_attempt <= ?
              AND (card_done = 0 OR call_done = 0 OR voice_done = 0 OR forward_done = 0)
            ORDER BY bucket, id
            LIMIT 1
            """,
            (now,),
        ).fetchone()

        if row is None:
            await asyncio.sleep(0.25)
            continue

        (
            row_id, bucket, chat_id, msg_id, route, target, matched_kw,
            card_done, call_done, voice_done, forward_done, attempts,
        ) = row

        try:
            message = await client.get_messages(chat_id, ids=msg_id)
            if message is None:
                raise RuntimeError(f"源消息不存在：{chat_id}/{msg_id}")

            destination = await resolve_target(route, target)

            # 1. 卡片
            if not card_done:
                try:
                    await send_private_card(message, destination, target, chat_id, matched_kw)
                    DB.execute("UPDATE outbox SET card_done = 1, next_attempt = 0 WHERE id = ?", (row_id,))
                    print("✅ 卡片已发送")
                except Exception as e:
                    print(f"卡片发送失败: {e}")
                    retry_later(row_id, attempts, 15)
                    continue

            # 2. 响铃（失败也继续）
            if not call_done:
                try:
                    await ring_user_call(route, target)
                except Exception as e:
                    print(f"响铃异常（已忽略）: {e}")
                finally:
                    DB.execute("UPDATE outbox SET call_done = 1, next_attempt = 0 WHERE id = ?", (row_id,))
                    print("✅ 响铃步骤结束")

            # 3. 语音
            if not voice_done:
                try:
                    text = (message.raw_text or "").strip()
                    if text:
                        cache_path = VOICE_CACHE_DIR / f"{chat_id}_{msg_id}.ogg"
                        audio_path = await ensure_voice(text, cache_path)
                        await client.send_file(
                            destination,
                            str(audio_path),
                            voice_note=True,
                            caption="AI 合成语音",
                        )
                        print("✅ 语音已发送")
                    DB.execute("UPDATE outbox SET voice_done = 1, next_attempt = 0 WHERE id = ?", (row_id,))
                    cleanup_voice(chat_id, msg_id)
                except Exception as e:
                    print(f"语音发送失败: {e}")
                    retry_later(row_id, attempts, 20)
                    continue

            # 4. 最后转发
            if not forward_done:
                try:
                    forwarded = False
                    if FIXED_FORWARD_CHAT_ID and FIXED_FORWARD_MSG_ID:
                        try:
                            from_peer = FIXED_FORWARD_CHAT_ID
                            if isinstance(from_peer, str) and from_peer.lstrip("-").isdigit():
                                from_peer = int(from_peer)

                            await client.forward_messages(
                                entity=destination,
                                messages=int(FIXED_FORWARD_MSG_ID),
                                from_peer=from_peer,
                            )
                            print("✅ 固定内容已转发")
                            forwarded = True
                        except Exception as e:
                            print(f"固定内容转发失败，回退到实时消息: {e}")

                    if not forwarded:
                        await message.forward_to(destination)
                        print("✅ 实时消息已转发")

                    DB.execute(
                        "UPDATE outbox SET forward_done = 1, next_attempt = 0 WHERE id = ?",
                        (row_id,),
                    )
                    print(f"✅ 全部完成 -> {target}")

                except Exception as e:
                    print(f"最终转发失败: {e}")
                    retry_later(row_id, attempts, 30)
                    continue

        except FloodWaitError as exc:
            retry_later(row_id, attempts, exc.seconds)
            print(f"Telegram限流，{exc.seconds} 秒后重试")
        except Exception as exc:
            delay = min(300, 2 ** min(attempts + 1, 8))
            retry_later(row_id, attempts, delay)
            print(f"处理失败，{delay} 秒后重试: {type(exc).__name__}: {exc}")


async def main():
    await client.start()
    await client.get_dialogs(limit=50)

    if "--list-chats" in sys.argv:
        async for dialog in client.iter_dialogs():
            print(f"{dialog.id}\t{dialog.name}")
        await client.disconnect()
        return

    if SOURCE_GROUP_ID == 0:
        raise SystemExit("请先在 config.json 填 source_group_id")
    if not FIXED_TARGET:
        raise SystemExit("请先在 config.json 填 fixed_group_id")

    client.add_event_handler(
        on_message,
        events.NewMessage(chats=SOURCE_GROUP_ID),
    )
    worker_task = asyncio.create_task(delivery_worker())
    print("✅ 监听中（卡片 + 响铃 + 语音 + 转发），按 Ctrl+C 停止。")
    try:
        await client.run_until_disconnected()
    finally:
        worker_task.cancel()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("已停止。")