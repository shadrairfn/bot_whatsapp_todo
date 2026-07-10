import os
import asyncio
import logging
import re
import socket
import time
from pathlib import Path
from dotenv import load_dotenv
import httpx
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from psycopg2 import connect, sql
from neonize.aioze.client import NewAClient
from neonize.aioze.events import MessageEv, ConnectedEv, QREv, LoggedOutEv
from neonize.utils.jid import build_jid
from app.config.config import settings

load_dotenv()


# In-memory dictionaries
sessions = {}  # { user_id: NewAClient }
active_qrs = {}  # { user_id: qr_string }
active_pairing_codes = {}  # { user_id: pairing_code }
session_started_at = {}  # { user_id: unix_timestamp }
processed_message_ids = {}  # { user_id: set(message_id) }
connected_sessions = set()
connect_errors = {}  # { user_id: error_message }
outgoing_reply_texts = {}  # { user_id: [(normalized_text, timestamp)] }
session_store_info = {}  # { user_id: store metadata }
logger = logging.getLogger("whatsapp_bot")
PUBLIC_SCHEMA = "public"
WHATSAPP_BOT_ROOT = Path(__file__).resolve().parents[2]


def log_error(message: str):
    logger.error(message)


def log_info(message: str):
    logger.info(message)


def extract_reply_text(chat_result: dict) -> str:
    for key in ("reply", "response", "message", "content", "answer"):
        value = chat_result.get(key)
        if isinstance(value, str) and value.strip():
            return value
    return "Tidak ada balasan dari AI."


def clean_whatsapp_identifier(value: str | None) -> str:
    return str(value or "").strip().split(":")[0].split("@")[0]


def phone_from_jid(value: str | None) -> str:
    return clean_whatsapp_identifier(value)


def normalized_store_mode() -> str:
    mode = (settings.WHATSAPP_STORE_MODE or "auto").strip().lower()
    if mode in {"sqlite", "local", "file"}:
        return "local"
    if mode in {"postgres", "postgresql", "supabase"}:
        return "supabase"
    return "auto"


def local_store_directory() -> Path:
    configured = Path(settings.WHATSAPP_LOCAL_STORE_DIR or "sessions")
    if configured.is_absolute():
        return configured
    return WHATSAPP_BOT_ROOT / configured


def local_store_path(session_id: str) -> Path:
    safe_name = re.sub(r"[^a-zA-Z0-9_.-]+", "_", clean_whatsapp_identifier(session_id)).strip("._")
    if not safe_name:
        safe_name = "session"
    return local_store_directory() / f"{safe_name}.db"


def ensure_path_inside_local_store(path: Path) -> None:
    root = local_store_directory().resolve()
    target = path.resolve()
    if target != root and root not in target.parents:
        raise ValueError(f"Path store lokal tidak aman: {target}")


def reset_local_whatsapp_store(session_id: str) -> dict:
    db_path = local_store_path(session_id)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    deleted_files = []
    for target in (
        db_path,
        Path(f"{db_path}-wal"),
        Path(f"{db_path}-shm"),
        Path(f"{db_path}-journal"),
    ):
        ensure_path_inside_local_store(target)
        if target.exists():
            target.unlink()
            deleted_files.append(target.name)

    return {
        "path": str(db_path),
        "deleted_files": deleted_files,
    }


def prepare_local_store(session_id: str, reset_store: bool = False, warning: str | None = None) -> dict:
    reset_result = reset_local_whatsapp_store(session_id) if reset_store else None
    db_path = local_store_path(session_id)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    ensure_path_inside_local_store(db_path)

    return {
        "database_name": str(db_path),
        "store": "sqlite",
        "store_path": str(db_path),
        "store_schema": None,
        "authenticated_phone": None,
        "reset": reset_result,
        "warning": warning,
    }


def public_store_info(store_config: dict | None) -> dict:
    if not store_config:
        return {}

    allowed_keys = (
        "store",
        "store_schema",
        "store_path",
        "authenticated_phone",
        "warning",
    )
    return {
        key: store_config.get(key)
        for key in allowed_keys
        if store_config.get(key) is not None
    }


def schema_for_session(session_id: str) -> str:
    normalized = re.sub(r"[^a-z0-9_]+", "_", clean_whatsapp_identifier(session_id).lower()).strip("_")
    if not normalized:
        normalized = "session"
    return f"wa_{normalized}"[:63]


def database_url_for_schema(database_url: str, schema_name: str) -> str:
    if schema_name == PUBLIC_SCHEMA:
        return database_url

    parsed = urlsplit(database_url)
    query = dict(parse_qsl(parsed.query, keep_blank_values=True))
    query["options"] = f"-c search_path={schema_name}"
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(query), parsed.fragment))


def is_supabase_pooler_url(database_url: str) -> bool:
    return "pooler.supabase.com" in (database_url or "")


def normalize_message_text(value: str) -> str:
    return " ".join((value or "").strip().lower().split())


def create_background_task(coro, description: str):
    task = asyncio.create_task(coro)

    def _log_task_result(done_task: asyncio.Task):
        try:
            done_task.result()
        except asyncio.CancelledError:
            return
        except Exception as exc:
            log_error(f"{description} failed: {repr(exc)}")

    task.add_done_callback(_log_task_result)
    return task


def clear_session_state(user_id: str, client: NewAClient | None = None, clear_processed: bool = False):
    session_id = clean_whatsapp_identifier(user_id)
    current_client = sessions.get(session_id)
    if client is None or current_client is client:
        sessions.pop(session_id, None)
    connected_sessions.discard(session_id)
    active_qrs.pop(session_id, None)
    active_pairing_codes.pop(session_id, None)
    connect_errors.pop(session_id, None)
    outgoing_reply_texts.pop(session_id, None)
    session_store_info.pop(session_id, None)
    if clear_processed:
        session_started_at.pop(session_id, None)
        processed_message_ids.pop(session_id, None)


def prune_stale_connected_sessions() -> list[str]:
    stale_sessions = sorted(session_id for session_id in connected_sessions if session_id not in sessions)
    for session_id in stale_sessions:
        connected_sessions.discard(session_id)
    return stale_sessions


def whatsapp_identifier_candidates(*values: str | None) -> list[str]:
    candidates = []
    for value in values:
        if not value:
            continue

        cleaned = clean_whatsapp_identifier(value)
        candidates.extend(
            [
                cleaned,
                f"{cleaned}@s.whatsapp.net",
                f"{cleaned}:0@s.whatsapp.net",
            ]
        )
        if cleaned.startswith("+"):
            candidates.append(cleaned[1:])
        else:
            candidates.append(f"+{cleaned}")

    return list(dict.fromkeys(candidate for candidate in candidates if candidate))


def whatsapp_identifier_like_patterns(*values: str | None) -> list[str]:
    patterns = []
    for value in values:
        if not value:
            continue

        cleaned = clean_whatsapp_identifier(value)
        if not cleaned:
            continue

        raw_values = {cleaned}
        if cleaned.startswith("+"):
            raw_values.add(cleaned[1:])

        for raw in raw_values:
            patterns.extend(
                [
                    f"{raw}:%@s.whatsapp.net",
                    f"{raw}@%",
                    f"%{raw}%",
                ]
            )

    return list(dict.fromkeys(pattern for pattern in patterns if pattern))


def validate_whatsapp_database_url(database_url: str) -> str | None:
    if not database_url or not database_url.startswith("postgres"):
        return "WHATSAPP_DATABASE_URL atau DATABASE_URL Supabase/PostgreSQL wajib dikonfigurasi untuk WhatsApp production store"

    if settings.WHATSAPP_REQUIRE_DIRECT_DB and "pooler.supabase.com" in database_url:
        return (
            "WhatsApp store tidak boleh memakai Supabase pooler. "
            "Gunakan direct Postgres URL di WHATSAPP_DATABASE_URL, atau set WHATSAPP_REQUIRE_DIRECT_DB=false jika tetap ingin memaksa pooler."
        )

    return None


def ensure_store_schema(database_url: str, schema_name: str) -> None:
    if schema_name == PUBLIC_SCHEMA:
        return

    with connect(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema_name)))
        conn.commit()


def whatsapp_table_names(database_url: str, schema_name: str) -> list[str]:
    with connect(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = %s
                  AND (
                    table_name ILIKE 'whatsmeow%%'
                    OR table_name ILIKE 'whatsapp%%'
                    OR table_name ILIKE 'neonize%%'
                  )
                ORDER BY table_name
                """,
                (schema_name,),
            )
            return [row[0] for row in cur.fetchall()]


def store_device_phone(database_url: str, schema_name: str) -> str | None:
    with connect(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema = %s
                      AND table_name = 'whatsmeow_device'
                )
                """,
                (schema_name,),
            )
            if not cur.fetchone()[0]:
                return None

            cur.execute(
                sql.SQL("SELECT jid FROM {}.{} LIMIT 1").format(
                    sql.Identifier(schema_name),
                    sql.Identifier("whatsmeow_device"),
                )
            )
            row = cur.fetchone()
            if not row:
                return None
            return phone_from_jid(row[0])


def resolve_store_schema(database_url: str, session_id: str) -> tuple[str, str | None]:
    dedicated_schema = schema_for_session(session_id)
    ensure_store_schema(database_url, dedicated_schema)

    dedicated_phone = store_device_phone(database_url, dedicated_schema)
    if dedicated_phone:
        return dedicated_schema, dedicated_phone

    public_phone = store_device_phone(database_url, PUBLIC_SCHEMA)
    if public_phone and public_phone == session_id:
        return PUBLIC_SCHEMA, public_phone

    return dedicated_schema, None


def describe_database_error(exc: Exception) -> str:
    message = str(exc)
    if "could not translate host name" in message or isinstance(exc, socket.gaierror):
        return (
            f"{message}\n"
            "Host database tidak bisa di-resolve DNS. Pastikan project-ref Supabase benar, "
            "atau gunakan connection string yang dapat diakses dari jaringan ini."
        )
    return message


def reset_supabase_whatsapp_store(database_url: str, schema_name: str, user_id: str, phone_number: str | None) -> dict:
    candidates = whatsapp_identifier_candidates(user_id, phone_number)
    like_patterns = whatsapp_identifier_like_patterns(user_id, phone_number)
    deleted_rows: dict[str, int] = {}
    skipped_tables: dict[str, str] = {}

    ensure_store_schema(database_url, schema_name)
    with connect(database_url) as conn:
        conn.autocommit = False
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '60s'")
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = %s
                  AND (
                    table_name ILIKE 'whatsmeow%%'
                    OR table_name ILIKE 'whatsapp%%'
                    OR table_name ILIKE 'neonize%%'
                  )
                ORDER BY table_name
                """,
                (schema_name,),
            )
            tables = [row[0] for row in cur.fetchall()]

            if tables:
                query = sql.SQL("TRUNCATE {} RESTART IDENTITY CASCADE").format(
                    sql.SQL(", ").join(
                        sql.SQL("{}.{}").format(sql.Identifier(schema_name), sql.Identifier(table_name))
                        for table_name in tables
                    )
                )
                try:
                    before_counts = {}
                    for table_name in tables:
                        cur.execute(
                            sql.SQL("SELECT count(*) FROM {}.{}").format(
                                sql.Identifier(schema_name),
                                sql.Identifier(table_name),
                            )
                        )
                        before_counts[table_name] = cur.fetchone()[0]
                    cur.execute(query)
                    deleted_rows = {table: count for table, count in before_counts.items() if count}
                except Exception as exc:
                    skipped_tables["truncate"] = str(exc)

        conn.commit()

    return {
        "schema": schema_name,
        "candidates": candidates,
        "like_patterns": like_patterns,
        "deleted_rows": deleted_rows,
        "skipped_tables": skipped_tables,
    }


def supabase_pooler_multi_session_error() -> str:
    return (
        "Multi-session WhatsApp tidak bisa memakai Supabase pooler karena pooler tidak "
        "menjaga search_path/schema per koneksi. Gunakan direct Postgres URL di "
        "WHATSAPP_DATABASE_URL, atau pakai store lokal per-session."
    )


def prepare_supabase_store(
    database_url: str,
    session_id: str,
    user_id: str,
    phone_number: str | None,
    reset_store: bool,
) -> dict:
    store_schema, authenticated_phone = resolve_store_schema(database_url, session_id)

    if store_schema != PUBLIC_SCHEMA and is_supabase_pooler_url(database_url):
        raise RuntimeError(supabase_pooler_multi_session_error())

    reset_result = None
    if reset_store:
        reset_result = reset_supabase_whatsapp_store(database_url, store_schema, user_id, phone_number)
        print(f"Reset Supabase WhatsApp store untuk {session_id}: {reset_result}")
        authenticated_phone = None

    return {
        "database_name": database_url_for_schema(database_url, store_schema),
        "store": "supabase",
        "store_schema": store_schema,
        "authenticated_phone": authenticated_phone,
        "reset": reset_result,
        "warning": None,
    }


def prepare_whatsapp_store(
    session_id: str,
    user_id: str,
    phone_number: str | None,
    reset_store: bool,
) -> dict:
    mode = normalized_store_mode()

    if mode == "local":
        return prepare_local_store(session_id, reset_store=reset_store)

    db_url = settings.WHATSAPP_DATABASE_URL
    db_error = validate_whatsapp_database_url(db_url)
    if db_error:
        if mode == "auto":
            return prepare_local_store(session_id, reset_store=reset_store, warning=db_error)
        return {"error": db_error}

    try:
        return prepare_supabase_store(db_url, session_id, user_id, phone_number, reset_store)
    except Exception as exc:
        setup_error = describe_database_error(exc)
        if mode == "auto":
            return prepare_local_store(
                session_id,
                reset_store=reset_store,
                warning=f"Gagal menyiapkan Supabase store, memakai SQLite lokal: {setup_error}",
            )
        return {"error": f"Gagal menyiapkan WhatsApp store: {setup_error}"}


def sender_number_from_event(event: MessageEv) -> str:
    sender_jid = event.Info.MessageSource.Sender
    message_source = event.Info.MessageSource

    sender_number = sender_jid.User
    if sender_jid.Server == "lid":
        sender_number = jid_user(message_source, "SenderAlt") or jid_user(message_source, "ChatAlt") or message_source.Chat.User

    return clean_whatsapp_identifier(sender_number)


def jid_user(source, attr: str) -> str:
    jid = getattr(source, attr, None)
    return clean_whatsapp_identifier(getattr(jid, "User", None))


def is_allowed_sender(event: MessageEv, user_id: str) -> bool:
    allowed_number = clean_whatsapp_identifier(user_id)
    message_source = event.Info.MessageSource

    sender_candidates = {
        jid_user(message_source, "Sender"),
        jid_user(message_source, "SenderAlt"),
        jid_user(message_source, "Chat"),
        jid_user(message_source, "ChatAlt"),
    }
    sender_candidates.discard("")

    if message_source.IsFromMe:
        own_message_candidates = sender_candidates | {jid_user(message_source, "RecipientAlt")}
        own_message_candidates.discard("")
        return allowed_number in own_message_candidates

    return allowed_number in sender_candidates


def reset_processed_messages(user_id: str):
    session_started_at[user_id] = time.time()
    processed_message_ids[user_id] = set()


def remember_outgoing_reply(user_id: str, message: str):
    session_id = clean_whatsapp_identifier(user_id)
    normalized = normalize_message_text(message)
    if not normalized:
        return

    now = time.time()
    entries = [
        (text, created_at)
        for text, created_at in outgoing_reply_texts.get(session_id, [])
        if now - created_at < 120
    ]
    entries.append((normalized, now))
    outgoing_reply_texts[session_id] = entries[-25:]


def should_ignore_outgoing_reply(user_id: str, text: str) -> bool:
    session_id = clean_whatsapp_identifier(user_id)
    normalized = normalize_message_text(text)
    if not normalized:
        return False

    now = time.time()
    entries = []
    matched = False
    for item_text, created_at in outgoing_reply_texts.get(session_id, []):
        if now - created_at >= 120:
            continue
        if not matched and item_text == normalized:
            matched = True
            continue
        entries.append((item_text, created_at))

    if entries:
        outgoing_reply_texts[session_id] = entries
    else:
        outgoing_reply_texts.pop(session_id, None)

    return matched


def session_status(user_id: str | None = None) -> dict:
    stale_connected_sessions = prune_stale_connected_sessions()
    if user_id:
        session_id = clean_whatsapp_identifier(user_id)
        active = session_id in sessions
        connected = active and session_id in connected_sessions
        state = "connected" if connected else "starting" if active else "inactive"
        pairing_code = None if connected else active_pairing_codes.get(session_id)
        store_info = session_store_info.get(session_id, {})
        return {
            "session_id": session_id,
            "active": active,
            "connected": connected,
            "has_qr": session_id in active_qrs,
            "pairing_code": pairing_code,
            "store": store_info.get("store"),
            "store_schema": store_info.get("store_schema"),
            "store_path": store_info.get("store_path"),
            "store_warning": store_info.get("warning"),
            "started_at": session_started_at.get(session_id),
            "processed_count": len(processed_message_ids.get(session_id, set())),
            "state": state,
            "stale_connected": session_id in stale_connected_sessions,
        }

    return {
        "sessions": sorted(sessions.keys()),
        "connected_sessions": sorted(connected_sessions),
        "active_qrs": sorted(active_qrs.keys()),
        "active_pairing_codes": sorted(active_pairing_codes.keys()),
        "stores": session_store_info,
        "stale_connected_sessions": stale_connected_sessions,
    }


def message_id_from_event(event: MessageEv) -> str | None:
    for attr in ("ID", "Id", "MessageID", "MessageId"):
        value = getattr(event.Info, attr, None)
        if value:
            return str(value)
    return None


def message_timestamp_from_event(event: MessageEv) -> float | None:
    timestamp = getattr(event.Info, "Timestamp", None)
    if timestamp is None:
        return None

    if hasattr(timestamp, "timestamp"):
        return float(timestamp.timestamp())

    try:
        return float(timestamp)
    except (TypeError, ValueError):
        return None


def should_skip_message(event: MessageEv, user_id: str) -> bool:
    if not settings.WHATSAPP_PROCESS_OFFLINE_MESSAGES and is_offline_message(event):
        return True

    message_id = message_id_from_event(event)
    if message_id:
        seen_messages = processed_message_ids.setdefault(user_id, set())
        if message_id in seen_messages:
            return True
        seen_messages.add(message_id)

        if len(seen_messages) > 1000:
            processed_message_ids[user_id] = set(list(seen_messages)[-500:])

    cutoff = session_started_at.get(user_id)
    message_timestamp = message_timestamp_from_event(event)
    if cutoff and message_timestamp and message_timestamp < cutoff:
        return True

    return False


def is_offline_message(event: MessageEv) -> bool:
    for source in (event.Info, getattr(event, "Info", None)):
        if source is None:
            continue
        for attr in ("Offline", "IsOffline", "WasOffline"):
            value = getattr(source, attr, None)
            if value is not None:
                return bool(value)
    return False


def reply_later(client: NewAClient, message: str, event: MessageEv, user_id: str):
    async def _send():
        last_error = None
        for attempt in range(3):
            try:
                remember_outgoing_reply(user_id, message)
                await client.send_message(event.Info.MessageSource.Chat, message)
                return
            except Exception as exc:
                if "Wire format was corrupt" in str(exc):
                    return
                last_error = exc
                if "websocket not connected" not in str(exc) or attempt == 2:
                    break
                await asyncio.sleep(2)

        log_error(f"Send reply failed: {repr(last_error)}")

    create_background_task(_send(), f"send reply for {user_id}")


async def process_ai_message(client: NewAClient, event: MessageEv, user_msg: str, user_id: str):
    try:
        from app.services.auth_helper import BACKEND_URL, SECRET_KEY

        payload = {
            "message": user_msg,
            "whatsapp_number": clean_whatsapp_identifier(user_id),
            "session_user_id": None,
        }
        log_info(f"Prepared WhatsApp AI payload={payload}")

        timeout = httpx.Timeout(connect=5.0, read=60.0, write=10.0, pool=5.0)
        async with httpx.AsyncClient(timeout=timeout) as http_client:
            log_info(
                "Calling WhatsApp AI endpoint: "
                f"{BACKEND_URL}/agentic/internal/whatsapp/chat "
                f"payload={payload}"
            )
            res_chat = await http_client.post(
                f"{BACKEND_URL}/agentic/internal/whatsapp/chat",
                json=payload,
                headers={"X-Internal-API-Key": SECRET_KEY},
            )
            log_info(f"AI chat response: {res_chat.status_code} {res_chat.text[:500]}")

            if res_chat.status_code == 200:
                chat_result = res_chat.json()
                reply_text = extract_reply_text(chat_result)
                reply_later(client, reply_text, event, user_id)
            elif res_chat.status_code == 404:
                log_error(f"WhatsApp user not linked: {res_chat.status_code} - {res_chat.text}")
                reply_later(client, "Nomor WhatsApp Anda belum tertaut ke akun aplikasi.", event, user_id)
            else:
                log_error(f"Chat API Error: {res_chat.status_code} - {res_chat.text}")
                reply_later(client, "Maaf, AI gagal memproses permintaan Anda.", event, user_id)
    except httpx.TimeoutException as e:
        log_error(f"Timeout calling AI agent: {repr(e)}")
        reply_later(client, "Maaf, server AI terlalu lama merespons.", event, user_id)
    except Exception as e:
        log_error(f"Exception calling AI agent: {repr(e)}")
        reply_later(client, "Maaf, terjadi kesalahan koneksi ke server AI.", event, user_id)


async def process_incoming_message(client: NewAClient, event: MessageEv, text: str, user_id: str):
    text_lower = text.strip().lower()

    if text_lower == "ping":
        reply_later(client, "pong! Akun Anda terautentikasi dan siap digunakan.", event, user_id)
        return

    user_msg = text.strip()[4:].strip() if text_lower.startswith("bot:") else text.strip()
    if not user_msg:
        reply_later(client, "Ketik pesan setelah 'bot:' atau kirim pertanyaan langsung.", event, user_id)
        return

    if text_lower.startswith("bot:"):
        log_info(f"Received bot command text={text!r} session_user_id={user_id!r}")
    else:
        log_info(f"Received WhatsApp AI message text={text!r} session_user_id={user_id!r}")

    reply_later(client, "Memproses...", event, user_id)
    await process_ai_message(client, event, user_msg, user_id)


def extract_message_text(event: MessageEv) -> str:
    return event.Message.conversation or (
        event.Message.extendedTextMessage.text
        if event.Message.extendedTextMessage
        else ""
    )


async def process_message_event(client: NewAClient, event: MessageEv, user_id: str):
    try:
        text = await asyncio.to_thread(extract_message_text, event)
    except Exception as exc:
        log_error(f"Failed to extract WhatsApp message text: {exc!r}")
        return

    if not text.strip():
        return

    if event.Info.MessageSource.IsFromMe and should_ignore_outgoing_reply(user_id, text):
        log_info(f"Skipping own bot reply echo session_user_id={user_id!r}")
        return

    await process_incoming_message(client, event, text, user_id)


def start_client_connect(client: NewAClient, user_id: str):
    async def _connect():
        try:
            connect_errors.pop(user_id, None)
            await client.connect()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            connect_errors[user_id] = str(exc)
            log_error(f"WhatsApp connect failed for {user_id}: {repr(exc)}")
            clear_session_state(user_id, client=client)

    return create_background_task(_connect(), f"connect WhatsApp session {user_id}")


async def request_pairing_code(client: NewAClient, phone_number: str, session_id: str) -> str:
    last_error = None
    for _ in range(12):
        connect_error = connect_errors.get(session_id)
        if connect_error:
            raise RuntimeError(f"WhatsApp connect failed: {connect_error}")

        try:
            code = await client.PairPhone(phone_number, show_push_notification=True)
            code_text = str(code)
            active_pairing_codes[session_id] = code_text
            return code_text
        except Exception as exc:
            last_error = exc
            message = str(exc).lower()
            if "client is nil" not in message and "not connected" not in message:
                raise
            await asyncio.sleep(1.5)

    raise RuntimeError(str(last_error) if last_error else "Gagal membuat pairing code")


def bind_events(client: NewAClient, user_id: str):
    @client.event(ConnectedEv)
    async def on_connected(c: NewAClient, event: ConnectedEv):
        print(f"Client {user_id} connected!")
        connected_sessions.add(user_id)
        reset_processed_messages(user_id)
        if user_id in active_qrs:
            del active_qrs[user_id]
        active_pairing_codes.pop(user_id, None)

    @client.event(QREv)
    async def on_qr(c: NewAClient, event: QREv):
        print(f"New QR Code for {user_id} generated.")
        active_qrs[user_id] = event.Code

    @client.event(LoggedOutEv)
    async def on_logged_out(c: NewAClient, event: LoggedOutEv):
        print(f"Client {user_id} logged out.")
        clear_session_state(user_id, client=c, clear_processed=True)

    @client.event(MessageEv)
    async def on_message(c: NewAClient, event: MessageEv):
        chat_jid = event.Info.MessageSource.Chat

        # Abaikan pesan grup sedini mungkin, termasuk media/offline backlog.
        if chat_jid.Server == "g.us":
            log_info(f"Skipping group message for session_user_id={user_id!r}")
            return

        # Abaikan pesan dari nomor lain sedini mungkin, sebelum akses payload pesan.
        if not is_allowed_sender(event, user_id):
            log_info(
                "Skipping message from non-allowed sender "
                f"session_user_id={user_id!r} "
                f"Chat={event.Message.conversation!r} "
                f"sender={event.Info.MessageSource.Sender.User!r} "
                f"chat={event.Info.MessageSource.Chat.User!r} "
                f"from_me={event.Info.MessageSource.IsFromMe!r}"
            )
            return

        if should_skip_message(event, user_id):
            log_info(
                "Skipping stale/duplicate/offline message "
                f"session_user_id={user_id!r} "
                f"message_id={message_id_from_event(event)!r} "
                f"offline={is_offline_message(event)!r}"
            )
            return

        create_background_task(process_message_event(c, event, user_id), f"process WhatsApp message {user_id}")
        return


async def start_session(user_id: str, phone_number: str = None, reset_store: bool = False):
    """
    Start a WhatsApp session for a given user ID.
    If phone_number is provided, it will request a pairing code instead of QR.
    """
    whatsapp_session_id = clean_whatsapp_identifier(phone_number or user_id)
    connected_sessions.intersection_update(sessions.keys())

    if whatsapp_session_id in sessions:
        client = sessions[whatsapp_session_id]
        store_info = public_store_info(session_store_info.get(whatsapp_session_id))
        if not reset_store:
            if whatsapp_session_id in connected_sessions:
                return {
                    "message": "Session already authenticated",
                    "session_user_id": whatsapp_session_id,
                    "connected": True,
                    **store_info,
                }

            if phone_number:
                try:
                    code = await request_pairing_code(client, phone_number, whatsapp_session_id)
                    return {
                        "message": "Pairing code generated",
                        "pairing_code": code,
                        "session_user_id": whatsapp_session_id,
                        "connected": False,
                        **store_info,
                    }
                except Exception as e:
                    try:
                        await client.disconnect()
                    except Exception:
                        pass
                    clear_session_state(whatsapp_session_id, client=client, clear_processed=True)
                    return {"error": str(e)}

            return {
                "message": f"Session startup already active for {whatsapp_session_id}",
                "session_user_id": whatsapp_session_id,
                "connected": False,
                **store_info,
            }

        try:
            await client.disconnect()
        except Exception:
            pass
        clear_session_state(whatsapp_session_id, client=client, clear_processed=True)

    try:
        store_config = prepare_whatsapp_store(whatsapp_session_id, user_id, phone_number, reset_store)
    except Exception as exc:
        return {
            "error": f"Gagal menyiapkan WhatsApp store lokal: {exc}",
            "session_user_id": whatsapp_session_id,
        }

    if store_config.get("error"):
        return {
            "error": store_config["error"],
            "session_user_id": whatsapp_session_id,
        }

    store_info = public_store_info(store_config)
    if store_config["store"] == "supabase":
        print(
            "Menggunakan PostgreSQL/Supabase Database "
            f"schema {store_config.get('store_schema')} untuk session {whatsapp_session_id}"
        )
    else:
        print(f"Menggunakan SQLite lokal untuk session {whatsapp_session_id}: {store_config.get('store_path')}")

    client = NewAClient(store_config["database_name"], uuid=whatsapp_session_id)
    reset_processed_messages(whatsapp_session_id)

    # Bind events
    bind_events(client, whatsapp_session_id)

    # Save to sessions dictionary
    sessions[whatsapp_session_id] = client
    session_store_info[whatsapp_session_id] = store_info

    # Run the client in the background
    start_client_connect(client, whatsapp_session_id)

    if phone_number:
        for _ in range(10):
            if whatsapp_session_id in connected_sessions:
                return {
                    "message": "Session already authenticated",
                    "session_user_id": whatsapp_session_id,
                    "connected": True,
                    **store_info,
                    "reset": store_config.get("reset"),
                }
            await asyncio.sleep(0.5)

        try:
            code = await request_pairing_code(client, phone_number, whatsapp_session_id)
            return {
                "message": "Pairing code generated",
                "pairing_code": code,
                "session_user_id": whatsapp_session_id,
                **store_info,
                "reset": store_config.get("reset"),
            }
        except Exception as e:
            try:
                await client.disconnect()
            except Exception:
                pass
            clear_session_state(whatsapp_session_id, client=client, clear_processed=True)
            return {"error": str(e)}

    return {
        "message": f"Session startup initiated for {whatsapp_session_id}",
        "session_user_id": whatsapp_session_id,
        **store_info,
    }


def get_qr(user_id: str):
    """
    Get the latest QR code for a given user ID.
    """
    return active_qrs.get(clean_whatsapp_identifier(user_id))


async def send_whatsapp_message(user_id: str, to_phone: str, message: str):
    """
    Send a message using a specific user's connected session.
    """
    session_id = clean_whatsapp_identifier(user_id)
    client = sessions.get(session_id)
    if not client or session_id not in connected_sessions:
        raise Exception(f"No active connected session found for user {session_id}")

    target_jid = build_jid(to_phone)
    try:
        remember_outgoing_reply(session_id, message)
        await client.send_message(target_jid, message)
    except Exception as e:
        if "Wire format was corrupt" in str(e):
            # Mengabaikan bug internal neonize saat membaca return value (pesan tetap terkirim)
            pass
        else:
            raise e
