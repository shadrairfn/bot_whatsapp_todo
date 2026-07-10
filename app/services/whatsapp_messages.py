import asyncio
import time
from collections import deque
from dataclasses import dataclass

import httpx
from neonize.aioze.client import NewAClient
from neonize.aioze.events import MessageEv

from app.config.config import settings
from app.services.whatsapp_common import (
    clean_whatsapp_identifier,
    create_background_task,
    extract_reply_text,
    log_error,
    log_info,
)
from app.services.whatsapp_state import (
    control_notice_sent_at,
    last_ai_request_started_at,
    message_queues,
    processed_message_ids,
    queue_processing_users,
    queue_worker_tasks,
    rate_limit_history,
    remember_outgoing_reply,
    session_started_at,
    should_ignore_outgoing_reply,
)


@dataclass
class QueuedMessage:
    client: NewAClient
    event: MessageEv
    text: str
    enqueued_at: float


def chat_queue_max_size() -> int:
    return max(1, settings.WHATSAPP_CHAT_QUEUE_MAX_SIZE)


def chat_rate_limit_messages() -> int:
    return settings.WHATSAPP_CHAT_RATE_LIMIT_MESSAGES


def chat_rate_limit_window_seconds() -> float:
    return max(1.0, settings.WHATSAPP_CHAT_RATE_LIMIT_WINDOW_SECONDS)


def chat_min_seconds_between_messages() -> float:
    return max(0.0, settings.WHATSAPP_CHAT_MIN_SECONDS_BETWEEN_MESSAGES)


def get_message_queue(user_id: str) -> asyncio.Queue:
    session_id = clean_whatsapp_identifier(user_id)
    queue = message_queues.get(session_id)
    if queue is None:
        queue = asyncio.Queue(maxsize=chat_queue_max_size())
        message_queues[session_id] = queue
    return queue


def check_chat_rate_limit(user_id: str) -> tuple[bool, int]:
    limit = chat_rate_limit_messages()
    if limit <= 0:
        return True, 0

    session_id = clean_whatsapp_identifier(user_id)
    now = time.monotonic()
    window = chat_rate_limit_window_seconds()
    history = rate_limit_history.setdefault(session_id, deque())

    while history and now - history[0] >= window:
        history.popleft()

    if len(history) >= limit:
        retry_after = max(1, int(window - (now - history[0])) + 1)
        return False, retry_after

    history.append(now)
    return True, 0


def should_send_control_notice(user_id: str, notice_key: str, cooldown_seconds: float = 15.0) -> bool:
    session_id = clean_whatsapp_identifier(user_id)
    key = (session_id, notice_key)
    now = time.monotonic()
    last_sent_at = control_notice_sent_at.get(key)
    if last_sent_at and now - last_sent_at < cooldown_seconds:
        return False

    control_notice_sent_at[key] = now
    return True


def queue_worker_running(user_id: str) -> bool:
    task = queue_worker_tasks.get(clean_whatsapp_identifier(user_id))
    return bool(task and not task.done())


def chat_queue_status(user_id: str) -> dict:
    session_id = clean_whatsapp_identifier(user_id)
    queue = message_queues.get(session_id)
    limit = chat_rate_limit_messages()
    window = chat_rate_limit_window_seconds()
    now = time.monotonic()
    history = rate_limit_history.get(session_id, deque())
    recent_history = deque(timestamp for timestamp in history if now - timestamp < window)
    if recent_history:
        rate_limit_history[session_id] = recent_history
    else:
        rate_limit_history.pop(session_id, None)

    return {
        "size": queue.qsize() if queue else 0,
        "max_size": chat_queue_max_size(),
        "processing": session_id in queue_processing_users,
        "worker_running": queue_worker_running(session_id),
        "rate_limit_messages": limit,
        "rate_limit_window_seconds": window,
        "rate_limit_remaining": None if limit <= 0 else max(0, limit - len(recent_history)),
        "min_seconds_between_messages": chat_min_seconds_between_messages(),
    }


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


async def wait_for_chat_rate_slot(user_id: str):
    min_interval = chat_min_seconds_between_messages()
    if min_interval <= 0:
        return

    session_id = clean_whatsapp_identifier(user_id)
    last_started_at = last_ai_request_started_at.get(session_id)
    now = time.monotonic()
    if last_started_at is not None:
        wait_seconds = min_interval - (now - last_started_at)
        if wait_seconds > 0:
            await asyncio.sleep(wait_seconds)

    last_ai_request_started_at[session_id] = time.monotonic()


async def process_message_queue(user_id: str):
    session_id = clean_whatsapp_identifier(user_id)
    queue = message_queues.get(session_id)
    if queue is None:
        return

    queue_processing_users.add(session_id)
    try:
        while True:
            try:
                queued_message = queue.get_nowait()
            except asyncio.QueueEmpty:
                break

            try:
                await wait_for_chat_rate_slot(session_id)
                await process_incoming_message(
                    queued_message.client,
                    queued_message.event,
                    queued_message.text,
                    session_id,
                )
            finally:
                queue.task_done()
    finally:
        queue_processing_users.discard(session_id)
        if queue.empty():
            message_queues.pop(session_id, None)

        current_task = asyncio.current_task()
        if queue_worker_tasks.get(session_id) is current_task:
            queue_worker_tasks.pop(session_id, None)


def ensure_message_queue_worker(user_id: str):
    session_id = clean_whatsapp_identifier(user_id)
    if queue_worker_running(session_id):
        return

    queue_worker_tasks[session_id] = create_background_task(
        process_message_queue(session_id),
        f"process WhatsApp chat queue {session_id}",
    )


async def enqueue_incoming_message(client: NewAClient, event: MessageEv, text: str, user_id: str):
    session_id = clean_whatsapp_identifier(user_id)
    text_lower = text.strip().lower()

    if text_lower == "ping":
        reply_later(client, "pong! Akun Anda terautentikasi dan siap digunakan.", event, session_id)
        return

    user_msg = text.strip()[4:].strip() if text_lower.startswith("bot:") else text.strip()
    if not user_msg:
        reply_later(client, "Ketik pesan setelah 'bot:' atau kirim pertanyaan langsung.", event, session_id)
        return

    queue = get_message_queue(session_id)
    if queue.full():
        if should_send_control_notice(session_id, "queue_full"):
            reply_later(
                client,
                (
                    "Antrean pesan Anda sedang penuh. "
                    "Tunggu balasan sebelumnya selesai, lalu kirim lagi."
                ),
                event,
                session_id,
            )
        log_info(f"Rejected WhatsApp message because queue is full session_user_id={session_id!r}")
        return

    allowed, retry_after = check_chat_rate_limit(session_id)
    if not allowed:
        if should_send_control_notice(session_id, "rate_limited"):
            reply_later(
                client,
                f"Terlalu banyak pesan dalam waktu singkat. Coba lagi sekitar {retry_after} detik lagi.",
                event,
                session_id,
            )
        log_info(
            "Rejected WhatsApp message because rate limit exceeded "
            f"session_user_id={session_id!r} retry_after={retry_after}"
        )
        return

    await queue.put(
        QueuedMessage(
            client=client,
            event=event,
            text=text,
            enqueued_at=time.monotonic(),
        )
    )

    pending_position = queue.qsize() + (1 if session_id in queue_processing_users else 0)
    if pending_position > 1:
        reply_later(
            client,
            f"Pesan masuk antrean. Posisi Anda: {pending_position}.",
            event,
            session_id,
        )

    log_info(
        "Queued WhatsApp message "
        f"session_user_id={session_id!r} queue_size={queue.qsize()} position={pending_position}"
    )
    ensure_message_queue_worker(session_id)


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

    await enqueue_incoming_message(client, event, text, user_id)
