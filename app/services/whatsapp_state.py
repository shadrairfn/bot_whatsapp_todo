import time

from neonize.aioze.client import NewAClient

from app.services.whatsapp_common import clean_whatsapp_identifier, normalize_message_text


sessions = {}  # { user_id: NewAClient }
active_qrs = {}  # { user_id: qr_string }
active_pairing_codes = {}  # { user_id: pairing_code }
session_started_at = {}  # { user_id: unix_timestamp }
processed_message_ids = {}  # { user_id: set(message_id) }
connected_sessions = set()
connect_errors = {}  # { user_id: error_message }
outgoing_reply_texts = {}  # { user_id: [(normalized_text, timestamp)] }
session_store_info = {}  # { user_id: store metadata }
message_queues = {}  # { user_id: asyncio.Queue[QueuedMessage] }
queue_worker_tasks = {}  # { user_id: asyncio.Task }
queue_processing_users = set()
rate_limit_history = {}  # { user_id: deque[timestamp] }
last_ai_request_started_at = {}  # { user_id: monotonic_timestamp }
control_notice_sent_at = {}  # { (user_id, notice_key): monotonic_timestamp }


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
    worker_task = queue_worker_tasks.pop(session_id, None)
    if worker_task and not worker_task.done():
        worker_task.cancel()
    message_queues.pop(session_id, None)
    queue_processing_users.discard(session_id)
    rate_limit_history.pop(session_id, None)
    last_ai_request_started_at.pop(session_id, None)
    for notice_key in list(control_notice_sent_at):
        if notice_key[0] == session_id:
            control_notice_sent_at.pop(notice_key, None)
    if clear_processed:
        session_started_at.pop(session_id, None)
        processed_message_ids.pop(session_id, None)


def prune_stale_connected_sessions() -> list[str]:
    stale_sessions = sorted(session_id for session_id in connected_sessions if session_id not in sessions)
    for session_id in stale_sessions:
        connected_sessions.discard(session_id)
    return stale_sessions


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
