import asyncio
import logging
from pathlib import Path


logger = logging.getLogger("whatsapp_bot")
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
