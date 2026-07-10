import os
from dotenv import load_dotenv

load_dotenv()


def env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def env_bool(name: str, default: bool) -> bool:
    raw_value = os.getenv(name)
    if raw_value is None:
        return default
    return raw_value.strip().lower() in {"1", "true", "yes", "on"}


class Settings:
    DATABASE_URL: str = os.getenv(
        "DATABASE_URL"
    )
    WHATSAPP_DATABASE_URL: str = os.getenv("WHATSAPP_DATABASE_URL") or DATABASE_URL
    WHATSAPP_STORE_MODE: str = os.getenv("WHATSAPP_STORE_MODE", "auto").lower()
    WHATSAPP_LOCAL_STORE_DIR: str = os.getenv("WHATSAPP_LOCAL_STORE_DIR", "sessions")
    WHATSAPP_AUTO_START_USERS: str = os.getenv("WHATSAPP_AUTO_START_USERS", "")
    WHATSAPP_REQUIRE_DIRECT_DB: bool = os.getenv("WHATSAPP_REQUIRE_DIRECT_DB", "true").lower() not in {
        "0",
        "false",
        "no",
    }
    WHATSAPP_PROCESS_OFFLINE_MESSAGES: bool = env_bool("WHATSAPP_PROCESS_OFFLINE_MESSAGES", False)
    WHATSAPP_MINIMIZE_HISTORY_SYNC: bool = env_bool("WHATSAPP_MINIMIZE_HISTORY_SYNC", True)
    WHATSAPP_REQUIRE_FULL_SYNC: bool = env_bool("WHATSAPP_REQUIRE_FULL_SYNC", False)
    WHATSAPP_HISTORY_FULL_SYNC_DAYS_LIMIT: int = env_int("WHATSAPP_HISTORY_FULL_SYNC_DAYS_LIMIT", 0)
    WHATSAPP_HISTORY_RECENT_SYNC_DAYS_LIMIT: int = env_int("WHATSAPP_HISTORY_RECENT_SYNC_DAYS_LIMIT", 0)
    WHATSAPP_HISTORY_FULL_SYNC_SIZE_MB_LIMIT: int = env_int(
        "WHATSAPP_HISTORY_FULL_SYNC_SIZE_MB_LIMIT",
        0,
    )
    WHATSAPP_HISTORY_STORAGE_QUOTA_MB: int = env_int("WHATSAPP_HISTORY_STORAGE_QUOTA_MB", 0)
    WHATSAPP_HISTORY_INITIAL_SYNC_MAX_MESSAGES_PER_CHAT: int = env_int(
        "WHATSAPP_HISTORY_INITIAL_SYNC_MAX_MESSAGES_PER_CHAT",
        0,
    )
    WHATSAPP_HISTORY_THUMBNAIL_SYNC_DAYS_LIMIT: int = env_int(
        "WHATSAPP_HISTORY_THUMBNAIL_SYNC_DAYS_LIMIT",
        0,
    )
    WHATSAPP_HISTORY_INLINE_INITIAL_PAYLOAD: bool = env_bool(
        "WHATSAPP_HISTORY_INLINE_INITIAL_PAYLOAD",
        False,
    )
    WHATSAPP_CHAT_QUEUE_MAX_SIZE: int = env_int("WHATSAPP_CHAT_QUEUE_MAX_SIZE", 10)
    WHATSAPP_CHAT_RATE_LIMIT_MESSAGES: int = env_int("WHATSAPP_CHAT_RATE_LIMIT_MESSAGES", 6)
    WHATSAPP_CHAT_RATE_LIMIT_WINDOW_SECONDS: float = env_float(
        "WHATSAPP_CHAT_RATE_LIMIT_WINDOW_SECONDS",
        60.0,
    )
    WHATSAPP_CHAT_MIN_SECONDS_BETWEEN_MESSAGES: float = env_float(
        "WHATSAPP_CHAT_MIN_SECONDS_BETWEEN_MESSAGES",
        2.0,
    )

settings = Settings()
