import os
from dotenv import load_dotenv

load_dotenv()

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
    WHATSAPP_PROCESS_OFFLINE_MESSAGES: bool = os.getenv(
        "WHATSAPP_PROCESS_OFFLINE_MESSAGES", "false"
    ).lower() in {
        "1",
        "true",
        "yes",
    }

settings = Settings()
