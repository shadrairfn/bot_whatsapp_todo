import os
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from app.api.bot_api import router as bot_router
from app.services.whatsapp_service import start_session, sessions
from app.config.config import settings
from dotenv import load_dotenv

load_dotenv()


def normalize_user_id(raw_user: str) -> str | None:
    user_id = raw_user.strip().split(":")[0].split("@")[0]
    if not user_id.isdigit():
        return None
    return user_id


def configured_auto_start_users() -> set[str]:
    raw_users = settings.WHATSAPP_AUTO_START_USERS.strip()
    if not raw_users:
        return set()

    return {
        normalized
        for user in raw_users.split(",")
        if (normalized := normalize_user_id(user))
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    auto_start_users = configured_auto_start_users()
    
    if not auto_start_users:
        print("Auto-start WhatsApp dari Supabase dilewati. Set WHATSAPP_AUTO_START_USERS untuk production.")

    for user_id in sorted(auto_start_users):
        print(f"Auto-starting WhatsApp session for {user_id} dari konfigurasi")
        result = await start_session(user_id)
        if isinstance(result, dict) and result.get("error"):
            print(f"Gagal auto-start WhatsApp session {user_id}: {result['error']}")
    
    yield
    
    # Clean up on shutdown
    for user_id, client in sessions.items():
        try:
            await client.disconnect()
        except Exception:
            pass
            
    os._exit(0)  # Ensure background C/Go threads from neonize exit cleanly

app = FastAPI(
    title="WhatsApp Bot Microservice",
    description="Microservice for handling multi-session WhatsApp bot interactions via Neonize",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://127.0.0.1:5173"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(bot_router)

@app.get("/")
def read_root():
    return {"message": "WhatsApp Bot Microservice is running!"}
