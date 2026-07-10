from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from app.services.whatsapp_service import (
    start_session,
    get_qr,
    reset_processed_messages,
    send_whatsapp_message,
    session_status,
)

router = APIRouter()

class SessionRequest(BaseModel):
    user_id: str
    phone_number: str = None  # Optional phone number for pairing code
    reset_store: bool = False

class MessageRequest(BaseModel):
    user_id: str
    phone: str
    message: str

@router.post("/start-session")
async def api_start_session(req: SessionRequest):
    if not req.user_id:
        raise HTTPException(status_code=400, detail="user_id is required")
    
    result = await start_session(req.user_id, req.phone_number, reset_store=req.reset_store)
    return result

@router.get("/get-qr/{user_id}")
async def api_get_qr(user_id: str):
    qr = get_qr(user_id)
    if qr:
        return {"status": "ready", "qr": qr}
    return {"status": "waiting", "message": "No QR code available yet or already connected."}

@router.get("/session-status")
async def api_session_status():
    return session_status()

@router.get("/session-status/{user_id}")
async def api_session_status_by_user(user_id: str):
    return session_status(user_id)

@router.post("/send-message")
async def api_send_message(req: MessageRequest):
    if not req.user_id or not req.phone or not req.message:
        raise HTTPException(status_code=400, detail="user_id, phone, and message are required")
    
    try:
        await send_whatsapp_message(req.user_id, req.phone, req.message)
        return {"status": "sent", "message": "Message sent successfully"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/reset-processed/{user_id}")
async def api_reset_processed(user_id: str):
    reset_processed_messages(user_id)
    return {"status": "reset", "message": f"Processed message window reset for {user_id}"}
