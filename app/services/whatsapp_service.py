import asyncio

from neonize.aioze.client import NewAClient
from neonize.utils.jid import build_jid

from app.services.whatsapp_common import clean_whatsapp_identifier
from app.services.whatsapp_events import bind_events, request_pairing_code, start_client_connect
from app.services.whatsapp_history import build_device_props, history_sync_status
from app.services.whatsapp_messages import chat_queue_status
from app.services.whatsapp_state import (
    active_pairing_codes,
    active_qrs,
    clear_session_state,
    connected_sessions,
    message_queues,
    processed_message_ids,
    prune_stale_connected_sessions,
    queue_processing_users,
    remember_outgoing_reply,
    reset_processed_messages,
    session_started_at,
    session_store_info,
    sessions,
)
from app.services.whatsapp_store import prepare_whatsapp_store, public_store_info


def session_status(user_id: str | None = None) -> dict:
    stale_connected_sessions = prune_stale_connected_sessions()
    history_sync = history_sync_status()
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
            "chat_queue": chat_queue_status(session_id),
            "history_sync": history_sync,
            "state": state,
            "stale_connected": session_id in stale_connected_sessions,
        }

    return {
        "sessions": sorted(sessions.keys()),
        "connected_sessions": sorted(connected_sessions),
        "active_qrs": sorted(active_qrs.keys()),
        "active_pairing_codes": sorted(active_pairing_codes.keys()),
        "stores": session_store_info,
        "chat_queues": {
            session_id: chat_queue_status(session_id)
            for session_id in sorted(set(message_queues) | queue_processing_users)
        },
        "history_sync": history_sync,
        "stale_connected_sessions": stale_connected_sessions,
    }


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
                    "history_sync": history_sync_status(),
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
                        "history_sync": history_sync_status(),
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
                "history_sync": history_sync_status(),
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

    history_sync = history_sync_status()
    print(
        "WhatsApp history sync "
        f"mode={history_sync.get('mode')} "
        f"device_props_applied={history_sync.get('device_props_applied')} "
        f"process_offline_messages={history_sync.get('process_offline_messages')}"
    )

    client = NewAClient(
        store_config["database_name"],
        props=build_device_props(),
        uuid=whatsapp_session_id,
    )
    reset_processed_messages(whatsapp_session_id)

    bind_events(client, whatsapp_session_id)
    sessions[whatsapp_session_id] = client
    session_store_info[whatsapp_session_id] = store_info
    start_client_connect(client, whatsapp_session_id)

    if phone_number:
        for _ in range(10):
            if whatsapp_session_id in connected_sessions:
                return {
                    "message": "Session already authenticated",
                    "session_user_id": whatsapp_session_id,
                    "connected": True,
                    "history_sync": history_sync_status(),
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
                "history_sync": history_sync_status(),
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
        "history_sync": history_sync_status(),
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
            return
        raise
