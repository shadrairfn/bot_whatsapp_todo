import asyncio

from neonize.aioze.client import NewAClient
from neonize.aioze.events import ConnectedEv, LoggedOutEv, MessageEv, QREv

from app.services.whatsapp_common import create_background_task, log_error, log_info
from app.services.whatsapp_messages import (
    is_allowed_sender,
    is_offline_message,
    message_id_from_event,
    process_message_event,
    should_skip_message,
)
from app.services.whatsapp_state import (
    active_pairing_codes,
    active_qrs,
    clear_session_state,
    connect_errors,
    connected_sessions,
    reset_processed_messages,
)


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

        if chat_jid.Server == "g.us":
            log_info(f"Skipping group message for session_user_id={user_id!r}")
            return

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
