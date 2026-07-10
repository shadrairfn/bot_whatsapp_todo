from typing import Any

from app.config.config import settings


def _load_device_props_type():
    try:
        from neonize.aioze.client import DeviceProps as AioDeviceProps

        return AioDeviceProps
    except Exception:
        pass

    try:
        from neonize.client import DeviceProps as SyncDeviceProps

        return SyncDeviceProps
    except Exception:
        pass

    try:
        from neonize.proto.waCompanionReg.WAWebProtobufsCompanionReg_pb2 import DeviceProps as ProtoDeviceProps

        return ProtoDeviceProps
    except Exception:
        pass

    try:
        from neonize.proto.waCompanionReg.WACompanionReg_pb2 import DeviceProps as LegacyProtoDeviceProps

        return LegacyProtoDeviceProps
    except Exception:
        return None


try:
    DeviceProps = _load_device_props_type()
except Exception:
    DeviceProps = None


def _non_negative(value: int) -> int:
    return max(0, int(value or 0))


def _set_proto_field(message: Any, field_name: str, value: Any) -> None:
    if hasattr(message, field_name):
        setattr(message, field_name, value)


def _disable_optional_history_features(history_config: Any) -> None:
    for field_name in (
        "supportCallLogHistory",
        "supportBotUserAgentChatHistory",
        "supportCagReactionsAndPolls",
        "supportBizHostedMsg",
        "supportRecentSyncChunkMessageCountTuning",
        "supportHostedGroupMsg",
        "supportFbidBotChatHistory",
        "supportAddOnHistorySyncMigration",
        "supportMessageAssociation",
        "supportGroupHistory",
        "onDemandReady",
        "supportGuestChat",
        "completeOnDemandReady",
        "supportManusHistory",
        "supportHatchHistory",
        "supportInlineContacts",
    ):
        _set_proto_field(history_config, field_name, False)


def build_device_props() -> Any | None:
    if not settings.WHATSAPP_MINIMIZE_HISTORY_SYNC or DeviceProps is None:
        return None

    props = DeviceProps(
        os="Neonize",
        platformType=getattr(DeviceProps, "SAFARI", 5),
    )
    _set_proto_field(props, "requireFullSync", settings.WHATSAPP_REQUIRE_FULL_SYNC)

    history_config = DeviceProps.HistorySyncConfig()
    _set_proto_field(
        history_config,
        "fullSyncDaysLimit",
        _non_negative(settings.WHATSAPP_HISTORY_FULL_SYNC_DAYS_LIMIT),
    )
    _set_proto_field(
        history_config,
        "recentSyncDaysLimit",
        _non_negative(settings.WHATSAPP_HISTORY_RECENT_SYNC_DAYS_LIMIT),
    )
    _set_proto_field(
        history_config,
        "fullSyncSizeMbLimit",
        _non_negative(settings.WHATSAPP_HISTORY_FULL_SYNC_SIZE_MB_LIMIT),
    )
    _set_proto_field(
        history_config,
        "storageQuotaMb",
        _non_negative(settings.WHATSAPP_HISTORY_STORAGE_QUOTA_MB),
    )
    _set_proto_field(
        history_config,
        "initialSyncMaxMessagesPerChat",
        _non_negative(settings.WHATSAPP_HISTORY_INITIAL_SYNC_MAX_MESSAGES_PER_CHAT),
    )
    _set_proto_field(
        history_config,
        "thumbnailSyncDaysLimit",
        _non_negative(settings.WHATSAPP_HISTORY_THUMBNAIL_SYNC_DAYS_LIMIT),
    )
    _set_proto_field(
        history_config,
        "inlineInitialPayloadInE2EeMsg",
        settings.WHATSAPP_HISTORY_INLINE_INITIAL_PAYLOAD,
    )
    _disable_optional_history_features(history_config)

    if hasattr(props, "historySyncConfig"):
        props.historySyncConfig.CopyFrom(history_config)

    return props


def history_sync_status() -> dict:
    supported = DeviceProps is not None
    props = build_device_props()
    return {
        "minimize_history_sync": settings.WHATSAPP_MINIMIZE_HISTORY_SYNC,
        "device_props_supported": supported,
        "device_props_applied": props is not None,
        "mode": "minimal" if props is not None else "default",
        "process_offline_messages": settings.WHATSAPP_PROCESS_OFFLINE_MESSAGES,
        "require_full_sync": settings.WHATSAPP_REQUIRE_FULL_SYNC,
        "full_sync_days_limit": _non_negative(settings.WHATSAPP_HISTORY_FULL_SYNC_DAYS_LIMIT),
        "recent_sync_days_limit": _non_negative(settings.WHATSAPP_HISTORY_RECENT_SYNC_DAYS_LIMIT),
        "initial_sync_max_messages_per_chat": _non_negative(
            settings.WHATSAPP_HISTORY_INITIAL_SYNC_MAX_MESSAGES_PER_CHAT
        ),
    }
