import re
import socket
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from psycopg2 import connect, sql

from app.config.config import settings
from app.services.whatsapp_common import (
    WHATSAPP_BOT_ROOT,
    clean_whatsapp_identifier,
    phone_from_jid,
)


PUBLIC_SCHEMA = "public"


def normalized_store_mode() -> str:
    mode = (settings.WHATSAPP_STORE_MODE or "auto").strip().lower()
    if mode in {"sqlite", "local", "file"}:
        return "local"
    if mode in {"postgres", "postgresql", "supabase"}:
        return "supabase"
    return "auto"


def local_store_directory() -> Path:
    configured = Path(settings.WHATSAPP_LOCAL_STORE_DIR or "sessions")
    if configured.is_absolute():
        return configured
    return WHATSAPP_BOT_ROOT / configured


def local_store_path(session_id: str) -> Path:
    safe_name = re.sub(r"[^a-zA-Z0-9_.-]+", "_", clean_whatsapp_identifier(session_id)).strip("._")
    if not safe_name:
        safe_name = "session"
    return local_store_directory() / f"{safe_name}.db"


def ensure_path_inside_local_store(path: Path) -> None:
    root = local_store_directory().resolve()
    target = path.resolve()
    if target != root and root not in target.parents:
        raise ValueError(f"Path store lokal tidak aman: {target}")


def reset_local_whatsapp_store(session_id: str) -> dict:
    db_path = local_store_path(session_id)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    deleted_files = []
    for target in (
        db_path,
        Path(f"{db_path}-wal"),
        Path(f"{db_path}-shm"),
        Path(f"{db_path}-journal"),
    ):
        ensure_path_inside_local_store(target)
        if target.exists():
            target.unlink()
            deleted_files.append(target.name)

    return {
        "path": str(db_path),
        "deleted_files": deleted_files,
    }


def prepare_local_store(session_id: str, reset_store: bool = False, warning: str | None = None) -> dict:
    reset_result = reset_local_whatsapp_store(session_id) if reset_store else None
    db_path = local_store_path(session_id)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    ensure_path_inside_local_store(db_path)

    return {
        "database_name": str(db_path),
        "store": "sqlite",
        "store_path": str(db_path),
        "store_schema": None,
        "authenticated_phone": None,
        "reset": reset_result,
        "warning": warning,
    }


def public_store_info(store_config: dict | None) -> dict:
    if not store_config:
        return {}

    allowed_keys = (
        "store",
        "store_schema",
        "store_path",
        "authenticated_phone",
        "warning",
    )
    return {
        key: store_config.get(key)
        for key in allowed_keys
        if store_config.get(key) is not None
    }


def schema_for_session(session_id: str) -> str:
    normalized = re.sub(r"[^a-z0-9_]+", "_", clean_whatsapp_identifier(session_id).lower()).strip("_")
    if not normalized:
        normalized = "session"
    return f"wa_{normalized}"[:63]


def database_url_for_schema(database_url: str, schema_name: str) -> str:
    if schema_name == PUBLIC_SCHEMA:
        return database_url

    parsed = urlsplit(database_url)
    query = dict(parse_qsl(parsed.query, keep_blank_values=True))
    query["options"] = f"-c search_path={schema_name}"
    return urlunsplit((parsed.scheme, parsed.netloc, parsed.path, urlencode(query), parsed.fragment))


def is_supabase_pooler_url(database_url: str) -> bool:
    return "pooler.supabase.com" in (database_url or "")


def whatsapp_identifier_candidates(*values: str | None) -> list[str]:
    candidates = []
    for value in values:
        if not value:
            continue

        cleaned = clean_whatsapp_identifier(value)
        candidates.extend(
            [
                cleaned,
                f"{cleaned}@s.whatsapp.net",
                f"{cleaned}:0@s.whatsapp.net",
            ]
        )
        if cleaned.startswith("+"):
            candidates.append(cleaned[1:])
        else:
            candidates.append(f"+{cleaned}")

    return list(dict.fromkeys(candidate for candidate in candidates if candidate))


def whatsapp_identifier_like_patterns(*values: str | None) -> list[str]:
    patterns = []
    for value in values:
        if not value:
            continue

        cleaned = clean_whatsapp_identifier(value)
        if not cleaned:
            continue

        raw_values = {cleaned}
        if cleaned.startswith("+"):
            raw_values.add(cleaned[1:])

        for raw in raw_values:
            patterns.extend(
                [
                    f"{raw}:%@s.whatsapp.net",
                    f"{raw}@%",
                    f"%{raw}%",
                ]
            )

    return list(dict.fromkeys(pattern for pattern in patterns if pattern))


def validate_whatsapp_database_url(database_url: str) -> str | None:
    if not database_url or not database_url.startswith("postgres"):
        return "WHATSAPP_DATABASE_URL atau DATABASE_URL Supabase/PostgreSQL wajib dikonfigurasi untuk WhatsApp production store"

    if settings.WHATSAPP_REQUIRE_DIRECT_DB and "pooler.supabase.com" in database_url:
        return (
            "WhatsApp store tidak boleh memakai Supabase pooler. "
            "Gunakan direct Postgres URL di WHATSAPP_DATABASE_URL, atau set WHATSAPP_REQUIRE_DIRECT_DB=false jika tetap ingin memaksa pooler."
        )

    return None


def ensure_store_schema(database_url: str, schema_name: str) -> None:
    if schema_name == PUBLIC_SCHEMA:
        return

    with connect(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema_name)))
        conn.commit()


def whatsapp_table_names(database_url: str, schema_name: str) -> list[str]:
    with connect(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = %s
                  AND (
                    table_name ILIKE 'whatsmeow%%'
                    OR table_name ILIKE 'whatsapp%%'
                    OR table_name ILIKE 'neonize%%'
                  )
                ORDER BY table_name
                """,
                (schema_name,),
            )
            return [row[0] for row in cur.fetchall()]


def store_device_phone(database_url: str, schema_name: str) -> str | None:
    with connect(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM information_schema.tables
                    WHERE table_schema = %s
                      AND table_name = 'whatsmeow_device'
                )
                """,
                (schema_name,),
            )
            if not cur.fetchone()[0]:
                return None

            cur.execute(
                sql.SQL("SELECT jid FROM {}.{} LIMIT 1").format(
                    sql.Identifier(schema_name),
                    sql.Identifier("whatsmeow_device"),
                )
            )
            row = cur.fetchone()
            if not row:
                return None
            return phone_from_jid(row[0])


def resolve_store_schema(database_url: str, session_id: str) -> tuple[str, str | None]:
    dedicated_schema = schema_for_session(session_id)
    ensure_store_schema(database_url, dedicated_schema)

    dedicated_phone = store_device_phone(database_url, dedicated_schema)
    if dedicated_phone:
        return dedicated_schema, dedicated_phone

    public_phone = store_device_phone(database_url, PUBLIC_SCHEMA)
    if public_phone and public_phone == session_id:
        return PUBLIC_SCHEMA, public_phone

    return dedicated_schema, None


def describe_database_error(exc: Exception) -> str:
    message = str(exc)
    if "could not translate host name" in message or isinstance(exc, socket.gaierror):
        return (
            f"{message}\n"
            "Host database tidak bisa di-resolve DNS. Pastikan project-ref Supabase benar, "
            "atau gunakan connection string yang dapat diakses dari jaringan ini."
        )
    return message


def reset_supabase_whatsapp_store(database_url: str, schema_name: str, user_id: str, phone_number: str | None) -> dict:
    candidates = whatsapp_identifier_candidates(user_id, phone_number)
    like_patterns = whatsapp_identifier_like_patterns(user_id, phone_number)
    deleted_rows: dict[str, int] = {}
    skipped_tables: dict[str, str] = {}

    ensure_store_schema(database_url, schema_name)
    with connect(database_url) as conn:
        conn.autocommit = False
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '60s'")
            cur.execute(
                """
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = %s
                  AND (
                    table_name ILIKE 'whatsmeow%%'
                    OR table_name ILIKE 'whatsapp%%'
                    OR table_name ILIKE 'neonize%%'
                  )
                ORDER BY table_name
                """,
                (schema_name,),
            )
            tables = [row[0] for row in cur.fetchall()]

            if tables:
                query = sql.SQL("TRUNCATE {} RESTART IDENTITY CASCADE").format(
                    sql.SQL(", ").join(
                        sql.SQL("{}.{}").format(sql.Identifier(schema_name), sql.Identifier(table_name))
                        for table_name in tables
                    )
                )
                try:
                    before_counts = {}
                    for table_name in tables:
                        cur.execute(
                            sql.SQL("SELECT count(*) FROM {}.{}").format(
                                sql.Identifier(schema_name),
                                sql.Identifier(table_name),
                            )
                        )
                        before_counts[table_name] = cur.fetchone()[0]
                    cur.execute(query)
                    deleted_rows = {table: count for table, count in before_counts.items() if count}
                except Exception as exc:
                    skipped_tables["truncate"] = str(exc)

        conn.commit()

    return {
        "schema": schema_name,
        "candidates": candidates,
        "like_patterns": like_patterns,
        "deleted_rows": deleted_rows,
        "skipped_tables": skipped_tables,
    }


def supabase_pooler_multi_session_error() -> str:
    return (
        "Multi-session WhatsApp tidak bisa memakai Supabase pooler karena pooler tidak "
        "menjaga search_path/schema per koneksi. Gunakan direct Postgres URL di "
        "WHATSAPP_DATABASE_URL, atau pakai store lokal per-session."
    )


def prepare_supabase_store(
    database_url: str,
    session_id: str,
    user_id: str,
    phone_number: str | None,
    reset_store: bool,
) -> dict:
    store_schema, authenticated_phone = resolve_store_schema(database_url, session_id)

    if store_schema != PUBLIC_SCHEMA and is_supabase_pooler_url(database_url):
        raise RuntimeError(supabase_pooler_multi_session_error())

    reset_result = None
    if reset_store:
        reset_result = reset_supabase_whatsapp_store(database_url, store_schema, user_id, phone_number)
        print(f"Reset Supabase WhatsApp store untuk {session_id}: {reset_result}")
        authenticated_phone = None

    return {
        "database_name": database_url_for_schema(database_url, store_schema),
        "store": "supabase",
        "store_schema": store_schema,
        "authenticated_phone": authenticated_phone,
        "reset": reset_result,
        "warning": None,
    }


def prepare_whatsapp_store(
    session_id: str,
    user_id: str,
    phone_number: str | None,
    reset_store: bool,
) -> dict:
    mode = normalized_store_mode()

    if mode == "local":
        return prepare_local_store(session_id, reset_store=reset_store)

    db_url = settings.WHATSAPP_DATABASE_URL
    db_error = validate_whatsapp_database_url(db_url)
    if db_error:
        if mode == "auto":
            return prepare_local_store(session_id, reset_store=reset_store, warning=db_error)
        return {"error": db_error}

    try:
        return prepare_supabase_store(db_url, session_id, user_id, phone_number, reset_store)
    except Exception as exc:
        setup_error = describe_database_error(exc)
        if mode == "auto":
            return prepare_local_store(
                session_id,
                reset_store=reset_store,
                warning=f"Gagal menyiapkan Supabase store, memakai SQLite lokal: {setup_error}",
            )
        return {"error": f"Gagal menyiapkan WhatsApp store: {setup_error}"}
