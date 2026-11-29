import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Tuple

from config import DOWNLOAD_LIMIT, UPLOAD_LIMIT

DB_PATH = Path("proxy_guard.db")


def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=15)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    return conn


def init_db() -> None:
    with _connect() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS blocked_domains (
                domain TEXT PRIMARY KEY,
                added_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS domain_usage (
                usage_date TEXT NOT NULL,
                domain TEXT NOT NULL,
                bytes_used INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (usage_date, domain)
            );

            CREATE TABLE IF NOT EXISTS traffic_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                delta_bytes INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS client_devices (
                ip TEXT PRIMARY KEY,
                last_seen INTEGER NOT NULL,
                bytes_used INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_traffic_ts ON traffic_log(ts);
            """
        )

        # Migrate a previously configured nonzero /speed value when adding
        # directional settings to an existing database.
        legacy = conn.execute(
            "SELECT value FROM settings WHERE key = 'speed_limit_mbps'"
        ).fetchone()
        legacy_rate = int(float(legacy["value"]) * 1_000_000 / 8) if legacy else 0
        defaults = {
            "upload_limit_bps": str(legacy_rate or UPLOAD_LIMIT),
            "download_limit_bps": str(legacy_rate or DOWNLOAD_LIMIT),
            "alert_threshold_mb": "500",
            "alert_window_minutes": "10",
            "last_alert_ts": "0",
        }
        for k, v in defaults.items():
            conn.execute(
                "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)",
                (k, v),
            )


def get_setting(key: str, default: str = "") -> str:
    with _connect() as conn:
        row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
        return row["value"] if row else default


def set_setting(key: str, value: str) -> None:
    with _connect() as conn:
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, str(value)),
        )


def normalize_domain(domain: str) -> str:
    domain = domain.strip().lower()
    domain = domain.removeprefix("http://").removeprefix("https://")
    domain = domain.split("/")[0].split(":")[0]
    return domain


def add_blocked_domain(domain: str) -> bool:
    domain = normalize_domain(domain)
    if not domain or "." not in domain:
        return False
    now = datetime.now(timezone.utc).isoformat()
    with _connect() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO blocked_domains (domain, added_at) VALUES (?, ?)",
            (domain, now),
        )
    return True


def remove_blocked_domain(domain: str) -> bool:
    domain = normalize_domain(domain)
    with _connect() as conn:
        cur = conn.execute("DELETE FROM blocked_domains WHERE domain = ?", (domain,))
        return cur.rowcount > 0


def list_blocked_domains() -> List[str]:
    with _connect() as conn:
        rows = conn.execute("SELECT domain FROM blocked_domains ORDER BY domain").fetchall()
        return [r["domain"] for r in rows]


def flush_usage(
    usage_date: str,
    domain_bytes: Dict[str, int],
    client_bytes: Dict[str, int],
    now_ts: int,
) -> None:
    total_delta = sum(domain_bytes.values())
    cutoff_ts = now_ts - 86400 * 2

    with _connect() as conn:
        if domain_bytes:
            conn.executemany(
                """
                INSERT INTO domain_usage (usage_date, domain, bytes_used)
                VALUES (?, ?, ?)
                ON CONFLICT(usage_date, domain)
                DO UPDATE SET bytes_used = bytes_used + excluded.bytes_used
                """,
                [(usage_date, d, b) for d, b in domain_bytes.items() if b > 0],
            )

        if client_bytes:
            conn.executemany(
                """
                INSERT INTO client_devices (ip, last_seen, bytes_used)
                VALUES (?, ?, ?)
                ON CONFLICT(ip)
                DO UPDATE SET
                    last_seen = excluded.last_seen,
                    bytes_used = bytes_used + excluded.bytes_used
                """,
                [(ip, now_ts, b) for ip, b in client_bytes.items() if b > 0],
            )

        if total_delta > 0:
            conn.execute(
                "INSERT INTO traffic_log (ts, delta_bytes) VALUES (?, ?)",
                (now_ts, total_delta),
            )
        conn.execute("DELETE FROM traffic_log WHERE ts < ?", (cutoff_ts,))


def get_top_domains(usage_date: str, limit: int = 10) -> List[Tuple[str, int]]:
    with _connect() as conn:
        rows = conn.execute(
            """
            SELECT domain, bytes_used
            FROM domain_usage
            WHERE usage_date = ?
            ORDER BY bytes_used DESC
            LIMIT ?
            """,
            (usage_date, limit),
        ).fetchall()
        return [(r["domain"], int(r["bytes_used"])) for r in rows]


def get_recent_devices(since_seconds: int = 3600) -> List[Tuple[str, int, int]]:
    cutoff = int(time.time()) - since_seconds
    with _connect() as conn:
        rows = conn.execute(
            """
            SELECT ip, last_seen, bytes_used
            FROM client_devices
            WHERE last_seen >= ?
            ORDER BY last_seen DESC
            """,
            (cutoff,),
        ).fetchall()
        return [(r["ip"], int(r["last_seen"]), int(r["bytes_used"])) for r in rows]


def get_bytes_since(since_ts: int) -> int:
    with _connect() as conn:
        row = conn.execute(
            "SELECT COALESCE(SUM(delta_bytes), 0) AS total FROM traffic_log WHERE ts >= ?",
            (since_ts,),
        ).fetchone()
        return int(row["total"])


def get_today_start_ts(tz_offset_hours: int) -> int:
    tz = timezone(timedelta(hours=tz_offset_hours))
    start = datetime.now(tz).replace(hour=0, minute=0, second=0, microsecond=0)
    return int(start.timestamp())


def get_today_date_str(tz_offset_hours: int) -> str:
    tz = timezone(timedelta(hours=tz_offset_hours))
    return datetime.now(tz).strftime("%Y-%m-%d")
