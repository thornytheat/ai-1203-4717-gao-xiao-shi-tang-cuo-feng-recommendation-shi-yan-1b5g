from __future__ import annotations

import sqlite3
from pathlib import Path

from .contracts import WatermarkStatus


class WatermarkStore:
    """Per-canteen monotonic watermark persisted in SQLite WAL.

    The routing watermark must never move backwards across process restarts,
    otherwise an out-of-order scan accepted before a restart would be judged
    on-time again after the restart and the late-attribution boundary would
    silently reset. Every accepted event (on-time or within the late tolerance
    window) durably advances the high-water mark before routing proceeds.
    """

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        return conn

    def _initialize_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS routing_watermarks (
                    canteen_id TEXT PRIMARY KEY,
                    watermark_ts INTEGER NOT NULL,
                    on_time_count INTEGER NOT NULL DEFAULT 0,
                    late_accepted_count INTEGER NOT NULL DEFAULT 0,
                    late_dropped_count INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL DEFAULT ''
                );
                """
            )

    def hydrate(self) -> dict[str, WatermarkStatus]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT canteen_id, watermark_ts, on_time_count,
                       late_accepted_count, late_dropped_count
                FROM routing_watermarks
                """
            ).fetchall()
        return {
            row["canteen_id"]: WatermarkStatus(
                canteen_id=row["canteen_id"],
                watermark_ts=int(row["watermark_ts"]),
                allowed_lateness_sec=0,
                on_time_count=int(row["on_time_count"]),
                late_accepted_count=int(row["late_accepted_count"]),
                late_dropped_count=int(row["late_dropped_count"]),
            )
            for row in rows
        }

    def get_status(
        self, canteen_id: str, allowed_lateness_sec: int
    ) -> WatermarkStatus | None:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT canteen_id, watermark_ts, on_time_count,
                       late_accepted_count, late_dropped_count
                FROM routing_watermarks
                WHERE canteen_id = ?
                """,
                (canteen_id,),
            ).fetchone()
        if row is None:
            return None
        return WatermarkStatus(
            canteen_id=row["canteen_id"],
            watermark_ts=int(row["watermark_ts"]),
            allowed_lateness_sec=allowed_lateness_sec,
            on_time_count=int(row["on_time_count"]),
            late_accepted_count=int(row["late_accepted_count"]),
            late_dropped_count=int(row["late_dropped_count"]),
        )

    def get_watermark_ts(self, canteen_id: str) -> int | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT watermark_ts FROM routing_watermarks WHERE canteen_id = ?",
                (canteen_id,),
            ).fetchone()
        return int(row["watermark_ts"]) if row is not None else None

    def advance(
        self,
        canteen_id: str,
        watermark_ts: int,
        routing_status: str,
        observed_at: str,
    ) -> None:
        """Durably record one classified event and keep the high-water mark monotonic."""
        on_time_delta = 1 if routing_status == "ON_TIME" else 0
        late_accepted_delta = 1 if routing_status == "LATE_ACCEPTED" else 0
        late_dropped_delta = 1 if routing_status == "LATE_DROPPED" else 0
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO routing_watermarks (
                    canteen_id, watermark_ts, on_time_count,
                    late_accepted_count, late_dropped_count, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(canteen_id) DO UPDATE SET
                    watermark_ts = MAX(routing_watermarks.watermark_ts, excluded.watermark_ts),
                    on_time_count = routing_watermarks.on_time_count + excluded.on_time_count,
                    late_accepted_count = routing_watermarks.late_accepted_count + excluded.late_accepted_count,
                    late_dropped_count = routing_watermarks.late_dropped_count + excluded.late_dropped_count,
                    updated_at = excluded.updated_at
                """,
                (
                    canteen_id,
                    int(watermark_ts),
                    on_time_delta,
                    late_accepted_delta,
                    late_dropped_delta,
                    observed_at,
                ),
            )
