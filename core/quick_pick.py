"""Quick-pick suggestion logic with user-confirmed picks."""

from __future__ import annotations

import datetime as dt
import sqlite3
from pathlib import Path
from typing import Any


def generate_quick_pick_suggestions(
    db_path: Path, session_id: int, max_per_cluster: int = 3
) -> dict[str, Any]:
    conn = sqlite3.connect(db_path)
    now = dt.datetime.now(dt.timezone.utc).isoformat()

    # One row per asset; cluster from highest-confidence face per asset (avoids duplicate rows).
    rows = conn.execute(
        """
        SELECT
            a.id AS asset_id,
            COALESCE(
                (
                    SELECT f.cluster_id
                    FROM faces f
                    WHERE f.asset_id = a.id
                    ORDER BY f.detector_confidence DESC, f.id ASC
                    LIMIT 1
                ),
                -a.id
            ) AS cluster_key,
            COALESCE((SELECT q.overall_score FROM asset_quality q WHERE q.asset_id = a.id), 0.0) AS score
        FROM assets a
        WHERE a.session_id = ?
        ORDER BY cluster_key ASC, score DESC, a.captured_at ASC
        """,
        (session_id,),
    ).fetchall()

    cluster_counts: dict[int, int] = {}
    suggested_count = 0
    for asset_id, cluster_key, score in rows:
        cluster_counts.setdefault(cluster_key, 0)
        suggested = 1 if cluster_counts[cluster_key] < max_per_cluster else 0
        if suggested:
            cluster_counts[cluster_key] += 1
            suggested_count += 1
        reason = f"cluster_rank<= {max_per_cluster}, score={score:.3f}"
        conn.execute(
            """
            INSERT INTO quick_picks(asset_id, session_id, suggested, picked, reason, updated_at)
            VALUES (?, ?, ?, COALESCE((SELECT picked FROM quick_picks WHERE asset_id = ?), 0), ?, ?)
            ON CONFLICT(asset_id) DO UPDATE SET
                suggested=excluded.suggested,
                reason=excluded.reason,
                updated_at=excluded.updated_at
            """,
            (asset_id, session_id, suggested, asset_id, reason, now),
        )
    conn.commit()
    conn.close()
    return {"status": "ok", "session_id": session_id, "suggested_assets": suggested_count}


def set_pick_state(db_path: Path, asset_id: int, picked: bool) -> None:
    conn = sqlite3.connect(db_path)
    now = dt.datetime.now(dt.timezone.utc).isoformat()
    conn.execute(
        """
        UPDATE quick_picks SET picked = ?, updated_at = ? WHERE asset_id = ?
        """,
        (1 if picked else 0, now, asset_id),
    )
    conn.commit()
    conn.close()

