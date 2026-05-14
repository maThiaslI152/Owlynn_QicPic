"""Pipeline success metrics tracking (Requirement 21).

Provides functions to record, compute, and retrieve pipeline metrics
such as balance variance and near-duplicate rate.
"""

from __future__ import annotations

import datetime as dt
import sqlite3
import statistics
from pathlib import Path


def record_metric(db_path: Path, session_id: int, name: str, value: float) -> None:
    """Store a metric value in the pipeline_metrics table.

    Args:
        db_path: Path to the SQLite database.
        session_id: The session this metric belongs to.
        name: Metric name (e.g. 'balance_variance', 'duplicate_rate').
        value: Numeric metric value.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            """
            INSERT INTO pipeline_metrics (session_id, metric_name, metric_value, recorded_at)
            VALUES (?, ?, ?, ?)
            """,
            (session_id, name, value, dt.datetime.now(dt.timezone.utc).isoformat()),
        )
        conn.commit()
    finally:
        conn.close()


def compute_balance_variance(db_path: Path, session_id: int) -> float:
    """Compute std(pick_counts) / mean(pick_counts) across clusters.

    This is the coefficient of variation of per-cluster pick counts,
    measuring how evenly picks are distributed across face clusters.

    Returns 0.0 when there are no picks or only one cluster with picks.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute(
            """
            SELECT fc.id, COUNT(qp.asset_id) AS pick_count
            FROM face_clusters fc
            LEFT JOIN faces f ON f.cluster_id = fc.id
            LEFT JOIN quick_picks qp ON qp.asset_id = f.asset_id
                AND qp.session_id = ?
                AND (qp.picked = 1 OR qp.suggested = 1)
            WHERE fc.session_id = ?
            GROUP BY fc.id
            """,
            (session_id, session_id),
        ).fetchall()
    finally:
        conn.close()

    if not rows:
        return 0.0

    pick_counts = [row[1] for row in rows]

    mean_val = statistics.mean(pick_counts)
    if mean_val == 0.0:
        return 0.0

    if len(pick_counts) < 2:
        return 0.0

    std_val = statistics.stdev(pick_counts)
    return std_val / mean_val


def compute_duplicate_rate(db_path: Path, session_id: int) -> float:
    """Count near-duplicate pairs in final picks / total picks.

    Looks at picked assets that appear in the asset_similarities table
    (i.e. assets that are part of a near-duplicate pair) and divides
    by the total number of picked assets.

    Returns 0.0 when there are no picks.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        # Total picked assets for this session
        total_picks = conn.execute(
            """
            SELECT COUNT(*) FROM quick_picks
            WHERE session_id = ? AND (picked = 1 OR suggested = 1)
            """,
            (session_id,),
        ).fetchone()[0]

        if total_picks == 0:
            return 0.0

        # Picked assets that are part of a near-duplicate pair
        duplicate_picks = conn.execute(
            """
            SELECT COUNT(DISTINCT qp.asset_id)
            FROM quick_picks qp
            WHERE qp.session_id = ?
              AND (qp.picked = 1 OR qp.suggested = 1)
              AND (
                  qp.asset_id IN (
                      SELECT asset_id_a FROM asset_similarities WHERE session_id = ?
                  )
                  OR qp.asset_id IN (
                      SELECT asset_id_b FROM asset_similarities WHERE session_id = ?
                  )
              )
            """,
            (session_id, session_id, session_id),
        ).fetchone()[0]

        return duplicate_picks / total_picks
    finally:
        conn.close()


def compute_quality_false_positive_rate(db_path: Path, session_id: int) -> float:
    """Compute the quality false positive rate for a session.

    A "false positive" means the quality scorer suggested a photo
    (suggested=1) but the user overrode that suggestion by unpicking it
    (picked=0).

    Returns false_positive_count / total_suggested, or 0.0 if there are
    no suggestions in the session.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        total_suggested = conn.execute(
            "SELECT COUNT(*) FROM quick_picks WHERE session_id = ? AND suggested = 1",
            (session_id,),
        ).fetchone()[0]

        if total_suggested == 0:
            return 0.0

        false_positives = conn.execute(
            "SELECT COUNT(*) FROM quick_picks WHERE session_id = ? AND suggested = 1 AND picked = 0",
            (session_id,),
        ).fetchone()[0]

        return false_positives / total_suggested
    finally:
        conn.close()


def get_session_metrics(db_path: Path, session_id: int) -> dict[str, float]:
    """Retrieve all metrics for a session.

    Returns a dictionary mapping metric names to their most recent values.
    If a metric has been recorded multiple times, the most recent value is used.
    """
    conn = sqlite3.connect(str(db_path))
    try:
        rows = conn.execute(
            """
            SELECT metric_name, metric_value
            FROM pipeline_metrics
            WHERE session_id = ?
            ORDER BY recorded_at ASC
            """,
            (session_id,),
        ).fetchall()
    finally:
        conn.close()

    # Later entries overwrite earlier ones (most recent wins)
    metrics: dict[str, float] = {}
    for name, value in rows:
        metrics[name] = value

    return metrics
