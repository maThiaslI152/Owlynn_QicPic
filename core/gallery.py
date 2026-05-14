"""Paginated gallery query with filter support.

Provides a function to query session assets with LIMIT/OFFSET pagination
and optional filters for face cluster, quality score range, and pick state.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any


PAGE_SIZE = 50


def query_gallery_page(
    db_path: Path,
    session_id: int,
    page: int = 0,
    page_size: int = PAGE_SIZE,
    cluster_id: int | None = None,
    quality_min: float | None = None,
    quality_max: float | None = None,
    pick_state: str | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Query a page of gallery assets with optional filters.

    Parameters
    ----------
    db_path : Path
        Path to the SQLite catalog database.
    session_id : int
        The session to query assets from.
    page : int
        Zero-indexed page number.
    page_size : int
        Number of assets per page (default 50).
    cluster_id : int | None
        If provided, filter to assets with a face in this cluster.
    quality_min : float | None
        Minimum overall quality score (inclusive).
    quality_max : float | None
        Maximum overall quality score (inclusive).
    pick_state : str | None
        One of "all", "suggested", "picked", "unpicked".
        "all" or None applies no pick filter.

    Returns
    -------
    tuple[list[dict], int]
        A tuple of (list of asset dicts for the page, total matching count).
        Each asset dict contains: id, file_path, file_name, captured_at,
        overall_score, suggested, picked, cluster_id.
    """
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row

    try:
        # Build WHERE clauses and parameters
        where_clauses = ["a.session_id = ?"]
        params: list[Any] = [session_id]

        # Cluster filter: asset must have a face in the specified cluster
        if cluster_id is not None:
            where_clauses.append(
                "EXISTS (SELECT 1 FROM faces f WHERE f.asset_id = a.id AND f.cluster_id = ?)"
            )
            params.append(cluster_id)

        # Quality range filter
        if quality_min is not None:
            where_clauses.append("COALESCE(aq.overall_score, 0.0) >= ?")
            params.append(quality_min)
        if quality_max is not None:
            where_clauses.append("COALESCE(aq.overall_score, 0.0) <= ?")
            params.append(quality_max)

        # Pick state filter
        if pick_state and pick_state != "all":
            if pick_state == "suggested":
                where_clauses.append("COALESCE(qp.suggested, 0) = 1")
            elif pick_state == "picked":
                where_clauses.append("COALESCE(qp.picked, 0) = 1")
            elif pick_state == "unpicked":
                where_clauses.append(
                    "(qp.picked IS NULL OR qp.picked = 0)"
                )

        where_sql = " AND ".join(where_clauses)

        # Count total matching assets
        count_sql = f"""
            SELECT COUNT(DISTINCT a.id)
            FROM assets a
            LEFT JOIN asset_quality aq ON aq.asset_id = a.id
            LEFT JOIN quick_picks qp ON qp.asset_id = a.id
            WHERE {where_sql}
        """
        total_count = conn.execute(count_sql, params).fetchone()[0]

        # Fetch the page of assets
        # Use a subquery to get distinct asset IDs first, then join for full data
        offset = page * page_size
        data_sql = f"""
            SELECT
                a.id,
                a.file_path,
                a.file_name,
                a.captured_at,
                COALESCE(aq.overall_score, 0.0) AS overall_score,
                COALESCE(qp.suggested, 0) AS suggested,
                COALESCE(qp.picked, 0) AS picked,
                (
                    SELECT f.cluster_id
                    FROM faces f
                    WHERE f.asset_id = a.id
                    ORDER BY f.detector_confidence DESC, f.id ASC
                    LIMIT 1
                ) AS cluster_id
            FROM assets a
            LEFT JOIN asset_quality aq ON aq.asset_id = a.id
            LEFT JOIN quick_picks qp ON qp.asset_id = a.id
            WHERE {where_sql}
            GROUP BY a.id
            ORDER BY COALESCE(aq.overall_score, 0.0) DESC, a.file_name ASC
            LIMIT ? OFFSET ?
        """
        page_params = params + [page_size, offset]
        rows = conn.execute(data_sql, page_params).fetchall()

        assets = [
            {
                "id": row[0],
                "file_path": row[1],
                "file_name": row[2],
                "captured_at": row[3],
                "overall_score": round(float(row[4] or 0.0), 4),
                "suggested": bool(row[5]),
                "picked": bool(row[6]),
                "cluster_id": row[7],
            }
            for row in rows
        ]

        return assets, total_count

    finally:
        conn.close()
