"""Cross-session identity registry for face cluster matching."""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

import numpy as np

logger = logging.getLogger(__name__)


@dataclass
class MergeSuggestion:
    source_cluster_id: int
    target_cluster_id: int
    target_identity_id: int | None
    cosine_distance: float
    source_thumbnail_path: str
    target_thumbnail_path: str


def find_identity_matches(
    store_dir: Path,
    cluster_embedding: np.ndarray,
    session_id: int,
    threshold: float = 0.40,
    max_results: int = 5,
    db_path: Optional[Path] = None,
) -> list[MergeSuggestion]:
    """Query ChromaDB for matching identities from other sessions.

    Args:
        store_dir: Path to the ChromaDB vector store directory.
        cluster_embedding: The embedding vector for the source cluster.
        session_id: The current session ID (matches from this session are excluded).
        threshold: Maximum cosine distance to consider a match (default 0.40).
        max_results: Maximum number of suggestions to return.
        db_path: Path to the SQLite database for thumbnail lookups and dismissal checks.
            If not provided, defaults to store_dir's parent / "catalog.db".

    Returns:
        List of MergeSuggestion objects sorted by cosine distance (closest first).
    """
    try:
        import chromadb
    except ImportError:
        logger.warning("ChromaDB not available; skipping identity matching.")
        return []

    if not store_dir.exists():
        logger.warning("Vector store directory does not exist: %s", store_dir)
        return []

    try:
        client = chromadb.PersistentClient(path=str(store_dir))
        collection = client.get_or_create_collection(
            name="face_embeddings",
            metadata={"hnsw:space": "cosine"},
        )
    except Exception as e:
        logger.warning("Failed to connect to ChromaDB: %s", e)
        return []

    # Query for nearest neighbors — request more than max_results to allow filtering
    query_n = max_results * 10
    try:
        query_embedding = cluster_embedding.flatten().tolist()
        results = collection.query(
            query_embeddings=[query_embedding],
            n_results=query_n,
            include=["metadatas", "distances"],
        )
    except Exception as e:
        logger.warning("ChromaDB query failed: %s", e)
        return []

    if not results or not results.get("ids") or not results["ids"][0]:
        return []

    ids = results["ids"][0]
    distances = results["distances"][0]
    metadatas = results["metadatas"][0]

    # Resolve db_path
    if db_path is None:
        db_path = store_dir.parent / "catalog.db"

    # Load dismissed pairs for filtering
    dismissed_pairs: set[tuple[int, int]] = set()
    try:
        conn = sqlite3.connect(db_path)
        rows = conn.execute(
            "SELECT cluster_id_a, cluster_id_b FROM identity_dismissals"
        ).fetchall()
        for row in rows:
            dismissed_pairs.add((row[0], row[1]))
            dismissed_pairs.add((row[1], row[0]))
        conn.close()
    except Exception as e:
        logger.warning("Could not load identity dismissals: %s", e)

    # Determine source cluster_id from the embedding metadata
    # The caller provides the cluster embedding, but we need the source cluster_id
    # to check dismissals. We'll extract it from the first match's context or
    # require it to be passed. For now, we'll look for it in the query results
    # by finding the cluster_id associated with the current session.
    source_cluster_id: int | None = None

    # Filter results: exclude same session, apply threshold, check dismissals
    seen_clusters: set[int] = set()
    suggestions: list[MergeSuggestion] = []

    for i, (emb_id, distance, metadata) in enumerate(zip(ids, distances, metadatas)):
        # Skip matches from the same session
        match_session_id = metadata.get("session_id", -1)
        if match_session_id == session_id:
            # Use first same-session match to identify source cluster
            if source_cluster_id is None:
                source_cluster_id = metadata.get("cluster_id", -1)
            continue

        # Skip matches above threshold
        if distance > threshold:
            continue

        target_cluster_id = metadata.get("cluster_id", -1)
        if target_cluster_id < 0:
            continue

        # Skip already-seen clusters (one suggestion per target cluster)
        if target_cluster_id in seen_clusters:
            continue
        seen_clusters.add(target_cluster_id)

        # If we still don't have source_cluster_id, we can't check dismissals
        # but we'll still return suggestions
        if source_cluster_id is not None:
            pair = (source_cluster_id, target_cluster_id)
            if pair in dismissed_pairs:
                continue

        # Look up identity_id for the target cluster
        target_identity_id = _get_identity_for_cluster(db_path, target_cluster_id)

        # Get thumbnail paths
        source_thumbnail = ""
        target_thumbnail = _get_cluster_thumbnail(db_path, target_cluster_id)

        suggestions.append(
            MergeSuggestion(
                source_cluster_id=source_cluster_id if source_cluster_id is not None else -1,
                target_cluster_id=target_cluster_id,
                target_identity_id=target_identity_id,
                cosine_distance=float(distance),
                source_thumbnail_path=source_thumbnail,
                target_thumbnail_path=target_thumbnail,
            )
        )

        if len(suggestions) >= max_results:
            break

    # Fill in source thumbnail if we have a source_cluster_id
    if source_cluster_id is not None and suggestions:
        source_thumb = _get_cluster_thumbnail(db_path, source_cluster_id)
        for s in suggestions:
            s.source_cluster_id = source_cluster_id
            s.source_thumbnail_path = source_thumb

    return suggestions


def confirm_merge(db_path: Path, store_dir: Path,
                  source_cluster_id: int, target_identity_id: int | None) -> None:
    """Persist identity link and unify display_name.

    If target_identity_id is provided, link source_cluster_id to that identity.
    If target_identity_id is None, create a new identity and link the source cluster.
    Copies the display_name from the target identity to the source cluster's
    face_clusters.display_name. Handles the case where the source cluster is
    already linked (updates the link).
    """
    now = datetime.now(timezone.utc).isoformat()
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON")
    try:
        if target_identity_id is None:
            # Create a new identity — derive display_name from the source cluster
            row = conn.execute(
                "SELECT display_name, label FROM face_clusters WHERE id = ?",
                (source_cluster_id,),
            ).fetchone()
            display_name = (row[0] or row[1]) if row else None

            cursor = conn.execute(
                "INSERT INTO identities(display_name, created_at, updated_at) VALUES (?, ?, ?)",
                (display_name, now, now),
            )
            target_identity_id = cursor.lastrowid
        else:
            # Get display_name from the existing identity
            row = conn.execute(
                "SELECT display_name FROM identities WHERE id = ?",
                (target_identity_id,),
            ).fetchone()
            if row and row[0]:
                # Update the source cluster's display_name to match the identity
                conn.execute(
                    "UPDATE face_clusters SET display_name = ? WHERE id = ?",
                    (row[0], source_cluster_id),
                )

        # Insert or update the identity link for the source cluster
        conn.execute(
            """INSERT INTO identity_links(identity_id, cluster_id, confirmed_at)
               VALUES (?, ?, ?)
               ON CONFLICT(cluster_id) DO UPDATE SET
                   identity_id = excluded.identity_id,
                   confirmed_at = excluded.confirmed_at""",
            (target_identity_id, source_cluster_id, now),
        )

        # Update the identity's updated_at timestamp
        conn.execute(
            "UPDATE identities SET updated_at = ? WHERE id = ?",
            (now, target_identity_id),
        )

        conn.commit()
        logger.info(
            "Confirmed merge: cluster %d → identity %d",
            source_cluster_id, target_identity_id,
        )
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def dismiss_merge(db_path: Path, cluster_id_a: int, cluster_id_b: int) -> None:
    """Record dismissal to prevent re-suggestion.

    Stores the smaller cluster_id as cluster_id_a for consistency.
    Uses INSERT OR IGNORE to handle re-dismissals gracefully.
    """
    # Normalize ordering: smaller ID first
    a, b = min(cluster_id_a, cluster_id_b), max(cluster_id_a, cluster_id_b)
    now = datetime.now(timezone.utc).isoformat()

    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            """INSERT OR IGNORE INTO identity_dismissals(cluster_id_a, cluster_id_b, dismissed_at)
               VALUES (?, ?, ?)""",
            (a, b, now),
        )
        conn.commit()
        logger.info("Dismissed merge suggestion: cluster %d ↔ cluster %d", a, b)
    finally:
        conn.close()


def get_identity_registry(db_path: Path) -> list[dict]:
    """Return all confirmed identities with linked clusters.

    Returns a list of dicts with:
        - identity_id: int
        - display_name: str | None
        - linked_clusters: list of dicts with cluster_id, cluster_label,
          cluster_display_name, session_id, confirmed_at
    """
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        identities = conn.execute(
            "SELECT id, display_name, created_at, updated_at FROM identities ORDER BY id"
        ).fetchall()

        result: list[dict] = []
        for identity in identities:
            links = conn.execute(
                """SELECT il.cluster_id, il.confirmed_at,
                          fc.label AS cluster_label,
                          fc.display_name AS cluster_display_name,
                          fc.session_id
                   FROM identity_links il
                   JOIN face_clusters fc ON il.cluster_id = fc.id
                   WHERE il.identity_id = ?
                   ORDER BY il.confirmed_at""",
                (identity["id"],),
            ).fetchall()

            linked_clusters = [
                {
                    "cluster_id": link["cluster_id"],
                    "cluster_label": link["cluster_label"],
                    "cluster_display_name": link["cluster_display_name"],
                    "session_id": link["session_id"],
                    "confirmed_at": link["confirmed_at"],
                }
                for link in links
            ]

            result.append({
                "identity_id": identity["id"],
                "display_name": identity["display_name"],
                "linked_clusters": linked_clusters,
            })

        return result
    finally:
        conn.close()


def generate_year_in_review(db_path: Path, session_ids: list[int]) -> list[dict]:
    """Generate a year-in-review compilation selecting the best pick per person per session.

    For each identified person (from identity registry), for each selected session
    where that person appears, selects the best pick (highest quality score) from
    that person's cluster in that session.

    Args:
        db_path: Path to the SQLite database.
        session_ids: List of session IDs to include in the compilation.

    Returns:
        A list of dicts with: identity_id, display_name, session_id, asset_id,
        file_path, quality_score, captured_at.
        Results ordered chronologically (by session start time, then by person).
    """
    if not db_path.exists():
        return []

    registry = get_identity_registry(db_path)
    if not registry:
        return []

    conn = sqlite3.connect(db_path)
    try:
        # Get session start times for ordering
        placeholders = ",".join("?" for _ in session_ids)
        session_order = conn.execute(
            f"SELECT id, started_at FROM sessions WHERE id IN ({placeholders}) ORDER BY started_at ASC",
            session_ids,
        ).fetchall()
        session_start_map = {row[0]: row[1] for row in session_order}
        # Ordered session IDs by start time
        ordered_session_ids = [row[0] for row in session_order]

        results: list[dict] = []

        for session_id in ordered_session_ids:
            if session_id not in session_ids:
                continue

            for identity in registry:
                identity_id = identity["identity_id"]
                display_name = identity["display_name"] or f"Identity {identity_id}"

                # Find clusters linked to this identity that belong to this session
                cluster_ids_in_session = [
                    link["cluster_id"]
                    for link in identity["linked_clusters"]
                    if link["session_id"] == session_id
                ]

                if not cluster_ids_in_session:
                    continue

                # For each cluster in this session, find the best asset
                best_pick: dict | None = None
                for cluster_id in cluster_ids_in_session:
                    row = conn.execute(
                        """
                        SELECT a.id, a.file_path, a.captured_at,
                               COALESCE(aq.overall_score, 0.0) as quality_score
                        FROM assets a
                        JOIN faces f ON f.asset_id = a.id
                        LEFT JOIN asset_quality aq ON aq.asset_id = a.id
                        WHERE f.cluster_id = ? AND a.session_id = ?
                        ORDER BY quality_score DESC
                        LIMIT 1
                        """,
                        (cluster_id, session_id),
                    ).fetchone()

                    if row is not None:
                        candidate = {
                            "identity_id": identity_id,
                            "display_name": display_name,
                            "session_id": session_id,
                            "asset_id": row[0],
                            "file_path": row[1],
                            "quality_score": float(row[3]),
                            "captured_at": row[2],
                        }
                        if best_pick is None or candidate["quality_score"] > best_pick["quality_score"]:
                            best_pick = candidate

                if best_pick is not None:
                    results.append(best_pick)

        return results
    finally:
        conn.close()


def _get_identity_for_cluster(db_path: Path, cluster_id: int) -> int | None:
    """Look up the identity_id linked to a cluster, if any."""
    try:
        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT identity_id FROM identity_links WHERE cluster_id = ?",
            (cluster_id,),
        ).fetchone()
        conn.close()
        return row[0] if row else None
    except Exception:
        return None


def _get_cluster_thumbnail(db_path: Path, cluster_id: int) -> str:
    """Get a representative thumbnail path for a cluster.

    Returns the file_path of the first asset associated with the cluster
    (via the faces table), or an empty string if not found.
    """
    try:
        conn = sqlite3.connect(db_path)
        row = conn.execute(
            """
            SELECT a.file_path
            FROM faces f
            JOIN assets a ON f.asset_id = a.id
            WHERE f.cluster_id = ?
            ORDER BY f.detector_confidence DESC
            LIMIT 1
            """,
            (cluster_id,),
        ).fetchone()
        conn.close()
        return row[0] if row else ""
    except Exception:
        return ""
