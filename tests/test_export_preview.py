"""Unit tests for per-person count summary in export preview."""

from __future__ import annotations

import sqlite3
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

# Patch heavy dependencies that app.py imports transitively
for mod_name in ("cv2", "insightface", "onnxruntime", "pillow_heif"):
    if mod_name not in sys.modules:
        sys.modules[mod_name] = MagicMock()

from app import get_per_person_pick_counts


@pytest.fixture
def preview_db(tmp_path: Path) -> Path:
    """Create a temporary database with test data for export preview queries."""
    db_path = tmp_path / "test_preview.db"
    conn = sqlite3.connect(db_path)

    conn.executescript("""
        CREATE TABLE sessions (
            id INTEGER PRIMARY KEY,
            started_at TEXT NOT NULL,
            ended_at TEXT NOT NULL,
            asset_count INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE assets (
            id INTEGER PRIMARY KEY,
            file_hash TEXT UNIQUE NOT NULL,
            file_path TEXT NOT NULL,
            file_name TEXT NOT NULL,
            file_ext TEXT,
            file_size INTEGER,
            captured_at TEXT,
            captured_at_source TEXT,
            session_id INTEGER,
            ingested_at TEXT NOT NULL,
            FOREIGN KEY(session_id) REFERENCES sessions(id)
        );

        CREATE TABLE face_clusters (
            id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            label TEXT NOT NULL,
            display_name TEXT,
            asset_count INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        );

        CREATE TABLE faces (
            id INTEGER PRIMARY KEY,
            asset_id INTEGER NOT NULL,
            bbox TEXT NOT NULL,
            embedding_id TEXT,
            cluster_id INTEGER,
            detector_confidence REAL,
            FOREIGN KEY(asset_id) REFERENCES assets(id),
            FOREIGN KEY(cluster_id) REFERENCES face_clusters(id)
        );

        CREATE TABLE quick_picks (
            asset_id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            suggested INTEGER NOT NULL DEFAULT 0,
            picked INTEGER NOT NULL DEFAULT 0,
            reason TEXT,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );
    """)

    # Insert a session
    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) VALUES (1, '2024-01-01T10:00:00', '2024-01-01T18:00:00', 8)"
    )

    # Insert face clusters
    conn.execute(
        "INSERT INTO face_clusters (id, session_id, label, display_name, asset_count, created_at) "
        "VALUES (1, 1, 'cluster_0', 'Alice', 4, '2024-01-01T10:00:00')"
    )
    conn.execute(
        "INSERT INTO face_clusters (id, session_id, label, display_name, asset_count, created_at) "
        "VALUES (2, 1, 'cluster_1', NULL, 3, '2024-01-01T10:00:00')"
    )

    # Insert 8 assets for session 1
    for i in range(1, 9):
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at)
               VALUES (?, ?, ?, ?, '.jpg', 1000, ?, 'exif', 1, '2024-01-01T10:00:00')""",
            (i, f"hash_{i}", f"/photos/img_{i:03d}.jpg", f"img_{i:03d}.jpg", f"2024-01-01T{10+i}:00:00"),
        )

    # Assign faces: assets 1-4 → cluster 1 (Alice), assets 5-7 → cluster 2 (label only), asset 8 → no face
    for i in range(1, 5):
        conn.execute(
            "INSERT INTO faces (asset_id, bbox, cluster_id, detector_confidence) VALUES (?, '[0,0,100,100]', 1, 0.9)",
            (i,),
        )
    for i in range(5, 8):
        conn.execute(
            "INSERT INTO faces (asset_id, bbox, cluster_id, detector_confidence) VALUES (?, '[0,0,100,100]', 2, 0.9)",
            (i,),
        )
    # Asset 8 has no face entry

    # Pick assets: 1, 2, 3 (Alice), 5, 6 (cluster_1 label), 8 (no face)
    for asset_id, picked in [(1, 1), (2, 1), (3, 1), (4, 0), (5, 1), (6, 1), (7, 0), (8, 1)]:
        conn.execute(
            "INSERT INTO quick_picks (asset_id, session_id, suggested, picked, updated_at) "
            "VALUES (?, 1, 1, ?, '2024-01-01T10:00:00')",
            (asset_id, picked),
        )

    conn.commit()
    conn.close()
    return db_path


class TestGetPerPersonPickCounts:
    """Tests for get_per_person_pick_counts function."""

    def test_returns_counts_ordered_by_count_desc(self, preview_db: Path):
        """Results are ordered by pick count descending."""
        results = get_per_person_pick_counts(preview_db, session_id=1)
        counts = [r["count"] for r in results]
        assert counts == sorted(counts, reverse=True)

    def test_uses_display_name_when_available(self, preview_db: Path):
        """Uses display_name for clusters that have one."""
        results = get_per_person_pick_counts(preview_db, session_id=1)
        names = [r["name"] for r in results]
        assert "Alice" in names

    def test_uses_label_when_no_display_name(self, preview_db: Path):
        """Falls back to label when display_name is NULL."""
        results = get_per_person_pick_counts(preview_db, session_id=1)
        names = [r["name"] for r in results]
        assert "cluster_1" in names

    def test_shows_no_face_detected_for_unclustered(self, preview_db: Path):
        """Assets with no face cluster show as 'No face detected'."""
        results = get_per_person_pick_counts(preview_db, session_id=1)
        names = [r["name"] for r in results]
        assert "No face detected" in names

    def test_correct_counts(self, preview_db: Path):
        """Counts match expected values: Alice=3, cluster_1=2, No face=1."""
        results = get_per_person_pick_counts(preview_db, session_id=1)
        count_map = {r["name"]: r["count"] for r in results}
        assert count_map["Alice"] == 3
        assert count_map["cluster_1"] == 2
        assert count_map["No face detected"] == 1

    def test_empty_session_returns_empty(self, preview_db: Path):
        """Non-existent session returns empty list."""
        results = get_per_person_pick_counts(preview_db, session_id=999)
        assert results == []

    def test_no_picked_assets_returns_empty(self, preview_db: Path):
        """Session with no picked assets returns empty list."""
        # Unpick all assets
        conn = sqlite3.connect(preview_db)
        conn.execute("UPDATE quick_picks SET picked = 0 WHERE session_id = 1")
        conn.commit()
        conn.close()

        results = get_per_person_pick_counts(preview_db, session_id=1)
        assert results == []

    def test_counts_distinct_assets(self, preview_db: Path):
        """An asset with multiple faces in same cluster is counted once."""
        # Add a second face to asset 1 in the same cluster
        conn = sqlite3.connect(preview_db)
        conn.execute(
            "INSERT INTO faces (asset_id, bbox, cluster_id, detector_confidence) "
            "VALUES (1, '[10,10,50,50]', 1, 0.8)"
        )
        conn.commit()
        conn.close()

        results = get_per_person_pick_counts(preview_db, session_id=1)
        count_map = {r["name"]: r["count"] for r in results}
        # Alice should still be 3, not 4
        assert count_map["Alice"] == 3
