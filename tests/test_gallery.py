"""Unit tests for core/gallery.py — paginated gallery query with filters."""

from __future__ import annotations

import sqlite3
import tempfile
from pathlib import Path

import pytest

from core.gallery import PAGE_SIZE, query_gallery_page


@pytest.fixture
def gallery_db(tmp_path: Path) -> Path:
    """Create a temporary database with test data for gallery queries."""
    db_path = tmp_path / "test_gallery.db"
    conn = sqlite3.connect(db_path)

    # Create schema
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
            captured_at_local TEXT,
            captured_at_source TEXT,
            gps_lat REAL,
            gps_lon REAL,
            timezone_name TEXT,
            location_source TEXT,
            parent_dir TEXT,
            source_group TEXT,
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
        CREATE INDEX idx_faces_asset_id ON faces(asset_id);
        CREATE INDEX idx_faces_cluster_id ON faces(cluster_id);

        CREATE TABLE asset_quality (
            asset_id INTEGER PRIMARY KEY,
            blur_score REAL,
            aesthetic_score REAL,
            overall_score REAL,
            scored_at TEXT NOT NULL,
            face_sharpness_score REAL,
            perceptual_hash TEXT,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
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
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) VALUES (1, '2024-01-01T10:00:00', '2024-01-01T18:00:00', 10)"
    )
    # Insert a second session (to test session isolation)
    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) VALUES (2, '2024-02-01T10:00:00', '2024-02-01T18:00:00', 5)"
    )

    # Insert face clusters
    conn.execute(
        "INSERT INTO face_clusters (id, session_id, label, display_name, asset_count, created_at) VALUES (1, 1, 'cluster_0', 'Alice', 5, '2024-01-01T10:00:00')"
    )
    conn.execute(
        "INSERT INTO face_clusters (id, session_id, label, display_name, asset_count, created_at) VALUES (2, 1, 'cluster_1', 'Bob', 5, '2024-01-01T10:00:00')"
    )

    # Insert 10 assets for session 1
    for i in range(1, 11):
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at)
               VALUES (?, ?, ?, ?, '.jpg', 1000, ?, 'exif', 1, '2024-01-01T10:00:00')""",
            (i, f"hash_{i}", f"/photos/img_{i:03d}.jpg", f"img_{i:03d}.jpg", f"2024-01-01T{10+i}:00:00"),
        )

    # Insert 3 assets for session 2 (should not appear in session 1 queries)
    for i in range(11, 14):
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at)
               VALUES (?, ?, ?, ?, '.jpg', 1000, ?, 'exif', 2, '2024-02-01T10:00:00')""",
            (i, f"hash_{i}", f"/photos/img_{i:03d}.jpg", f"img_{i:03d}.jpg", f"2024-02-01T{10+i-10}:00:00"),
        )

    # Insert quality scores (varying scores for testing range filter)
    # Use round() to avoid floating point issues (e.g. 3*0.1 = 0.30000000000000004)
    for i in range(1, 11):
        score = round(i / 10.0, 1)  # 0.1, 0.2, ..., 1.0
        conn.execute(
            "INSERT INTO asset_quality (asset_id, blur_score, aesthetic_score, overall_score, scored_at) VALUES (?, 0.5, 0.5, ?, '2024-01-01T10:00:00')",
            (i, score),
        )

    # Insert faces: assets 1-5 in cluster 1, assets 6-10 in cluster 2
    for i in range(1, 6):
        conn.execute(
            "INSERT INTO faces (asset_id, bbox, cluster_id, detector_confidence) VALUES (?, '[0,0,100,100]', 1, 0.9)",
            (i,),
        )
    for i in range(6, 11):
        conn.execute(
            "INSERT INTO faces (asset_id, bbox, cluster_id, detector_confidence) VALUES (?, '[0,0,100,100]', 2, 0.9)",
            (i,),
        )

    # Insert quick_picks: assets 1-3 suggested, assets 1-2 picked
    for i in range(1, 11):
        suggested = 1 if i <= 3 else 0
        picked = 1 if i <= 2 else 0
        conn.execute(
            "INSERT INTO quick_picks (asset_id, session_id, suggested, picked, updated_at) VALUES (?, 1, ?, ?, '2024-01-01T10:00:00')",
            (i, suggested, picked),
        )

    conn.commit()
    conn.close()
    return db_path


class TestQueryGalleryPage:
    """Tests for query_gallery_page function."""

    def test_returns_all_session_assets_no_filters(self, gallery_db: Path):
        """Without filters, returns all assets for the session."""
        assets, total = query_gallery_page(gallery_db, session_id=1)
        assert total == 10
        assert len(assets) == 10

    def test_page_size_default(self):
        """Default page size is 50."""
        assert PAGE_SIZE == 50

    def test_pagination_limits_results(self, gallery_db: Path):
        """Page size limits the number of returned assets."""
        assets, total = query_gallery_page(gallery_db, session_id=1, page=0, page_size=3)
        assert total == 10
        assert len(assets) == 3

    def test_pagination_offset(self, gallery_db: Path):
        """Second page returns different assets."""
        page0, _ = query_gallery_page(gallery_db, session_id=1, page=0, page_size=3)
        page1, _ = query_gallery_page(gallery_db, session_id=1, page=1, page_size=3)
        page0_ids = {a["id"] for a in page0}
        page1_ids = {a["id"] for a in page1}
        assert page0_ids.isdisjoint(page1_ids)

    def test_pagination_last_page_partial(self, gallery_db: Path):
        """Last page may have fewer items than page_size."""
        assets, total = query_gallery_page(gallery_db, session_id=1, page=3, page_size=3)
        assert total == 10
        assert len(assets) == 1  # 10 assets, page 3 (0-indexed) with size 3 = 1 remaining

    def test_pagination_beyond_last_page(self, gallery_db: Path):
        """Page beyond data returns empty list."""
        assets, total = query_gallery_page(gallery_db, session_id=1, page=10, page_size=3)
        assert total == 10
        assert len(assets) == 0

    def test_session_isolation(self, gallery_db: Path):
        """Only returns assets from the specified session."""
        assets, total = query_gallery_page(gallery_db, session_id=2)
        assert total == 3
        for a in assets:
            assert a["id"] >= 11

    def test_filter_by_cluster(self, gallery_db: Path):
        """Cluster filter returns only assets with faces in that cluster."""
        assets, total = query_gallery_page(gallery_db, session_id=1, cluster_id=1)
        assert total == 5
        for a in assets:
            assert a["id"] in range(1, 6)

    def test_filter_by_cluster_2(self, gallery_db: Path):
        """Cluster filter for cluster 2."""
        assets, total = query_gallery_page(gallery_db, session_id=1, cluster_id=2)
        assert total == 5
        for a in assets:
            assert a["id"] in range(6, 11)

    def test_filter_quality_min(self, gallery_db: Path):
        """Quality min filter excludes low-score assets."""
        assets, total = query_gallery_page(gallery_db, session_id=1, quality_min=0.5)
        assert total == 6  # scores 0.5, 0.6, 0.7, 0.8, 0.9, 1.0
        for a in assets:
            assert a["overall_score"] >= 0.5

    def test_filter_quality_max(self, gallery_db: Path):
        """Quality max filter excludes high-score assets."""
        assets, total = query_gallery_page(gallery_db, session_id=1, quality_max=0.3)
        assert total == 3  # scores 0.1, 0.2, 0.3
        for a in assets:
            assert a["overall_score"] <= 0.3

    def test_filter_quality_range(self, gallery_db: Path):
        """Quality range filter returns assets within the range."""
        assets, total = query_gallery_page(
            gallery_db, session_id=1, quality_min=0.3, quality_max=0.7
        )
        assert total == 5  # scores 0.3, 0.4, 0.5, 0.6, 0.7
        for a in assets:
            assert 0.3 <= a["overall_score"] <= 0.7

    def test_filter_pick_state_suggested(self, gallery_db: Path):
        """Pick state 'suggested' returns only suggested assets."""
        assets, total = query_gallery_page(gallery_db, session_id=1, pick_state="suggested")
        assert total == 3
        for a in assets:
            assert a["suggested"] is True

    def test_filter_pick_state_picked(self, gallery_db: Path):
        """Pick state 'picked' returns only picked assets."""
        assets, total = query_gallery_page(gallery_db, session_id=1, pick_state="picked")
        assert total == 2
        for a in assets:
            assert a["picked"] is True

    def test_filter_pick_state_unpicked(self, gallery_db: Path):
        """Pick state 'unpicked' returns assets not picked."""
        assets, total = query_gallery_page(gallery_db, session_id=1, pick_state="unpicked")
        assert total == 8  # 10 total - 2 picked
        for a in assets:
            assert a["picked"] is False

    def test_filter_pick_state_all(self, gallery_db: Path):
        """Pick state 'all' returns all assets (no filter)."""
        assets, total = query_gallery_page(gallery_db, session_id=1, pick_state="all")
        assert total == 10

    def test_combined_filters(self, gallery_db: Path):
        """Multiple filters combine with AND logic."""
        # Cluster 1 (assets 1-5) + quality >= 0.3 (assets 3-10) → assets 3,4,5
        assets, total = query_gallery_page(
            gallery_db, session_id=1, cluster_id=1, quality_min=0.3
        )
        assert total == 3
        for a in assets:
            assert a["id"] in [3, 4, 5]

    def test_asset_dict_fields(self, gallery_db: Path):
        """Each returned asset dict has all required fields."""
        assets, _ = query_gallery_page(gallery_db, session_id=1, page_size=1)
        assert len(assets) == 1
        asset = assets[0]
        assert "id" in asset
        assert "file_path" in asset
        assert "file_name" in asset
        assert "captured_at" in asset
        assert "overall_score" in asset
        assert "suggested" in asset
        assert "picked" in asset
        assert "cluster_id" in asset

    def test_ordering_by_quality_desc(self, gallery_db: Path):
        """Results are ordered by quality score descending."""
        assets, _ = query_gallery_page(gallery_db, session_id=1)
        scores = [a["overall_score"] for a in assets]
        assert scores == sorted(scores, reverse=True)

    def test_cluster_id_populated(self, gallery_db: Path):
        """Cluster ID is populated from the highest-confidence face."""
        assets, _ = query_gallery_page(gallery_db, session_id=1, cluster_id=1)
        for a in assets:
            assert a["cluster_id"] == 1

    def test_no_quality_data_defaults_to_zero(self, gallery_db: Path):
        """Assets without quality data get overall_score of 0.0."""
        # Session 2 assets have no quality scores
        assets, total = query_gallery_page(gallery_db, session_id=2)
        assert total == 3
        for a in assets:
            assert a["overall_score"] == 0.0

    def test_empty_session(self, gallery_db: Path):
        """Non-existent session returns empty results."""
        assets, total = query_gallery_page(gallery_db, session_id=999)
        assert total == 0
        assert assets == []
