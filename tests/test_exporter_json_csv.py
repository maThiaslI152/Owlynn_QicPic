"""Unit tests for export_session_json and export_session_csv."""

from __future__ import annotations

import csv
import json
import sqlite3
from pathlib import Path

import pytest

from core.exporter import export_session_csv, export_session_json


@pytest.fixture
def export_db(tmp_path: Path) -> Path:
    """Create a temporary database with test assets, quality scores, and faces."""
    db_path = tmp_path / "test_export.db"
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
            media_type TEXT NOT NULL DEFAULT 'photo',
            video_duration_seconds REAL,
            FOREIGN KEY(session_id) REFERENCES sessions(id)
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

        CREATE TABLE asset_quality (
            asset_id INTEGER PRIMARY KEY,
            blur_score REAL,
            aesthetic_score REAL,
            overall_score REAL,
            scored_at TEXT NOT NULL,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );

        CREATE TABLE face_clusters (
            id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            label TEXT,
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
    """)

    # Insert session
    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) "
        "VALUES (1, '2024-01-01T10:00:00', '2024-01-01T18:00:00', 4)"
    )

    # Insert face clusters
    conn.execute(
        "INSERT INTO face_clusters (id, session_id, label, display_name, asset_count, created_at) "
        "VALUES (1, 1, 'cluster_0', 'Alice', 2, '2024-01-01T10:00:00')"
    )
    conn.execute(
        "INSERT INTO face_clusters (id, session_id, label, display_name, asset_count, created_at) "
        "VALUES (2, 1, 'cluster_1', 'Bob', 2, '2024-01-01T10:00:00')"
    )

    # Insert assets
    for i in range(1, 5):
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at)
               VALUES (?, ?, ?, ?, '.jpg', 1000, ?, 'exif', 1, '2024-01-01T10:00:00')""",
            (i, f"hash_{i}", f"/photos/img_{i:03d}.jpg", f"img_{i:03d}.jpg", f"2024-01-01T{10+i}:00:00"),
        )

    # Mark assets 1, 2, 3 as picked; asset 4 is not picked
    for i in range(1, 4):
        conn.execute(
            "INSERT INTO quick_picks (asset_id, session_id, suggested, picked, updated_at) "
            "VALUES (?, 1, 1, 1, '2024-01-01T10:00:00')",
            (i,),
        )
    conn.execute(
        "INSERT INTO quick_picks (asset_id, session_id, suggested, picked, updated_at) "
        "VALUES (4, 1, 1, 0, '2024-01-01T10:00:00')"
    )

    # Insert quality scores
    for i in range(1, 5):
        conn.execute(
            "INSERT INTO asset_quality (asset_id, blur_score, aesthetic_score, overall_score, scored_at) "
            "VALUES (?, ?, ?, ?, '2024-01-01T10:00:00')",
            (i, 0.5 + i * 0.1, 0.6 + i * 0.05, 0.55 + i * 0.08),
        )

    # Insert faces linking assets to clusters
    conn.execute(
        "INSERT INTO faces (id, asset_id, bbox, cluster_id, detector_confidence) "
        "VALUES (1, 1, '[10,10,50,50]', 1, 0.95)"
    )
    conn.execute(
        "INSERT INTO faces (id, asset_id, bbox, cluster_id, detector_confidence) "
        "VALUES (2, 2, '[10,10,50,50]', 1, 0.90)"
    )
    conn.execute(
        "INSERT INTO faces (id, asset_id, bbox, cluster_id, detector_confidence) "
        "VALUES (3, 3, '[10,10,50,50]', 2, 0.88)"
    )
    conn.execute(
        "INSERT INTO faces (id, asset_id, bbox, cluster_id, detector_confidence) "
        "VALUES (4, 4, '[10,10,50,50]', 2, 0.85)"
    )

    conn.commit()
    conn.close()
    return db_path


class TestExportSessionJson:
    """Tests for export_session_json."""

    def test_exports_picked_assets_as_json(self, tmp_path: Path, export_db: Path):
        """JSON export contains only picked assets with correct fields."""
        output_dir = tmp_path / "output"
        result = export_session_json(db_path=export_db, session_id=1, output_dir=output_dir)

        assert result == output_dir / "session_1.json"
        assert result.exists()

        data = json.loads(result.read_text(encoding="utf-8"))
        assert len(data) == 3  # Only picked assets (1, 2, 3)

        # Verify fields present
        for asset in data:
            assert set(asset.keys()) == {"id", "file_path", "file_name", "captured_at", "quality_score", "cluster_id"}

        # Verify ordering by captured_at
        assert data[0]["id"] == 1
        assert data[1]["id"] == 2
        assert data[2]["id"] == 3

    def test_exports_all_assets_when_picked_only_false(self, tmp_path: Path, export_db: Path):
        """JSON export contains all assets when picked_only=False."""
        output_dir = tmp_path / "output"
        result = export_session_json(db_path=export_db, session_id=1, output_dir=output_dir, picked_only=False)

        data = json.loads(result.read_text(encoding="utf-8"))
        assert len(data) == 4  # All assets

    def test_includes_quality_score_and_cluster_id(self, tmp_path: Path, export_db: Path):
        """JSON export includes quality_score and cluster_id from related tables."""
        output_dir = tmp_path / "output"
        result = export_session_json(db_path=export_db, session_id=1, output_dir=output_dir)

        data = json.loads(result.read_text(encoding="utf-8"))
        # Asset 1 has overall_score = 0.55 + 1*0.08 = 0.63, cluster_id = 1
        assert abs(data[0]["quality_score"] - 0.63) < 0.001
        assert data[0]["cluster_id"] == 1

    def test_creates_output_directory(self, tmp_path: Path, export_db: Path):
        """JSON export creates the output directory if it doesn't exist."""
        output_dir = tmp_path / "nested" / "output"
        assert not output_dir.exists()

        result = export_session_json(db_path=export_db, session_id=1, output_dir=output_dir)
        assert result.exists()

    def test_empty_session_exports_empty_list(self, tmp_path: Path, export_db: Path):
        """JSON export for a session with no picked assets returns empty list."""
        # Create a session with no picks
        conn = sqlite3.connect(export_db)
        conn.execute(
            "INSERT INTO sessions (id, started_at, ended_at, asset_count) "
            "VALUES (2, '2024-02-01T10:00:00', '2024-02-01T18:00:00', 0)"
        )
        conn.commit()
        conn.close()

        output_dir = tmp_path / "output"
        result = export_session_json(db_path=export_db, session_id=2, output_dir=output_dir)

        data = json.loads(result.read_text(encoding="utf-8"))
        assert data == []


class TestExportSessionCsv:
    """Tests for export_session_csv."""

    def test_exports_picked_assets_as_csv(self, tmp_path: Path, export_db: Path):
        """CSV export contains only picked assets with correct columns."""
        output_dir = tmp_path / "output"
        result = export_session_csv(db_path=export_db, session_id=1, output_dir=output_dir)

        assert result == output_dir / "session_1.csv"
        assert result.exists()

        with open(result, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = list(reader)

        assert len(rows) == 3  # Only picked assets
        expected_fields = {"id", "file_path", "file_name", "captured_at", "quality_score", "cluster_id"}
        assert set(reader.fieldnames) == expected_fields

    def test_exports_all_assets_when_picked_only_false(self, tmp_path: Path, export_db: Path):
        """CSV export contains all assets when picked_only=False."""
        output_dir = tmp_path / "output"
        result = export_session_csv(db_path=export_db, session_id=1, output_dir=output_dir, picked_only=False)

        with open(result, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = list(reader)

        assert len(rows) == 4

    def test_csv_values_match_json_values(self, tmp_path: Path, export_db: Path):
        """CSV and JSON exports produce consistent data."""
        output_json = tmp_path / "json_out"
        output_csv = tmp_path / "csv_out"

        json_path = export_session_json(db_path=export_db, session_id=1, output_dir=output_json)
        csv_path = export_session_csv(db_path=export_db, session_id=1, output_dir=output_csv)

        json_data = json.loads(json_path.read_text(encoding="utf-8"))
        with open(csv_path, newline="", encoding="utf-8") as f:
            csv_data = list(csv.DictReader(f))

        assert len(json_data) == len(csv_data)
        for j_row, c_row in zip(json_data, csv_data):
            assert str(j_row["id"]) == c_row["id"]
            assert j_row["file_name"] == c_row["file_name"]
            assert j_row["file_path"] == c_row["file_path"]

    def test_creates_output_directory(self, tmp_path: Path, export_db: Path):
        """CSV export creates the output directory if it doesn't exist."""
        output_dir = tmp_path / "nested" / "output"
        assert not output_dir.exists()

        result = export_session_csv(db_path=export_db, session_id=1, output_dir=output_dir)
        assert result.exists()

    def test_handles_null_cluster_id(self, tmp_path: Path, export_db: Path):
        """CSV export handles assets with no face (null cluster_id)."""
        # Add an asset with no face detected, mark as picked
        conn = sqlite3.connect(export_db)
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at)
               VALUES (5, 'hash_5', '/photos/img_005.jpg', 'img_005.jpg', '.jpg', 1000,
               '2024-01-01T15:00:00', 'exif', 1, '2024-01-01T10:00:00')"""
        )
        conn.execute(
            "INSERT INTO quick_picks (asset_id, session_id, suggested, picked, updated_at) "
            "VALUES (5, 1, 1, 1, '2024-01-01T10:00:00')"
        )
        conn.execute(
            "INSERT INTO asset_quality (asset_id, blur_score, aesthetic_score, overall_score, scored_at) "
            "VALUES (5, 0.7, 0.8, 0.75, '2024-01-01T10:00:00')"
        )
        conn.commit()
        conn.close()

        output_dir = tmp_path / "output"
        result = export_session_csv(db_path=export_db, session_id=1, output_dir=output_dir)

        with open(result, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            rows = list(reader)

        # Should have 4 rows now (3 original picked + 1 new)
        assert len(rows) == 4
        # The last row (asset 5) should have empty cluster_id
        no_face_row = [r for r in rows if r["id"] == "5"][0]
        assert no_face_row["cluster_id"] == ""
