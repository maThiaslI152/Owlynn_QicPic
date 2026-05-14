"""Unit tests for export_session_fcpxml custom_order parameter."""

from __future__ import annotations

import sqlite3
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

from core.exporter import export_session_fcpxml


@pytest.fixture
def export_db(tmp_path: Path) -> Path:
    """Create a temporary database with test assets for export."""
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
    """)

    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) "
        "VALUES (1, '2024-01-01T10:00:00', '2024-01-01T18:00:00', 4)"
    )

    conn.commit()
    conn.close()
    return db_path


@pytest.fixture
def export_assets(tmp_path: Path, export_db: Path) -> list[Path]:
    """Create dummy image files and insert asset records."""
    media_dir = tmp_path / "photos"
    media_dir.mkdir()

    conn = sqlite3.connect(export_db)
    paths = []
    for i in range(1, 5):
        img_path = media_dir / f"img_{i:03d}.jpg"
        img_path.write_bytes(b"\xff\xd8\xff" + b"\x00" * 100)  # minimal JPEG-like
        paths.append(img_path)
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at)
               VALUES (?, ?, ?, ?, '.jpg', 1000, ?, 'exif', 1, '2024-01-01T10:00:00')""",
            (i, f"hash_{i}", str(img_path), f"img_{i:03d}.jpg", f"2024-01-01T{10+i}:00:00"),
        )
        conn.execute(
            "INSERT INTO quick_picks (asset_id, session_id, suggested, picked, updated_at) "
            "VALUES (?, 1, 1, 1, '2024-01-01T10:00:00')",
            (i,),
        )

    conn.commit()
    conn.close()
    return paths


class TestExportCustomOrder:
    """Tests for custom_order parameter in export_session_fcpxml."""

    def test_default_order_is_captured_at(self, tmp_path: Path, export_db: Path, export_assets):
        """Without custom_order, assets are ordered by captured_at."""
        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=export_db,
            session_id=1,
            output_dir=output_dir,
            picked_only=True,
        )
        tree = ET.parse(result)
        spine = tree.find(".//{http://www.w3.org/1999/xhtml}spine") or tree.find(".//spine")
        clips = spine.findall("asset-clip")
        names = [clip.get("name") for clip in clips]
        # Default order: captured_at ascending → img_001, img_002, img_003, img_004
        assert names == ["img_001.jpg", "img_002.jpg", "img_003.jpg", "img_004.jpg"]

    def test_custom_order_reverses_assets(self, tmp_path: Path, export_db: Path, export_assets):
        """custom_order reverses the asset sequence in the timeline."""
        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=export_db,
            session_id=1,
            output_dir=output_dir,
            picked_only=True,
            custom_order=[4, 3, 2, 1],
        )
        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")
        names = [clip.get("name") for clip in clips]
        assert names == ["img_004.jpg", "img_003.jpg", "img_002.jpg", "img_001.jpg"]

    def test_custom_order_partial_subset(self, tmp_path: Path, export_db: Path, export_assets):
        """custom_order with subset of IDs puts those first, rest appended."""
        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=export_db,
            session_id=1,
            output_dir=output_dir,
            picked_only=True,
            custom_order=[3, 1],
        )
        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")
        names = [clip.get("name") for clip in clips]
        # custom_order [3, 1] first, then remaining [2, 4] in original captured_at order
        assert names == ["img_003.jpg", "img_001.jpg", "img_002.jpg", "img_004.jpg"]

    def test_custom_order_none_uses_default(self, tmp_path: Path, export_db: Path, export_assets):
        """custom_order=None uses default captured_at ordering."""
        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=export_db,
            session_id=1,
            output_dir=output_dir,
            picked_only=True,
            custom_order=None,
        )
        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")
        names = [clip.get("name") for clip in clips]
        assert names == ["img_001.jpg", "img_002.jpg", "img_003.jpg", "img_004.jpg"]

    def test_custom_order_empty_list_uses_default(self, tmp_path: Path, export_db: Path, export_assets):
        """custom_order=[] uses default captured_at ordering."""
        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=export_db,
            session_id=1,
            output_dir=output_dir,
            picked_only=True,
            custom_order=[],
        )
        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")
        names = [clip.get("name") for clip in clips]
        assert names == ["img_001.jpg", "img_002.jpg", "img_003.jpg", "img_004.jpg"]

    def test_custom_order_ignores_unknown_ids(self, tmp_path: Path, export_db: Path, export_assets):
        """IDs in custom_order that don't exist in assets are silently skipped."""
        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=export_db,
            session_id=1,
            output_dir=output_dir,
            picked_only=True,
            custom_order=[999, 2, 888, 4],
        )
        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")
        names = [clip.get("name") for clip in clips]
        # Only valid IDs 2, 4 from custom_order, then remaining 1, 3 in original order
        assert names == ["img_002.jpg", "img_004.jpg", "img_001.jpg", "img_003.jpg"]
