"""Unit tests for export_compilation_fcpxml cross-session export."""

from __future__ import annotations

import json
import sqlite3
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

from core.exporter import export_compilation_fcpxml


@pytest.fixture
def compilation_db(tmp_path: Path) -> Path:
    """Create a temporary database with assets across multiple sessions."""
    db_path = tmp_path / "test_compilation.db"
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
    """)

    # Two sessions
    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) "
        "VALUES (1, '2024-01-01T10:00:00', '2024-01-01T18:00:00', 3)"
    )
    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) "
        "VALUES (2, '2024-06-15T09:00:00', '2024-06-15T17:00:00', 3)"
    )

    conn.commit()
    conn.close()
    return db_path


@pytest.fixture
def compilation_assets(tmp_path: Path, compilation_db: Path) -> list[Path]:
    """Create dummy image files across two sessions."""
    media_dir = tmp_path / "photos"
    media_dir.mkdir()

    conn = sqlite3.connect(compilation_db)
    paths = []

    # Session 1 assets (ids 1-3)
    for i in range(1, 4):
        img_path = media_dir / f"session1_img_{i:03d}.jpg"
        img_path.write_bytes(b"\xff\xd8\xff" + b"\x00" * 100)
        paths.append(img_path)
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at)
               VALUES (?, ?, ?, ?, '.jpg', 1000, ?, 'exif', 1, '2024-01-01T10:00:00')""",
            (i, f"hash_{i}", str(img_path), f"session1_img_{i:03d}.jpg", f"2024-01-01T{10+i}:00:00"),
        )

    # Session 2 assets (ids 4-6)
    for i in range(4, 7):
        img_path = media_dir / f"session2_img_{i:03d}.jpg"
        img_path.write_bytes(b"\xff\xd8\xff" + b"\x00" * 100)
        paths.append(img_path)
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at)
               VALUES (?, ?, ?, ?, '.jpg', 1000, ?, 'exif', 2, '2024-06-15T09:00:00')""",
            (i, f"hash_{i}", str(img_path), f"session2_img_{i:03d}.jpg", f"2024-06-15T{9+i-3}:00:00"),
        )

    conn.commit()
    conn.close()
    return paths


class TestExportCompilationFcpxml:
    """Tests for export_compilation_fcpxml cross-session export."""

    def test_exports_assets_across_sessions(
        self, tmp_path: Path, compilation_db: Path, compilation_assets
    ):
        """Compilation export includes assets from multiple sessions."""
        output_dir = tmp_path / "output"
        # Pick one from session 1 and one from session 2
        asset_ids = [2, 5]
        result = export_compilation_fcpxml(
            db_path=compilation_db,
            asset_ids=asset_ids,
            output_dir=output_dir,
        )
        assert result.exists()
        assert result.name == "compilation.fcpxml"

        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")
        names = [clip.get("name") for clip in clips]
        assert names == ["session1_img_002.jpg", "session2_img_005.jpg"]

    def test_preserves_provided_order(
        self, tmp_path: Path, compilation_db: Path, compilation_assets
    ):
        """Assets appear in the FCPXML in the order provided by asset_ids."""
        output_dir = tmp_path / "output"
        # Reverse chronological order across sessions
        asset_ids = [6, 4, 3, 1]
        result = export_compilation_fcpxml(
            db_path=compilation_db,
            asset_ids=asset_ids,
            output_dir=output_dir,
        )
        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")
        names = [clip.get("name") for clip in clips]
        assert names == [
            "session2_img_006.jpg",
            "session2_img_004.jpg",
            "session1_img_003.jpg",
            "session1_img_001.jpg",
        ]

    def test_correct_timeline_duration(
        self, tmp_path: Path, compilation_db: Path, compilation_assets
    ):
        """Total timeline duration equals num_assets * still_duration."""
        output_dir = tmp_path / "output"
        asset_ids = [1, 4, 6]
        still_duration = 3
        fps = 25
        result = export_compilation_fcpxml(
            db_path=compilation_db,
            asset_ids=asset_ids,
            output_dir=output_dir,
            still_duration_seconds=still_duration,
            fps=fps,
        )
        tree = ET.parse(result)
        sequence = tree.find(".//sequence")
        expected_frames = len(asset_ids) * still_duration * fps
        assert sequence.get("duration") == f"{expected_frames}/{fps}s"

    def test_correct_offsets(
        self, tmp_path: Path, compilation_db: Path, compilation_assets
    ):
        """Each clip has correct cumulative offset."""
        output_dir = tmp_path / "output"
        asset_ids = [1, 3, 5]
        still_duration = 2
        fps = 25
        result = export_compilation_fcpxml(
            db_path=compilation_db,
            asset_ids=asset_ids,
            output_dir=output_dir,
            still_duration_seconds=still_duration,
            fps=fps,
        )
        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")
        frames_per_clip = still_duration * fps
        for i, clip in enumerate(clips):
            expected_offset = f"{i * frames_per_clip}/{fps}s"
            assert clip.get("offset") == expected_offset

    def test_generates_export_report(
        self, tmp_path: Path, compilation_db: Path, compilation_assets
    ):
        """Export generates a JSON report alongside the FCPXML."""
        output_dir = tmp_path / "output"
        asset_ids = [1, 2, 4]
        export_compilation_fcpxml(
            db_path=compilation_db,
            asset_ids=asset_ids,
            output_dir=output_dir,
        )
        report_path = output_dir / "compilation.export.json"
        assert report_path.exists()
        report = json.loads(report_path.read_text())
        assert report["compilation"] is True
        assert report["asset_ids"] == asset_ids
        assert report["exported_assets"] == 3
        assert report["skipped_missing_assets"] == 0

    def test_skips_missing_files(
        self, tmp_path: Path, compilation_db: Path, compilation_assets
    ):
        """Assets with missing source files are skipped gracefully."""
        # Delete one file
        conn = sqlite3.connect(compilation_db)
        row = conn.execute("SELECT file_path FROM assets WHERE id = 2").fetchone()
        conn.close()
        Path(row[0]).unlink()

        output_dir = tmp_path / "output"
        asset_ids = [1, 2, 3]
        result = export_compilation_fcpxml(
            db_path=compilation_db,
            asset_ids=asset_ids,
            output_dir=output_dir,
        )
        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")
        # Only 2 clips (asset 2 was skipped)
        assert len(clips) == 2
        names = [clip.get("name") for clip in clips]
        assert "session1_img_002.jpg" not in names

    def test_raises_on_empty_asset_ids(self, tmp_path: Path, compilation_db: Path):
        """Raises ValueError when asset_ids is empty."""
        output_dir = tmp_path / "output"
        with pytest.raises(ValueError, match="asset_ids list must not be empty"):
            export_compilation_fcpxml(
                db_path=compilation_db,
                asset_ids=[],
                output_dir=output_dir,
            )

    def test_raises_on_no_valid_assets(self, tmp_path: Path, compilation_db: Path):
        """Raises ValueError when no asset_ids match database records."""
        output_dir = tmp_path / "output"
        with pytest.raises(ValueError, match="No assets found"):
            export_compilation_fcpxml(
                db_path=compilation_db,
                asset_ids=[999, 888],
                output_dir=output_dir,
            )

    def test_raises_on_invalid_still_duration(
        self, tmp_path: Path, compilation_db: Path, compilation_assets
    ):
        """Raises ValueError for non-positive still_duration_seconds."""
        output_dir = tmp_path / "output"
        with pytest.raises(ValueError, match="still_duration_seconds must be > 0"):
            export_compilation_fcpxml(
                db_path=compilation_db,
                asset_ids=[1],
                output_dir=output_dir,
                still_duration_seconds=0,
            )

    def test_raises_on_invalid_fps(
        self, tmp_path: Path, compilation_db: Path, compilation_assets
    ):
        """Raises ValueError for non-positive fps."""
        output_dir = tmp_path / "output"
        with pytest.raises(ValueError, match="fps must be > 0"):
            export_compilation_fcpxml(
                db_path=compilation_db,
                asset_ids=[1],
                output_dir=output_dir,
                fps=0,
            )

    def test_creates_media_staging_directory(
        self, tmp_path: Path, compilation_db: Path, compilation_assets
    ):
        """Export creates a compilation_media staging directory."""
        output_dir = tmp_path / "output"
        export_compilation_fcpxml(
            db_path=compilation_db,
            asset_ids=[1, 4],
            output_dir=output_dir,
        )
        stage_dir = output_dir / "compilation_media"
        assert stage_dir.exists()
        assert stage_dir.is_dir()
        # Should have 2 staged files
        staged_files = list(stage_dir.iterdir())
        assert len(staged_files) == 2
