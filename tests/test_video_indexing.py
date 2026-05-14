"""Unit tests for video indexing integration in core/indexer.py run_indexing()."""

from __future__ import annotations

import sqlite3
import tempfile
from pathlib import Path
from unittest.mock import patch, MagicMock

import pytest

from core.indexer import run_indexing, init_db


@pytest.fixture
def source_dir(tmp_path):
    """Create a temporary source directory with test media files."""
    # Create a fake photo file
    photo = tmp_path / "photo1.jpg"
    photo.write_bytes(b"\xff\xd8\xff\xe0" + b"\x00" * 100)  # minimal JPEG header

    # Create fake video files
    video_mp4 = tmp_path / "clip1.mp4"
    video_mp4.write_bytes(b"\x00\x00\x00\x1c\x66\x74\x79\x70" + b"\x00" * 100)

    video_mov = tmp_path / "clip2.mov"
    video_mov.write_bytes(b"\x00\x00\x00\x14\x66\x74\x79\x70" + b"\x00" * 100)

    return tmp_path


@pytest.fixture
def config_path(tmp_path):
    """Create a minimal config.yaml for testing."""
    config_file = tmp_path / "config.yaml"
    db_path = tmp_path / "test.db"
    config_file.write_text(f"""
database:
  path: {db_path}

indexing:
  session_mode: exif_first
  session_gap_hours_with_location: 6
  session_gap_hours_fallback: 3
  location_jump_km: 30
  hash_mode: full_sha256
  hash_chunk_bytes: 1048576
  allowed_extensions:
    - .jpg
    - .mp4
    - .mov

timezone:
  default: UTC
""")
    return config_file


class TestVideoIndexingIntegration:
    """Tests for video file handling in run_indexing()."""

    def test_video_file_stored_with_media_type_video(self, source_dir, config_path):
        """Video files are stored with media_type='video' in the assets table."""
        mock_video_meta = {
            "duration_seconds": 15.5,
            "width": 1920,
            "height": 1080,
            "captured_at": "2024-06-15T10:30:00.000000Z",
        }

        with patch("core.indexer.extract_video_metadata", return_value=mock_video_meta), \
             patch("core.indexer.read_exif", return_value=(None, "filesystem", None, None, "none")):
            result = run_indexing(
                source_dir=source_dir,
                config_path=config_path,
                reset_catalog=True,
            )

        assert result["ingested"] == 3  # 1 photo + 2 videos

        # Check database
        import yaml
        config = yaml.safe_load(config_path.read_text())
        db_path = Path(config["database"]["path"])
        conn = sqlite3.connect(db_path)

        # Check video assets have media_type='video'
        videos = conn.execute(
            "SELECT file_name, media_type, video_duration_seconds FROM assets WHERE media_type = 'video'"
        ).fetchall()
        assert len(videos) == 2
        for name, media_type, duration in videos:
            assert media_type == "video"
            assert duration == 15.5

        # Check photo asset has media_type='photo' (default)
        photos = conn.execute(
            "SELECT file_name, media_type, video_duration_seconds FROM assets WHERE media_type = 'photo'"
        ).fetchall()
        assert len(photos) == 1
        assert photos[0][1] == "photo"
        assert photos[0][2] is None

        conn.close()

    def test_video_with_creation_time_uses_video_metadata(self, source_dir, config_path):
        """Video captured_at from metadata is used as the asset's captured_at."""
        mock_video_meta = {
            "duration_seconds": 10.0,
            "width": 1280,
            "height": 720,
            "captured_at": "2024-03-20T14:00:00.000000Z",
        }

        with patch("core.indexer.extract_video_metadata", return_value=mock_video_meta), \
             patch("core.indexer.read_exif", return_value=(None, "filesystem", None, None, "none")):
            run_indexing(
                source_dir=source_dir,
                config_path=config_path,
                reset_catalog=True,
            )

        import yaml
        config = yaml.safe_load(config_path.read_text())
        db_path = Path(config["database"]["path"])
        conn = sqlite3.connect(db_path)

        video_row = conn.execute(
            "SELECT captured_at, captured_at_source FROM assets WHERE file_ext = '.mp4'"
        ).fetchone()
        assert video_row is not None
        assert "2024-03-20" in video_row[0]
        assert video_row[1] == "video_metadata"

        conn.close()

    def test_video_without_creation_time_uses_filesystem(self, source_dir, config_path):
        """Video without captured_at in metadata falls back to filesystem timestamp."""
        mock_video_meta = {
            "duration_seconds": 5.0,
            "width": 1920,
            "height": 1080,
            "captured_at": None,
        }

        with patch("core.indexer.extract_video_metadata", return_value=mock_video_meta), \
             patch("core.indexer.read_exif", return_value=(None, "filesystem", None, None, "none")):
            run_indexing(
                source_dir=source_dir,
                config_path=config_path,
                reset_catalog=True,
            )

        import yaml
        config = yaml.safe_load(config_path.read_text())
        db_path = Path(config["database"]["path"])
        conn = sqlite3.connect(db_path)

        video_row = conn.execute(
            "SELECT captured_at_source FROM assets WHERE file_ext = '.mp4'"
        ).fetchone()
        assert video_row is not None
        assert video_row[0] == "filesystem"

        conn.close()

    def test_unreadable_video_is_skipped(self, source_dir, config_path):
        """When extract_video_metadata returns None, the video is skipped."""
        with patch("core.indexer.extract_video_metadata", return_value=None), \
             patch("core.indexer.read_exif", return_value=(None, "filesystem", None, None, "none")):
            result = run_indexing(
                source_dir=source_dir,
                config_path=config_path,
                reset_catalog=True,
            )

        # Only the photo should be ingested; both videos skipped
        assert result["ingested"] == 1
        assert result["skipped_videos"] == 2

        import yaml
        config = yaml.safe_load(config_path.read_text())
        db_path = Path(config["database"]["path"])
        conn = sqlite3.connect(db_path)

        total = conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0]
        assert total == 1

        conn.close()

    def test_video_duration_stored_correctly(self, source_dir, config_path):
        """video_duration_seconds is stored with the correct value from metadata."""
        mock_video_meta = {
            "duration_seconds": 42.7,
            "width": 3840,
            "height": 2160,
            "captured_at": None,
        }

        with patch("core.indexer.extract_video_metadata", return_value=mock_video_meta), \
             patch("core.indexer.read_exif", return_value=(None, "filesystem", None, None, "none")):
            run_indexing(
                source_dir=source_dir,
                config_path=config_path,
                reset_catalog=True,
            )

        import yaml
        config = yaml.safe_load(config_path.read_text())
        db_path = Path(config["database"]["path"])
        conn = sqlite3.connect(db_path)

        durations = conn.execute(
            "SELECT video_duration_seconds FROM assets WHERE media_type = 'video'"
        ).fetchall()
        assert len(durations) == 2
        for (duration,) in durations:
            assert duration == pytest.approx(42.7)

        conn.close()

    def test_skipped_videos_count_in_result(self, source_dir, config_path):
        """The result dict includes skipped_videos count."""
        mock_video_meta = {
            "duration_seconds": 10.0,
            "width": 1920,
            "height": 1080,
            "captured_at": None,
        }

        with patch("core.indexer.extract_video_metadata", return_value=mock_video_meta), \
             patch("core.indexer.read_exif", return_value=(None, "filesystem", None, None, "none")):
            result = run_indexing(
                source_dir=source_dir,
                config_path=config_path,
                reset_catalog=True,
            )

        assert "skipped_videos" in result
        assert result["skipped_videos"] == 0
