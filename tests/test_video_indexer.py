"""Unit tests for core/video_indexer.py — extract_video_metadata() and extract_keyframes()."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from unittest.mock import patch, MagicMock

import numpy as np
import pytest

from core.video_indexer import extract_video_metadata, extract_keyframes


# ─── extract_video_metadata tests ───────────────────────────────────────────


class TestExtractVideoMetadataFfprobe:
    """Tests for the ffprobe-based metadata extraction path."""

    def test_ffprobe_returns_full_metadata(self, tmp_path: Path):
        """ffprobe path returns duration, resolution, and captured_at."""
        video_file = tmp_path / "clip.mp4"
        video_file.write_bytes(b"\x00" * 100)

        ffprobe_output = json.dumps({
            "format": {
                "duration": "15.5",
                "tags": {"creation_time": "2024-06-15T10:30:00.000000Z"},
            },
            "streams": [
                {"codec_type": "video", "width": 1920, "height": 1080},
                {"codec_type": "audio"},
            ],
        })

        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stdout = ffprobe_output

        with patch("shutil.which", return_value="/usr/bin/ffprobe"), \
             patch("subprocess.run", return_value=mock_result):
            result = extract_video_metadata(video_file)

        assert result is not None
        assert result["duration_seconds"] == pytest.approx(15.5)
        assert result["width"] == 1920
        assert result["height"] == 1080
        assert result["captured_at"] == "2024-06-15T10:30:00.000000Z"

    def test_ffprobe_no_creation_time_returns_none_captured_at(self, tmp_path: Path):
        """When ffprobe output has no creation_time tag, captured_at is None."""
        video_file = tmp_path / "clip.mp4"
        video_file.write_bytes(b"\x00" * 100)

        ffprobe_output = json.dumps({
            "format": {
                "duration": "10.0",
                "tags": {},
            },
            "streams": [
                {"codec_type": "video", "width": 1280, "height": 720},
            ],
        })

        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stdout = ffprobe_output

        with patch("shutil.which", return_value="/usr/bin/ffprobe"), \
             patch("subprocess.run", return_value=mock_result):
            result = extract_video_metadata(video_file)

        assert result is not None
        assert result["duration_seconds"] == pytest.approx(10.0)
        assert result["captured_at"] is None

    def test_ffprobe_nonzero_returncode_returns_none(self, tmp_path: Path):
        """When ffprobe exits with non-zero code, returns None (triggers cv2 fallback)."""
        video_file = tmp_path / "corrupt.mp4"
        video_file.write_bytes(b"\x00" * 50)

        mock_result = MagicMock()
        mock_result.returncode = 1
        mock_result.stderr = "Invalid data found"

        with patch("shutil.which", return_value="/usr/bin/ffprobe"), \
             patch("subprocess.run", return_value=mock_result):
            # Also mock cv2 fallback to return None (corrupt file)
            with patch("core.video_indexer._extract_metadata_cv2", return_value=None):
                result = extract_video_metadata(video_file)

        assert result is None

    def test_ffprobe_timeout_returns_none(self, tmp_path: Path):
        """When ffprobe times out, returns None (triggers cv2 fallback)."""
        video_file = tmp_path / "large.mp4"
        video_file.write_bytes(b"\x00" * 100)

        with patch("shutil.which", return_value="/usr/bin/ffprobe"), \
             patch("subprocess.run", side_effect=subprocess.TimeoutExpired("ffprobe", 30)):
            with patch("core.video_indexer._extract_metadata_cv2", return_value=None):
                result = extract_video_metadata(video_file)

        assert result is None

    def test_ffprobe_no_video_stream_returns_none(self, tmp_path: Path):
        """When ffprobe finds no video stream (audio-only), returns None."""
        video_file = tmp_path / "audio_only.mp4"
        video_file.write_bytes(b"\x00" * 100)

        ffprobe_output = json.dumps({
            "format": {"duration": "120.0", "tags": {}},
            "streams": [{"codec_type": "audio"}],
        })

        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stdout = ffprobe_output

        with patch("shutil.which", return_value="/usr/bin/ffprobe"), \
             patch("subprocess.run", return_value=mock_result):
            with patch("core.video_indexer._extract_metadata_cv2", return_value=None):
                result = extract_video_metadata(video_file)

        assert result is None

    def test_ffprobe_no_duration_returns_none(self, tmp_path: Path):
        """When ffprobe output has no duration field, returns None."""
        video_file = tmp_path / "no_dur.mp4"
        video_file.write_bytes(b"\x00" * 100)

        ffprobe_output = json.dumps({
            "format": {"tags": {}},
            "streams": [{"codec_type": "video", "width": 1920, "height": 1080}],
        })

        mock_result = MagicMock()
        mock_result.returncode = 0
        mock_result.stdout = ffprobe_output

        with patch("shutil.which", return_value="/usr/bin/ffprobe"), \
             patch("subprocess.run", return_value=mock_result):
            with patch("core.video_indexer._extract_metadata_cv2", return_value=None):
                result = extract_video_metadata(video_file)

        assert result is None


class TestExtractVideoMetadataCv2Fallback:
    """Tests for the cv2 fallback path when ffprobe is unavailable."""

    def test_cv2_fallback_when_ffprobe_not_installed(self, tmp_path: Path):
        """When ffprobe is not on PATH, falls back to cv2.VideoCapture."""
        video_file = tmp_path / "clip.mp4"
        video_file.write_bytes(b"\x00" * 100)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = True
        mock_cap.get.side_effect = lambda prop: {
            0: 1920.0,   # CAP_PROP_FRAME_WIDTH = 3 → but we use cv2 constants
            3: 1920.0,   # cv2.CAP_PROP_FRAME_WIDTH
            4: 1080.0,   # cv2.CAP_PROP_FRAME_HEIGHT
            5: 30.0,     # cv2.CAP_PROP_FPS
            7: 300.0,    # cv2.CAP_PROP_FRAME_COUNT
        }.get(prop, 0.0)

        with patch("shutil.which", return_value=None), \
             patch("cv2.VideoCapture", return_value=mock_cap):
            result = extract_video_metadata(video_file)

        assert result is not None
        assert result["duration_seconds"] == pytest.approx(10.0)  # 300 frames / 30 fps
        assert result["width"] == 1920
        assert result["height"] == 1080
        assert result["captured_at"] is None  # cv2 doesn't provide this

    def test_cv2_fallback_corrupt_file_returns_none(self, tmp_path: Path):
        """When cv2 cannot open the file, returns None."""
        video_file = tmp_path / "corrupt.mp4"
        video_file.write_bytes(b"\x00" * 50)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = False

        with patch("shutil.which", return_value=None), \
             patch("cv2.VideoCapture", return_value=mock_cap):
            result = extract_video_metadata(video_file)

        assert result is None

    def test_cv2_fallback_zero_resolution_returns_none(self, tmp_path: Path):
        """When cv2 returns zero width/height, returns None."""
        video_file = tmp_path / "bad.mp4"
        video_file.write_bytes(b"\x00" * 100)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = True
        mock_cap.get.side_effect = lambda prop: {
            3: 0.0,    # cv2.CAP_PROP_FRAME_WIDTH
            4: 0.0,    # cv2.CAP_PROP_FRAME_HEIGHT
            5: 30.0,   # cv2.CAP_PROP_FPS
            7: 300.0,  # cv2.CAP_PROP_FRAME_COUNT
        }.get(prop, 0.0)

        with patch("shutil.which", return_value=None), \
             patch("cv2.VideoCapture", return_value=mock_cap):
            result = extract_video_metadata(video_file)

        assert result is None

    def test_cv2_fallback_zero_fps_returns_none(self, tmp_path: Path):
        """When cv2 returns zero fps, returns None."""
        video_file = tmp_path / "bad_fps.mp4"
        video_file.write_bytes(b"\x00" * 100)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = True
        mock_cap.get.side_effect = lambda prop: {
            3: 1920.0,  # cv2.CAP_PROP_FRAME_WIDTH
            4: 1080.0,  # cv2.CAP_PROP_FRAME_HEIGHT
            5: 0.0,     # cv2.CAP_PROP_FPS
            7: 300.0,   # cv2.CAP_PROP_FRAME_COUNT
        }.get(prop, 0.0)

        with patch("shutil.which", return_value=None), \
             patch("cv2.VideoCapture", return_value=mock_cap):
            result = extract_video_metadata(video_file)

        assert result is None


# ─── extract_keyframes tests ────────────────────────────────────────────────


class TestExtractKeyframes:
    """Tests for keyframe extraction from video files."""

    def test_extracts_frames_at_intervals(self, tmp_path: Path):
        """Extracts frames at the specified interval_seconds."""
        video_file = tmp_path / "clip.mp4"
        video_file.write_bytes(b"\x00" * 100)

        # Simulate a 10-second video at 30fps (300 frames)
        # With interval_seconds=2.0, frame_interval = 30*2 = 60
        # Expected frames at indices: 0, 60, 120, 180, 240 → 5 frames
        fake_frame = np.zeros((100, 100, 3), dtype=np.uint8)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = True
        mock_cap.get.side_effect = lambda prop: {
            5: 30.0,    # cv2.CAP_PROP_FPS
            7: 300.0,   # cv2.CAP_PROP_FRAME_COUNT
        }.get(prop, 0.0)
        mock_cap.read.return_value = (True, fake_frame)

        with patch("cv2.VideoCapture", return_value=mock_cap):
            frames = extract_keyframes(video_file, interval_seconds=2.0)

        assert len(frames) == 5
        # Verify set was called with correct frame positions (second arg is frame index)
        import cv2
        set_calls = [call[0][1] for call in mock_cap.set.call_args_list]
        assert set_calls == [0, 60, 120, 180, 240]
        # First arg should always be CAP_PROP_POS_FRAMES
        prop_calls = [call[0][0] for call in mock_cap.set.call_args_list]
        assert all(p == cv2.CAP_PROP_POS_FRAMES for p in prop_calls)

    def test_max_frames_cap(self, tmp_path: Path):
        """Extraction stops after max_frames is reached."""
        video_file = tmp_path / "long_clip.mp4"
        video_file.write_bytes(b"\x00" * 100)

        # Simulate a 120-second video at 30fps (3600 frames)
        # With interval_seconds=2.0, frame_interval = 60
        # Without cap: 3600/60 = 60 frames. With max_frames=10, only 10.
        fake_frame = np.zeros((100, 100, 3), dtype=np.uint8)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = True
        mock_cap.get.side_effect = lambda prop: {
            5: 30.0,     # cv2.CAP_PROP_FPS
            7: 3600.0,   # cv2.CAP_PROP_FRAME_COUNT
        }.get(prop, 0.0)
        mock_cap.read.return_value = (True, fake_frame)

        with patch("cv2.VideoCapture", return_value=mock_cap):
            frames = extract_keyframes(video_file, interval_seconds=2.0, max_frames=10)

        assert len(frames) == 10

    def test_corrupt_file_returns_empty_list(self, tmp_path: Path):
        """When cv2 cannot open the file, returns empty list."""
        video_file = tmp_path / "corrupt.mp4"
        video_file.write_bytes(b"\x00" * 50)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = False

        with patch("cv2.VideoCapture", return_value=mock_cap):
            frames = extract_keyframes(video_file)

        assert frames == []

    def test_zero_fps_returns_empty_list(self, tmp_path: Path):
        """When video has zero fps, returns empty list."""
        video_file = tmp_path / "bad.mp4"
        video_file.write_bytes(b"\x00" * 100)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = True
        mock_cap.get.side_effect = lambda prop: {
            5: 0.0,     # cv2.CAP_PROP_FPS
            7: 300.0,   # cv2.CAP_PROP_FRAME_COUNT
        }.get(prop, 0.0)

        with patch("cv2.VideoCapture", return_value=mock_cap):
            frames = extract_keyframes(video_file)

        assert frames == []

    def test_read_failure_stops_extraction(self, tmp_path: Path):
        """When cap.read() returns False, extraction stops gracefully."""
        video_file = tmp_path / "partial.mp4"
        video_file.write_bytes(b"\x00" * 100)

        fake_frame = np.zeros((100, 100, 3), dtype=np.uint8)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = True
        mock_cap.get.side_effect = lambda prop: {
            5: 30.0,    # cv2.CAP_PROP_FPS
            7: 300.0,   # cv2.CAP_PROP_FRAME_COUNT
        }.get(prop, 0.0)
        # First two reads succeed, third fails
        mock_cap.read.side_effect = [
            (True, fake_frame),
            (True, fake_frame),
            (False, None),
        ]

        with patch("cv2.VideoCapture", return_value=mock_cap):
            frames = extract_keyframes(video_file, interval_seconds=2.0)

        assert len(frames) == 2

    def test_release_called_on_success(self, tmp_path: Path):
        """VideoCapture.release() is called even on successful extraction."""
        video_file = tmp_path / "clip.mp4"
        video_file.write_bytes(b"\x00" * 100)

        fake_frame = np.zeros((100, 100, 3), dtype=np.uint8)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = True
        mock_cap.get.side_effect = lambda prop: {
            5: 30.0,
            7: 60.0,  # 2 seconds → 1 frame at interval=2
        }.get(prop, 0.0)
        mock_cap.read.return_value = (True, fake_frame)

        with patch("cv2.VideoCapture", return_value=mock_cap):
            extract_keyframes(video_file, interval_seconds=2.0)

        mock_cap.release.assert_called_once()

    def test_release_called_on_corrupt_file(self, tmp_path: Path):
        """VideoCapture.release() is called even when file can't be opened."""
        video_file = tmp_path / "corrupt.mp4"
        video_file.write_bytes(b"\x00" * 50)

        mock_cap = MagicMock()
        mock_cap.isOpened.return_value = False

        with patch("cv2.VideoCapture", return_value=mock_cap):
            extract_keyframes(video_file)

        mock_cap.release.assert_called_once()


# ─── FCPXML video clip generation tests ─────────────────────────────────────


class TestFcpxmlVideoClipGeneration:
    """Tests for video clip handling in FCPXML export."""

    @pytest.fixture
    def video_export_db(self, tmp_path: Path) -> Path:
        """Create a database with mixed photo and video assets."""
        import sqlite3

        db_path = tmp_path / "test_video_export.db"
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
            "VALUES (1, '2024-01-01T10:00:00', '2024-01-01T18:00:00', 3)"
        )
        conn.commit()
        conn.close()
        return db_path

    @pytest.fixture
    def mixed_media_assets(self, tmp_path: Path, video_export_db: Path) -> list[Path]:
        """Create photo and video files and insert asset records."""
        import sqlite3

        media_dir = tmp_path / "media"
        media_dir.mkdir()

        conn = sqlite3.connect(video_export_db)
        paths = []

        # Photo asset
        photo = media_dir / "photo_001.jpg"
        photo.write_bytes(b"\xff\xd8\xff" + b"\x00" * 100)
        paths.append(photo)
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at, media_type, video_duration_seconds)
               VALUES (1, 'hash_photo1', ?, 'photo_001.jpg', '.jpg', 1000,
               '2024-01-01T10:00:00', 'exif', 1, '2024-01-01T10:00:00', 'photo', NULL)""",
            (str(photo),),
        )

        # Video asset with 10.5 second duration
        video1 = media_dir / "clip_001.mp4"
        video1.write_bytes(b"\x00\x00\x00\x1c\x66\x74\x79\x70" + b"\x00" * 100)
        paths.append(video1)
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at, media_type, video_duration_seconds)
               VALUES (2, 'hash_video1', ?, 'clip_001.mp4', '.mp4', 5000,
               '2024-01-01T11:00:00', 'video_metadata', 1, '2024-01-01T10:00:00', 'video', 10.5)""",
            (str(video1),),
        )

        # Another photo
        photo2 = media_dir / "photo_002.jpg"
        photo2.write_bytes(b"\xff\xd8\xff" + b"\x00" * 100)
        paths.append(photo2)
        conn.execute(
            """INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
               captured_at, captured_at_source, session_id, ingested_at, media_type, video_duration_seconds)
               VALUES (3, 'hash_photo2', ?, 'photo_002.jpg', '.jpg', 1000,
               '2024-01-01T12:00:00', 'exif', 1, '2024-01-01T10:00:00', 'photo', NULL)""",
            (str(photo2),),
        )

        # Mark all as picked
        for i in range(1, 4):
            conn.execute(
                "INSERT INTO quick_picks (asset_id, session_id, suggested, picked, updated_at) "
                "VALUES (?, 1, 1, 1, '2024-01-01T10:00:00')",
                (i,),
            )

        conn.commit()
        conn.close()
        return paths

    def test_video_clip_gets_actual_duration(
        self, tmp_path: Path, video_export_db: Path, mixed_media_assets
    ):
        """Video clips in FCPXML use their actual duration, not still_duration_seconds."""
        import xml.etree.ElementTree as ET
        from core.exporter import export_session_fcpxml

        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=video_export_db,
            session_id=1,
            output_dir=output_dir,
            still_duration_seconds=2,
            fps=25,
            picked_only=True,
        )

        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")

        # Photo clips should have still duration: 2*25=50 frames → "50/25s"
        assert clips[0].get("name") == "photo_001.jpg"
        assert clips[0].get("duration") == "50/25s"

        # Video clip should have actual duration: 10.5*25=262 frames → "262/25s"
        assert clips[1].get("name") == "clip_001.mp4"
        assert clips[1].get("duration") == "262/25s"

        # Second photo also still duration
        assert clips[2].get("name") == "photo_002.jpg"
        assert clips[2].get("duration") == "50/25s"

    def test_mixed_timeline_total_duration(
        self, tmp_path: Path, video_export_db: Path, mixed_media_assets
    ):
        """Total timeline duration accounts for video actual durations."""
        import xml.etree.ElementTree as ET
        from core.exporter import export_session_fcpxml

        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=video_export_db,
            session_id=1,
            output_dir=output_dir,
            still_duration_seconds=2,
            fps=25,
            picked_only=True,
        )

        tree = ET.parse(result)
        sequence = tree.find(".//sequence")

        # Total = photo(50) + video(262) + photo(50) = 362 frames
        assert sequence.get("duration") == "362/25s"

    def test_video_clip_offsets_are_cumulative(
        self, tmp_path: Path, video_export_db: Path, mixed_media_assets
    ):
        """Clip offsets accumulate correctly with mixed durations."""
        import xml.etree.ElementTree as ET
        from core.exporter import export_session_fcpxml

        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=video_export_db,
            session_id=1,
            output_dir=output_dir,
            still_duration_seconds=2,
            fps=25,
            picked_only=True,
        )

        tree = ET.parse(result)
        spine = tree.find(".//spine")
        clips = spine.findall("asset-clip")

        # First clip offset: 0
        assert clips[0].get("offset") == "0/25s"
        # Second clip offset: after first photo (50 frames)
        assert clips[1].get("offset") == "50/25s"
        # Third clip offset: after photo(50) + video(262) = 312 frames
        assert clips[2].get("offset") == "312/25s"

    def test_video_asset_resource_has_actual_duration(
        self, tmp_path: Path, video_export_db: Path, mixed_media_assets
    ):
        """Video asset resource element uses actual duration, not still duration."""
        import xml.etree.ElementTree as ET
        from core.exporter import export_session_fcpxml

        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=video_export_db,
            session_id=1,
            output_dir=output_dir,
            still_duration_seconds=2,
            fps=25,
            picked_only=True,
        )

        tree = ET.parse(result)
        resources = tree.find(".//resources")
        assets = resources.findall("asset")

        # Find the video asset resource by name
        video_asset = None
        for asset in assets:
            if asset.get("name") == "clip_001.mp4":
                video_asset = asset
                break

        assert video_asset is not None
        assert video_asset.get("duration") == "262/25s"
        assert video_asset.get("hasAudio") == "1"

    def test_photo_asset_resource_has_no_audio(
        self, tmp_path: Path, video_export_db: Path, mixed_media_assets
    ):
        """Photo asset resources have hasAudio=0."""
        import xml.etree.ElementTree as ET
        from core.exporter import export_session_fcpxml

        output_dir = tmp_path / "output"
        result = export_session_fcpxml(
            db_path=video_export_db,
            session_id=1,
            output_dir=output_dir,
            still_duration_seconds=2,
            fps=25,
            picked_only=True,
        )

        tree = ET.parse(result)
        resources = tree.find(".//resources")
        assets = resources.findall("asset")

        # Find a photo asset resource
        photo_asset = None
        for asset in assets:
            if asset.get("name") == "photo_001.jpg":
                photo_asset = asset
                break

        assert photo_asset is not None
        assert photo_asset.get("hasAudio") == "0"
