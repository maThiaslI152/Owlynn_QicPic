"""Unit tests for perceptual hash, hamming distance, time-window grouping, and duplicate groups."""

import datetime as dt
import sqlite3
from pathlib import Path

import cv2
import numpy as np
import pytest

from core.duplicate import (
    compute_perceptual_hash,
    detect_near_duplicates,
    get_duplicate_groups,
    hamming_distance,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_solid_image(color: tuple[int, int, int] = (128, 128, 128)) -> np.ndarray:
    """Create a uniform solid-color image."""
    img = np.full((100, 100, 3), color, dtype=np.uint8)
    return img


def _make_gradient_image(width: int = 100, height: int = 100) -> np.ndarray:
    """Create a horizontal gradient image."""
    gradient = np.linspace(0, 255, width, dtype=np.uint8)
    row = np.stack([gradient] * 3, axis=-1)
    img = np.tile(row, (height, 1, 1))
    return img


def _make_checkerboard_image(size: int = 100, block: int = 10) -> np.ndarray:
    """Create a checkerboard pattern image."""
    img = np.zeros((size, size, 3), dtype=np.uint8)
    for i in range(size):
        for j in range(size):
            if (i // block + j // block) % 2 == 0:
                img[i, j] = [255, 255, 255]
    return img


# ---------------------------------------------------------------------------
# compute_perceptual_hash() Tests
# ---------------------------------------------------------------------------


class TestComputePerceptualHash:
    """Tests for compute_perceptual_hash()."""

    def test_returns_integer(self):
        """Hash is returned as a Python int."""
        img = _make_solid_image()
        result = compute_perceptual_hash(img)
        assert isinstance(result, int)

    def test_hash_is_64_bit(self):
        """Hash fits within 64 bits (0 to 2^64 - 1)."""
        img = _make_gradient_image()
        result = compute_perceptual_hash(img)
        assert 0 <= result < 2**64

    def test_identical_images_produce_same_hash(self):
        """Two identical images produce the same hash."""
        img = _make_gradient_image()
        hash1 = compute_perceptual_hash(img)
        hash2 = compute_perceptual_hash(img.copy())
        assert hash1 == hash2

    def test_similar_images_produce_close_hashes(self):
        """Slightly modified images (brightness shift) produce hashes with low Hamming distance."""
        import cv2

        # Use a more complex image with varied frequency content
        img = _make_checkerboard_image(200, 20)
        # Apply a slight brightness shift — perceptually very similar
        brighter = cv2.convertScaleAbs(img, alpha=1.0, beta=10)

        hash_orig = compute_perceptual_hash(img)
        hash_bright = compute_perceptual_hash(brighter)

        distance = hamming_distance(hash_orig, hash_bright)
        # A small brightness shift should not change the hash much
        assert distance < 10

    def test_different_images_produce_different_hashes(self):
        """Visually distinct images produce different hashes."""
        gradient = _make_gradient_image()
        checkerboard = _make_checkerboard_image()

        hash_gradient = compute_perceptual_hash(gradient)
        hash_checker = compute_perceptual_hash(checkerboard)

        # Different images should have different hashes
        assert hash_gradient != hash_checker

    def test_resized_image_produces_similar_hash(self):
        """Resized version of same image produces a similar hash."""
        import cv2

        img = _make_gradient_image(400, 400)
        small = cv2.resize(img, (100, 100))

        hash_large = compute_perceptual_hash(img)
        hash_small = compute_perceptual_hash(small)

        distance = hamming_distance(hash_large, hash_small)
        # Resized versions should be perceptually similar
        assert distance < 10

    def test_handles_single_pixel_image(self):
        """Handles edge case of very small input image."""
        img = np.full((1, 1, 3), 128, dtype=np.uint8)
        result = compute_perceptual_hash(img)
        assert isinstance(result, int)
        assert 0 <= result < 2**64


# ---------------------------------------------------------------------------
# hamming_distance() Tests
# ---------------------------------------------------------------------------


class TestHammingDistance:
    """Tests for hamming_distance()."""

    def test_identical_hashes_return_zero(self):
        """Hamming distance between identical hashes is 0."""
        assert hamming_distance(0, 0) == 0
        assert hamming_distance(0xFFFFFFFFFFFFFFFF, 0xFFFFFFFFFFFFFFFF) == 0
        assert hamming_distance(42, 42) == 0

    def test_single_bit_difference(self):
        """Single bit difference returns 1."""
        assert hamming_distance(0b0, 0b1) == 1
        assert hamming_distance(0b1000, 0b0000) == 1

    def test_all_bits_different(self):
        """All 64 bits different returns 64."""
        assert hamming_distance(0, 0xFFFFFFFFFFFFFFFF) == 64

    def test_known_distance(self):
        """Known example with specific bit differences."""
        # 0b1010 vs 0b0101 → 4 bits differ
        assert hamming_distance(0b1010, 0b0101) == 4

    def test_symmetric(self):
        """Hamming distance is symmetric: d(a, b) == d(b, a)."""
        a = 0x123456789ABCDEF0
        b = 0xFEDCBA9876543210
        assert hamming_distance(a, b) == hamming_distance(b, a)

    def test_returns_non_negative(self):
        """Hamming distance is always non-negative."""
        assert hamming_distance(123, 456) >= 0


# ---------------------------------------------------------------------------
# Database fixture helpers
# ---------------------------------------------------------------------------


def _init_test_db(db_path: Path) -> sqlite3.Connection:
    """Create a test database with the required schema."""
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        PRAGMA journal_mode=WAL;

        CREATE TABLE IF NOT EXISTS sessions (
            id INTEGER PRIMARY KEY,
            started_at TEXT NOT NULL,
            ended_at TEXT NOT NULL,
            asset_count INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS assets (
            id INTEGER PRIMARY KEY,
            file_hash TEXT UNIQUE NOT NULL,
            file_path TEXT NOT NULL,
            file_name TEXT NOT NULL,
            file_ext TEXT,
            file_size INTEGER,
            captured_at TEXT,
            session_id INTEGER,
            ingested_at TEXT NOT NULL,
            FOREIGN KEY(session_id) REFERENCES sessions(id)
        );

        CREATE TABLE IF NOT EXISTS faces (
            id INTEGER PRIMARY KEY,
            asset_id INTEGER NOT NULL,
            bbox TEXT NOT NULL,
            embedding_id TEXT,
            cluster_id INTEGER,
            detector_confidence REAL,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );

        CREATE TABLE IF NOT EXISTS asset_quality (
            asset_id INTEGER PRIMARY KEY,
            blur_score REAL,
            aesthetic_score REAL,
            overall_score REAL,
            scored_at TEXT NOT NULL,
            perceptual_hash TEXT,
            FOREIGN KEY(asset_id) REFERENCES assets(id)
        );

        CREATE TABLE IF NOT EXISTS asset_similarities (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            asset_id_a INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
            asset_id_b INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
            session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
            hamming_distance INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(asset_id_a, asset_id_b)
        );
        """
    )
    conn.commit()
    return conn


def _save_test_image(path: Path, img: np.ndarray) -> None:
    """Save a numpy image to disk as JPEG."""
    cv2.imwrite(str(path), img)


def _insert_session(conn: sqlite3.Connection, session_id: int = 1) -> None:
    """Insert a test session."""
    conn.execute(
        "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (?, ?, ?, ?)",
        (session_id, "2024-01-01T10:00:00", "2024-01-01T12:00:00", 0),
    )
    conn.commit()


def _insert_asset(
    conn: sqlite3.Connection,
    asset_id: int,
    file_path: str,
    captured_at: str,
    session_id: int = 1,
) -> None:
    """Insert a test asset."""
    conn.execute(
        """INSERT INTO assets(id, file_hash, file_path, file_name, file_ext, captured_at, session_id, ingested_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            asset_id,
            f"hash_{asset_id}",
            file_path,
            Path(file_path).name,
            Path(file_path).suffix,
            captured_at,
            session_id,
            "2024-01-01T00:00:00",
        ),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# detect_near_duplicates() Tests
# ---------------------------------------------------------------------------


class TestDetectNearDuplicates:
    """Tests for detect_near_duplicates() — time-window grouping, pair storage, unreadable images."""

    def test_identical_images_within_time_window_found(self, tmp_path):
        """Two identical images within ±5s time window → pair found."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Create two identical images
        img = _make_gradient_image(200, 200)
        img_path_a = tmp_path / "img_a.jpg"
        img_path_b = tmp_path / "img_b.jpg"
        _save_test_image(img_path_a, img)
        _save_test_image(img_path_b, img)

        # Insert assets 2 seconds apart (within 5s window)
        _insert_asset(conn, 1, str(img_path_a), "2024-01-01T10:00:00", session_id=1)
        _insert_asset(conn, 2, str(img_path_b), "2024-01-01T10:00:02", session_id=1)
        conn.close()

        result = detect_near_duplicates(db_path, session_id=1, time_window_seconds=5.0, hamming_threshold=10)

        assert result["status"] == "ok"
        assert result["pairs_found"] >= 1

        # Verify pair stored in asset_similarities
        conn = sqlite3.connect(str(db_path))
        rows = conn.execute("SELECT asset_id_a, asset_id_b FROM asset_similarities WHERE session_id = 1").fetchall()
        conn.close()
        assert len(rows) >= 1
        assert (1, 2) in rows

    def test_identical_images_outside_time_window_no_pair(self, tmp_path):
        """Two identical images outside ±5s time window → no pair found."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Create two identical images
        img = _make_gradient_image(200, 200)
        img_path_a = tmp_path / "img_a.jpg"
        img_path_b = tmp_path / "img_b.jpg"
        _save_test_image(img_path_a, img)
        _save_test_image(img_path_b, img)

        # Insert assets 10 seconds apart (outside 5s window)
        _insert_asset(conn, 1, str(img_path_a), "2024-01-01T10:00:00", session_id=1)
        _insert_asset(conn, 2, str(img_path_b), "2024-01-01T10:00:10", session_id=1)
        conn.close()

        result = detect_near_duplicates(db_path, session_id=1, time_window_seconds=5.0, hamming_threshold=10)

        assert result["status"] == "ok"
        assert result["pairs_found"] == 0

    def test_unreadable_image_skipped_with_hash_errors(self, tmp_path):
        """Unreadable image → skipped with hash_errors count incremented."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Create one valid image and one unreadable file
        img = _make_gradient_image(200, 200)
        img_path_a = tmp_path / "img_a.jpg"
        _save_test_image(img_path_a, img)

        bad_path = tmp_path / "bad_img.jpg"
        bad_path.write_text("not a valid image")

        _insert_asset(conn, 1, str(img_path_a), "2024-01-01T10:00:00", session_id=1)
        _insert_asset(conn, 2, str(bad_path), "2024-01-01T10:00:01", session_id=1)
        conn.close()

        result = detect_near_duplicates(db_path, session_id=1, time_window_seconds=5.0, hamming_threshold=10)

        assert result["status"] == "ok"
        assert result["hash_errors"] >= 1

    def test_rerun_idempotency(self, tmp_path):
        """Re-running detect_near_duplicates on same data does not duplicate pairs (ON CONFLICT)."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Create two identical images within time window
        img = _make_gradient_image(200, 200)
        img_path_a = tmp_path / "img_a.jpg"
        img_path_b = tmp_path / "img_b.jpg"
        _save_test_image(img_path_a, img)
        _save_test_image(img_path_b, img)

        _insert_asset(conn, 1, str(img_path_a), "2024-01-01T10:00:00", session_id=1)
        _insert_asset(conn, 2, str(img_path_b), "2024-01-01T10:00:02", session_id=1)
        conn.close()

        # Run twice
        detect_near_duplicates(db_path, session_id=1, time_window_seconds=5.0, hamming_threshold=10)
        detect_near_duplicates(db_path, session_id=1, time_window_seconds=5.0, hamming_threshold=10)

        # Should still have exactly one pair (not duplicated)
        conn = sqlite3.connect(str(db_path))
        rows = conn.execute("SELECT COUNT(*) FROM asset_similarities WHERE session_id = 1").fetchone()
        conn.close()
        assert rows[0] == 1

    def test_empty_session_returns_zero_pairs(self, tmp_path):
        """Session with no assets returns zero pairs."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        result = detect_near_duplicates(db_path, session_id=1)

        assert result["status"] == "ok"
        assert result["total_assets"] == 0
        assert result["pairs_found"] == 0
        assert result["hash_errors"] == 0

    def test_different_images_within_window_no_pair(self, tmp_path):
        """Two visually different images within time window → no pair (hamming distance too high)."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Create two very different images
        img_a = _make_gradient_image(200, 200)
        img_b = _make_checkerboard_image(200, 20)
        img_path_a = tmp_path / "img_a.jpg"
        img_path_b = tmp_path / "img_b.jpg"
        _save_test_image(img_path_a, img_a)
        _save_test_image(img_path_b, img_b)

        _insert_asset(conn, 1, str(img_path_a), "2024-01-01T10:00:00", session_id=1)
        _insert_asset(conn, 2, str(img_path_b), "2024-01-01T10:00:02", session_id=1)
        conn.close()

        result = detect_near_duplicates(db_path, session_id=1, time_window_seconds=5.0, hamming_threshold=10)

        assert result["status"] == "ok"
        assert result["pairs_found"] == 0


# ---------------------------------------------------------------------------
# get_duplicate_groups() Tests
# ---------------------------------------------------------------------------


class TestGetDuplicateGroups:
    """Tests for get_duplicate_groups() — transitive closure, group_id assignment."""

    def test_simple_pair_same_group(self, tmp_path):
        """Simple pair → both map to same group_id (min asset_id)."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Insert a similarity pair directly
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (1, 2, 1, 5, "2024-01-01T10:00:00"),
        )
        conn.commit()
        conn.close()

        groups = get_duplicate_groups(db_path, session_id=1)

        assert groups[1] == 1  # group_id is min(1, 2) = 1
        assert groups[2] == 1

    def test_transitive_chain(self, tmp_path):
        """Transitive chain: A~B, B~C → A, B, C all in same group."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # A(10) ~ B(20), B(20) ~ C(30) → all should be in group 10
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (10, 20, 1, 3, "2024-01-01T10:00:00"),
        )
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (20, 30, 1, 4, "2024-01-01T10:00:00"),
        )
        conn.commit()
        conn.close()

        groups = get_duplicate_groups(db_path, session_id=1)

        assert groups[10] == 10
        assert groups[20] == 10
        assert groups[30] == 10

    def test_multiple_separate_groups(self, tmp_path):
        """Multiple separate groups are correctly identified."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Group 1: assets 1, 2
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (1, 2, 1, 5, "2024-01-01T10:00:00"),
        )
        # Group 2: assets 5, 6, 7 (chain: 5~6, 6~7)
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (5, 6, 1, 3, "2024-01-01T10:00:00"),
        )
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (6, 7, 1, 4, "2024-01-01T10:00:00"),
        )
        conn.commit()
        conn.close()

        groups = get_duplicate_groups(db_path, session_id=1)

        # Group 1: group_id = min(1, 2) = 1
        assert groups[1] == 1
        assert groups[2] == 1
        # Group 2: group_id = min(5, 6, 7) = 5
        assert groups[5] == 5
        assert groups[6] == 5
        assert groups[7] == 5
        # Groups are distinct
        assert groups[1] != groups[5]

    def test_empty_session_returns_empty_dict(self, tmp_path):
        """Empty session (no similarity pairs) → empty dict."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)
        conn.close()

        groups = get_duplicate_groups(db_path, session_id=1)

        assert groups == {}

    def test_group_id_is_smallest_asset_id(self, tmp_path):
        """Group ID is always the smallest asset_id in the connected component."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Create pairs: 100~50, 50~200 → group_id should be 50
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (50, 100, 1, 3, "2024-01-01T10:00:00"),
        )
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (50, 200, 1, 4, "2024-01-01T10:00:00"),
        )
        conn.commit()
        conn.close()

        groups = get_duplicate_groups(db_path, session_id=1)

        assert groups[50] == 50
        assert groups[100] == 50
        assert groups[200] == 50

    def test_only_returns_assets_with_pairs(self, tmp_path):
        """Assets without similarity pairs are NOT included in the result."""
        db_path = tmp_path / "test.db"
        conn = _init_test_db(db_path)
        _insert_session(conn)

        # Only one pair: 1~2. Asset 3 has no pairs.
        conn.execute(
            "INSERT INTO asset_similarities(asset_id_a, asset_id_b, session_id, hamming_distance, created_at) VALUES (?, ?, ?, ?, ?)",
            (1, 2, 1, 5, "2024-01-01T10:00:00"),
        )
        conn.commit()
        conn.close()

        groups = get_duplicate_groups(db_path, session_id=1)

        assert 1 in groups
        assert 2 in groups
        assert 3 not in groups
