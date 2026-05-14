"""Tests for timezone-transition tolerance in assign_sessions()."""

import sqlite3
from pathlib import Path

import pytest

from core.indexer import assign_sessions, init_db


@pytest.fixture
def db_conn(tmp_path):
    """Create an in-memory database with schema initialized."""
    db_path = tmp_path / "test.db"
    conn = sqlite3.connect(db_path)
    init_db(conn)
    return conn


def _insert_asset_with_gps(conn, asset_id, captured_at, gps_lat, gps_lon):
    """Helper to insert an asset with GPS coordinates and a UTC timestamp."""
    conn.execute(
        """
        INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
                            captured_at, captured_at_source, gps_lat, gps_lon,
                            parent_dir, source_group, ingested_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            asset_id,
            f"hash_{asset_id}",
            f"/photos/photo_{asset_id}.jpg",
            f"photo_{asset_id}.jpg",
            ".jpg",
            1000,
            captured_at,
            "exif",
            gps_lat,
            gps_lon,
            "photos",
            "photos",
            "2024-01-01T00:00:00+00:00",
        ),
    )
    conn.commit()


def _make_config(gap_hours=6, tz_tolerance=2, location_jump_km=30):
    """Create a minimal config dict for assign_sessions."""
    return {
        "indexing": {
            "session_mode": "exif_first",
            "session_gap_hours_with_location": gap_hours,
            "session_gap_hours_fallback": 3,
            "location_jump_km": location_jump_km,
            "tz_transition_tolerance_hours": tz_tolerance,
        }
    }


class TestTimezoneTransitionTolerance:
    """Tests for timezone-transition tolerance in assign_sessions."""

    def test_same_timezone_no_tolerance_applied(self, db_conn):
        """Assets in the same timezone use the normal gap threshold."""
        # Two assets in Bangkok (Asia/Bangkok), 7 hours apart
        # Normal gap threshold is 6h, so this should split into 2 sessions
        _insert_asset_with_gps(db_conn, 1, "2024-06-01T06:00:00+00:00", 13.75, 100.5)
        _insert_asset_with_gps(db_conn, 2, "2024-06-01T13:00:00+00:00", 13.76, 100.5)

        config = _make_config(gap_hours=6, tz_tolerance=2)
        session_count = assign_sessions(db_conn, config)

        assert session_count == 2

    def test_timezone_transition_applies_tolerance(self, db_conn):
        """When GPS shows a timezone change, the tolerance is added to the gap threshold."""
        # Asset 1: Bangkok, Thailand (UTC+7) — lat 13.75, lon 100.5
        # Asset 2: Yangon, Myanmar (UTC+6:30) — lat 16.87, lon 96.17
        # Gap: 7 hours. Normal threshold: 6h → would split.
        # With tz tolerance of 2h: effective threshold = 8h → should NOT split.
        # Use large location_jump_km to isolate the time-gap logic.
        _insert_asset_with_gps(db_conn, 1, "2024-06-01T06:00:00+00:00", 13.75, 100.5)
        _insert_asset_with_gps(db_conn, 2, "2024-06-01T13:00:00+00:00", 16.87, 96.17)

        config = _make_config(gap_hours=6, tz_tolerance=2, location_jump_km=1000)
        session_count = assign_sessions(db_conn, config)

        assert session_count == 1

    def test_timezone_transition_still_splits_when_gap_exceeds_tolerance(self, db_conn):
        """Even with timezone tolerance, a very large gap still splits sessions."""
        # Asset 1: Bangkok (Asia/Bangkok)
        # Asset 2: Yangon (Asia/Yangon)
        # Gap: 9 hours. Threshold with tolerance: 6 + 2 = 8h → should split.
        # Use large location_jump_km to isolate the time-gap logic.
        _insert_asset_with_gps(db_conn, 1, "2024-06-01T06:00:00+00:00", 13.75, 100.5)
        _insert_asset_with_gps(db_conn, 2, "2024-06-01T15:00:00+00:00", 16.87, 96.17)

        config = _make_config(gap_hours=6, tz_tolerance=2, location_jump_km=1000)
        session_count = assign_sessions(db_conn, config)

        assert session_count == 2

    def test_no_gps_no_tolerance(self, db_conn):
        """Assets without GPS coordinates use the fallback gap threshold (no tolerance)."""
        # No GPS coordinates — uses session_gap_hours_fallback (3h)
        # Gap: 4 hours → should split
        _insert_asset_with_gps(db_conn, 1, "2024-06-01T06:00:00+00:00", None, None)
        _insert_asset_with_gps(db_conn, 2, "2024-06-01T10:00:00+00:00", None, None)

        config = _make_config(gap_hours=6, tz_tolerance=2)
        session_count = assign_sessions(db_conn, config)

        assert session_count == 2

    def test_configurable_tolerance_value(self, db_conn):
        """The tolerance value is configurable via config."""
        # Asset 1: Bangkok (Asia/Bangkok)
        # Asset 2: Yangon (Asia/Yangon)
        # Gap: 7 hours. With tolerance=0: threshold=6h → splits.
        # Use large location_jump_km to isolate the time-gap logic.
        _insert_asset_with_gps(db_conn, 1, "2024-06-01T06:00:00+00:00", 13.75, 100.5)
        _insert_asset_with_gps(db_conn, 2, "2024-06-01T13:00:00+00:00", 16.87, 96.17)

        config = _make_config(gap_hours=6, tz_tolerance=0, location_jump_km=1000)
        session_count = assign_sessions(db_conn, config)

        assert session_count == 2

    def test_default_tolerance_when_not_in_config(self, db_conn):
        """When tz_transition_tolerance_hours is not in config, defaults to 2."""
        # Asset 1: Bangkok (Asia/Bangkok)
        # Asset 2: Yangon (Asia/Yangon)
        # Gap: 7 hours. Default tolerance=2: threshold=8h → should NOT split.
        # Use large location_jump_km to isolate the time-gap logic.
        _insert_asset_with_gps(db_conn, 1, "2024-06-01T06:00:00+00:00", 13.75, 100.5)
        _insert_asset_with_gps(db_conn, 2, "2024-06-01T13:00:00+00:00", 16.87, 96.17)

        config = {
            "indexing": {
                "session_mode": "exif_first",
                "session_gap_hours_with_location": 6,
                "session_gap_hours_fallback": 3,
                "location_jump_km": 1000,
                # No tz_transition_tolerance_hours key — should default to 2
            }
        }
        session_count = assign_sessions(db_conn, config)

        assert session_count == 1

    def test_location_jump_still_splits_despite_timezone_tolerance(self, db_conn):
        """A large location jump still splits sessions even with timezone tolerance."""
        # Asset 1: Bangkok (Asia/Bangkok) — lat 13.75, lon 100.5
        # Asset 2: Far away location in different timezone
        # Gap: 2 hours (within threshold), but distance > location_jump_km
        _insert_asset_with_gps(db_conn, 1, "2024-06-01T06:00:00+00:00", 13.75, 100.5)
        # Kolkata, India — ~2500km from Bangkok
        _insert_asset_with_gps(db_conn, 2, "2024-06-01T08:00:00+00:00", 22.57, 88.36)

        config = _make_config(gap_hours=6, tz_tolerance=2, location_jump_km=30)
        session_count = assign_sessions(db_conn, config)

        assert session_count == 2
