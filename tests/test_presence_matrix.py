"""Unit tests for person-by-session presence matrix in Multi-Event Dashboard."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd
import pytest

from core.identity import get_identity_registry


def _create_test_db(db_path: Path) -> None:
    """Create a minimal test database with required tables."""
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS sessions (
            id INTEGER PRIMARY KEY,
            label TEXT,
            started_at TEXT,
            ended_at TEXT,
            asset_count INTEGER DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS face_clusters (
            id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            label TEXT NOT NULL,
            display_name TEXT,
            asset_count INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS identities (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            display_name TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS identity_links (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            identity_id INTEGER NOT NULL REFERENCES identities(id) ON DELETE CASCADE,
            cluster_id INTEGER NOT NULL REFERENCES face_clusters(id) ON DELETE CASCADE,
            confirmed_at TEXT NOT NULL,
            UNIQUE(cluster_id)
        );
        """
    )
    conn.commit()
    conn.close()


def _build_presence_matrix(
    registry: list[dict], selected_ids: list[int]
) -> pd.DataFrame:
    """Build the person-by-session presence matrix.

    This mirrors the logic in render_multi_event_dashboard().
    Rows = identified people, Columns = selected sessions.
    A person is "present" in a session if they have a linked cluster in that session.
    """
    matrix_rows: list[dict[str, str]] = []
    for identity in registry:
        display_name = identity["display_name"] or f"Identity {identity['identity_id']}"
        identity_session_ids = {
            link["session_id"] for link in identity["linked_clusters"]
        }
        row: dict[str, str] = {"Person": display_name}
        for sid in selected_ids:
            row[f"Session {sid}"] = "✓" if sid in identity_session_ids else ""
        matrix_rows.append(row)

    # Filter out identities that don't appear in any selected session
    matrix_rows = [
        row for row in matrix_rows
        if any(row.get(f"Session {sid}") == "✓" for sid in selected_ids)
    ]

    if not matrix_rows:
        return pd.DataFrame()

    presence_df = pd.DataFrame(matrix_rows)
    presence_df = presence_df.set_index("Person")
    return presence_df


class TestPresenceMatrix:
    """Tests for the person-by-session presence matrix logic."""

    def test_single_person_multiple_sessions(self, tmp_path):
        """A person linked to clusters in multiple sessions shows ✓ in each."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute("INSERT INTO sessions(id, label, asset_count) VALUES (1, 'S1', 10)")
        conn.execute("INSERT INTO sessions(id, label, asset_count) VALUES (2, 'S2', 15)")
        conn.execute("INSERT INTO sessions(id, label, asset_count) VALUES (3, 'S3', 8)")
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (10, 1, 'C1', 5, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (20, 2, 'C2', 3, '2024-01-02')"
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (30, 3, 'C3', 4, '2024-01-03')"
        )
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Alice', '2024-01-01', '2024-01-01')"
        )
        # Alice linked to clusters in sessions 1 and 3
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 10, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 30, '2024-01-03')"
        )
        conn.commit()
        conn.close()

        registry = get_identity_registry(db_path)
        df = _build_presence_matrix(registry, selected_ids=[1, 2, 3])

        assert not df.empty
        assert df.loc["Alice", "Session 1"] == "✓"
        assert df.loc["Alice", "Session 2"] == ""
        assert df.loc["Alice", "Session 3"] == "✓"

    def test_multiple_people_across_sessions(self, tmp_path):
        """Multiple people with different session presence patterns."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute("INSERT INTO sessions(id, label, asset_count) VALUES (1, 'S1', 10)")
        conn.execute("INSERT INTO sessions(id, label, asset_count) VALUES (2, 'S2', 15)")
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (10, 1, 'C1', 5, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (20, 2, 'C2', 3, '2024-01-02')"
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (30, 1, 'C3', 4, '2024-01-01')"
        )
        # Alice in session 1 only
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Alice', '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 10, '2024-01-01')"
        )
        # Bob in both sessions
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (2, 'Bob', '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (2, 30, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (2, 20, '2024-01-02')"
        )
        conn.commit()
        conn.close()

        registry = get_identity_registry(db_path)
        df = _build_presence_matrix(registry, selected_ids=[1, 2])

        assert len(df) == 2
        assert df.loc["Alice", "Session 1"] == "✓"
        assert df.loc["Alice", "Session 2"] == ""
        assert df.loc["Bob", "Session 1"] == "✓"
        assert df.loc["Bob", "Session 2"] == "✓"

    def test_filters_out_people_not_in_selected_sessions(self, tmp_path):
        """People not present in any selected session are excluded from the matrix."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute("INSERT INTO sessions(id, label, asset_count) VALUES (1, 'S1', 10)")
        conn.execute("INSERT INTO sessions(id, label, asset_count) VALUES (2, 'S2', 15)")
        conn.execute("INSERT INTO sessions(id, label, asset_count) VALUES (3, 'S3', 8)")
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (10, 1, 'C1', 5, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (30, 3, 'C3', 4, '2024-01-03')"
        )
        # Alice only in session 3
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Alice', '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 30, '2024-01-03')"
        )
        # Bob in session 1
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (2, 'Bob', '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (2, 10, '2024-01-01')"
        )
        conn.commit()
        conn.close()

        registry = get_identity_registry(db_path)
        # Only select sessions 1 and 2 — Alice (only in session 3) should be filtered out
        df = _build_presence_matrix(registry, selected_ids=[1, 2])

        assert len(df) == 1
        assert "Bob" in df.index
        assert "Alice" not in df.index

    def test_empty_registry_returns_empty_dataframe(self, tmp_path):
        """When no identities exist, the matrix should be empty."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        registry = get_identity_registry(db_path)
        df = _build_presence_matrix(registry, selected_ids=[1, 2])

        assert df.empty

    def test_identity_without_display_name_uses_fallback(self, tmp_path):
        """Identities without display_name should use 'Identity N' as fallback."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute("INSERT INTO sessions(id, label, asset_count) VALUES (1, 'S1', 10)")
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (10, 1, 'C1', 5, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, NULL, '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 10, '2024-01-01')"
        )
        conn.commit()
        conn.close()

        registry = get_identity_registry(db_path)
        df = _build_presence_matrix(registry, selected_ids=[1])

        assert "Identity 1" in df.index
        assert df.loc["Identity 1", "Session 1"] == "✓"

    def test_person_with_multiple_clusters_in_same_session(self, tmp_path):
        """A person with multiple clusters in the same session still shows single ✓."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute("INSERT INTO sessions(id, label, asset_count) VALUES (1, 'S1', 10)")
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (10, 1, 'C1', 5, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
            "VALUES (11, 1, 'C2', 3, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Alice', '2024-01-01', '2024-01-01')"
        )
        # Alice linked to two clusters in the same session
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 10, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 11, '2024-01-01')"
        )
        conn.commit()
        conn.close()

        registry = get_identity_registry(db_path)
        df = _build_presence_matrix(registry, selected_ids=[1])

        assert len(df) == 1
        assert df.loc["Alice", "Session 1"] == "✓"
