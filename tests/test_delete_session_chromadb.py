"""Tests for ChromaDB cleanup integration in delete_session_from_catalog."""

import sqlite3
from pathlib import Path
from unittest.mock import patch, MagicMock

import pytest

from core.indexer import init_db


@pytest.fixture
def db_path(tmp_path):
    """Create a test database with schema initialized."""
    path = tmp_path / "test.db"
    conn = sqlite3.connect(path)
    init_db(conn)
    # Insert a session and some assets
    conn.execute(
        "INSERT INTO sessions (id, started_at, ended_at, asset_count) VALUES (1, '2024-01-01', '2024-01-01', 2)"
    )
    conn.execute(
        """
        INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
                            captured_at, ingested_at, session_id)
        VALUES (1, 'hash_1', '/tmp/photo1.jpg', 'photo1.jpg', '.jpg', 1000,
                '2024-01-01T00:00:00+00:00', '2024-01-01T00:00:00+00:00', 1)
        """
    )
    conn.execute(
        """
        INSERT INTO assets (id, file_hash, file_path, file_name, file_ext, file_size,
                            captured_at, ingested_at, session_id)
        VALUES (2, 'hash_2', '/tmp/photo2.jpg', 'photo2.jpg', '.jpg', 1000,
                '2024-01-01T00:00:00+00:00', '2024-01-01T00:00:00+00:00', 1)
        """
    )
    conn.commit()
    conn.close()
    return path


@pytest.fixture
def vector_store_dir(tmp_path):
    """Create a temporary vector store directory."""
    vs_dir = tmp_path / "vector_store"
    vs_dir.mkdir()
    return vs_dir


class TestDeleteSessionChromaDBIntegration:
    """Tests for ChromaDB cleanup in delete_session_from_catalog."""

    def test_calls_delete_session_embeddings(self, db_path, vector_store_dir):
        """delete_session_from_catalog calls delete_session_embeddings before SQLite deletion."""
        from app import delete_session_from_catalog

        with patch("app.delete_session_embeddings") as mock_delete:
            mock_delete.return_value = True
            deleted = delete_session_from_catalog(db_path, 1, vector_store_dir)

        mock_delete.assert_called_once_with(vector_store_dir, 1)
        assert deleted == 2

    def test_sqlite_deletion_proceeds_when_chromadb_fails(self, db_path, vector_store_dir):
        """SQLite rows are still deleted even if ChromaDB cleanup raises an exception."""
        from app import delete_session_from_catalog

        with patch("app.delete_session_embeddings") as mock_delete:
            mock_delete.side_effect = RuntimeError("ChromaDB unavailable")
            deleted = delete_session_from_catalog(db_path, 1, vector_store_dir)

        # SQLite deletion should still succeed
        assert deleted == 2
        conn = sqlite3.connect(db_path)
        assert conn.execute("SELECT COUNT(*) FROM assets").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM sessions").fetchone()[0] == 0
        conn.close()

    def test_logs_warning_on_chromadb_failure(self, db_path, vector_store_dir):
        """A warning is logged when ChromaDB cleanup fails."""
        from app import delete_session_from_catalog

        with patch("app.delete_session_embeddings") as mock_delete, \
             patch("app.logger") as mock_logger:
            mock_delete.side_effect = RuntimeError("Connection refused")
            delete_session_from_catalog(db_path, 1, vector_store_dir)

        mock_logger.warning.assert_called_once()
        warning_msg = mock_logger.warning.call_args[0][0]
        assert "ChromaDB cleanup failed" in warning_msg

    def test_default_vector_store_dir(self, db_path):
        """Function uses default vector_store_dir when not provided."""
        from app import delete_session_from_catalog

        with patch("app.delete_session_embeddings") as mock_delete:
            mock_delete.return_value = True
            deleted = delete_session_from_catalog(db_path, 1)

        # Should be called with the default path
        mock_delete.assert_called_once_with(Path("database/vector_store"), 1)
        assert deleted == 2

    def test_returns_correct_count(self, db_path, vector_store_dir):
        """Function still returns the count of deleted assets."""
        from app import delete_session_from_catalog

        with patch("app.delete_session_embeddings"):
            deleted = delete_session_from_catalog(db_path, 1, vector_store_dir)

        assert deleted == 2
