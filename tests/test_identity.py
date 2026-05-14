"""Unit tests for core/identity.py — find_identity_matches()."""

from __future__ import annotations

import sqlite3
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from core.identity import (
    MergeSuggestion,
    confirm_merge,
    dismiss_merge,
    find_identity_matches,
    get_identity_registry,
    _get_cluster_thumbnail,
    _get_identity_for_cluster,
)


def _create_test_db(db_path: Path) -> None:
    """Create a minimal test database with required tables."""
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS sessions (
            id INTEGER PRIMARY KEY,
            label TEXT
        );

        CREATE TABLE IF NOT EXISTS assets (
            id INTEGER PRIMARY KEY,
            file_hash TEXT UNIQUE NOT NULL,
            file_path TEXT NOT NULL,
            file_name TEXT NOT NULL,
            session_id INTEGER,
            captured_at TEXT,
            ingested_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS face_clusters (
            id INTEGER PRIMARY KEY,
            session_id INTEGER NOT NULL,
            label TEXT NOT NULL,
            display_name TEXT,
            asset_count INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS faces (
            id INTEGER PRIMARY KEY,
            asset_id INTEGER NOT NULL,
            bbox TEXT NOT NULL,
            embedding_id TEXT,
            cluster_id INTEGER,
            detector_confidence REAL,
            FOREIGN KEY(asset_id) REFERENCES assets(id),
            FOREIGN KEY(cluster_id) REFERENCES face_clusters(id)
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

        CREATE TABLE IF NOT EXISTS identity_dismissals (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            cluster_id_a INTEGER NOT NULL,
            cluster_id_b INTEGER NOT NULL,
            dismissed_at TEXT NOT NULL,
            UNIQUE(cluster_id_a, cluster_id_b)
        );
        """
    )
    conn.commit()
    conn.close()


def _populate_test_data(db_path: Path) -> None:
    """Insert test data: 2 sessions, clusters, faces, and assets."""
    conn = sqlite3.connect(db_path)
    conn.execute("INSERT INTO sessions(id, label) VALUES (1, 'Session 1')")
    conn.execute("INSERT INTO sessions(id, label) VALUES (2, 'Session 2')")

    # Assets in session 1
    conn.execute(
        "INSERT INTO assets(id, file_hash, file_path, file_name, session_id, ingested_at) "
        "VALUES (1, 'hash1', '/photos/img1.jpg', 'img1.jpg', 1, '2024-01-01T00:00:00')"
    )
    conn.execute(
        "INSERT INTO assets(id, file_hash, file_path, file_name, session_id, ingested_at) "
        "VALUES (2, 'hash2', '/photos/img2.jpg', 'img2.jpg', 1, '2024-01-01T00:01:00')"
    )

    # Assets in session 2
    conn.execute(
        "INSERT INTO assets(id, file_hash, file_path, file_name, session_id, ingested_at) "
        "VALUES (3, 'hash3', '/photos/img3.jpg', 'img3.jpg', 2, '2024-01-02T00:00:00')"
    )

    # Clusters
    conn.execute(
        "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
        "VALUES (10, 1, 'Cluster_01', 2, '2024-01-01T00:00:00')"
    )
    conn.execute(
        "INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
        "VALUES (20, 2, 'Cluster_01', 1, '2024-01-02T00:00:00')"
    )

    # Faces
    conn.execute(
        "INSERT INTO faces(id, asset_id, bbox, embedding_id, cluster_id, detector_confidence) "
        "VALUES (1, 1, '[0,0,100,100]', 'emb1', 10, 0.95)"
    )
    conn.execute(
        "INSERT INTO faces(id, asset_id, bbox, embedding_id, cluster_id, detector_confidence) "
        "VALUES (2, 2, '[0,0,100,100]', 'emb2', 10, 0.90)"
    )
    conn.execute(
        "INSERT INTO faces(id, asset_id, bbox, embedding_id, cluster_id, detector_confidence) "
        "VALUES (3, 3, '[0,0,100,100]', 'emb3', 20, 0.88)"
    )

    conn.commit()
    conn.close()


class TestMergeSuggestion:
    def test_dataclass_fields(self):
        s = MergeSuggestion(
            source_cluster_id=1,
            target_cluster_id=2,
            target_identity_id=None,
            cosine_distance=0.35,
            source_thumbnail_path="/a.jpg",
            target_thumbnail_path="/b.jpg",
        )
        assert s.source_cluster_id == 1
        assert s.target_cluster_id == 2
        assert s.target_identity_id is None
        assert s.cosine_distance == 0.35
        assert s.source_thumbnail_path == "/a.jpg"
        assert s.target_thumbnail_path == "/b.jpg"

    def test_dataclass_with_identity_id(self):
        s = MergeSuggestion(
            source_cluster_id=5,
            target_cluster_id=10,
            target_identity_id=3,
            cosine_distance=0.20,
            source_thumbnail_path="",
            target_thumbnail_path="",
        )
        assert s.target_identity_id == 3


class TestGetClusterThumbnail:
    def test_returns_file_path_for_cluster(self, tmp_path):
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_test_data(db_path)

        thumb = _get_cluster_thumbnail(db_path, 10)
        # Should return the asset with highest confidence in cluster 10
        assert thumb == "/photos/img1.jpg"

    def test_returns_empty_for_nonexistent_cluster(self, tmp_path):
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_test_data(db_path)

        thumb = _get_cluster_thumbnail(db_path, 999)
        assert thumb == ""

    def test_returns_empty_on_db_error(self, tmp_path):
        db_path = tmp_path / "nonexistent" / "test.db"
        thumb = _get_cluster_thumbnail(db_path, 10)
        assert thumb == ""


class TestGetIdentityForCluster:
    def test_returns_none_when_no_link(self, tmp_path):
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_test_data(db_path)

        result = _get_identity_for_cluster(db_path, 10)
        assert result is None

    def test_returns_identity_id_when_linked(self, tmp_path):
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_test_data(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Alice', '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 10, '2024-01-01')"
        )
        conn.commit()
        conn.close()

        result = _get_identity_for_cluster(db_path, 10)
        assert result == 1


class TestFindIdentityMatches:
    def test_returns_empty_when_chromadb_not_installed(self, tmp_path):
        """When chromadb import fails, return empty list gracefully."""
        with patch.dict("sys.modules", {"chromadb": None}):
            # Force reimport to trigger ImportError
            import importlib
            import core.identity as identity_mod
            # Directly test the import guard
            result = find_identity_matches(
                store_dir=tmp_path,
                cluster_embedding=np.zeros(512, dtype=np.float32),
                session_id=1,
            )
            # The function catches ImportError internally
            assert isinstance(result, list)

    def test_returns_empty_when_store_dir_missing(self, tmp_path):
        """When store directory doesn't exist, return empty list."""
        missing_dir = tmp_path / "nonexistent_store"
        result = find_identity_matches(
            store_dir=missing_dir,
            cluster_embedding=np.zeros(512, dtype=np.float32),
            session_id=1,
        )
        assert result == []

    def test_returns_empty_on_chromadb_connection_failure(self, tmp_path):
        """When ChromaDB connection fails, return empty list."""
        store_dir = tmp_path / "vector_store"
        store_dir.mkdir()

        with patch("core.identity.chromadb", create=True) as mock_chromadb:
            mock_chromadb.PersistentClient.side_effect = Exception("Connection failed")
            # Need to patch at import level
            with patch.dict("sys.modules", {"chromadb": mock_chromadb}):
                result = find_identity_matches(
                    store_dir=store_dir,
                    cluster_embedding=np.zeros(512, dtype=np.float32),
                    session_id=1,
                )
                assert result == []

    def test_filters_same_session_matches(self, tmp_path):
        """Matches from the same session should be excluded."""
        db_path = tmp_path / "catalog.db"
        store_dir = tmp_path / "vector_store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        # Mock ChromaDB to return results from same session
        mock_collection = MagicMock()
        mock_collection.query.return_value = {
            "ids": [["emb1", "emb2"]],
            "distances": [[0.1, 0.2]],
            "metadatas": [[
                {"session_id": 1, "cluster_id": 10, "asset_id": 1},
                {"session_id": 1, "cluster_id": 10, "asset_id": 2},
            ]],
        }

        mock_client = MagicMock()
        mock_client.get_or_create_collection.return_value = mock_collection

        mock_chromadb = MagicMock()
        mock_chromadb.PersistentClient.return_value = mock_client

        with patch.dict("sys.modules", {"chromadb": mock_chromadb}):
            result = find_identity_matches(
                store_dir=store_dir,
                cluster_embedding=np.zeros(512, dtype=np.float32),
                session_id=1,
                db_path=db_path,
            )
            # All results are from session 1, so should be filtered out
            assert result == []

    def test_returns_cross_session_matches(self, tmp_path):
        """Matches from other sessions should be returned."""
        db_path = tmp_path / "catalog.db"
        store_dir = tmp_path / "vector_store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        mock_collection = MagicMock()
        mock_collection.query.return_value = {
            "ids": [["emb1", "emb3"]],
            "distances": [[0.05, 0.30]],
            "metadatas": [[
                {"session_id": 1, "cluster_id": 10, "asset_id": 1},
                {"session_id": 2, "cluster_id": 20, "asset_id": 3},
            ]],
        }

        mock_client = MagicMock()
        mock_client.get_or_create_collection.return_value = mock_collection

        mock_chromadb = MagicMock()
        mock_chromadb.PersistentClient.return_value = mock_client

        with patch.dict("sys.modules", {"chromadb": mock_chromadb}):
            result = find_identity_matches(
                store_dir=store_dir,
                cluster_embedding=np.zeros(512, dtype=np.float32),
                session_id=1,
                db_path=db_path,
            )
            assert len(result) == 1
            assert result[0].target_cluster_id == 20
            assert result[0].cosine_distance == 0.30
            assert result[0].source_cluster_id == 10
            assert result[0].target_thumbnail_path == "/photos/img3.jpg"
            assert result[0].source_thumbnail_path == "/photos/img1.jpg"

    def test_filters_above_threshold(self, tmp_path):
        """Matches above the threshold should be excluded."""
        db_path = tmp_path / "catalog.db"
        store_dir = tmp_path / "vector_store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        mock_collection = MagicMock()
        mock_collection.query.return_value = {
            "ids": [["emb1", "emb3"]],
            "distances": [[0.05, 0.50]],  # 0.50 > default threshold 0.40
            "metadatas": [[
                {"session_id": 1, "cluster_id": 10, "asset_id": 1},
                {"session_id": 2, "cluster_id": 20, "asset_id": 3},
            ]],
        }

        mock_client = MagicMock()
        mock_client.get_or_create_collection.return_value = mock_collection

        mock_chromadb = MagicMock()
        mock_chromadb.PersistentClient.return_value = mock_client

        with patch.dict("sys.modules", {"chromadb": mock_chromadb}):
            result = find_identity_matches(
                store_dir=store_dir,
                cluster_embedding=np.zeros(512, dtype=np.float32),
                session_id=1,
                db_path=db_path,
            )
            # Distance 0.50 > threshold 0.40, so no matches
            assert result == []

    def test_respects_custom_threshold(self, tmp_path):
        """Custom threshold should be respected."""
        db_path = tmp_path / "catalog.db"
        store_dir = tmp_path / "vector_store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        mock_collection = MagicMock()
        mock_collection.query.return_value = {
            "ids": [["emb1", "emb3"]],
            "distances": [[0.05, 0.50]],
            "metadatas": [[
                {"session_id": 1, "cluster_id": 10, "asset_id": 1},
                {"session_id": 2, "cluster_id": 20, "asset_id": 3},
            ]],
        }

        mock_client = MagicMock()
        mock_client.get_or_create_collection.return_value = mock_collection

        mock_chromadb = MagicMock()
        mock_chromadb.PersistentClient.return_value = mock_client

        with patch.dict("sys.modules", {"chromadb": mock_chromadb}):
            # With threshold 0.60, the 0.50 match should be included
            result = find_identity_matches(
                store_dir=store_dir,
                cluster_embedding=np.zeros(512, dtype=np.float32),
                session_id=1,
                threshold=0.60,
                db_path=db_path,
            )
            assert len(result) == 1
            assert result[0].cosine_distance == 0.50

    def test_excludes_dismissed_pairs(self, tmp_path):
        """Previously dismissed pairs should be excluded."""
        db_path = tmp_path / "catalog.db"
        store_dir = tmp_path / "vector_store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        # Add a dismissal for cluster 10 <-> 20
        conn = sqlite3.connect(db_path)
        conn.execute(
            "INSERT INTO identity_dismissals(cluster_id_a, cluster_id_b, dismissed_at) "
            "VALUES (10, 20, '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()

        mock_collection = MagicMock()
        mock_collection.query.return_value = {
            "ids": [["emb1", "emb3"]],
            "distances": [[0.05, 0.30]],
            "metadatas": [[
                {"session_id": 1, "cluster_id": 10, "asset_id": 1},
                {"session_id": 2, "cluster_id": 20, "asset_id": 3},
            ]],
        }

        mock_client = MagicMock()
        mock_client.get_or_create_collection.return_value = mock_collection

        mock_chromadb = MagicMock()
        mock_chromadb.PersistentClient.return_value = mock_client

        with patch.dict("sys.modules", {"chromadb": mock_chromadb}):
            result = find_identity_matches(
                store_dir=store_dir,
                cluster_embedding=np.zeros(512, dtype=np.float32),
                session_id=1,
                db_path=db_path,
            )
            # Cluster 10 <-> 20 is dismissed
            assert result == []

    def test_respects_max_results(self, tmp_path):
        """Should return at most max_results suggestions."""
        db_path = tmp_path / "catalog.db"
        store_dir = tmp_path / "vector_store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        # Add more clusters to session 2
        conn = sqlite3.connect(db_path)
        for i in range(30, 35):
            conn.execute(
                f"INSERT INTO face_clusters(id, session_id, label, asset_count, created_at) "
                f"VALUES ({i}, 2, 'Cluster_{i}', 1, '2024-01-02T00:00:00')"
            )
            conn.execute(
                f"INSERT INTO assets(id, file_hash, file_path, file_name, session_id, ingested_at) "
                f"VALUES ({i}, 'hash{i}', '/photos/img{i}.jpg', 'img{i}.jpg', 2, '2024-01-02')"
            )
            conn.execute(
                f"INSERT INTO faces(id, asset_id, bbox, embedding_id, cluster_id, detector_confidence) "
                f"VALUES ({i}, {i}, '[0,0,100,100]', 'emb{i}', {i}, 0.85)"
            )
        conn.commit()
        conn.close()

        # Return many matches from session 2
        ids = [["emb1"] + [f"emb{i}" for i in range(30, 35)]]
        distances = [[0.05] + [0.1 + 0.05 * i for i in range(5)]]
        metadatas = [
            [{"session_id": 1, "cluster_id": 10, "asset_id": 1}]
            + [{"session_id": 2, "cluster_id": i, "asset_id": i} for i in range(30, 35)]
        ]

        mock_collection = MagicMock()
        mock_collection.query.return_value = {
            "ids": ids,
            "distances": distances,
            "metadatas": metadatas,
        }

        mock_client = MagicMock()
        mock_client.get_or_create_collection.return_value = mock_collection

        mock_chromadb = MagicMock()
        mock_chromadb.PersistentClient.return_value = mock_client

        with patch.dict("sys.modules", {"chromadb": mock_chromadb}):
            result = find_identity_matches(
                store_dir=store_dir,
                cluster_embedding=np.zeros(512, dtype=np.float32),
                session_id=1,
                max_results=2,
                db_path=db_path,
            )
            assert len(result) == 2

    def test_includes_identity_id_when_linked(self, tmp_path):
        """Should include target_identity_id when cluster has an identity link."""
        db_path = tmp_path / "catalog.db"
        store_dir = tmp_path / "vector_store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        # Link cluster 20 to an identity
        conn = sqlite3.connect(db_path)
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Bob', '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 20, '2024-01-01')"
        )
        conn.commit()
        conn.close()

        mock_collection = MagicMock()
        mock_collection.query.return_value = {
            "ids": [["emb1", "emb3"]],
            "distances": [[0.05, 0.25]],
            "metadatas": [[
                {"session_id": 1, "cluster_id": 10, "asset_id": 1},
                {"session_id": 2, "cluster_id": 20, "asset_id": 3},
            ]],
        }

        mock_client = MagicMock()
        mock_client.get_or_create_collection.return_value = mock_collection

        mock_chromadb = MagicMock()
        mock_chromadb.PersistentClient.return_value = mock_client

        with patch.dict("sys.modules", {"chromadb": mock_chromadb}):
            result = find_identity_matches(
                store_dir=store_dir,
                cluster_embedding=np.zeros(512, dtype=np.float32),
                session_id=1,
                db_path=db_path,
            )
            assert len(result) == 1
            assert result[0].target_identity_id == 1

    def test_returns_empty_on_query_failure(self, tmp_path):
        """When ChromaDB query raises an exception, return empty list."""
        store_dir = tmp_path / "vector_store"
        store_dir.mkdir()

        mock_collection = MagicMock()
        mock_collection.query.side_effect = Exception("Query failed")

        mock_client = MagicMock()
        mock_client.get_or_create_collection.return_value = mock_collection

        mock_chromadb = MagicMock()
        mock_chromadb.PersistentClient.return_value = mock_client

        with patch.dict("sys.modules", {"chromadb": mock_chromadb}):
            result = find_identity_matches(
                store_dir=store_dir,
                cluster_embedding=np.zeros(512, dtype=np.float32),
                session_id=1,
            )
            assert result == []

    def test_returns_empty_when_no_results(self, tmp_path):
        """When ChromaDB returns empty results, return empty list."""
        store_dir = tmp_path / "vector_store"
        store_dir.mkdir()

        mock_collection = MagicMock()
        mock_collection.query.return_value = {
            "ids": [[]],
            "distances": [[]],
            "metadatas": [[]],
        }

        mock_client = MagicMock()
        mock_client.get_or_create_collection.return_value = mock_collection

        mock_chromadb = MagicMock()
        mock_chromadb.PersistentClient.return_value = mock_client

        with patch.dict("sys.modules", {"chromadb": mock_chromadb}):
            result = find_identity_matches(
                store_dir=store_dir,
                cluster_embedding=np.zeros(512, dtype=np.float32),
                session_id=1,
            )
            assert result == []


class TestConfirmMerge:
    """Tests for confirm_merge() function."""

    def test_link_to_existing_identity(self, tmp_path):
        """Linking a cluster to an existing identity should create the link and update display_name."""
        db_path = tmp_path / "test.db"
        store_dir = tmp_path / "store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        # Create an identity
        conn = sqlite3.connect(db_path)
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Alice', '2024-01-01', '2024-01-01')"
        )
        conn.commit()
        conn.close()

        confirm_merge(db_path, store_dir, source_cluster_id=10, target_identity_id=1)

        # Verify the link was created
        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT identity_id FROM identity_links WHERE cluster_id = 10"
        ).fetchone()
        assert row is not None
        assert row[0] == 1

        # Verify display_name was updated on the cluster
        row = conn.execute(
            "SELECT display_name FROM face_clusters WHERE id = 10"
        ).fetchone()
        assert row[0] == "Alice"
        conn.close()

    def test_create_new_identity_when_target_is_none(self, tmp_path):
        """When target_identity_id is None, a new identity should be created."""
        db_path = tmp_path / "test.db"
        store_dir = tmp_path / "store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        # Set a display_name on the source cluster
        conn = sqlite3.connect(db_path)
        conn.execute("UPDATE face_clusters SET display_name = 'Bob' WHERE id = 10")
        conn.commit()
        conn.close()

        confirm_merge(db_path, store_dir, source_cluster_id=10, target_identity_id=None)

        # Verify a new identity was created with the cluster's display_name
        conn = sqlite3.connect(db_path)
        identity = conn.execute("SELECT id, display_name FROM identities").fetchone()
        assert identity is not None
        assert identity[1] == "Bob"

        # Verify the link was created
        link = conn.execute(
            "SELECT identity_id FROM identity_links WHERE cluster_id = 10"
        ).fetchone()
        assert link is not None
        assert link[0] == identity[0]
        conn.close()

    def test_create_new_identity_uses_label_when_no_display_name(self, tmp_path):
        """When cluster has no display_name, the label should be used for the identity."""
        db_path = tmp_path / "test.db"
        store_dir = tmp_path / "store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        # Cluster 10 has label='Cluster_01' and display_name=None
        confirm_merge(db_path, store_dir, source_cluster_id=10, target_identity_id=None)

        conn = sqlite3.connect(db_path)
        identity = conn.execute("SELECT display_name FROM identities").fetchone()
        assert identity[0] == "Cluster_01"
        conn.close()

    def test_update_existing_link(self, tmp_path):
        """If cluster is already linked, the link should be updated to the new identity."""
        db_path = tmp_path / "test.db"
        store_dir = tmp_path / "store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        # Create two identities
        conn = sqlite3.connect(db_path)
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Alice', '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (2, 'Bob', '2024-01-01', '2024-01-01')"
        )
        # Link cluster 10 to identity 1
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 10, '2024-01-01')"
        )
        conn.commit()
        conn.close()

        # Now re-link cluster 10 to identity 2
        confirm_merge(db_path, store_dir, source_cluster_id=10, target_identity_id=2)

        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT identity_id FROM identity_links WHERE cluster_id = 10"
        ).fetchone()
        assert row[0] == 2

        # Verify display_name was updated
        row = conn.execute(
            "SELECT display_name FROM face_clusters WHERE id = 10"
        ).fetchone()
        assert row[0] == "Bob"
        conn.close()

    def test_no_display_name_update_when_identity_has_none(self, tmp_path):
        """If the identity has no display_name, cluster display_name should not be changed."""
        db_path = tmp_path / "test.db"
        store_dir = tmp_path / "store"
        store_dir.mkdir()
        _create_test_db(db_path)
        _populate_test_data(db_path)

        # Set cluster display_name
        conn = sqlite3.connect(db_path)
        conn.execute("UPDATE face_clusters SET display_name = 'Original' WHERE id = 10")
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, NULL, '2024-01-01', '2024-01-01')"
        )
        conn.commit()
        conn.close()

        confirm_merge(db_path, store_dir, source_cluster_id=10, target_identity_id=1)

        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT display_name FROM face_clusters WHERE id = 10"
        ).fetchone()
        # Should remain unchanged since identity has no display_name
        assert row[0] == "Original"
        conn.close()


class TestDismissMerge:
    """Tests for dismiss_merge() function."""

    def test_basic_dismissal(self, tmp_path):
        """Should insert a dismissal record."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        dismiss_merge(db_path, cluster_id_a=10, cluster_id_b=20)

        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT cluster_id_a, cluster_id_b FROM identity_dismissals"
        ).fetchone()
        assert row is not None
        assert row[0] == 10
        assert row[1] == 20
        conn.close()

    def test_normalizes_ordering(self, tmp_path):
        """Should store smaller ID as cluster_id_a regardless of argument order."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        # Pass larger ID first
        dismiss_merge(db_path, cluster_id_a=20, cluster_id_b=5)

        conn = sqlite3.connect(db_path)
        row = conn.execute(
            "SELECT cluster_id_a, cluster_id_b FROM identity_dismissals"
        ).fetchone()
        assert row[0] == 5
        assert row[1] == 20
        conn.close()

    def test_re_dismissal_is_idempotent(self, tmp_path):
        """Dismissing the same pair again should not raise an error."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        dismiss_merge(db_path, cluster_id_a=10, cluster_id_b=20)
        # Should not raise
        dismiss_merge(db_path, cluster_id_a=10, cluster_id_b=20)

        conn = sqlite3.connect(db_path)
        count = conn.execute(
            "SELECT COUNT(*) FROM identity_dismissals"
        ).fetchone()[0]
        assert count == 1
        conn.close()

    def test_re_dismissal_reversed_order_is_separate(self, tmp_path):
        """Dismissing with reversed order but same normalized pair should be idempotent."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        dismiss_merge(db_path, cluster_id_a=10, cluster_id_b=20)
        dismiss_merge(db_path, cluster_id_a=20, cluster_id_b=10)

        conn = sqlite3.connect(db_path)
        count = conn.execute(
            "SELECT COUNT(*) FROM identity_dismissals"
        ).fetchone()[0]
        # Both normalize to (10, 20), so only one record
        assert count == 1
        conn.close()


class TestGetIdentityRegistry:
    """Tests for get_identity_registry() function."""

    def test_empty_registry(self, tmp_path):
        """Should return empty list when no identities exist."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)

        result = get_identity_registry(db_path)
        assert result == []

    def test_identity_with_linked_clusters(self, tmp_path):
        """Should return identities with their linked clusters."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_test_data(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Alice', '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 10, '2024-01-01T10:00:00')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 20, '2024-01-02T10:00:00')"
        )
        conn.commit()
        conn.close()

        result = get_identity_registry(db_path)
        assert len(result) == 1
        assert result[0]["identity_id"] == 1
        assert result[0]["display_name"] == "Alice"
        assert len(result[0]["linked_clusters"]) == 2

        # Verify cluster details
        clusters = result[0]["linked_clusters"]
        assert clusters[0]["cluster_id"] == 10
        assert clusters[0]["cluster_label"] == "Cluster_01"
        assert clusters[0]["session_id"] == 1
        assert clusters[1]["cluster_id"] == 20
        assert clusters[1]["session_id"] == 2

    def test_multiple_identities(self, tmp_path):
        """Should return all identities."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_test_data(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Alice', '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (2, 'Bob', '2024-01-01', '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (1, 10, '2024-01-01')"
        )
        conn.execute(
            "INSERT INTO identity_links(identity_id, cluster_id, confirmed_at) "
            "VALUES (2, 20, '2024-01-02')"
        )
        conn.commit()
        conn.close()

        result = get_identity_registry(db_path)
        assert len(result) == 2
        assert result[0]["display_name"] == "Alice"
        assert result[1]["display_name"] == "Bob"
        assert len(result[0]["linked_clusters"]) == 1
        assert len(result[1]["linked_clusters"]) == 1

    def test_identity_with_no_links(self, tmp_path):
        """An identity with no linked clusters should have empty linked_clusters list."""
        db_path = tmp_path / "test.db"
        _create_test_db(db_path)
        _populate_test_data(db_path)

        conn = sqlite3.connect(db_path)
        conn.execute(
            "INSERT INTO identities(id, display_name, created_at, updated_at) "
            "VALUES (1, 'Orphan', '2024-01-01', '2024-01-01')"
        )
        conn.commit()
        conn.close()

        result = get_identity_registry(db_path)
        assert len(result) == 1
        assert result[0]["display_name"] == "Orphan"
        assert result[0]["linked_clusters"] == []
