"""Unit tests for core/pipeline.py — PipelineStep, PipelineProgress, and is_step_complete()."""

from __future__ import annotations

import sqlite3
import tempfile
from pathlib import Path

import pytest

from core.pipeline import PipelineStep, PipelineProgress, is_step_complete
from core.indexer import init_db


@pytest.fixture
def db_path():
    """Create a temporary database with the full schema."""
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as f:
        path = Path(f.name)
    conn = sqlite3.connect(path)
    init_db(conn)
    conn.close()
    return path


@pytest.fixture
def db_with_session(db_path):
    """Database with a session and some assets."""
    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, '2024-01-01T00:00:00', '2024-01-01T12:00:00', 3)"
    )
    conn.execute(
        "INSERT INTO assets(id, file_hash, file_path, file_name, session_id, ingested_at) "
        "VALUES (1, 'hash1', '/tmp/a.jpg', 'a.jpg', 1, '2024-01-01T00:00:00')"
    )
    conn.execute(
        "INSERT INTO assets(id, file_hash, file_path, file_name, session_id, ingested_at) "
        "VALUES (2, 'hash2', '/tmp/b.jpg', 'b.jpg', 1, '2024-01-01T00:00:00')"
    )
    conn.execute(
        "INSERT INTO assets(id, file_hash, file_path, file_name, session_id, ingested_at) "
        "VALUES (3, 'hash3', '/tmp/c.jpg', 'c.jpg', 1, '2024-01-01T00:00:00')"
    )
    conn.commit()
    conn.close()
    return db_path


# ---------------------------------------------------------------------------
# PipelineStep Dataclass Tests
# ---------------------------------------------------------------------------


class TestPipelineStep:
    """Tests for PipelineStep dataclass."""

    def test_creation(self):
        """PipelineStep stores name, check_complete, and execute callables."""
        step = PipelineStep(
            name="index",
            check_complete=lambda p, s: True,
            execute=lambda p, s, c: {"status": "ok"},
        )
        assert step.name == "index"
        assert step.check_complete(Path("."), 1) is True
        assert step.execute(Path("."), 1, {}) == {"status": "ok"}

    def test_fields(self):
        """PipelineStep has exactly three fields."""
        step = PipelineStep(
            name="faces",
            check_complete=lambda p, s: False,
            execute=lambda p, s, c: {},
        )
        assert step.name == "faces"


# ---------------------------------------------------------------------------
# PipelineProgress Dataclass Tests
# ---------------------------------------------------------------------------


class TestPipelineProgress:
    """Tests for PipelineProgress dataclass."""

    def test_creation(self):
        """PipelineProgress stores all progress fields."""
        progress = PipelineProgress(
            current_step="quality",
            step_index=2,
            total_steps=5,
            overall_percent=40.0,
            step_detail="Scoring assets...",
        )
        assert progress.current_step == "quality"
        assert progress.step_index == 2
        assert progress.total_steps == 5
        assert progress.overall_percent == 40.0
        assert progress.step_detail == "Scoring assets..."


# ---------------------------------------------------------------------------
# is_step_complete() Tests
# ---------------------------------------------------------------------------


class TestIsStepComplete:
    """Tests for is_step_complete() function."""

    def test_index_incomplete_empty_db(self, db_path):
        """Index step is incomplete when no assets exist for session."""
        assert is_step_complete(db_path, 1, "index") is False

    def test_index_complete(self, db_with_session):
        """Index step is complete when assets exist for session."""
        assert is_step_complete(db_with_session, 1, "index") is True

    def test_index_incomplete_wrong_session(self, db_with_session):
        """Index step is incomplete for a different session."""
        assert is_step_complete(db_with_session, 999, "index") is False

    def test_faces_incomplete(self, db_with_session):
        """Faces step is incomplete when no faces exist."""
        assert is_step_complete(db_with_session, 1, "faces") is False

    def test_faces_complete(self, db_with_session):
        """Faces step is complete when faces exist for session assets."""
        conn = sqlite3.connect(db_with_session)
        conn.execute(
            "INSERT INTO faces(asset_id, bbox, embedding_id, detector_confidence) "
            "VALUES (1, '[0,0,100,100]', 'emb1', 0.9)"
        )
        conn.commit()
        conn.close()
        assert is_step_complete(db_with_session, 1, "faces") is True

    def test_quality_incomplete(self, db_with_session):
        """Quality step is incomplete when no quality rows exist."""
        assert is_step_complete(db_with_session, 1, "quality") is False

    def test_quality_complete(self, db_with_session):
        """Quality step is complete when asset_quality rows exist."""
        conn = sqlite3.connect(db_with_session)
        conn.execute(
            "INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, scored_at) "
            "VALUES (1, 50.0, 0.7, 0.6, '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()
        assert is_step_complete(db_with_session, 1, "quality") is True

    def test_duplicates_incomplete(self, db_with_session):
        """Duplicates step is incomplete when no perceptual hashes exist."""
        assert is_step_complete(db_with_session, 1, "duplicates") is False

    def test_duplicates_incomplete_null_hash(self, db_with_session):
        """Duplicates step is incomplete when quality rows exist but hash is NULL."""
        conn = sqlite3.connect(db_with_session)
        conn.execute(
            "INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, scored_at) "
            "VALUES (1, 50.0, 0.7, 0.6, '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()
        assert is_step_complete(db_with_session, 1, "duplicates") is False

    def test_duplicates_complete(self, db_with_session):
        """Duplicates step is complete when perceptual_hash is populated."""
        conn = sqlite3.connect(db_with_session)
        conn.execute(
            "INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, perceptual_hash, scored_at) "
            "VALUES (1, 50.0, 0.7, 0.6, '1234567890abcdef', '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()
        assert is_step_complete(db_with_session, 1, "duplicates") is True

    def test_quick_pick_incomplete(self, db_with_session):
        """Quick-pick step is incomplete when no quick_picks rows exist."""
        assert is_step_complete(db_with_session, 1, "quick_pick") is False

    def test_quick_pick_complete(self, db_with_session):
        """Quick-pick step is complete when quick_picks rows exist for session."""
        conn = sqlite3.connect(db_with_session)
        conn.execute(
            "INSERT INTO quick_picks(asset_id, session_id, suggested, picked, reason, updated_at) "
            "VALUES (1, 1, 1, 0, 'test', '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()
        assert is_step_complete(db_with_session, 1, "quick_pick") is True

    def test_unknown_step_returns_false(self, db_with_session):
        """Unknown step names return False."""
        assert is_step_complete(db_with_session, 1, "nonexistent") is False


# ---------------------------------------------------------------------------
# run_full_pipeline() Tests
# ---------------------------------------------------------------------------

from unittest.mock import patch, MagicMock
from core.pipeline import run_full_pipeline, PipelineProgress


class TestRunFullPipeline:
    """Tests for run_full_pipeline() orchestration."""

    def _make_config(self):
        """Return a minimal config dict for pipeline tests."""
        return {
            "database": {"path": "database/catalog.db"},
            "indexing": {
                "session_mode": "exif_first",
                "session_gap_hours_with_location": 6,
                "session_gap_hours_fallback": 3,
                "location_jump_km": 30,
                "hash_mode": "full_sha256",
                "hash_chunk_bytes": 1048576,
                "allowed_extensions": [".jpg", ".jpeg", ".png"],
            },
            "face": {
                "dbscan_eps": 0.42,
                "dbscan_eps_max": 0.85,
                "dbscan_min_samples": 2,
            },
            "quality": {
                "blur_threshold": 100.0,
                "aesthetic_model_path": "models/nima_mobilenet.onnx",
            },
            "duplicate": {
                "time_window_seconds": 5.0,
                "hamming_threshold": 10,
            },
            "quick_pick": {
                "target_total": 5,
                "balance_strategy": "proportional",
                "min_time_gap_seconds": 60,
                "diversity_threshold": 0.3,
                "highlight_multiplier": 2.0,
            },
            "runtime": {
                "onnx_provider_priority": ["CPUExecutionProvider"],
            },
            "timezone": {"default": "UTC"},
        }

    def test_all_steps_skipped_when_complete(self, db_with_session):
        """When all steps are already complete, all are skipped."""
        conn = sqlite3.connect(db_with_session)
        # Mark faces complete
        conn.execute(
            "INSERT INTO faces(asset_id, bbox, embedding_id, detector_confidence) "
            "VALUES (1, '[0,0,100,100]', 'emb1', 0.9)"
        )
        # Mark quality complete
        conn.execute(
            "INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, perceptual_hash, scored_at) "
            "VALUES (1, 50.0, 0.7, 0.6, 'abcdef1234567890', '2024-01-01T00:00:00')"
        )
        # Mark quick_pick complete
        conn.execute(
            "INSERT INTO quick_picks(asset_id, session_id, suggested, picked, reason, updated_at) "
            "VALUES (1, 1, 1, 0, 'test', '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()

        result = run_full_pipeline(
            db_path=db_with_session,
            session_id=1,
            source_dir=Path("/tmp"),
            config=self._make_config(),
        )

        assert result["status"] == "ok"
        assert result["skipped_count"] == 5
        assert result["error_step"] is None
        assert result["error_message"] is None
        assert len(result["steps"]) == 5
        for step in result["steps"]:
            assert step["status"] == "skipped"

    def test_stops_on_step_error_status(self, db_path):
        """Pipeline stops when a step returns status='error'."""
        # Empty DB — index step is not complete, so it will execute
        conn = sqlite3.connect(db_path)
        init_db(conn)
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, '2024-01-01', '2024-01-01', 0)"
        )
        conn.commit()
        conn.close()

        with patch("core.indexer.run_indexing", return_value={"status": "error", "error": "No files found"}):
            result = run_full_pipeline(
                db_path=db_path,
                session_id=1,
                source_dir=Path("/tmp/nonexistent"),
                config=self._make_config(),
            )

        assert result["status"] == "error"
        assert result["error_step"] == "index"
        assert result["error_message"] == "No files found"
        # Only one step should be in results (the failed one)
        assert len(result["steps"]) == 1
        assert result["steps"][0]["status"] == "error"

    def test_stops_on_step_exception(self, db_path):
        """Pipeline stops when a step raises an exception."""
        conn = sqlite3.connect(db_path)
        init_db(conn)
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, '2024-01-01', '2024-01-01', 0)"
        )
        conn.commit()
        conn.close()

        with patch("core.indexer.run_indexing", side_effect=RuntimeError("Disk full")):
            result = run_full_pipeline(
                db_path=db_path,
                session_id=1,
                source_dir=Path("/tmp/nonexistent"),
                config=self._make_config(),
            )

        assert result["status"] == "error"
        assert result["error_step"] == "index"
        assert "Disk full" in result["error_message"]
        assert len(result["steps"]) == 1
        assert result["steps"][0]["status"] == "error"

    def test_progress_callback_called(self, db_with_session):
        """Progress callback is invoked during pipeline execution."""
        # All steps are complete for session 1 (index is complete since assets exist)
        conn = sqlite3.connect(db_with_session)
        conn.execute(
            "INSERT INTO faces(asset_id, bbox, embedding_id, detector_confidence) "
            "VALUES (1, '[0,0,100,100]', 'emb1', 0.9)"
        )
        conn.execute(
            "INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, perceptual_hash, scored_at) "
            "VALUES (1, 50.0, 0.7, 0.6, 'abcdef1234567890', '2024-01-01T00:00:00')"
        )
        conn.execute(
            "INSERT INTO quick_picks(asset_id, session_id, suggested, picked, reason, updated_at) "
            "VALUES (1, 1, 1, 0, 'test', '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()

        progress_updates: list[PipelineProgress] = []

        def on_progress(p: PipelineProgress):
            progress_updates.append(p)

        run_full_pipeline(
            db_path=db_with_session,
            session_id=1,
            source_dir=Path("/tmp"),
            config=self._make_config(),
            progress_callback=on_progress,
        )

        # Should have received progress updates
        assert len(progress_updates) > 0
        # Final update should indicate completion
        final = progress_updates[-1]
        assert final.overall_percent == 100.0

    def test_elapsed_seconds_tracked(self, db_with_session):
        """Result includes elapsed_seconds as a float."""
        conn = sqlite3.connect(db_with_session)
        conn.execute(
            "INSERT INTO faces(asset_id, bbox, embedding_id, detector_confidence) "
            "VALUES (1, '[0,0,100,100]', 'emb1', 0.9)"
        )
        conn.execute(
            "INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, perceptual_hash, scored_at) "
            "VALUES (1, 50.0, 0.7, 0.6, 'abcdef1234567890', '2024-01-01T00:00:00')"
        )
        conn.execute(
            "INSERT INTO quick_picks(asset_id, session_id, suggested, picked, reason, updated_at) "
            "VALUES (1, 1, 1, 0, 'test', '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()

        result = run_full_pipeline(
            db_path=db_with_session,
            session_id=1,
            source_dir=Path("/tmp"),
            config=self._make_config(),
        )

        assert "elapsed_seconds" in result
        assert isinstance(result["elapsed_seconds"], float)
        assert result["elapsed_seconds"] >= 0.0

    def test_failed_count_accumulates_skipped_assets(self, db_with_session):
        """failed_count accumulates skipped_assets from step results."""
        # Index is already complete. Faces is not.
        # Mock face pipeline to return with some skipped assets
        mock_face_result = {
            "status": "ok",
            "faces_detected": 5,
            "clusters": 2,
            "primary_faces": 3,
            "noise_assets": 0,
            "skipped_assets": 2,
        }
        mock_quality_result = {
            "status": "ok",
            "scored_assets": 3,
            "skipped_assets": 1,
        }
        mock_dup_result = {
            "status": "ok",
            "total_assets": 3,
            "pairs_found": 0,
            "hash_errors": 1,
        }
        mock_qp_result = {
            "status": "ok",
            "total_suggested": 3,
            "balance_variance": 0.0,
        }

        with patch("core.face_id.run_face_pipeline", return_value=mock_face_result), \
             patch("core.quality.run_quality_pipeline", return_value=mock_quality_result), \
             patch("core.duplicate.detect_near_duplicates", return_value=mock_dup_result), \
             patch("core.balance.generate_balanced_suggestions", return_value=mock_qp_result):
            result = run_full_pipeline(
                db_path=db_with_session,
                session_id=1,
                source_dir=Path("/tmp"),
                config=self._make_config(),
            )

        # Index was skipped (already complete), faces/quality/dup/qp executed
        # skipped_assets: 2 (faces) + 1 (quality) = 3
        # hash_errors: 1 (duplicates)
        # Total failed_count = 4
        assert result["status"] == "ok"
        assert result["failed_count"] == 4

    def test_quick_pick_defaults_target_to_asset_count(self, db_with_session):
        """When target_total is None, defaults to session asset count."""
        # Make all prior steps complete
        conn = sqlite3.connect(db_with_session)
        conn.execute(
            "INSERT INTO faces(asset_id, bbox, embedding_id, detector_confidence) "
            "VALUES (1, '[0,0,100,100]', 'emb1', 0.9)"
        )
        conn.execute(
            "INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, perceptual_hash, scored_at) "
            "VALUES (1, 50.0, 0.7, 0.6, 'abcdef1234567890', '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()

        config = self._make_config()
        config["quick_pick"]["target_total"] = None

        mock_qp = MagicMock(return_value={"status": "ok", "total_suggested": 3})

        with patch("core.balance.generate_balanced_suggestions", mock_qp):
            result = run_full_pipeline(
                db_path=db_with_session,
                session_id=1,
                source_dir=Path("/tmp"),
                config=config,
            )

        assert result["status"] == "ok"
        # Verify generate_balanced_suggestions was called with target_total=3 (session has 3 assets)
        mock_qp.assert_called_once()
        call_kwargs = mock_qp.call_args[1]
        assert call_kwargs["target_total"] == 3


    def test_step_execution_order(self, db_with_session):
        """Steps execute in the correct order: index, faces, quality, duplicates, quick_pick."""
        execution_order: list[str] = []

        def mock_face(*args, **kwargs):
            execution_order.append("faces")
            return {"status": "ok"}

        def mock_quality(*args, **kwargs):
            execution_order.append("quality")
            return {"status": "ok"}

        def mock_duplicates(*args, **kwargs):
            execution_order.append("duplicates")
            return {"status": "ok"}

        def mock_quick_pick(*args, **kwargs):
            execution_order.append("quick_pick")
            return {"status": "ok"}

        # Index is already complete (assets exist), so it will be skipped
        with patch("core.face_id.run_face_pipeline", side_effect=mock_face), \
             patch("core.quality.run_quality_pipeline", side_effect=mock_quality), \
             patch("core.duplicate.detect_near_duplicates", side_effect=mock_duplicates), \
             patch("core.balance.generate_balanced_suggestions", side_effect=mock_quick_pick):
            result = run_full_pipeline(
                db_path=db_with_session,
                session_id=1,
                source_dir=Path("/tmp"),
                config=self._make_config(),
            )

        assert result["status"] == "ok"
        assert execution_order == ["faces", "quality", "duplicates", "quick_pick"]

    def test_face_step_receives_config_params(self, db_with_session):
        """Face pipeline step receives dbscan config parameters from config dict."""
        mock_face = MagicMock(return_value={"status": "ok"})

        config = self._make_config()
        config["face"]["dbscan_eps"] = 0.55
        config["face"]["dbscan_min_samples"] = 3
        config["face"]["dbscan_eps_max"] = 0.90

        with patch("core.face_id.run_face_pipeline", mock_face), \
             patch("core.quality.run_quality_pipeline", return_value={"status": "ok"}), \
             patch("core.duplicate.detect_near_duplicates", return_value={"status": "ok"}), \
             patch("core.balance.generate_balanced_suggestions", return_value={"status": "ok"}):
            run_full_pipeline(
                db_path=db_with_session,
                session_id=1,
                source_dir=Path("/tmp"),
                config=config,
            )

        mock_face.assert_called_once()
        call_kwargs = mock_face.call_args[1]
        assert call_kwargs["dbscan_eps"] == 0.55
        assert call_kwargs["dbscan_min_samples"] == 3
        assert call_kwargs["dbscan_eps_max"] == 0.90

    def test_partial_execution_preserves_completed_steps(self, db_with_session):
        """When a mid-pipeline step fails, earlier completed steps are preserved in results."""
        # Index is complete (skipped), faces will succeed, quality will fail
        mock_face_result = {"status": "ok", "faces_detected": 3}
        mock_quality_result = {"status": "error", "error": "Model not found"}

        with patch("core.face_id.run_face_pipeline", return_value=mock_face_result), \
             patch("core.quality.run_quality_pipeline", return_value=mock_quality_result):
            result = run_full_pipeline(
                db_path=db_with_session,
                session_id=1,
                source_dir=Path("/tmp"),
                config=self._make_config(),
            )

        assert result["status"] == "error"
        assert result["error_step"] == "quality"
        # Should have 3 steps: index (skipped), faces (completed), quality (error)
        assert len(result["steps"]) == 3
        assert result["steps"][0] == {"name": "index", "status": "skipped", "result": {}}
        assert result["steps"][1]["name"] == "faces"
        assert result["steps"][1]["status"] == "completed"
        assert result["steps"][2]["name"] == "quality"
        assert result["steps"][2]["status"] == "error"

    def test_metrics_recorded_on_success(self, db_with_session):
        """Pipeline records execution_time, balance_variance, and duplicate_rate on success."""
        conn = sqlite3.connect(db_with_session)
        conn.execute(
            "INSERT INTO faces(asset_id, bbox, embedding_id, detector_confidence) "
            "VALUES (1, '[0,0,100,100]', 'emb1', 0.9)"
        )
        conn.execute(
            "INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, perceptual_hash, scored_at) "
            "VALUES (1, 50.0, 0.7, 0.6, 'abcdef1234567890', '2024-01-01T00:00:00')"
        )
        conn.execute(
            "INSERT INTO quick_picks(asset_id, session_id, suggested, picked, reason, updated_at) "
            "VALUES (1, 1, 1, 0, 'test', '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()

        result = run_full_pipeline(
            db_path=db_with_session,
            session_id=1,
            source_dir=Path("/tmp"),
            config=self._make_config(),
        )

        assert result["status"] == "ok"

        # Verify metrics were recorded in the database
        conn = sqlite3.connect(db_with_session)
        rows = conn.execute(
            "SELECT metric_name, metric_value FROM pipeline_metrics WHERE session_id = 1 ORDER BY metric_name"
        ).fetchall()
        conn.close()

        metric_names = [r[0] for r in rows]
        assert "balance_variance" in metric_names
        assert "duplicate_rate" in metric_names
        assert "execution_time" in metric_names

        # execution_time should be >= 0
        exec_time_row = next(r for r in rows if r[0] == "execution_time")
        assert exec_time_row[1] >= 0.0

    def test_metrics_not_recorded_on_failure(self, db_path):
        """Pipeline does NOT record metrics when pipeline fails."""
        conn = sqlite3.connect(db_path)
        init_db(conn)
        conn.execute(
            "INSERT INTO sessions(id, started_at, ended_at, asset_count) VALUES (1, '2024-01-01', '2024-01-01', 0)"
        )
        conn.commit()
        conn.close()

        with patch("core.indexer.run_indexing", return_value={"status": "error", "error": "No files"}):
            result = run_full_pipeline(
                db_path=db_path,
                session_id=1,
                source_dir=Path("/tmp/nonexistent"),
                config=self._make_config(),
            )

        assert result["status"] == "error"

        # Verify no metrics were recorded
        conn = sqlite3.connect(db_path)
        rows = conn.execute(
            "SELECT COUNT(*) FROM pipeline_metrics WHERE session_id = 1"
        ).fetchone()
        conn.close()
        assert rows[0] == 0

    def test_metrics_failure_does_not_break_pipeline(self, db_with_session):
        """If metric recording fails, the pipeline still returns successfully."""
        conn = sqlite3.connect(db_with_session)
        conn.execute(
            "INSERT INTO faces(asset_id, bbox, embedding_id, detector_confidence) "
            "VALUES (1, '[0,0,100,100]', 'emb1', 0.9)"
        )
        conn.execute(
            "INSERT INTO asset_quality(asset_id, blur_score, aesthetic_score, overall_score, perceptual_hash, scored_at) "
            "VALUES (1, 50.0, 0.7, 0.6, 'abcdef1234567890', '2024-01-01T00:00:00')"
        )
        conn.execute(
            "INSERT INTO quick_picks(asset_id, session_id, suggested, picked, reason, updated_at) "
            "VALUES (1, 1, 1, 0, 'test', '2024-01-01T00:00:00')"
        )
        conn.commit()
        conn.close()

        with patch("core.metrics.record_metric", side_effect=RuntimeError("DB locked")):
            result = run_full_pipeline(
                db_path=db_with_session,
                session_id=1,
                source_dir=Path("/tmp"),
                config=self._make_config(),
            )

        # Pipeline should still succeed despite metric recording failure
        assert result["status"] == "ok"
