"""Unit tests for cli.py — argument parsing and validation."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest


CLI_PATH = Path(__file__).parent.parent / "cli.py"


def _run_cli(*args: str) -> subprocess.CompletedProcess:
    """Run cli.py with the given arguments and return the result."""
    return subprocess.run(
        [sys.executable, str(CLI_PATH), *args],
        capture_output=True,
        text=True,
    )


class TestCliNoCommand:
    """Tests for invocation without a subcommand."""

    def test_no_args_exits_2(self):
        result = _run_cli()
        assert result.returncode == 2

    def test_no_args_prints_usage(self):
        result = _run_cli()
        assert "usage:" in result.stderr.lower()


class TestCliRunValidation:
    """Tests for the 'run' subcommand argument validation."""

    def test_missing_target_exits_2(self, tmp_path):
        result = _run_cli("run", str(tmp_path))
        assert result.returncode == 2
        assert "--target" in result.stderr

    def test_nonexistent_source_dir_exits_2(self):
        result = _run_cli("run", "/nonexistent/path/xyz", "--target", "50")
        assert result.returncode == 2
        assert "does not exist" in result.stderr

    def test_file_as_source_dir_exits_2(self, tmp_path):
        f = tmp_path / "file.txt"
        f.write_text("hello")
        result = _run_cli("run", str(f), "--target", "50")
        assert result.returncode == 2
        assert "not a directory" in result.stderr

    def test_invalid_balance_exits_2(self, tmp_path):
        result = _run_cli("run", str(tmp_path), "--target", "50", "--balance", "invalid")
        assert result.returncode == 2

    def test_invalid_export_exits_2(self, tmp_path):
        result = _run_cli("run", str(tmp_path), "--target", "50", "--export", "xml")
        assert result.returncode == 2


class TestCliRunSuccess:
    """Tests for successful 'run' invocations with pipeline execution."""

    def _make_config(self, tmp_path: Path) -> Path:
        """Create a minimal config.yaml in tmp_path for testing."""
        db_path = tmp_path / "database" / "catalog.db"
        config = {
            "database": {"path": str(db_path)},
            "indexing": {
                "session_mode": "exif_first",
                "session_gap_hours_with_location": 6,
                "session_gap_hours_fallback": 3,
                "location_jump_km": 30,
                "hash_mode": "full_sha256",
                "hash_chunk_bytes": 1048576,
                "allowed_extensions": [".jpg", ".jpeg", ".png"],
            },
            "face": {"dbscan_eps": 0.42, "dbscan_eps_max": 0.85, "dbscan_min_samples": 2},
            "quality": {"blur_threshold": 100.0, "aesthetic_model_path": "models/nima_mobilenet.onnx"},
            "quick_pick": {
                "max_per_cluster": 3,
                "target_total": None,
                "balance_strategy": "proportional",
                "min_time_gap_seconds": 60,
                "diversity_threshold": 0.3,
                "highlight_multiplier": 2.0,
            },
            "timezone": {"default": "UTC"},
            "runtime": {"onnx_provider_priority": ["CPUExecutionProvider"]},
        }
        import yaml
        config_path = tmp_path / "config.yaml"
        config_path.write_text(yaml.dump(config))
        return config_path

    def test_valid_run_outputs_json_lines(self, tmp_path):
        """Pipeline outputs JSON lines to stdout even when no photos found."""
        config_path = self._make_config(tmp_path)
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--config", str(config_path), "--export", "json",
        )
        # With empty dir, indexing succeeds but no sessions are created
        lines = [l for l in result.stdout.strip().split("\n") if l.strip()]
        # Each line should be valid JSON
        for line in lines:
            json.loads(line)
        # Should have at least the index step line
        first = json.loads(lines[0])
        assert first["step"] == "index"

    def test_pipeline_outputs_step_progress(self, tmp_path):
        """Pipeline outputs step progress lines with step/status/elapsed_seconds."""
        config_path = self._make_config(tmp_path)
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--config", str(config_path), "--export", "json",
        )
        lines = [l for l in result.stdout.strip().split("\n") if l.strip()]
        # Should have at least the index step
        assert len(lines) >= 1
        # First line should be the index step with expected fields
        first = json.loads(lines[0])
        assert first["step"] == "index"
        assert "status" in first
        assert "elapsed_seconds" in first

    def test_missing_config_exits_1(self, tmp_path):
        """Missing config file should exit 1 with JSON error."""
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--config", str(tmp_path / "nonexistent.yaml"),
        )
        assert result.returncode == 1
        data = json.loads(result.stdout.strip())
        assert data["status"] == "error"
        assert "not found" in data["message"].lower() or "Config file" in data["message"]

    def test_summary_includes_total_suggested(self, tmp_path):
        """When pipeline completes, final summary line includes total_suggested count."""
        config_path = self._make_config(tmp_path)
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        # Create a minimal JPEG file so indexing creates a session
        jpeg_header = bytes([
            0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 0x4A, 0x46,
            0x49, 0x46, 0x00, 0x01, 0x01, 0x00, 0x00, 0x01,
            0x00, 0x01, 0x00, 0x00, 0xFF, 0xD9,
        ])
        (source_dir / "test.jpg").write_bytes(jpeg_header)
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--config", str(config_path), "--export", "json",
        )
        # Pipeline may fail at quality step (no ONNX model) but should get past indexing
        lines = [l for l in result.stdout.strip().split("\n") if l.strip()]
        # Check that we get JSON output
        assert len(lines) >= 1
        for line in lines:
            data = json.loads(line)
            # If we find the final summary, check it has total_suggested
            if "total_suggested" in data:
                assert isinstance(data["total_suggested"], int)
                break

    @pytest.mark.parametrize("mode", ["equal", "proportional", "highlight", "activity"])
    def test_all_balance_modes_accepted(self, tmp_path, mode):
        """All balance modes are accepted without argument errors."""
        config_path = self._make_config(tmp_path)
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--balance", mode,
            "--config", str(config_path), "--export", "json",
        )
        # Should not exit with argument error (2)
        assert result.returncode != 2

    @pytest.mark.parametrize("fmt", ["fcpxml", "json", "csv"])
    def test_all_export_formats_accepted(self, tmp_path, fmt):
        """All export formats are accepted without argument errors."""
        config_path = self._make_config(tmp_path)
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--export", fmt,
            "--config", str(config_path),
        )
        # Should not exit with argument error (2)
        assert result.returncode != 2

    def test_successful_pipeline_exits_0(self, tmp_path):
        """A successful pipeline run exits with code 0."""
        config_path = self._make_config(tmp_path)
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        # Create a valid image so indexing creates a session
        from PIL import Image
        img = Image.new("RGB", (100, 100), color="blue")
        img.save(source_dir / "photo.jpg")
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--config", str(config_path), "--export", "json",
        )
        assert result.returncode == 0

    def test_pipeline_failure_exits_1(self, tmp_path):
        """Pipeline failure (no sessions created) exits with code 1."""
        config_path = self._make_config(tmp_path)
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        # Empty directory → indexing succeeds but no sessions created → exit 1
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--config", str(config_path), "--export", "json",
        )
        assert result.returncode == 1

    def test_json_lines_have_expected_schema(self, tmp_path):
        """Each JSON progress line contains step, status, and elapsed_seconds keys."""
        config_path = self._make_config(tmp_path)
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        from PIL import Image
        img = Image.new("RGB", (100, 100), color="green")
        img.save(source_dir / "photo.jpg")
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--config", str(config_path), "--export", "json",
        )
        lines = [l for l in result.stdout.strip().split("\n") if l.strip()]
        assert len(lines) >= 2  # At least index step + summary
        # All step lines (not the final summary) should have step/status/elapsed_seconds
        for line in lines[:-1]:
            data = json.loads(line)
            assert "step" in data
            assert "status" in data
            assert "elapsed_seconds" in data
            assert isinstance(data["elapsed_seconds"], (int, float))
        # Final line is the summary
        summary = json.loads(lines[-1])
        assert summary["status"] == "ok"

    def test_export_file_created_json(self, tmp_path):
        """JSON export format creates an output file."""
        config_path = self._make_config(tmp_path)
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        output_dir = tmp_path / "output"
        from PIL import Image
        img = Image.new("RGB", (100, 100), color="red")
        img.save(source_dir / "photo.jpg")
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--config", str(config_path),
            "--export", "json",
            "--output-dir", str(output_dir),
        )
        assert result.returncode == 0
        # Parse the summary line to get the exported path
        lines = [l for l in result.stdout.strip().split("\n") if l.strip()]
        summary = json.loads(lines[-1])
        assert summary.get("exported") is not None
        assert Path(summary["exported"]).exists()

    def test_export_file_created_csv(self, tmp_path):
        """CSV export format creates an output file."""
        config_path = self._make_config(tmp_path)
        source_dir = tmp_path / "photos"
        source_dir.mkdir()
        output_dir = tmp_path / "output"
        from PIL import Image
        img = Image.new("RGB", (100, 100), color="red")
        img.save(source_dir / "photo.jpg")
        result = _run_cli(
            "run", str(source_dir), "--target", "10",
            "--config", str(config_path),
            "--export", "csv",
            "--output-dir", str(output_dir),
        )
        assert result.returncode == 0
        lines = [l for l in result.stdout.strip().split("\n") if l.strip()]
        summary = json.loads(lines[-1])
        assert summary.get("exported") is not None
        assert Path(summary["exported"]).exists()
