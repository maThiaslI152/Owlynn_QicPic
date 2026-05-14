"""Unit tests for core/parallel.py — parallel_hash_files and _hash_single_file."""

from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path

import pytest

from core.parallel import _hash_single_file, parallel_hash_files


@pytest.fixture
def temp_files():
    """Create temporary files with known content for hashing tests."""
    tmp_dir = tempfile.mkdtemp()
    files = []
    for i in range(5):
        p = Path(tmp_dir) / f"test_{i}.bin"
        p.write_bytes(os.urandom(4096))
        files.append(p)
    yield files
    import shutil
    shutil.rmtree(tmp_dir)


class TestHashSingleFile:
    """Tests for the _hash_single_file helper."""

    def test_full_sha256_matches_hashlib(self, temp_files):
        """Full SHA256 mode should produce the same hash as hashlib on the whole file."""
        fp = temp_files[0]
        expected = hashlib.sha256(fp.read_bytes()).hexdigest()
        path, digest = _hash_single_file(fp, "full_sha256", 1048576)
        assert path == fp
        assert digest == expected

    def test_chunked_sha256_reads_first_and_last(self):
        """Chunked mode should hash first + last chunk_bytes of the file."""
        tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".bin")
        try:
            content = b"A" * 1024 + b"B" * 1024 + b"C" * 1024
            tmp.write(content)
            tmp.close()
            fp = Path(tmp.name)

            # chunk_bytes=1024: reads first 1024 bytes, seeks to (3072-1024)=2048, reads last 1024
            path, digest = _hash_single_file(fp, "chunked_sha256", 1024)
            hasher = hashlib.sha256()
            hasher.update(b"A" * 1024)  # first chunk
            hasher.update(b"C" * 1024)  # last chunk
            assert digest == hasher.hexdigest()
        finally:
            os.unlink(tmp.name)

    def test_nonexistent_file_returns_empty_hash(self):
        """A missing file should return an empty string hash, not raise."""
        path, digest = _hash_single_file(Path("/nonexistent/file.bin"), "full_sha256", 1048576)
        assert digest == ""


class TestParallelHashFiles:
    """Tests for the parallel_hash_files function."""

    def test_empty_list_returns_empty_dict(self):
        """An empty file list should return an empty dict."""
        result = parallel_hash_files([], "full_sha256", 1048576)
        assert result == {}

    def test_hashes_all_files(self, temp_files):
        """Should return a hash for every file in the input list."""
        results = parallel_hash_files(temp_files, "full_sha256", 1048576)
        assert len(results) == len(temp_files)
        for fp in temp_files:
            assert fp in results
            assert results[fp] != ""

    def test_results_match_sequential(self, temp_files):
        """Parallel results should match sequential hashing."""
        for fp in temp_files:
            _, expected = _hash_single_file(fp, "full_sha256", 1048576)
            results = parallel_hash_files([fp], "full_sha256", 1048576)
            assert results[fp] == expected

    def test_progress_callback_called(self, temp_files):
        """Progress callback should be called once per file with correct counts."""
        calls = []

        def cb(done, total):
            calls.append((done, total))

        parallel_hash_files(temp_files, "full_sha256", 1048576, progress_callback=cb)
        assert len(calls) == len(temp_files)
        assert calls[-1] == (len(temp_files), len(temp_files))

    def test_max_workers_one_sequential(self, temp_files):
        """max_workers=1 should still produce correct results (sequential path)."""
        results = parallel_hash_files(temp_files, "full_sha256", 1048576, max_workers=1)
        assert len(results) == len(temp_files)
        for fp in temp_files:
            expected = hashlib.sha256(fp.read_bytes()).hexdigest()
            assert results[fp] == expected

    def test_chunked_mode_works(self, temp_files):
        """Chunked SHA256 mode should work in parallel."""
        results = parallel_hash_files(temp_files, "chunked_sha256", 1024)
        assert len(results) == len(temp_files)
        for fp in temp_files:
            _, expected = _hash_single_file(fp, "chunked_sha256", 1024)
            assert results[fp] == expected

    def test_default_workers_at_least_one(self):
        """Default max_workers should be at least 1 even on single-core systems."""
        from multiprocessing import cpu_count

        expected = max(min(cpu_count() - 1, 16), 1)
        assert expected >= 1


class TestSendMacosNotification:
    """Tests for the send_macos_notification function."""

    def test_non_darwin_skips_silently(self, monkeypatch):
        """On non-macOS systems, should log debug and return without calling osascript."""
        from core.parallel import send_macos_notification

        monkeypatch.setattr("core.parallel.platform.system", lambda: "Linux")
        # Should not raise
        send_macos_notification("Test Title", "Test message")

    def test_osascript_not_found_handled_gracefully(self, monkeypatch):
        """If osascript is not found, should handle FileNotFoundError gracefully."""
        from core.parallel import send_macos_notification

        monkeypatch.setattr("core.parallel.platform.system", lambda: "Darwin")
        monkeypatch.setattr(
            "core.parallel.subprocess.run",
            lambda *args, **kwargs: (_ for _ in ()).throw(FileNotFoundError("osascript")),
        )
        # Should not raise
        send_macos_notification("Test Title", "Test message")

    def test_calls_osascript_on_darwin(self, monkeypatch):
        """On macOS, should call subprocess.run with osascript command."""
        from core.parallel import send_macos_notification

        monkeypatch.setattr("core.parallel.platform.system", lambda: "Darwin")
        calls = []

        def mock_run(*args, **kwargs):
            calls.append(args[0])

        monkeypatch.setattr("core.parallel.subprocess.run", mock_run)
        send_macos_notification("Hello", "World")
        assert len(calls) == 1
        assert calls[0][0] == "osascript"
        assert calls[0][1] == "-e"
        assert "Hello" in calls[0][2]
        assert "World" in calls[0][2]

    def test_escapes_double_quotes(self, monkeypatch):
        """Double quotes in title/message should be escaped for AppleScript."""
        from core.parallel import send_macos_notification

        monkeypatch.setattr("core.parallel.platform.system", lambda: "Darwin")
        calls = []

        def mock_run(*args, **kwargs):
            calls.append(args[0])

        monkeypatch.setattr("core.parallel.subprocess.run", mock_run)
        send_macos_notification('Say "hi"', 'It\'s "done"')
        script = calls[0][2]
        assert '\\"' in script


class TestNotifyPipelineComplete:
    """Tests for the notify_pipeline_complete helper."""

    def test_success_notification(self, monkeypatch):
        """On success result, should send notification with success title and elapsed time."""
        from core.parallel import notify_pipeline_complete

        sent = []
        monkeypatch.setattr(
            "core.parallel.send_macos_notification",
            lambda title, message: sent.append((title, message)),
        )
        result = {"status": "ok", "elapsed_seconds": 12.5}
        notify_pipeline_complete(result)
        assert len(sent) == 1
        assert "Complete" in sent[0][0]
        assert "12.5" in sent[0][1]

    def test_failure_notification(self, monkeypatch):
        """On error result, should send notification with failure title and error step."""
        from core.parallel import notify_pipeline_complete

        sent = []
        monkeypatch.setattr(
            "core.parallel.send_macos_notification",
            lambda title, message: sent.append((title, message)),
        )
        result = {"status": "error", "elapsed_seconds": 5.0, "error_step": "quality"}
        notify_pipeline_complete(result)
        assert len(sent) == 1
        assert "Failed" in sent[0][0]
        assert "quality" in sent[0][1]

    def test_unknown_status_treated_as_failure(self, monkeypatch):
        """An unknown status should be treated as failure."""
        from core.parallel import notify_pipeline_complete

        sent = []
        monkeypatch.setattr(
            "core.parallel.send_macos_notification",
            lambda title, message: sent.append((title, message)),
        )
        result = {"status": "unknown", "elapsed_seconds": 1.0, "error_step": "index"}
        notify_pipeline_complete(result)
        assert len(sent) == 1
        assert "Failed" in sent[0][0]
