"""Additional unit tests for parallel hashing correctness and batched detection output consistency.

Covers gaps identified in task 10.5:
1. Parallel hashing produces same results as sequential for various file sizes
2. Batched detection output format matches expected FaceDetection dataclass
3. Empty image list handling in batched detection
4. Error handling in batched detection (unreadable images)
"""

from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

from core.parallel import (
    FaceDetection,
    _hash_single_file,
    batched_face_detection,
    parallel_hash_files,
)


class TestParallelHashingCorrectness:
    """Verify parallel hashing produces identical results to sequential for various file sizes."""

    @pytest.fixture
    def varied_size_files(self, tmp_path):
        """Create files of various sizes: empty, tiny, medium, large, and chunk-boundary."""
        sizes = {
            "empty": 0,
            "tiny": 10,
            "one_block": 1024,
            "medium": 50_000,
            "large": 2_000_000,
            "chunk_boundary_exact": 1048576,  # exactly 1MB (default chunk_bytes)
            "chunk_boundary_plus_one": 1048577,
        }
        files = {}
        for name, size in sizes.items():
            p = tmp_path / f"{name}.bin"
            p.write_bytes(os.urandom(size) if size > 0 else b"")
            files[name] = p
        return files

    def test_parallel_matches_sequential_full_sha256_various_sizes(self, varied_size_files):
        """Parallel hashing with full_sha256 matches sequential for files of various sizes."""
        file_paths = list(varied_size_files.values())

        # Compute sequential hashes
        sequential_results = {}
        for fp in file_paths:
            _, digest = _hash_single_file(fp, "full_sha256", 1048576)
            sequential_results[fp] = digest

        # Compute parallel hashes
        parallel_results = parallel_hash_files(file_paths, "full_sha256", 1048576)

        # Verify all match
        for fp in file_paths:
            assert parallel_results[fp] == sequential_results[fp], (
                f"Mismatch for {fp.name}: parallel={parallel_results[fp]} vs sequential={sequential_results[fp]}"
            )

    def test_parallel_matches_sequential_chunked_sha256_various_sizes(self, varied_size_files):
        """Parallel hashing with chunked_sha256 matches sequential for files of various sizes."""
        file_paths = list(varied_size_files.values())
        chunk_bytes = 1024

        # Compute sequential hashes
        sequential_results = {}
        for fp in file_paths:
            _, digest = _hash_single_file(fp, "chunked_sha256", chunk_bytes)
            sequential_results[fp] = digest

        # Compute parallel hashes
        parallel_results = parallel_hash_files(file_paths, "chunked_sha256", chunk_bytes)

        # Verify all match
        for fp in file_paths:
            assert parallel_results[fp] == sequential_results[fp], (
                f"Mismatch for {fp.name}: parallel={parallel_results[fp]} vs sequential={sequential_results[fp]}"
            )

    def test_parallel_matches_sequential_with_multiple_workers(self, varied_size_files):
        """Parallel hashing with explicit max_workers > 1 matches sequential."""
        file_paths = list(varied_size_files.values())

        sequential_results = {}
        for fp in file_paths:
            _, digest = _hash_single_file(fp, "full_sha256", 1048576)
            sequential_results[fp] = digest

        # Force multiple workers (more than the threshold of 2 files)
        parallel_results = parallel_hash_files(file_paths, "full_sha256", 1048576, max_workers=4)

        for fp in file_paths:
            assert parallel_results[fp] == sequential_results[fp]

    def test_parallel_deterministic_across_runs(self, varied_size_files):
        """Running parallel_hash_files twice on same files produces identical results."""
        file_paths = list(varied_size_files.values())

        results_1 = parallel_hash_files(file_paths, "full_sha256", 1048576)
        results_2 = parallel_hash_files(file_paths, "full_sha256", 1048576)

        assert results_1 == results_2

    def test_empty_file_hashes_correctly(self, tmp_path):
        """An empty file should produce a valid SHA256 hash (hash of empty bytes)."""
        empty_file = tmp_path / "empty.bin"
        empty_file.write_bytes(b"")

        expected = hashlib.sha256(b"").hexdigest()
        results = parallel_hash_files([empty_file], "full_sha256", 1048576)
        assert results[empty_file] == expected

    def test_file_smaller_than_chunk_bytes_chunked_mode(self, tmp_path):
        """A file smaller than chunk_bytes in chunked mode should still hash correctly."""
        small_file = tmp_path / "small.bin"
        content = b"hello world"
        small_file.write_bytes(content)

        # For a file smaller than chunk_bytes, chunked mode reads first chunk (entire file)
        # then seeks to max(size - chunk_bytes, 0) = 0, reads again
        # So it hashes the content twice
        _, digest = _hash_single_file(small_file, "chunked_sha256", 1048576)
        results = parallel_hash_files([small_file], "chunked_sha256", 1048576)
        assert results[small_file] == digest


class TestBatchedDetectionOutputFormat:
    """Verify batched_face_detection output matches expected FaceDetection dataclass format."""

    def test_empty_image_list_returns_empty_list(self):
        """batched_face_detection with empty list returns empty list."""
        result = batched_face_detection([])
        assert result == []

    def test_face_detection_dataclass_fields(self):
        """FaceDetection dataclass has expected fields: bbox, embedding, confidence."""
        embedding = np.zeros(512, dtype=np.float32)
        detection = FaceDetection(
            bbox=(10, 20, 100, 150),
            embedding=embedding,
            confidence=0.95,
        )
        assert detection.bbox == (10, 20, 100, 150)
        assert detection.confidence == 0.95
        assert detection.embedding.shape == (512,)
        assert detection.embedding.dtype == np.float32

    @patch("core.parallel._load_face_model_with_coreml")
    @patch("core.parallel._load_image_bgr")
    def test_output_is_list_of_lists_of_face_detection(self, mock_load_img, mock_load_model):
        """Output should be list[list[FaceDetection]] with one inner list per image."""
        # Mock model
        mock_model = MagicMock()
        mock_load_model.return_value = (mock_model, False)

        # Mock image loading
        fake_img = np.zeros((100, 100, 3), dtype=np.uint8)
        mock_load_img.return_value = fake_img

        # Mock face detection result
        mock_face = MagicMock()
        mock_face.bbox = [10, 20, 100, 150]
        mock_face.embedding = np.random.randn(512).astype(np.float32)
        mock_face.det_score = 0.92
        mock_model.get.return_value = [mock_face]

        result = batched_face_detection(["/fake/img1.jpg", "/fake/img2.jpg"])

        # Should return a list with one inner list per image
        assert len(result) == 2
        assert isinstance(result[0], list)
        assert isinstance(result[1], list)

        # Each inner list should contain FaceDetection instances
        for detections in result:
            assert len(detections) == 1
            det = detections[0]
            assert isinstance(det, FaceDetection)
            assert isinstance(det.bbox, tuple)
            assert len(det.bbox) == 4
            assert all(isinstance(v, int) for v in det.bbox)
            assert isinstance(det.confidence, float)
            assert isinstance(det.embedding, np.ndarray)
            assert det.embedding.dtype == np.float32

    @patch("core.parallel._load_face_model_with_coreml")
    @patch("core.parallel._load_image_bgr")
    def test_no_faces_returns_empty_inner_list(self, mock_load_img, mock_load_model):
        """Images with no faces should have empty inner lists."""
        mock_model = MagicMock()
        mock_load_model.return_value = (mock_model, False)

        fake_img = np.zeros((100, 100, 3), dtype=np.uint8)
        mock_load_img.return_value = fake_img
        mock_model.get.return_value = []  # No faces detected

        result = batched_face_detection(["/fake/img1.jpg"])

        assert len(result) == 1
        assert result[0] == []

    @patch("core.parallel._load_face_model_with_coreml")
    @patch("core.parallel._load_image_bgr")
    def test_unreadable_image_returns_empty_inner_list(self, mock_load_img, mock_load_model):
        """Unreadable images should return empty inner list at their index."""
        mock_model = MagicMock()
        mock_load_model.return_value = (mock_model, False)

        # First image loads fine, second returns None (unreadable)
        fake_img = np.zeros((100, 100, 3), dtype=np.uint8)
        mock_load_img.side_effect = [fake_img, None, fake_img]

        mock_face = MagicMock()
        mock_face.bbox = [5, 10, 50, 60]
        mock_face.embedding = np.random.randn(512).astype(np.float32)
        mock_face.det_score = 0.88
        mock_model.get.return_value = [mock_face]

        result = batched_face_detection(["/fake/img1.jpg", "/fake/bad.jpg", "/fake/img3.jpg"])

        assert len(result) == 3
        # First image: has faces
        assert len(result[0]) == 1
        assert isinstance(result[0][0], FaceDetection)
        # Second image: unreadable, empty list
        assert result[1] == []
        # Third image: has faces
        assert len(result[2]) == 1

    @patch("core.parallel._load_face_model_with_coreml")
    @patch("core.parallel._load_image_bgr")
    def test_detection_exception_returns_empty_inner_list(self, mock_load_img, mock_load_model):
        """If model.get() raises an exception, that image gets empty list."""
        mock_model = MagicMock()
        mock_load_model.return_value = (mock_model, False)

        fake_img = np.zeros((100, 100, 3), dtype=np.uint8)
        mock_load_img.return_value = fake_img

        # First call succeeds, second raises
        mock_face = MagicMock()
        mock_face.bbox = [0, 0, 50, 50]
        mock_face.embedding = np.random.randn(512).astype(np.float32)
        mock_face.det_score = 0.9
        mock_model.get.side_effect = [[mock_face], RuntimeError("GPU error")]

        result = batched_face_detection(["/fake/img1.jpg", "/fake/img2.jpg"])

        assert len(result) == 2
        assert len(result[0]) == 1
        assert isinstance(result[0][0], FaceDetection)
        assert result[1] == []  # Error case returns empty list

    @patch("core.parallel._load_face_model_with_coreml")
    def test_model_unavailable_returns_empty_lists(self, mock_load_model):
        """If model cannot be loaded, returns empty lists for all images."""
        mock_load_model.return_value = (None, False)

        result = batched_face_detection(["/fake/img1.jpg", "/fake/img2.jpg", "/fake/img3.jpg"])

        assert len(result) == 3
        assert all(inner == [] for inner in result)

    @patch("core.parallel._load_face_model_with_coreml")
    @patch("core.parallel._load_image_bgr")
    def test_progress_callback_invoked(self, mock_load_img, mock_load_model):
        """Progress callback should be invoked during batched detection."""
        mock_model = MagicMock()
        mock_load_model.return_value = (mock_model, False)

        fake_img = np.zeros((100, 100, 3), dtype=np.uint8)
        mock_load_img.return_value = fake_img
        mock_model.get.return_value = []

        progress_calls = []

        def progress_cb(message, fraction):
            progress_calls.append((message, fraction))

        batched_face_detection(
            ["/fake/img1.jpg", "/fake/img2.jpg"],
            progress_callback=progress_cb,
        )

        # Should have been called multiple times (start, provider info, batch complete, finish)
        assert len(progress_calls) >= 2
        # First call should have fraction 0.0
        assert progress_calls[0][1] == 0.0
        # Last call should have fraction 1.0
        assert progress_calls[-1][1] == 1.0

    @patch("core.parallel._load_face_model_with_coreml")
    @patch("core.parallel._load_image_bgr")
    def test_batch_size_respected(self, mock_load_img, mock_load_model):
        """Images should be processed in batches of the specified size."""
        mock_model = MagicMock()
        mock_load_model.return_value = (mock_model, False)

        fake_img = np.zeros((100, 100, 3), dtype=np.uint8)
        mock_load_img.return_value = fake_img
        mock_model.get.return_value = []

        # 5 images with batch_size=2 should result in 3 batches
        image_paths = [f"/fake/img{i}.jpg" for i in range(5)]
        result = batched_face_detection(image_paths, batch_size=2)

        assert len(result) == 5
        # model.get should be called once per image (5 times)
        assert mock_model.get.call_count == 5
