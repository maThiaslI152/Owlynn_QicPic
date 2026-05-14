"""Unit tests for _face_sharpness_score() in core/quality.py."""

import numpy as np
import pytest

from core.quality import _face_sharpness_score


def _make_sharp_image(height: int = 200, width: int = 300) -> np.ndarray:
    """Create a synthetic sharp image with high-frequency edges."""
    img = np.zeros((height, width, 3), dtype=np.uint8)
    # Alternating black/white vertical stripes create high Laplacian variance
    for col in range(0, width, 2):
        img[:, col, :] = 255
    return img


def _make_blurry_image(height: int = 200, width: int = 300) -> np.ndarray:
    """Create a synthetic blurry (uniform) image with near-zero Laplacian variance."""
    # Uniform gray image has zero Laplacian variance
    return np.full((height, width, 3), 128, dtype=np.uint8)


class TestFaceSharpnessScoreNoBbox:
    """Tests for fallback to whole-image when bbox is None."""

    def test_none_bbox_sharp_image_returns_high_score(self):
        img = _make_sharp_image()
        score = _face_sharpness_score(img, None, blur_threshold=100.0)
        # Sharp image should have high Laplacian variance → score near or at 1.0
        assert score >= 0.9

    def test_none_bbox_blurry_image_returns_low_score(self):
        img = _make_blurry_image()
        score = _face_sharpness_score(img, None, blur_threshold=100.0)
        # Uniform image has zero Laplacian variance → score = 0.0
        assert score == 0.0

    def test_none_bbox_score_in_valid_range(self):
        img = _make_sharp_image()
        score = _face_sharpness_score(img, None, blur_threshold=100.0)
        assert 0.0 <= score <= 1.0


class TestFaceSharpnessScoreWithBbox:
    """Tests for face region cropping when bbox is provided."""

    def test_valid_bbox_crops_face_region(self):
        # Create image with sharp face region and blurry background
        img = _make_blurry_image(200, 300)
        # Insert sharp pattern in face region (50,50)-(100,100)
        for col in range(50, 100, 2):
            img[50:100, col, :] = 255
        for col in range(51, 100, 2):
            img[50:100, col, :] = 0

        bbox = (50, 50, 100, 100)
        score = _face_sharpness_score(img, bbox, blur_threshold=100.0)
        # Face region is sharp, so score should be high
        assert score >= 0.5

    def test_bbox_too_small_width_falls_back_to_whole_image(self):
        img = _make_sharp_image()
        # Width < 20px → should fall back to whole image
        bbox = (10, 10, 25, 50)  # width=15, height=40
        score = _face_sharpness_score(img, bbox, blur_threshold=100.0)
        # Falls back to whole image which is sharp
        assert score >= 0.9

    def test_bbox_too_small_height_falls_back_to_whole_image(self):
        img = _make_sharp_image()
        # Height < 20px → should fall back to whole image
        bbox = (10, 10, 50, 25)  # width=40, height=15
        score = _face_sharpness_score(img, bbox, blur_threshold=100.0)
        # Falls back to whole image which is sharp
        assert score >= 0.9

    def test_bbox_exactly_20px_uses_face_region(self):
        # 20px is the minimum, should use face region
        img = _make_blurry_image(100, 100)
        # Make a 20x20 sharp patch
        for col in range(30, 50, 2):
            img[30:50, col, :] = 255
        for col in range(31, 50, 2):
            img[30:50, col, :] = 0

        bbox = (30, 30, 50, 50)  # width=20, height=20
        score = _face_sharpness_score(img, bbox, blur_threshold=100.0)
        # Should use the sharp face region
        assert score > 0.0


class TestFaceSharpnessScoreNormalization:
    """Tests for score normalization behavior."""

    def test_score_capped_at_1(self):
        img = _make_sharp_image()
        # Very low threshold means even moderate variance exceeds it
        score = _face_sharpness_score(img, None, blur_threshold=1.0)
        assert score == 1.0

    def test_score_scales_with_threshold(self):
        img = _make_sharp_image()
        score_low_thresh = _face_sharpness_score(img, None, blur_threshold=50.0)
        score_high_thresh = _face_sharpness_score(img, None, blur_threshold=100000.0)
        # Higher threshold → lower normalized score
        assert score_low_thresh >= score_high_thresh

    def test_zero_threshold_treated_as_one(self):
        # blur_threshold of 0 should not cause division by zero
        img = _make_sharp_image()
        score = _face_sharpness_score(img, None, blur_threshold=0.0)
        assert 0.0 <= score <= 1.0


class TestFaceSharpnessScoreBboxClamping:
    """Tests for bbox coordinate clamping to image bounds."""

    def test_bbox_exceeding_image_bounds_is_clamped(self):
        img = _make_sharp_image(100, 100)
        # bbox extends beyond image dimensions
        bbox = (80, 80, 150, 150)  # extends past 100x100 image
        score = _face_sharpness_score(img, bbox, blur_threshold=100.0)
        # Should not crash, should return valid score
        assert 0.0 <= score <= 1.0

    def test_bbox_with_negative_start_is_clamped(self):
        img = _make_sharp_image(100, 100)
        bbox = (-10, -10, 50, 50)  # negative start coords
        score = _face_sharpness_score(img, bbox, blur_threshold=100.0)
        assert 0.0 <= score <= 1.0
