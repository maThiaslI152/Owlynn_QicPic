# Design Document

## Overview

This design covers the comprehensive improvement of Owlynn_QicPic across four phases: Core Quality, Workflow Polish, Advanced Features, and Scale & Polish. The design preserves the existing architecture (SQLite + ChromaDB + Streamlit) while introducing new modules, schema extensions, and a CLI interface.

## Architecture Changes

### New Modules

```
core/
├── quality.py          (MODIFIED - ONNX model + face sharpness)
├── quick_pick.py       (MODIFIED → renamed balance logic)
├── balance.py          (NEW - target-based balance algorithm)
├── duplicate.py        (NEW - perceptual hash & near-duplicate detection)
├── pipeline.py         (NEW - orchestrator for one-click pipeline)
├── identity.py         (NEW - cross-session identity registry)
├── video_indexer.py    (NEW - video file indexing & keyframe extraction)
├── parallel.py         (NEW - multi-process hashing & batched inference)
├── metrics.py          (NEW - success metrics tracking)
├── indexer.py          (MODIFIED - cascade integrity, path staleness, timezone)
├── exporter.py         (MODIFIED - media reuse, video support, path validation)
├── face_id.py          (MODIFIED - corrupt image handling, identity hooks)
├── vector_store.py     (MODIFIED - identity queries)
├── runtime.py          (unchanged)
cli.py                  (NEW - CLI runner entry point)
app.py                  (MODIFIED - pipeline button, gallery pagination, export preview, dashboard)
```

### System Diagram (Updated)

```
┌─────────────────────────────────────────────────────────────────┐
│                    Streamlit UI (app.py)                         │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌────────┐ ┌────────┐ │
│  │ Pipeline │ │ Gallery  │ │ Export   │ │Dashboard│ │Identity│ │
│  │ Button   │ │ Paginated│ │ Preview  │ │  Multi  │ │ Merge  │ │
│  └────┬─────┘ └────┬─────┘ └────┬─────┘ └───┬────┘ └───┬────┘ │
└───────┼─────────────┼────────────┼───────────┼──────────┼───────┘
        │             │            │           │          │
        ▼             │            │           │          │
┌──────────────┐      │            │           │          │
│core/pipeline │──────┼────────────┼───────────┼──────────┤
│ orchestrator │      │            │           │          │
└──────┬───────┘      │            │           │          │
       │              │            │           │          │
       ▼              ▼            ▼           ▼          ▼
┌─────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌──────────┐
│ indexer │ │ face_id  │ │ quality  │ │ balance  │ │ exporter │
│(+video) │ │(+parallel│ │(+ONNX   │ │(+strategy│ │(+reuse   │
│(+cascade│ │ +corrupt)│ │ +face   │ │ +temporal│ │ +video   │
│ +path)  │ │          │ │ sharp)  │ │ +dedup)  │ │ +preview)│
└────┬────┘ └────┬─────┘ └────┬────┘ └────┬────┘ └────┬────┘
     │           │            │           │           │
     ▼           ▼            ▼           ▼           ▼
┌──────────────────────────────────────────────────────────────┐
│                  SQLite (catalog.db)                          │
│  sessions │ assets │ faces │ face_clusters │ asset_quality   │
│  quick_picks │ asset_instances │ asset_similarities          │
│  identities │ identity_links │ pipeline_metrics              │
└──────────────────────────────────────────────────────────────┘
        │
        ▼
┌──────────────────────┐
│  ChromaDB Vector Store│
│  (face_embeddings)    │
└──────────────────────┘
```

## Database Schema Changes

### New Tables

```sql
-- Near-duplicate detection (Requirement 5)
CREATE TABLE IF NOT EXISTS asset_similarities (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    asset_id_a INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
    asset_id_b INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
    session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    hamming_distance INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(asset_id_a, asset_id_b)
);

-- Cross-session identity registry (Requirement 9)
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

-- Dismissed merge suggestions (Requirement 9)
CREATE TABLE IF NOT EXISTS identity_dismissals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    cluster_id_a INTEGER NOT NULL,
    cluster_id_b INTEGER NOT NULL,
    dismissed_at TEXT NOT NULL,
    UNIQUE(cluster_id_a, cluster_id_b)
);

-- Pipeline metrics (Requirement 21)
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    metric_name TEXT NOT NULL,
    metric_value REAL NOT NULL,
    recorded_at TEXT NOT NULL
);

-- Export media manifest for reuse (Requirement 15)
CREATE TABLE IF NOT EXISTS export_media_manifest (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id INTEGER NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    asset_id INTEGER NOT NULL REFERENCES assets(id) ON DELETE CASCADE,
    file_hash TEXT NOT NULL,
    staged_path TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(session_id, file_hash)
);
```

### Modified Tables

```sql
-- Add media_type to assets (Requirement 11)
ALTER TABLE assets ADD COLUMN media_type TEXT NOT NULL DEFAULT 'photo';
-- Add video_duration_seconds to assets (Requirement 11)
ALTER TABLE assets ADD COLUMN video_duration_seconds REAL;
-- Add perceptual_hash to asset_quality (Requirement 5)
ALTER TABLE asset_quality ADD COLUMN perceptual_hash TEXT;
-- Add face_sharpness_score to asset_quality (Requirement 2)
ALTER TABLE asset_quality ADD COLUMN face_sharpness_score REAL;
-- Add is_vip to face_clusters (Requirement 10)
ALTER TABLE face_clusters ADD COLUMN is_vip INTEGER NOT NULL DEFAULT 0;
```

## Component Designs

### 1. Quality Scorer (core/quality.py) — Requirements 1, 2, 17

```python
class AestheticModel:
    """Wraps ONNX aesthetic model (NIMA/MUSIQ) inference."""
    
    def __init__(self, model_path: Path, providers: list[str]):
        """Load ONNX model with configured providers."""
        # Raises FileNotFoundError with descriptive message if model missing
        
    def predict(self, img_bgr: np.ndarray) -> float:
        """Returns raw aesthetic score (1.0-10.0 for NIMA)."""
        # Resize to model input dims, normalize, run inference
        
    def predict_normalized(self, img_bgr: np.ndarray) -> float:
        """Returns score normalized to 0.0-1.0."""
        # (raw - 1.0) / 9.0 for NIMA


def _face_sharpness_score(img_bgr: np.ndarray, bbox: tuple[int,int,int,int], 
                           blur_threshold: float) -> float:
    """Compute Laplacian variance on cropped face region.
    
    Returns normalized 0.0-1.0 score.
    Falls back to whole-image blur if bbox too small (<20px) or missing.
    """

def run_quality_pipeline(db_path: Path, session_id: int, 
                         model_path: Path | None = None,
                         blur_threshold: float = 100.0,
                         providers: list[str] | None = None) -> dict[str, Any]:
    """Score all assets in session.
    
    New formula: overall = 0.4 * aesthetic + 0.3 * face_sharpness + 0.3 * blur_norm
    Records 0.0 for unreadable images (logs path).
    Stores face_sharpness_score in asset_quality table.
    """
```

**Config additions:**
```yaml
quality:
  blur_threshold: 100.0
  aesthetic_model_path: models/nima_mobilenet.onnx
```

### 2. Balance Algorithm (core/balance.py) — Requirements 3, 4, 5, 10

```python
from enum import Enum

class BalanceStrategy(Enum):
    EQUAL = "equal"
    PROPORTIONAL = "proportional"
    HIGHLIGHT = "highlight"
    ACTIVITY = "activity"


def compute_cluster_allocations(
    clusters: list[ClusterInfo],
    target_total: int,
    strategy: BalanceStrategy,
    highlight_multiplier: float = 2.0,
) -> dict[int, int]:
    """Compute per-cluster pick allocations.
    
    Uses largest-remainder method for rounding.
    Ensures minimum 1 pick per cluster when target >= num_clusters.
    Caps at cluster asset count, redistributes surplus.
    """


def select_picks_for_cluster(
    candidates: list[AssetCandidate],
    allocation: int,
    min_time_gap_seconds: int = 60,
    diversity_threshold: float = 0.3,
    selected_embeddings: list[np.ndarray] | None = None,
    duplicate_groups: dict[int, int] | None = None,
) -> list[int]:
    """Select best picks from a cluster respecting constraints.
    
    1. Exclude assets in same duplicate group as already-selected
    2. Sort by quality score descending
    3. Greedily select, enforcing min_time_gap
    4. Apply diversity penalty for embedding similarity
    5. Fall back to best-remaining if constraints prevent filling allocation
    """


def generate_balanced_suggestions(
    db_path: Path,
    session_id: int,
    target_total: int,
    strategy: BalanceStrategy = BalanceStrategy.PROPORTIONAL,
    min_time_gap_seconds: int = 60,
    diversity_threshold: float = 0.3,
    highlight_multiplier: float = 2.0,
) -> dict[str, Any]:
    """Main entry point replacing generate_quick_pick_suggestions.
    
    Returns dict with status, suggested count, balance variance, warnings.
    """
```

**Config additions:**
```yaml
quick_pick:
  max_per_cluster: 3          # legacy fallback
  target_total: null           # new: user sets desired count
  balance_strategy: proportional
  min_time_gap_seconds: 60
  diversity_threshold: 0.3
  highlight_multiplier: 2.0
```

### 3. Duplicate Detector (core/duplicate.py) — Requirement 5

```python
def compute_perceptual_hash(img_bgr: np.ndarray) -> int:
    """Compute 64-bit pHash using DCT method.
    
    1. Resize to 32x32 grayscale
    2. Compute DCT
    3. Take top-left 8x8 (low frequencies)
    4. Threshold at median → 64-bit hash
    """


def hamming_distance(hash_a: int, hash_b: int) -> int:
    """Count differing bits between two 64-bit hashes."""


def detect_near_duplicates(
    db_path: Path,
    session_id: int,
    time_window_seconds: float = 5.0,
    hamming_threshold: int = 10,
) -> dict[str, Any]:
    """Run near-duplicate detection for a session.
    
    1. Load assets with captured_at timestamps
    2. Compute pHash for each (store in asset_quality.perceptual_hash)
    3. Group into time windows
    4. Compare within windows
    5. Store pairs in asset_similarities
    6. Return duplicate group mapping
    """


def get_duplicate_groups(db_path: Path, session_id: int) -> dict[int, int]:
    """Return mapping of asset_id → group_id for duplicate groups.
    
    Uses transitive closure on asset_similarities pairs.
    """
```

### 4. Pipeline Orchestrator (core/pipeline.py) — Requirements 6, 17

```python
from dataclasses import dataclass
from typing import Callable, Optional

@dataclass
class PipelineStep:
    name: str
    check_complete: Callable[[Path, int], bool]
    execute: Callable[[Path, int, dict], dict]


@dataclass  
class PipelineProgress:
    current_step: str
    step_index: int
    total_steps: int
    overall_percent: float
    step_detail: str


def run_full_pipeline(
    db_path: Path,
    session_id: int,
    source_dir: Path,
    config: dict,
    progress_callback: Optional[Callable[[PipelineProgress], None]] = None,
) -> dict[str, Any]:
    """Execute full pipeline: Index → Faces → Quality → Duplicates → Quick-Pick.
    
    Skips completed steps. Stops on failure.
    Returns summary with step statuses, elapsed time, skipped/failed counts.
    """


def is_step_complete(db_path: Path, session_id: int, step_name: str) -> bool:
    """Check if a pipeline step has already been completed."""
```

### 5. Exporter Improvements (core/exporter.py) — Requirements 8, 11, 15, 19

```python
def verify_asset_paths(db_path: Path, session_id: int, picked_only: bool = True) -> dict:
    """Pre-export path validation.
    
    Returns: {valid_count, missing_count, missing_paths, suggest_reindex}
    suggest_reindex = True when missing > 10% of total
    """


def export_session_fcpxml(
    db_path: Path,
    session_id: int,
    output_dir: Path,
    still_duration_seconds: int = 2,
    fps: int = 25,
    picked_only: bool = True,
    fallback_to_all_if_empty: bool = True,
    custom_order: list[int] | None = None,  # NEW: from export preview
) -> Path:
    """Enhanced export with media reuse and video support.
    
    Changes:
    - Check export_media_manifest before copying
    - Handle media_type='video' with actual duration
    - Support custom_order from preview
    - Report reused vs newly copied in export JSON
    """
```

### 6. Indexer Improvements (core/indexer.py) — Requirements 11, 16, 19, 20

```python
# New: Video indexing support
VIDEO_EXTENSIONS = {'.mp4', '.mov'}

def extract_video_metadata(path: Path) -> dict | None:
    """Extract duration, resolution, capture time from video file.
    Uses ffprobe (subprocess) or cv2.VideoCapture as fallback.
    """

def extract_keyframes(path: Path, interval_seconds: float = 2.0, 
                      max_frames: int = 50) -> list[np.ndarray]:
    """Extract keyframes from video for face detection."""

# Modified: assign_sessions with timezone tolerance
def assign_sessions(conn: sqlite3.Connection, config: dict) -> int:
    """Enhanced session assignment.
    
    Changes:
    - Detect timezone transitions via GPS + timezonefinder
    - Apply tz_transition_tolerance_hours (default 2) to gap threshold
    - Log timezone transitions
    - Update face_clusters.session_id references (cascade)
    - Preserve display_name values
    """

# Modified: upsert_asset with path update
def upsert_asset(conn: sqlite3.Connection, asset: IndexedAsset) -> None:
    """Enhanced upsert that updates file_path when hash matches at new location."""
```

**Config additions:**
```yaml
indexing:
  allowed_extensions:
    - .jpg
    - .jpeg
    - .png
    - .heic
    - .tif
    - .tiff
    - .mp4    # NEW
    - .mov    # NEW
  tz_transition_tolerance_hours: 2  # NEW
```

### 7. Cross-Session Identity (core/identity.py) — Requirement 9

```python
@dataclass
class MergeSuggestion:
    source_cluster_id: int
    target_cluster_id: int
    target_identity_id: int | None
    cosine_distance: float
    source_thumbnail_path: str
    target_thumbnail_path: str


def find_identity_matches(
    store_dir: Path,
    cluster_embedding: np.ndarray,
    session_id: int,
    threshold: float = 0.40,
    max_results: int = 5,
) -> list[MergeSuggestion]:
    """Query ChromaDB for matching identities from other sessions."""


def confirm_merge(db_path: Path, store_dir: Path, 
                  source_cluster_id: int, target_identity_id: int) -> None:
    """Persist identity link and unify display_name."""


def dismiss_merge(db_path: Path, cluster_id_a: int, cluster_id_b: int) -> None:
    """Record dismissal to prevent re-suggestion."""


def get_identity_registry(db_path: Path) -> list[dict]:
    """Return all confirmed identities with linked clusters."""
```

### 8. Gallery Pagination (app.py) — Requirement 7

```python
# In app.py, replace current gallery rendering with:

PAGE_SIZE = 50

def render_gallery_paginated(db_path: Path, session_id: int):
    """Paginated gallery with filters.
    
    State in st.session_state:
    - gallery_page: int (0-indexed)
    - gallery_filter_cluster: int | None
    - gallery_filter_quality_min: float
    - gallery_filter_quality_max: float  
    - gallery_filter_pick_state: str
    
    SQL query uses LIMIT/OFFSET for pagination.
    Only loads thumbnails for current page.
    """
```

### 9. Export Preview (app.py) — Requirement 8

```python
def render_export_preview(db_path: Path, session_id: int):
    """Timeline preview with reorder support.
    
    Uses streamlit-sortables for drag-to-reorder.
    Shows duration markers and per-person count summary.
    Stores custom order in session_state.
    On confirm, passes ordered asset_ids to exporter.
    """
```

### 10. Parallel Processing (core/parallel.py) — Requirement 12

```python
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import cpu_count

def parallel_hash_files(
    file_paths: list[Path],
    hash_mode: str,
    chunk_bytes: int,
    max_workers: int | None = None,
    progress_callback: Callable | None = None,
) -> dict[Path, str]:
    """Hash files in parallel using ProcessPoolExecutor.
    
    Default workers: min(cpu_count() - 1, 16), minimum 1.
    Reports progress per completed file.
    """


def batched_face_detection(
    image_paths: list[str],
    batch_size: int = 8,
    progress_callback: Callable | None = None,
) -> list[list[FaceDetection]]:
    """Run face detection in batches for GPU efficiency.
    
    Falls back to sequential if CoreML unavailable.
    """
```

### 11. CLI Runner (cli.py) — Requirement 13

```python
"""QicPic CLI - run full pipeline without Streamlit.

Usage:
    qicpic run <source_dir> --target <N> --balance <mode> --export <format>
    
Options:
    --target N          Number of photos to select (required)
    --balance MODE      Balance strategy: equal|proportional|highlight|activity
    --export FORMAT     Export format: fcpxml|json|csv
    --config PATH       Config file path (default: config.yaml)
    --output-dir PATH   Export output directory (default: exports/)
"""

def main():
    """Entry point for CLI. Uses argparse.
    
    Outputs one JSON line per completed step to stdout.
    Exits 0 on success, 1 on pipeline failure, 2 on argument error.
    """
```

### 12. Multi-Event Dashboard (app.py) — Requirement 14

```python
def render_multi_event_dashboard(db_path: Path):
    """Dashboard comparing balance across sessions.
    
    - Session selector (multi-select)
    - Person-by-session presence matrix
    - Balance variance comparison chart
    - Year-in-review compilation generator
    """
```

### 13. Metrics Tracking (core/metrics.py) — Requirement 21

```python
def record_metric(db_path: Path, session_id: int, name: str, value: float) -> None:
    """Store a metric value in pipeline_metrics table."""

def compute_balance_variance(db_path: Path, session_id: int) -> float:
    """Compute std(pick_counts) / mean(pick_counts) across clusters."""

def compute_duplicate_rate(db_path: Path, session_id: int) -> float:
    """Count near-duplicate pairs in final picks / total picks."""

def get_session_metrics(db_path: Path, session_id: int) -> dict[str, float]:
    """Retrieve all metrics for a session."""
```

### 14. ChromaDB Cleanup (app.py + core/vector_store.py) — Requirement 18

```python
# In app.py delete_session_from_catalog:
def delete_session_from_catalog(db_path: Path, session_id: int, 
                                 vector_store_dir: Path) -> int:
    """Enhanced deletion that also cleans ChromaDB.
    
    1. Call delete_session_embeddings(vector_store_dir, session_id)
    2. If ChromaDB fails, log warning but continue
    3. Delete SQLite rows as before
    """
```

## Configuration Schema (Updated config.yaml)

```yaml
database:
  path: database/catalog.db

indexing:
  session_mode: exif_first
  session_gap_hours_with_location: 6
  session_gap_hours_fallback: 3
  location_jump_km: 30
  hash_mode: full_sha256
  hash_chunk_bytes: 1048576
  tz_transition_tolerance_hours: 2
  allowed_extensions:
    - .jpg
    - .jpeg
    - .png
    - .heic
    - .tif
    - .tiff
    - .mp4
    - .mov

face:
  dbscan_eps: 0.42
  dbscan_eps_max: 0.85
  dbscan_min_samples: 2

quality:
  blur_threshold: 100.0
  aesthetic_model_path: models/nima_mobilenet.onnx

quick_pick:
  max_per_cluster: 3
  target_total: null
  balance_strategy: proportional
  min_time_gap_seconds: 60
  diversity_threshold: 0.3
  highlight_multiplier: 2.0

duplicate:
  time_window_seconds: 5.0
  hamming_threshold: 10

identity:
  match_threshold: 0.40
  max_suggestions: 5

parallel:
  hash_workers: null          # null = cpu_count - 1
  face_batch_size: 8

timezone:
  default: Asia/Bangkok

runtime:
  onnx_provider_priority:
    - CoreMLExecutionProvider
    - CPUExecutionProvider
```

## Dependencies (New)

```
# requirements-base.txt additions
imagehash>=4.3.1        # perceptual hashing
streamlit-sortables>=0.3.0  # drag-to-reorder in export preview
```

## Migration Strategy

1. Schema migrations run automatically on app startup via `init_db()` using `ALTER TABLE ... ADD COLUMN` with `IF NOT EXISTS` checks
2. New tables created with `CREATE TABLE IF NOT EXISTS`
3. The old `generate_quick_pick_suggestions()` remains as a fallback when `target_total` is not set
4. The ONNX model file must be downloaded separately (documented in README)
5. Video support is opt-in via allowed_extensions config

## Error Handling Strategy

- All pipeline steps return `dict[str, Any]` with `status: "ok"|"error"` and relevant counts
- Corrupt/unreadable files are logged and skipped, never halt the pipeline
- ChromaDB unavailability is non-fatal (logged, pipeline continues)
- ONNX model missing is fatal for quality step (returns error, pipeline stops)
- SQLite writes serialized via single connection per operation (WAL mode handles reads)
