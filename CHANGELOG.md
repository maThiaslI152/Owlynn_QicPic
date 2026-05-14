# Changelog

## v0.2.0 — Comprehensive Improvement Plan (2025-01)

Major feature release implementing the full QicPic improvement plan across 87 tasks in 4 phases.

### Phase 1: Core Quality

**Quality Scoring (Requirement 1, 2, 17)**
- Added ONNX aesthetic model integration (`AestheticModel` class in `core/quality.py`)
- Implemented face-sharpness scoring using Laplacian variance on cropped face regions
- New scoring formula: `0.4 × aesthetic + 0.3 × face_sharpness + 0.3 × blur_norm`
- Unreadable images now record score 0.0 with file path logged

**Near-Duplicate Detection (Requirement 5)**
- Created `core/duplicate.py` with 64-bit perceptual hashing (DCT-based pHash)
- Time-window grouping (±5 seconds) for efficient pair comparison
- Hamming distance threshold (default 10 bits) for similarity detection
- Transitive closure via Union-Find for duplicate group formation
- New `asset_similarities` table for storing detected pairs

**Balance Algorithm (Requirements 3, 4, 10)**
- Created `core/balance.py` with 4 balance strategies: Equal, Proportional, Highlight, Activity
- Largest-remainder method for fair integer rounding
- Temporal spread constraint (configurable min time gap between picks)
- Diversity penalty for visually similar picks (embedding cosine distance)
- Duplicate group exclusion in pick selection
- Activity mode weights by distinct time periods + GPS locations
- VIP cluster designation with configurable highlight multiplier

### Phase 2: Workflow Polish

**Pipeline Orchestrator (Requirements 6, 17)**
- Created `core/pipeline.py` with `run_full_pipeline()` chaining Index → Faces → Quality → Duplicates → Quick-Pick
- Step completion detection via `is_step_complete()`
- Skip logic for already-completed steps
- Error handling with step-level failure reporting
- Progress callback for UI integration
- macOS system notifications on completion/failure

**Gallery Pagination (Requirement 7)**
- Created `core/gallery.py` with `query_gallery_page()` using LIMIT/OFFSET
- Filter controls: face cluster, quality score range, pick state
- Page navigation with "Previous"/"Next" buttons
- Filters reset to page 1 on change

**Export Preview (Requirement 8)**
- Timeline preview showing picked photos in chronological order
- Duration markers for each photo
- Per-person count summary
- Drag-to-reorder via streamlit-sortables
- Custom order passed to exporter on confirm

### Phase 3: Advanced Features

**Cross-Session Identity (Requirement 9)**
- Created `core/identity.py` with ChromaDB-based identity matching
- `find_identity_matches()` for cross-session face cluster matching
- `confirm_merge()` and `dismiss_merge()` for identity management
- Identity merge suggestion UI with thumbnails and similarity scores
- Persistent identity registry (`identities`, `identity_links`, `identity_dismissals` tables)

**Configurable Balance Strategy UI (Requirement 10)**
- Balance strategy selector (Equal/Proportional/Highlight/Activity) in Streamlit
- Target total input with config-based defaults
- VIP cluster designation toggle in cluster management
- Wired to `generate_balanced_suggestions()` replacing legacy quick-pick

**Video Clip Support (Requirement 11)**
- Created `core/video_indexer.py` with ffprobe/cv2 metadata extraction
- Keyframe extraction at configurable intervals (default 2s)
- Video assets stored with `media_type='video'` and `video_duration_seconds`
- FCPXML export uses actual video duration (not still_duration_seconds)
- `.mp4` and `.mov` added to allowed_extensions

**Parallel Processing (Requirement 12)**
- Created `core/parallel.py` with `parallel_hash_files()` using ProcessPoolExecutor
- `batched_face_detection()` with CoreML GPU acceleration and CPU fallback
- Opt-in integration in indexer (`use_parallel_hashing`) and face pipeline (`use_batched_detection`)
- macOS system notifications via osascript

**CLI Mode (Requirement 13)**
- Created `cli.py` with argparse-based command structure
- `qicpic run <source_dir> --target N --balance <mode> --export <format>`
- JSON progress output (one line per completed step)
- JSON and CSV export format support alongside FCPXML
- Installable via `pip install -e .` (pyproject.toml entry point)

**Multi-Event Dashboard (Requirement 14)**
- Multi-session selector with balance variance comparison chart
- Person-by-session presence matrix using Identity Registry
- Year-in-review compilation generator (best pick per person per session)
- Cross-session FCPXML export for compilations

### Bug Fixes & Integrity

**Cascade Integrity (Requirement 16)**
- `assign_sessions()` now updates `face_clusters.session_id` references
- `cascade_delete_removed_assets()` cleans faces, asset_quality, quick_picks for missing files
- `display_name` values preserved across re-indexing

**Corrupt Image Handling (Requirement 17)**
- Face pipeline logs file path AND exception message on InsightFace errors
- Skipped assets counted and reported in pipeline results

**ChromaDB Cleanup (Requirement 18)**
- `delete_session_from_catalog()` now calls `delete_session_embeddings()` first
- ChromaDB failure logged as warning, SQLite deletion still proceeds

**File Path Staleness (Requirement 19)**
- `upsert_asset()` always updates `file_path` when hash matches at new location
- `verify_asset_paths()` pre-export validation with missing-file warnings
- Re-index suggestion when >10% of picked assets have missing paths

**Timezone Handling (Requirement 20)**
- `assign_sessions()` detects timezone transitions via GPS + timezonefinder
- Configurable tolerance (default +2 hours) prevents incorrect session splits at borders
- Timezone transitions logged for debugging

### Metrics & Observability (Requirement 21)

- Created `core/metrics.py` with `record_metric()`, `compute_balance_variance()`, `compute_duplicate_rate()`
- `compute_quality_false_positive_rate()` tracks user overrides of suggestions
- Metrics automatically recorded after successful pipeline completion
- Metrics display in session detail view (execution time, balance variance, duplicate rate, FP rate)
- `pipeline_metrics` table for historical tracking

### Exporter Improvements (Requirement 15)

- `export_media_manifest` table for tracking staged files
- `_prepare_staged_media_path()` checks manifest before copying
- Newly staged files recorded in manifest for future reuse
- Export JSON report includes `reused_files` and `copied_files` counts

### Database Schema Changes

New tables: `asset_similarities`, `identities`, `identity_links`, `identity_dismissals`, `pipeline_metrics`, `export_media_manifest`

New columns: `asset_quality.face_sharpness_score`, `asset_quality.perceptual_hash`, `face_clusters.is_vip`, `assets.media_type`, `assets.video_duration_seconds`

### Dependencies Added

- `streamlit-sortables>=0.3.0` — drag-to-reorder in export preview
- `imagehash>=4.3.1` — (optional, pHash implemented natively via cv2.dct)
