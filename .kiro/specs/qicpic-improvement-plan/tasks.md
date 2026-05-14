# Tasks

## Phase 1: Core Quality

- [x] 1. Set up quality scoring infrastructure
  - [x] 1.1. Add `aesthetic_model_path` to config.yaml and update `load_config()` to read it @requirements(1) @design(Quality Scorer)
  - [x] 1.2. Create `AestheticModel` class in `core/quality.py` that loads ONNX model with configured providers and exposes `predict_normalized()` method @requirements(1) @design(Quality Scorer)
  - [x] 1.3. Add `face_sharpness_score` column to `asset_quality` table via schema migration in `init_db()` @requirements(2) @design(Modified Tables)
  - [x] 1.4. Implement `_face_sharpness_score()` function that computes Laplacian variance on cropped face bbox region with fallback to whole-image blur @requirements(2) @design(Quality Scorer)
  - [x] 1.5. Refactor `run_quality_pipeline()` to use new formula: `0.4 * aesthetic + 0.3 * face_sharpness + 0.3 * blur_norm`, record 0.0 for unreadable images with logging @requirements(1,2,17) @design(Quality Scorer)
  - [x] 1.6. Write unit tests for `AestheticModel`, `_face_sharpness_score()`, and updated `run_quality_pipeline()` @requirements(1,2)

- [x] 2. Implement near-duplicate detection
  - [x] 2.1. Create `asset_similarities` table schema in `init_db()` and add `perceptual_hash` column to `asset_quality` @requirements(5) @design(New Tables)
  - [x] 2.2. Implement `compute_perceptual_hash()` and `hamming_distance()` in new `core/duplicate.py` @requirements(5) @design(Duplicate Detector)
  - [x] 2.3. Implement `detect_near_duplicates()` with time-window grouping and pair storage @requirements(5) @design(Duplicate Detector)
  - [x] 2.4. Implement `get_duplicate_groups()` using transitive closure on similarity pairs @requirements(5) @design(Duplicate Detector)
  - [x] 2.5. Write unit tests for perceptual hash computation, hamming distance, time-window grouping, and duplicate group formation @requirements(5)

- [x] 3. Implement target-based balance algorithm
  - [x] 3.1. Create `core/balance.py` with `BalanceStrategy` enum and `compute_cluster_allocations()` using largest-remainder method @requirements(3,10) @design(Balance Algorithm)
  - [x] 3.2. Implement `select_picks_for_cluster()` with temporal spread constraint (min_time_gap) and diversity bonus penalty @requirements(4) @design(Balance Algorithm)
  - [x] 3.3. Implement `generate_balanced_suggestions()` as main entry point integrating allocations, temporal spread, diversity, and duplicate group exclusion @requirements(3,4,5,10) @design(Balance Algorithm)
  - [x] 3.4. Add `is_vip` column to `face_clusters` table and implement Highlight mode allocation logic @requirements(10) @design(Balance Algorithm)
  - [x] 3.5. Implement Activity mode allocation using distinct time periods and GPS locations per cluster @requirements(10) @design(Balance Algorithm)
  - [x] 3.6. Add balance config section to `config.yaml` (target_total, balance_strategy, min_time_gap_seconds, diversity_threshold, highlight_multiplier) @requirements(3,4,10) @design(Configuration)
  - [x] 3.7. Write unit tests for all balance strategies, allocation rounding, temporal spread, and edge cases @requirements(3,4,10)

## Phase 2: Workflow Polish

- [x] 4. Implement one-click pipeline orchestrator
  - [x] 4.1. Create `core/pipeline.py` with `PipelineStep` dataclass and `is_step_complete()` checks @requirements(6) @design(Pipeline Orchestrator)
  - [x] 4.2. Implement `run_full_pipeline()` that chains Index→Faces→Quality→Duplicates→Quick-Pick with skip logic and error handling @requirements(6,17) @design(Pipeline Orchestrator)
  - [x] 4.3. Add "Run Full Pipeline" button to `app.py` with unified progress bar using `st.progress()` and step status display @requirements(6) @design(Pipeline Orchestrator)
  - [x] 4.4. Write unit tests for pipeline step completion detection and orchestration flow @requirements(6)

- [x] 5. Implement gallery pagination
  - [x] 5.1. Create paginated gallery query function with LIMIT/OFFSET and filter parameters (cluster, quality range, pick state) @requirements(7) @design(Gallery Pagination)
  - [x] 5.2. Replace current gallery rendering in `app.py` with paginated version using `st.session_state` for page tracking @requirements(7) @design(Gallery Pagination)
  - [x] 5.3. Add filter controls (cluster dropdown, quality slider, pick state selector) that reset to page 1 on change @requirements(7) @design(Gallery Pagination)

- [x] 6. Implement export preview
  - [x] 6.1. Add `streamlit-sortables` dependency and create export preview component showing picked photos in timeline order with duration markers @requirements(8) @design(Export Preview)
  - [x] 6.2. Implement per-person count summary display in export preview @requirements(8) @design(Export Preview)
  - [x] 6.3. Add drag-to-reorder support persisting custom order in session_state, pass to exporter on confirm @requirements(8) @design(Export Preview)
  - [x] 6.4. Modify `export_session_fcpxml()` to accept `custom_order` parameter overriding default captured_at sort @requirements(8) @design(Exporter Improvements)

## Phase 3: Advanced Features

- [x] 7. Implement cross-session identity
  - [x] 7.1. Create `identities`, `identity_links`, and `identity_dismissals` tables in `init_db()` @requirements(9) @design(New Tables)
  - [x] 7.2. Create `core/identity.py` with `find_identity_matches()` querying ChromaDB for cross-session matches @requirements(9) @design(Cross-Session Identity)
  - [x] 7.3. Implement `confirm_merge()` and `dismiss_merge()` functions for identity management @requirements(9) @design(Cross-Session Identity)
  - [x] 7.4. Add identity merge suggestion UI in `app.py` showing thumbnails and similarity scores after face pipeline @requirements(9) @design(Cross-Session Identity)
  - [x] 7.5. Write unit tests for identity matching, merge confirmation, and dismissal logic @requirements(9)

- [x] 8. Implement configurable balance strategy UI
  - [x] 8.1. Add balance strategy selector (Equal/Proportional/Highlight/Activity) and target_total input to Streamlit UI @requirements(10) @design(Balance Algorithm)
  - [x] 8.2. Add VIP cluster designation toggle in cluster management UI @requirements(10) @design(Balance Algorithm)
  - [x] 8.3. Wire UI controls to `generate_balanced_suggestions()` replacing old `generate_quick_pick_suggestions()` call @requirements(10) @design(Balance Algorithm)

- [x] 9. Implement video clip support
  - [x] 9.1. Add `media_type` and `video_duration_seconds` columns to assets table, add .mp4/.mov to allowed_extensions @requirements(11) @design(Modified Tables)
  - [x] 9.2. Create `core/video_indexer.py` with `extract_video_metadata()` using ffprobe/cv2 and `extract_keyframes()` @requirements(11) @design(Indexer Improvements)
  - [x] 9.3. Integrate video indexing into `run_indexing()` flow, storing video assets with media_type='video' @requirements(11) @design(Indexer Improvements)
  - [x] 9.4. Modify exporter to handle video clips with actual duration in FCPXML timeline @requirements(11) @design(Exporter Improvements)
  - [x] 9.5. Write unit tests for video metadata extraction, keyframe extraction, and FCPXML video clip generation @requirements(11)

## Phase 4: Scale & Polish

- [x] 10. Implement parallel processing
  - [x] 10.1. Create `core/parallel.py` with `parallel_hash_files()` using ProcessPoolExecutor @requirements(12) @design(Parallel Processing)
  - [x] 10.2. Implement `batched_face_detection()` with configurable batch size and CoreML fallback @requirements(12) @design(Parallel Processing)
  - [x] 10.3. Integrate parallel hashing into indexer and batched detection into face pipeline with progress callbacks @requirements(12) @design(Parallel Processing)
  - [x] 10.4. Add macOS system notification on pipeline completion/failure @requirements(12) @design(Parallel Processing)
  - [x] 10.5. Write unit tests for parallel hashing correctness and batched detection output consistency @requirements(12)

- [x] 11. Implement CLI-only mode
  - [x] 11.1. Create `cli.py` with argparse-based command structure: `qicpic run <source_dir> --target --balance --export` @requirements(13) @design(CLI Runner)
  - [x] 11.2. Implement full pipeline execution in CLI with JSON progress output to stdout @requirements(13) @design(CLI Runner)
  - [x] 11.3. Add JSON and CSV export format support alongside existing FCPXML @requirements(13) @design(CLI Runner)
  - [x] 11.4. Add entry point to setup/packaging so `qicpic` command is available @requirements(13) @design(CLI Runner)
  - [x] 11.5. Write integration tests for CLI argument parsing, pipeline execution, and output formats @requirements(13)

- [x] 12. Implement multi-event dashboard
  - [x] 12.1. Create multi-session selector and balance variance comparison view in `app.py` @requirements(14) @design(Multi-Event Dashboard)
  - [x] 12.2. Implement person-by-session presence matrix using Identity_Registry data @requirements(14) @design(Multi-Event Dashboard)
  - [x] 12.3. Implement year-in-review compilation generator selecting best pick per person per session @requirements(14) @design(Multi-Event Dashboard)
  - [x] 12.4. Add cross-session FCPXML export for compilations @requirements(14) @design(Multi-Event Dashboard)

## Bug Fixes & Integrity

- [x] 13. Fix cascade integrity and data cleanup issues
  - [x] 13.1. Modify `assign_sessions()` to update `face_clusters.session_id` references and preserve `display_name` values @requirements(16) @design(Indexer Improvements)
  - [x] 13.2. Add cascade-delete logic for removed assets (clean faces, asset_quality, quick_picks rows) @requirements(16) @design(Indexer Improvements)
  - [x] 13.3. Modify `upsert_asset()` to update `file_path` when known hash found at new location @requirements(19) @design(Indexer Improvements)
  - [x] 13.4. Add pre-export path validation with prominent missing-file warning and re-index suggestion @requirements(19) @design(Exporter Improvements)
  - [x] 13.5. Integrate `delete_session_embeddings()` into `delete_session_from_catalog()` with error handling @requirements(18) @design(ChromaDB Cleanup)
  - [x] 13.6. Add timezone-transition tolerance to `assign_sessions()` using GPS + timezonefinder @requirements(20) @design(Indexer Improvements)
  - [x] 13.7. Improve corrupt image handling in face pipeline: log file path on InsightFace exceptions @requirements(17) @design(Pipeline Orchestrator)
  - [x] 13.8. Write unit tests for cascade integrity, path update, ChromaDB cleanup, and timezone handling @requirements(16,17,18,19,20)

## Metrics & Observability

- [x] 14. Implement success metrics tracking
  - [x] 14.1. Create `pipeline_metrics` table and `core/metrics.py` with `record_metric()`, `compute_balance_variance()`, `compute_duplicate_rate()` @requirements(21) @design(Metrics Tracking)
  - [x] 14.2. Integrate metric recording into pipeline orchestrator (execution time, balance variance, duplicate rate) @requirements(21) @design(Metrics Tracking)
  - [x] 14.3. Track quality false positive rate via user override counting (unpick of suggested photos) @requirements(21) @design(Metrics Tracking)
  - [x] 14.4. Add metrics display to session detail view in UI @requirements(21) @design(Metrics Tracking)

## Exporter Improvements

- [x] 15. Implement exporter media reuse
  - [x] 15.1. Create `export_media_manifest` table in `init_db()` @requirements(15) @design(New Tables)
  - [x] 15.2. Modify `_prepare_staged_media_path()` to check manifest for existing staged file by content hash before copying @requirements(15) @design(Exporter Improvements)
  - [x] 15.3. Record newly staged files in manifest and report reused vs copied counts in export JSON @requirements(15) @design(Exporter Improvements)
  - [x] 15.4. Write unit tests for media reuse logic and manifest management @requirements(15)
