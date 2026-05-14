# Requirements Document

## Introduction

This document specifies the comprehensive improvement plan for Owlynn_QicPic, a photo selection tool for multi-camera events. The improvements span four phases: Core Quality (immediate), Workflow Polish (short-term), Advanced Features (medium-term), and Scale & Polish (long-term). The goal is to reduce time-from-import-to-export from ~15 minutes to under 3 minutes for 500 photos, achieve less than 20% person balance variance, reduce quality false positives below 2%, and reduce near-duplicate rate below 3%.

## Glossary

- **Quality_Scorer**: The module responsible for computing aesthetic, blur, and face-sharpness scores for each asset
- **Aesthetic_Model**: An ONNX-based neural network (NIMA or MUSIQ) that predicts perceptual image quality on a 1–10 scale
- **Face_Sharpness_Scorer**: A component that evaluates sharpness specifically within detected face bounding box regions
- **Balance_Algorithm**: The module that distributes photo picks across face clusters according to a target total and balance strategy
- **Duplicate_Detector**: The module that identifies near-duplicate photos using perceptual hashing and temporal proximity
- **Perceptual_Hash**: A 64-bit hash (pHash) computed from the DCT of a downscaled grayscale image, where similar images produce similar hashes
- **Pipeline_Orchestrator**: The component that chains Index, Faces, Quality, and Quick-Pick steps into a single automated run
- **Gallery_View**: The Streamlit UI component that displays session photos with pagination, filtering, and lazy-loading
- **Export_Previewer**: The UI component that shows picked photos in timeline order with duration markers before final export
- **Identity_Registry**: A persistent store mapping face cluster embeddings to confirmed person identities across sessions
- **Balance_Strategy**: A configurable mode (Equal, Proportional, Highlight, or Activity) that determines how picks are distributed across clusters
- **Video_Indexer**: The module that indexes video files (MP4, MOV) and extracts keyframes for face detection and quality scoring
- **Parallel_Processor**: The module that distributes hashing, face detection, and quality scoring across multiple processes or GPU batches
- **CLI_Runner**: A command-line interface that executes the full pipeline without the Streamlit UI
- **Multi_Event_Dashboard**: A UI view that compares balance and identity data across multiple sessions/events
- **Asset_Similarities_Table**: A database table storing perceptual hash similarity links between assets within temporal groups
- **Time_Window**: A grouping of assets captured within ±5 seconds of each other, used for near-duplicate detection
- **Diversity_Bonus**: A penalty applied to candidate picks that are visually too similar to already-selected picks, measured by embedding distance
- **Target_Total**: A user-specified parameter indicating the desired total number of photos in the final selection
- **Keyframe**: A representative still frame extracted from a video clip at scene-change boundaries or fixed intervals

## Requirements

### Requirement 1: ONNX Aesthetic Model Integration

**User Story:** As a video editor, I want photo quality scored by a trained neural network, so that the quality rankings correlate with actual perceptual image quality rather than simple contrast heuristics.

#### Acceptance Criteria

1. WHEN a session's quality pipeline is executed, THE Quality_Scorer SHALL compute an aesthetic score using an ONNX-based Aesthetic_Model (NIMA or MUSIQ) for each asset
2. THE Quality_Scorer SHALL normalize the Aesthetic_Model output to a 0.0–1.0 range before combining it with other score components
3. IF the Aesthetic_Model ONNX file is not available at the configured path, THEN THE Quality_Scorer SHALL return a descriptive error message identifying the missing model file
4. IF an asset image cannot be decoded, THEN THE Quality_Scorer SHALL skip that asset, log the file path and error, and continue processing remaining assets

### Requirement 2: Face-Sharpness Scoring

**User Story:** As a camp organizer, I want face regions evaluated for sharpness independently from the overall image, so that photos where faces are blurry are penalized even if the background is sharp.

#### Acceptance Criteria

1. WHEN a face bounding box is available for an asset, THE Face_Sharpness_Scorer SHALL compute a Laplacian variance score on the cropped face region
2. THE Face_Sharpness_Scorer SHALL normalize the face sharpness score to a 0.0–1.0 range using the configured blur threshold
3. IF no face bounding box exists for an asset, THEN THE Face_Sharpness_Scorer SHALL fall back to the whole-image blur score as the face sharpness component
4. THE Quality_Scorer SHALL combine scores using the formula: overall = 0.4 × aesthetic_model + 0.3 × face_sharpness + 0.3 × blur_norm

### Requirement 3: Target-Based Balance Distribution

**User Story:** As a video editor, I want to specify a total number of photos for the final selection, so that the tool distributes picks proportionally across all identified people to fill that target.

#### Acceptance Criteria

1. WHEN a target_total parameter is provided, THE Balance_Algorithm SHALL distribute picks across face clusters proportionally to each cluster's asset count
2. THE Balance_Algorithm SHALL ensure every cluster with at least one asset receives a minimum of one pick when target_total is greater than or equal to the number of clusters
3. WHEN the target_total exceeds the total number of available assets, THE Balance_Algorithm SHALL select all available assets and report that the target could not be fully met
4. THE Balance_Algorithm SHALL round fractional allocations using largest-remainder method so that the sum of per-cluster allocations equals target_total exactly

### Requirement 4: Temporal Spread Constraint

**User Story:** As a video editor, I want picks from the same person spread across the event timeline, so that the final selection does not contain five photos from the same minute.

#### Acceptance Criteria

1. WHEN selecting multiple picks from the same cluster, THE Balance_Algorithm SHALL enforce a minimum time gap (configurable, default 60 seconds) between consecutive picks
2. IF enforcing the minimum time gap would prevent filling a cluster's allocation, THEN THE Balance_Algorithm SHALL select the best remaining candidates regardless of time gap and log a warning
3. THE Balance_Algorithm SHALL apply a Diversity_Bonus that penalizes candidate assets whose face embedding distance to already-selected picks from the same cluster is below a configurable threshold

### Requirement 5: Near-Duplicate Detection

**User Story:** As a camp organizer, I want near-identical shots from multiple cameras automatically detected and deduplicated, so that the final selection contains at most one version of each moment.

#### Acceptance Criteria

1. WHEN quality scoring completes for a session, THE Duplicate_Detector SHALL compute a 64-bit Perceptual_Hash for each asset
2. THE Duplicate_Detector SHALL group assets into Time_Windows of ±5 seconds based on captured_at timestamps
3. WITHIN each Time_Window, THE Duplicate_Detector SHALL identify pairs of assets whose Perceptual_Hash Hamming distance is below a configurable threshold (default: 10 bits)
4. THE Duplicate_Detector SHALL store identified similarity pairs in the Asset_Similarities_Table with the Hamming distance value
5. WHEN generating quick-pick suggestions, THE Balance_Algorithm SHALL select only the highest-quality asset from each near-duplicate group
6. THE Duplicate_Detector SHALL achieve a near-duplicate rate below 3% in the final selection for sessions with multi-camera coverage

### Requirement 6: One-Click Pipeline

**User Story:** As a camp organizer, I want a single button that runs the entire pipeline from indexing to quick-pick, so that I do not need to manually trigger four separate steps.

#### Acceptance Criteria

1. WHEN the user clicks "Run Full Pipeline", THE Pipeline_Orchestrator SHALL execute Index, Faces, Quality, and Quick-Pick steps in sequence
2. THE Pipeline_Orchestrator SHALL display a unified progress bar showing the current step name and overall completion percentage
3. WHEN a step has already been completed for the current session (assets already indexed, faces already detected, quality already scored), THE Pipeline_Orchestrator SHALL skip that step and advance to the next
4. IF any step fails, THEN THE Pipeline_Orchestrator SHALL stop execution, display the error with the failed step name, and preserve results from previously completed steps

### Requirement 7: Gallery Pagination

**User Story:** As a user reviewing photos, I want the gallery to load photos in pages of 50, so that sessions with hundreds of photos do not crash the browser.

#### Acceptance Criteria

1. THE Gallery_View SHALL display a maximum of 50 photos per page with navigation controls to move between pages
2. THE Gallery_View SHALL provide filter controls for: face cluster, quality score range (min/max slider), and pick state (all, suggested, picked, unpicked)
3. THE Gallery_View SHALL lazy-load thumbnail images so that only visible thumbnails are fetched from disk
4. WHEN filters are applied, THE Gallery_View SHALL reset to page 1 and display the filtered count

### Requirement 8: Export Preview

**User Story:** As a video editor, I want to preview the picked photos in timeline order before exporting, so that I can verify the sequence and reorder if needed.

#### Acceptance Criteria

1. THE Export_Previewer SHALL display all picked photos in captured_at chronological order with duration markers showing each photo's display time in the timeline
2. THE Export_Previewer SHALL allow drag-to-reorder of photos, persisting the custom order for the subsequent export
3. THE Export_Previewer SHALL display a per-person count summary showing how many picks each identified person received
4. WHEN the user confirms the preview, THE Export_Previewer SHALL pass the final ordered list to the exporter

### Requirement 9: Cross-Session Identity

**User Story:** As a camp organizer running multiple sessions over several days, I want the same person recognized across sessions, so that balance tracking works across the entire event.

#### Acceptance Criteria

1. WHEN a new face cluster is created, THE Identity_Registry SHALL query ChromaDB for existing identity embeddings with cosine distance below a configurable threshold (default: 0.40)
2. WHEN a match is found, THE Identity_Registry SHALL auto-suggest a merge to the user, displaying both cluster thumbnails and the similarity score
3. WHEN the user confirms a merge, THE Identity_Registry SHALL persist the identity link and update all references in the face_clusters table
4. THE Identity_Registry SHALL maintain a persistent registry of confirmed identities that survives session deletion and re-indexing

### Requirement 10: Configurable Balance Strategy

**User Story:** As a video editor, I want to choose between different balance modes depending on the event type, so that I can prioritize equal representation, proportional coverage, or highlight specific people.

#### Acceptance Criteria

1. THE Balance_Algorithm SHALL support four modes: Equal, Proportional, Highlight, and Activity
2. WHEN Equal mode is selected, THE Balance_Algorithm SHALL allocate the same number of picks to each cluster regardless of cluster size
3. WHEN Proportional mode is selected, THE Balance_Algorithm SHALL allocate picks proportionally to each cluster's asset count
4. WHEN Highlight mode is selected, THE Balance_Algorithm SHALL allocate additional picks to user-designated VIP clusters (configurable multiplier, default 2×)
5. WHEN Activity mode is selected, THE Balance_Algorithm SHALL weight allocation by the variety of distinct time periods and locations represented in each cluster

### Requirement 11: Video Clip Support

**User Story:** As a video editor, I want video clips from the event indexed alongside photos, so that the final FCPXML timeline includes both stills and video with correct durations.

#### Acceptance Criteria

1. THE Video_Indexer SHALL index MP4 and MOV files during the indexing step, extracting duration, resolution, and capture timestamp metadata
2. THE Video_Indexer SHALL extract keyframes at scene-change boundaries (or at fixed 2-second intervals if scene detection is unavailable) for face detection and quality scoring
3. WHEN a video clip is selected as a pick, THE Exporter SHALL include the clip in the FCPXML timeline with its actual duration rather than the still-image duration
4. THE Video_Indexer SHALL store video assets in the existing assets table with a media_type column distinguishing photos from videos
5. IF a video file is corrupt or unreadable, THEN THE Video_Indexer SHALL skip that file, log the error with the file path, and continue processing

### Requirement 12: Parallel Processing

**User Story:** As a user processing large sessions, I want hashing and face detection to run in parallel across CPU cores and GPU batches, so that the pipeline completes faster on Apple Silicon hardware.

#### Acceptance Criteria

1. THE Parallel_Processor SHALL distribute file hashing across multiple processes (default: number of CPU cores minus one)
2. THE Parallel_Processor SHALL batch face detection inputs for GPU processing on Apple Silicon using CoreML batched inference
3. THE Parallel_Processor SHALL report progress to the UI via a callback mechanism compatible with the existing FaceProgressCallback interface
4. WHILE parallel processing is active, THE Parallel_Processor SHALL ensure SQLite writes are serialized to prevent database corruption
5. THE Parallel_Processor SHALL support background execution with system notifications on completion or failure

### Requirement 13: CLI-Only Mode

**User Story:** As a power user, I want to run the full pipeline from the command line without launching Streamlit, so that I can automate photo selection in scripts and CI workflows.

#### Acceptance Criteria

1. THE CLI_Runner SHALL accept the command format: `qicpic run <source_dir> --target <N> --balance <mode> --export <format>`
2. THE CLI_Runner SHALL execute the full pipeline (index, faces, quality, duplicate detection, quick-pick, export) in sequence
3. THE CLI_Runner SHALL output progress to stdout with machine-parseable status lines (one JSON object per completed step)
4. IF a required argument is missing, THEN THE CLI_Runner SHALL display usage help and exit with a non-zero status code
5. THE CLI_Runner SHALL support all balance modes (equal, proportional, highlight, activity) via the --balance flag
6. THE CLI_Runner SHALL support export formats: fcpxml, json, and csv via the --export flag

### Requirement 14: Multi-Event Dashboard

**User Story:** As a camp organizer managing multiple events over a year, I want a dashboard comparing balance and identity data across events, so that I can track representation over time and generate year-in-review compilations.

#### Acceptance Criteria

1. THE Multi_Event_Dashboard SHALL display a comparison view showing person balance variance across selected sessions
2. THE Multi_Event_Dashboard SHALL track which identified people appear across multiple sessions using the Identity_Registry
3. THE Multi_Event_Dashboard SHALL support generating a year-in-review compilation by selecting representative picks from each session for each identified person
4. WHEN a compilation is generated, THE Multi_Event_Dashboard SHALL export the combined selection as a single FCPXML timeline ordered chronologically across sessions

### Requirement 15: Exporter Media Reuse

**User Story:** As a user re-exporting sessions, I want previously staged media files reused rather than copied again, so that exports are fast and do not waste disk space.

#### Acceptance Criteria

1. WHEN exporting a session, THE Exporter SHALL check if a staged media file already exists for each asset (by content hash match) before copying
2. IF a valid staged file exists for an asset, THEN THE Exporter SHALL reuse the existing file path in the FCPXML without copying again
3. THE Exporter SHALL report the number of reused files versus newly copied files in the export summary

### Requirement 16: Cascade Integrity on Re-Index

**User Story:** As a user re-indexing photos after adding new files, I want face clusters and quality data to remain valid, so that I do not need to re-run the entire face pipeline after every re-index.

#### Acceptance Criteria

1. WHEN sessions are reassigned during re-indexing, THE Indexer SHALL update face_clusters.session_id references to match the new session assignments
2. WHEN an asset is removed during re-indexing (no longer found on disk), THE Indexer SHALL cascade-delete associated rows in faces, asset_quality, and quick_picks tables
3. THE Indexer SHALL preserve face cluster display_name values across re-indexing operations

### Requirement 17: Corrupt Image Handling

**User Story:** As a user with mixed-quality photo dumps, I want corrupt or truncated images handled gracefully throughout the pipeline, so that one bad file does not halt processing.

#### Acceptance Criteria

1. IF cv2.imread returns None for an asset, THEN THE Quality_Scorer SHALL record a score of 0.0 for that asset and log the file path as unreadable
2. IF InsightFace raises an exception during face detection for an asset, THEN THE Face_Pipeline SHALL log the asset file path and error message, skip that asset, and continue processing
3. THE Pipeline_Orchestrator SHALL include a count of skipped/failed assets in the pipeline completion summary

### Requirement 18: ChromaDB Cleanup on Session Delete

**User Story:** As a user deleting sessions, I want the vector store cleaned up alongside SQLite data, so that orphaned embeddings do not accumulate and cause incorrect cross-session matches.

#### Acceptance Criteria

1. WHEN a session is deleted, THE System SHALL call delete_session_embeddings for that session's ID to remove all associated vectors from ChromaDB
2. THE System SHALL execute ChromaDB cleanup within the same logical operation as the SQLite session deletion
3. IF ChromaDB cleanup fails, THEN THE System SHALL log the error and still complete the SQLite deletion, marking the session as having orphaned embeddings

### Requirement 19: File Path Staleness Resolution

**User Story:** As a user who reorganizes photo folders, I want the system to detect and update stale file paths, so that exports do not fail due to moved files.

#### Acceptance Criteria

1. WHEN re-indexing discovers a known file hash at a new path, THE Indexer SHALL update assets.file_path to the current valid path
2. BEFORE export, THE Exporter SHALL verify each asset's file_path exists and report any missing files prominently to the user (not just as a silent skip count)
3. THE Exporter SHALL suggest re-indexing when more than 10% of picked assets have missing file paths

### Requirement 20: Session Gap Timezone Handling

**User Story:** As a user photographing across timezone boundaries, I want session assignment to handle timezone transitions correctly, so that a continuous trip is not incorrectly split at border crossings.

#### Acceptance Criteria

1. WHEN computing time gaps between consecutive assets, THE Indexer SHALL use UTC-normalized timestamps exclusively for gap calculation
2. WHEN GPS coordinates indicate a timezone change between consecutive assets, THE Indexer SHALL apply a timezone-transition tolerance (configurable, default: additional 2 hours added to the gap threshold) before splitting sessions
3. THE Indexer SHALL log timezone transitions detected during session assignment for debugging purposes

### Requirement 21: Success Metrics Validation

**User Story:** As a project maintainer, I want measurable success criteria tracked, so that improvements can be validated against baseline performance.

#### Acceptance Criteria

1. THE System SHALL log pipeline execution time from first index operation to export completion for each session
2. THE System SHALL compute and report person balance variance (standard deviation of per-cluster pick counts divided by mean) after each quick-pick generation
3. THE System SHALL track quality false positive rate by recording user overrides (manual unpick of suggested photos) as a proxy metric
4. THE System SHALL report the near-duplicate rate (count of near-duplicate pairs in final picks divided by total picks) after each quick-pick generation
