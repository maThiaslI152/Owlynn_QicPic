# Debug Plan

Bugs ordered by severity relative to the core workflow (import → faces → balance → export).

---

## Critical — Blocks Core Workflow

### BUG-01: Face clusters orphaned after re-indexing

**Symptom:** After re-indexing, face clusters show "no clusters" even though face rows exist in the database.

**Root Cause:** `assign_sessions()` deletes all session rows and recreates them with new IDs. `face_clusters.session_id` still points to old session IDs.

**Fix Plan:**
1. Before rebuilding sessions, store a mapping of `asset_id → old_session_id`
2. After rebuilding, update `face_clusters.session_id` to match the new session each asset belongs to
3. Alternative: don't delete/recreate sessions — use stable session IDs and only reassign assets

**Files:** `core/indexer.py` → `assign_sessions()`

**Test:** Re-index after running face pipeline → clusters should still appear in UI.

---

### BUG-02: Stale file_path breaks exports

**Symptom:** Export skips photos with "missing file" because `assets.file_path` points to the original location after a file was moved.

**Root Cause:** Upsert intentionally preserves first-seen path. If the file moves, the stored path becomes stale.

**Fix Plan:**
1. On re-index, always update `file_path` to the current location (remove the CASE guard)
2. Add a "verify paths" step before export that checks all picked assets exist
3. In the UI, show a warning with the count of missing files and offer to re-scan

**Files:** `core/indexer.py` → `upsert_asset()`, `core/exporter.py`

**Test:** Move a file, re-index, export → should use new path.

---

### BUG-03: Session delete doesn't clean ChromaDB

**Symptom:** Deleting a session leaves orphaned embeddings in the vector store. Over time this wastes disk and could cause stale similarity matches.

**Root Cause:** `delete_session_from_catalog()` in `app.py` never calls `delete_session_embeddings()`.

**Fix Plan:**
1. Add `delete_session_embeddings(vector_store_dir, session_id)` call inside `delete_session_from_catalog()`
2. Pass `vector_store_dir` as parameter (currently hardcoded as `Path("database/vector_store")`)

**Files:** `app.py` → `delete_session_from_catalog()`

**Test:** Delete session → check ChromaDB collection no longer has entries for that session_id.

---

## High — Degrades Quality of Results

### BUG-04: Quick-pick doesn't account for temporal clustering

**Symptom:** All 3 suggested picks for a person come from the same 30-second burst (e.g., group photo moment). The final video has 3 nearly identical shots.

**Root Cause:** `generate_quick_pick_suggestions()` sorts by quality only, no time spread requirement.

**Fix Plan:**
1. After selecting top candidate, enforce minimum time gap (configurable, default 60s) before next pick from same cluster
2. Skip candidates within the gap window, take next-best instead

**Files:** `core/quick_pick.py` → `generate_quick_pick_suggestions()`

**Test:** Session with burst photos of same person → picks should be spread across different moments.

---

### BUG-05: Aesthetic scoring rewards noise over composition

**Symptom:** High-contrast noisy photos (e.g., night shots with grain) score higher than well-composed but lower-contrast photos.

**Root Cause:** `_aesthetic_proxy_score()` uses `gray.std()` as contrast metric. Noise inflates standard deviation.

**Fix Plan:**
1. Short-term: Apply Gaussian blur before computing contrast to suppress noise
2. Medium-term: Replace with ONNX aesthetic model (see Improvement Plan 1.1)

**Files:** `core/quality.py` → `_aesthetic_proxy_score()`

**Test:** Compare scores of noisy night photo vs clean daylight photo → daylight should win.

---

### BUG-06: Face pipeline silently skips corrupt images without logging

**Symptom:** Some photos are never processed but user doesn't know which ones or why.

**Root Cause:** `_load_image_bgr()` returns None for unreadable files, and the loop just `continue`s.

**Fix Plan:**
1. Collect skipped file paths in a list during the pipeline
2. Return `skipped_files` in the result dict
3. Show in UI: "X files could not be processed" with expandable list

**Files:** `core/face_id.py` → `run_face_pipeline()`

**Test:** Include a corrupt JPEG in test set → result should list it in skipped_files.

---

## Medium — UX Issues

### BUG-07: No progress feedback during quality scoring

**Symptom:** "Scoring photo quality..." spinner with no indication of progress for large sessions.

**Fix Plan:**
1. Add progress callback to `run_quality_pipeline()` (same pattern as face pipeline)
2. Report "Scoring image X of Y" with progress bar

**Files:** `core/quality.py`, `app.py`

---

### BUG-08: Gallery renders all thumbnails at once

**Symptom:** Browser tab becomes unresponsive with 500+ photos.

**Fix Plan:**
1. Add pagination (50 per page)
2. Use `st.columns` with lazy image loading
3. Add session-level thumbnail cache

**Files:** `app.py` → `_gallery_for()`

---

### BUG-09: Cluster rename lost on face pipeline re-run

**Symptom:** User names clusters ("Alice", "Bob"), then re-runs face pipeline → names are gone.

**Root Cause:** `run_face_pipeline()` does `DELETE FROM face_clusters WHERE session_id = ?` before recreating.

**Fix Plan:**
1. Before deleting, save `{label: display_name}` mapping
2. After recreating clusters, restore display_names by matching label
3. Alternative: match by embedding centroid similarity to preserve names even if cluster composition changes

**Files:** `core/face_id.py` → `run_face_pipeline()`

---

### BUG-10: Race condition with concurrent Streamlit sessions

**Symptom:** Two browser tabs running pipelines simultaneously could corrupt data.

**Fix Plan:**
1. Add file-based lock (`database/.pipeline.lock`) before any pipeline execution
2. Show "Pipeline already running" message if lock is held
3. SQLite WAL handles concurrent reads, but writes need serialization

**Files:** `app.py`, new `core/lock.py`

---

## Low — Edge Cases

### BUG-11: Timezone transition splits continuous trip

**Symptom:** Crossing a timezone border creates an artificial session split.

**Fix Plan:** Compare UTC timestamps directly (already done), but also check if GPS shows continuous movement. If distance < threshold and direction is consistent, don't split.

---

### BUG-12: HEIC files not previewable in container mode

**Symptom:** Thumbnails show "Could not load image preview" for HEIC in Podman.

**Fix Plan:** Ensure `pillow-heif` is in `requirements-linux.txt` and `_register_heif_opener()` is called before thumbnail generation.

---

## Debug Priority Order

For the next development sprint, fix in this order:

1. **BUG-01** (clusters orphaned) — blocks repeat usage
2. **BUG-04** (temporal clustering) — directly hurts balance goal
3. **BUG-02** (stale paths) — blocks export
4. **BUG-03** (ChromaDB cleanup) — quick fix, prevents data rot
5. **BUG-09** (cluster names lost) — frustrating UX
6. **BUG-05** (noise scoring) — hurts quality selection
7. **BUG-06** (silent skips) — debugging blind spot
8. **BUG-07** (quality progress) — quick UX win
9. **BUG-08** (gallery perf) — needed for large events
10. **BUG-10** (race condition) — edge case but data safety
