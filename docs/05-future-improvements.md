# Future Improvements

## High Priority

### 1. Learned Aesthetic Quality Model
Replace the heuristic aesthetic proxy with a trained model (e.g., NIMA, MUSIQ, or a fine-tuned CLIP scorer). This would dramatically improve quick-pick accuracy.

**Approach:**
- Use ONNX-exported aesthetic model
- Score on Apple Silicon via CoreML for speed
- Keep the blur score as a separate signal (it's already useful)

---

### 2. Incremental Re-indexing
Currently, re-indexing rebuilds all sessions from scratch. Support incremental updates:
- Only process new/changed files (compare mtime + hash)
- Append new assets to existing sessions or create new sessions without destroying old ones
- Preserve face/quality/pick data across re-indexes

---

### 3. Cross-Session Face Search
Leverage the ChromaDB vector store for similarity queries:
- "Find all photos of this person across all sessions"
- Merge clusters across sessions for the same identity
- Build a persistent identity registry

---

### 4. Video Support
Extend indexing to video files:
- Extract keyframes at configurable intervals
- Include video clips in FCPXML timelines with proper duration
- Face detection on video keyframes

---

### 5. Map View
Add a geographic visualization:
- Plot session photos on a map using GPS coordinates
- Color-code by session or cluster
- Click-to-filter by location

---

## Medium Priority

### 6. Multi-Session Export
Export multiple sessions into a single FCPXML timeline with markers/chapters per session.

### 7. Export to Additional Formats
- Symlink sets (lightweight alternative to media copies)
- Lightroom catalog import
- Google Photos album structure
- Simple HTML gallery

### 8. Duplicate Detection UI
Surface the `asset_instances` data in the UI:
- Show which photos exist at multiple paths
- Offer to update the canonical path
- Flag potential accidental duplicates vs. intentional copies

### 9. Background Pipeline Execution
Run face/quality/quick-pick pipelines as background tasks:
- Queue system for long-running operations
- Notification when complete
- Don't block the UI during processing

### 10. Configurable Quick-Pick Strategy
Allow users to customize the pick algorithm:
- Weight face diversity vs. quality
- Minimum time spread between picks
- Exclude similar-looking consecutive shots (near-duplicate detection)

---

## Low Priority / Nice-to-Have

### 11. Multi-User Support
- User accounts with separate pick states
- Collaborative culling (multiple people pick from same session)

### 12. Plugin Architecture
- Custom scoring plugins (e.g., "prefer landscape orientation")
- Custom session splitting rules
- Export format plugins

### 13. CLI-Only Mode
Full pipeline execution without Streamlit:
```bash
qicpic index /photos --session-mode exif_first
qicpic faces --session 1
qicpic quality --session 1
qicpic pick --session 1 --max-per-cluster 5
qicpic export --session 1 --format fcpxml --picked-only
```

### 14. Undo/History
- Track state changes (picks, cluster renames) with timestamps
- Allow reverting to previous states

### 15. Smart Session Naming
Auto-generate session names from:
- GPS reverse geocoding (city/country)
- Date range
- Dominant face cluster (e.g., "Tokyo Trip — Day 2")

### 16. HEIF/RAW Metadata Extraction
Better support for:
- Apple ProRAW (.dng)
- Canon CR3, Sony ARW, Nikon NEF
- Extract lens, aperture, ISO for quality weighting

### 17. Performance Optimization
- Parallel file hashing (multiprocessing)
- Batch face detection (GPU batching)
- Lazy thumbnail generation and caching
- Pagination in gallery view
