# Improvement Plan

Prioritized by impact on the core goal: **balanced, high-quality photo selection from multi-camera events**.

---

## Phase 1: Core Quality (Immediate)

### 1.1 Better Quality Scoring Model
**Problem:** Current aesthetic score is a naive heuristic (contrast + brightness). It doesn't correlate well with actual photo quality.

**Plan:**
- Replace `_aesthetic_proxy_score()` with a lightweight ONNX aesthetic model (e.g., NIMA or MUSIQ)
- Keep blur detection (Laplacian variance) as a separate disqualifier
- Add face-sharpness check: score the face region specifically, not just the whole image
- New formula: `overall = 0.4 * aesthetic_model + 0.3 * face_sharpness + 0.3 * blur_norm`

**Effort:** Medium | **Impact:** High

---

### 1.2 Smarter Balance Algorithm
**Problem:** Current quick-pick just takes top N per cluster. It doesn't consider:
- Total output target (e.g., "I want 50 photos total")
- Proportional representation (cluster with 200 photos vs cluster with 10)
- Temporal spread (avoid 5 picks from the same minute)

**Plan:**
- Add `target_total` parameter: user sets desired output count
- Distribute picks proportionally across clusters (weighted by cluster size or equal)
- Add minimum time gap between picks from same cluster (avoid burst duplicates)
- Add diversity bonus: penalize picks that are visually too similar (embedding distance)

**Effort:** Medium | **Impact:** High

---

### 1.3 Near-Duplicate Detection
**Problem:** Multiple cameras capture the same moment. Current dedup is content-hash only (exact match). Similar-but-not-identical shots pass through.

**Plan:**
- After quality scoring, compute perceptual hash (pHash) for each asset
- Group assets within small time windows (±5 seconds)
- Within each time group, keep only the highest-quality shot
- Store similarity links in a new `asset_similarities` table

**Effort:** Medium | **Impact:** High

---

## Phase 2: Workflow Polish (Short-term)

### 2.1 One-Click Pipeline
**Problem:** User must click 4 buttons in sequence (Index → Faces → Quality → Quick-Pick).

**Plan:**
- Add "Run Full Pipeline" button that chains all steps
- Show unified progress bar across all stages
- Skip already-completed steps (incremental mode)

**Effort:** Low | **Impact:** Medium

---

### 2.2 Gallery Pagination
**Problem:** Sessions with 500+ photos crash the browser tab.

**Plan:**
- Add pagination (50 photos per page) in gallery view
- Add filter controls: by cluster, by quality range, by pick state
- Lazy-load thumbnails

**Effort:** Low | **Impact:** Medium

---

### 2.3 Export Preview
**Problem:** User can't see what the final video will look like before exporting.

**Plan:**
- Show picked photos in timeline order with duration markers
- Allow drag-to-reorder before export
- Show per-person count summary ("Person A: 8 photos, Person B: 5 photos")

**Effort:** Medium | **Impact:** Medium

---

## Phase 3: Advanced Features (Medium-term)

### 3.1 Cross-Session Identity
**Problem:** Same person appears in multiple sessions but gets different cluster IDs.

**Plan:**
- Use ChromaDB similarity search to match clusters across sessions
- Build persistent identity registry with user-confirmed merges
- Auto-suggest merges when embedding distance < threshold

**Effort:** High | **Impact:** Medium

---

### 3.2 Configurable Balance Strategy
**Problem:** Different events need different balance rules.

**Plan:**
- "Equal" mode: same number of picks per person regardless of photo count
- "Proportional" mode: more picks for people who appear more
- "Highlight" mode: user marks VIPs who get more representation
- "Activity" mode: weight by variety of activities/locations per person

**Effort:** Medium | **Impact:** Medium

---

### 3.3 Video Clip Support
**Problem:** Events also produce video clips that should be in the final timeline.

**Plan:**
- Index video files (MP4, MOV) alongside photos
- Extract keyframes for face detection and quality scoring
- Include video clips in FCPXML with proper duration (not still-image duration)

**Effort:** High | **Impact:** Medium

---

## Phase 4: Scale & Polish (Long-term)

### 4.1 Parallel Processing
- Multi-process file hashing
- Batch face detection (GPU batching on Apple Silicon)
- Background pipeline execution with progress notifications

### 4.2 CLI-Only Mode
```bash
qicpic run /photos --target 60 --balance equal --export fcpxml
```

### 4.3 Multi-Event Dashboard
- Compare balance across events
- Track which people appear across multiple camps
- Generate year-in-review compilations

---

## Success Metrics

| Metric | Current | Target |
|--------|---------|--------|
| Time from import to export (500 photos) | ~15 min manual | < 3 min |
| Person balance variance | Uncontrolled | < 20% deviation from target |
| Quality false positives (blurry in final) | ~10% | < 2% |
| Near-duplicate rate in final selection | ~15% | < 3% |
