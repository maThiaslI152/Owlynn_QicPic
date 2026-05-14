# Project Overview

## Goal

Owlynn_QicPic streamlines photo selection after camps and events where **multiple cameras** capture **many people** over several days. The core problem: you end up with thousands of photos and need to quickly produce a balanced, high-quality selection for a video or slideshow — without over-representing any single person and without including blurry or poorly-composed shots.

**The app solves three problems:**

1. **Volume** — Thousands of photos from multiple cameras need to be deduplicated and organized
2. **Balance** — The final selection should represent everyone fairly, not just the most-photographed person
3. **Quality** — Only sharp, well-composed photos should make the cut

## How It Works

```
Import photos → Detect faces → Cluster by identity → Score quality
    → Suggest best N per person → User reviews/adjusts → Export to NLE
```

1. **Index** — Scan all camera dumps, deduplicate by content hash, group into sessions (days/locations)
2. **Identify** — Detect faces and cluster them by person so the app knows who appears in each photo
3. **Balance** — Pick the top N photos per person/cluster, ensuring no one dominates the final set
4. **Quality gate** — Rank by sharpness and composition; only suggest technically good shots
5. **Export** — Generate an NLE timeline (FCPXML) ready for DaVinci Resolve or Premiere Pro

## Philosophy

- **Database-first**: Original files are never moved, renamed, or modified. All state lives in SQLite.
- **Local-first**: No cloud services. All processing happens on your machine.
- **Non-destructive**: The catalog is a metadata overlay. Deleting a session removes database rows, not files.
- **Multi-camera friendly**: Handles mixed sources (DSLRs, phones, messaging app exports) with different EXIF quality.

## Target User

Camp/event organizers and video editors who:
- Collect photos from 5–20+ cameras after an event
- Need to produce a slideshow or recap video with balanced people representation
- Want to avoid manually sorting through thousands of near-identical shots
- Need the final selection in an NLE-ready format

## Tech Stack

| Layer | Technology |
|-------|-----------|
| UI | Streamlit |
| Database | SQLite (WAL mode) |
| Vector Store | ChromaDB (persistent) |
| Face Detection | InsightFace (buffalo_l model) |
| Image Processing | OpenCV, Pillow, pillow-heif |
| ML Runtime | ONNX Runtime (CoreML on macOS, CPU in containers) |
| Clustering | scikit-learn DBSCAN |
| Timezone | timezonefinder + zoneinfo |
| Container | Podman / podman-compose |
| Export Format | FCPXML 1.10 |
