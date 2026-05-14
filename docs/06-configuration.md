# Configuration Reference

All settings live in `config.yaml` at the project root.

## Database

```yaml
database:
  path: database/catalog.db
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `path` | string | `database/catalog.db` | Path to SQLite database file (created automatically) |

---

## Indexing

```yaml
indexing:
  session_mode: exif_first
  session_gap_hours_with_location: 6
  session_gap_hours_fallback: 3
  location_jump_km: 30
  hash_mode: full_sha256
  hash_chunk_bytes: 1048576
  allowed_extensions:
    - .jpg
    - .jpeg
    - .png
    - .heic
    - .tif
    - .tiff
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `session_mode` | string | `exif_first` | Session grouping strategy: `exif_first` or `folder_first` |
| `session_gap_hours_with_location` | float | `6` | Hours gap to split sessions when GPS data is available |
| `session_gap_hours_fallback` | float | `3` | Hours gap to split sessions when no GPS data |
| `location_jump_km` | float | `30` | Distance in km that triggers a new session |
| `hash_mode` | string | `full_sha256` | Hashing strategy: `full_sha256` (entire file) or `chunked_sha256` (first + last chunk) |
| `hash_chunk_bytes` | int | `1048576` | Chunk size for `chunked_sha256` mode (1 MB default) |
| `allowed_extensions` | list | see above | File extensions to include in scanning |

### Session Mode Details

**`exif_first`** (recommended for camera photos):
- Sorts all assets by UTC capture time
- Splits on time gap OR GPS distance jump
- Falls back to folder boundaries when timestamps are filesystem-based

**`folder_first`** (recommended for messaging-app photos):
- Primary sort by source folder, secondary by capture time
- Any folder change starts a new session
- Best when EXIF is stripped or unreliable

---

## Face Detection

```yaml
face:
  dbscan_eps: 0.42
  dbscan_eps_max: 0.85
  dbscan_min_samples: 2
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `dbscan_eps` | float | `0.42` | Initial DBSCAN epsilon (cosine distance threshold). Lower = stricter clustering |
| `dbscan_eps_max` | float | `0.85` | Maximum epsilon for adaptive retry. Pipeline increases eps by ×1.35 until clusters form |
| `dbscan_min_samples` | int | `2` | Minimum faces to form a cluster. Set to 1 for solo travelers |

### Tuning Tips
- **Too many clusters?** Increase `dbscan_eps` (try 0.50–0.60)
- **Everyone in one cluster?** Decrease `dbscan_eps` (try 0.30–0.38)
- **Solo trip?** Set `dbscan_min_samples: 1`

---

## Quality Scoring

```yaml
quality:
  blur_threshold: 100.0
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `blur_threshold` | float | `100.0` | Laplacian variance value that maps to blur_norm = 1.0. Higher threshold = more lenient on blur |

---

## Quick-Pick

```yaml
quick_pick:
  max_per_cluster: 3
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `max_per_cluster` | int | `3` | Maximum suggested photos per face cluster |

---

## Timezone

```yaml
timezone:
  default: Asia/Bangkok
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `default` | string | `Asia/Bangkok` | Fallback timezone when GPS is unavailable. Used to interpret EXIF local times as UTC |

---

## Runtime

```yaml
runtime:
  onnx_provider_priority:
    - CoreMLExecutionProvider
    - CPUExecutionProvider
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `onnx_provider_priority` | list | see above | Ordered preference for ONNX execution providers. First available is used |

**Available providers:**
- `CoreMLExecutionProvider` — Apple Silicon (native macOS only)
- `CUDAExecutionProvider` — NVIDIA GPU
- `CPUExecutionProvider` — Universal fallback
