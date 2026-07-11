# Cloud relay & AWS S3 streaming

## Short answer

| Question | Answer |
|----------|--------|
| Can S3 stream upload? | Yes (`PutObject` body stream / multipart). |
| Can S3 stream download? | Yes (`GetObject` body stream). |
| **Can B download the *same object* while A is still uploading it?** | **No** — incomplete multipart/object is not readable as a growing stream. |
| Can B start downloading while A is still sending? | **Yes**, if you use **chunked multi-key** or a **live byte pipe** (not one object). |

## Recommended designs for rsend

### A. Chunked multi-key on S3/R2 (object storage)

```text
rooms/{room}/manifest.json
rooms/{room}/c/00000000
rooms/{room}/c/00000001
...
rooms/{room}/sealed
```

- A: write manifest → put each chunk key as soon as filled → write sealed
- B: wait manifest → get chunk N as soon as present (Head/List/poll or SNS/SQS notify)
- Overlap: end-to-end latency ≈ 1 chunk; both sides busy concurrently
- Cost: full object stored; many small PUTs (tune chunk 256KiB–4MiB)

This is what `ChunkStore` + `FileChunkStore` layout implement. Swap `FileChunkStore` for `S3ChunkStore` later (same trait).

### B. Live relay process (WebSocket/QUIC/TCP)

```text
A --stream--> relay --stream--> B
```

- No full copy if both online; optional disk spool if B late
- Needs always-on server (ECS/Fly/CVM)
- Best “AirDrop over internet” feel

### C. Single S3 object

- A finishes multipart → CompleteMultipartUpload → B GetObject
- **No** concurrent download during upload
- Simple but not pipelined

## rsend mapping

| Layer | Role |
|-------|------|
| `rsend_core::relay::ChunkStore` | Backend contract |
| `MemoryChunkStore` | In-process notify (tests) |
| `FileChunkStore` | Disk S3-key layout (multi-process / NFS) |
| `RelaySender` / `RelayReceiver` | Pipelined put/get |
| Future `S3ChunkStore` | aws-sdk-s3 PutObject/GetObject per chunk |

LAN path stays TCP long-link; cloud path is room + chunk store.
