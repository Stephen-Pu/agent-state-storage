/*
 * KV Cache — stable C ABI.
 *
 * LLD reference: §6.1.2 Core ABI. This is the single integration point for
 * inference engines (vLLM / SGLang / TRT-LLM / AIBrix). All engine-specific
 * adapters call through this surface.
 *
 * Design tenets (LLD §6.1.2):
 *   - Async-first: every data-plane call returns a completion handle.
 *   - Zero-copy: caller-owned buffers are registered with NIXL once and reused.
 *   - Lookup and Fetch are separate calls — lookup is cheap (≤10µs, LLD §3.2),
 *     fetch is the actual transfer.
 *   - Tier is never exposed to the engine; engine sees only "hit" / "miss".
 */
#ifndef KVCACHE_KV_ABI_H
#define KVCACHE_KV_ABI_H

#include "kvcache/kv_errors.h"
#include "kvcache/kv_types.h"

#ifdef __cplusplus
extern "C" {
#endif

/* ABI version. Bumped on any change to struct layouts or function semantics.
 * v2 (Phase ABI-1): kv_ctx_config_t gained the trailing `tuning` pointer. */
#define KVCACHE_ABI_VERSION 2

/* ------------------------------------------------------------------------- */
/* Context lifecycle                                                         */
/* ------------------------------------------------------------------------- */

/*
 * kv_ctx_tuning_t — optional knobs for the in-process backend (Phase ABI-1).
 * Previously these were settable only via KVCACHE_NIXL_* environment
 * variables (and the tier sizes not at all — they were hardcoded). A caller
 * passes this through kv_ctx_config_t::tuning; a NULL tuning pointer keeps
 * the historical env-driven + hardcoded-default behaviour.
 *
 * Precedence per field: built-in default  <  environment variable  <  this
 * struct (an explicit non-default value here wins over the ambient env).
 * "Unset" sentinels: NULL for string fields, 0 for the integer sizes/port.
 * nixl_segment_bytes is special — 0 is a meaningful value (disable
 * segmentation) — so it is applied only when nixl_segment_bytes_set != 0.
 *
 * NOTE: the backend is a process singleton created on the FIRST kv_ctx_open;
 * tuning supplied on later opens (while a node already exists) is ignored.
 */
typedef struct {
    const char* nixl_backend;           /* "loopback" | "tcp"; NULL = default/env */
    const char* nixl_bind_host;         /* NULL = default/env                     */
    uint32_t    nixl_bind_port;         /* 0 = default/env                        */
    uint64_t    nixl_segment_bytes;     /* applied iff nixl_segment_bytes_set      */
    int32_t     nixl_segment_bytes_set; /* 0 = leave default/env                  */
    uint64_t    pinned_pool_bytes;      /* pinned-tier pool size;  0 = default     */
    uint64_t    pinned_slot_bytes;      /* pinned-tier slot size;  0 = default     */
    uint64_t    dram_capacity_bytes;    /* DRAM tier capacity;     0 = default     */
} kv_ctx_tuning_t;

typedef struct {
    int32_t      abi_version;     /* must equal KVCACHE_ABI_VERSION         */
    const char*  agent_endpoint;  /* UNIX socket / shmem path to KVAgent    */
    const char*  tenant_id;       /* mTLS-validated tenant identifier       */
    const char*  model_id;        /* canonical model_id (LLD §2.1)          */
    uint32_t     flags;           /* reserved                               */
    const kv_ctx_tuning_t* tuning;/* optional backend knobs; NULL = defaults */
} kv_ctx_config_t;

int kv_ctx_open (const kv_ctx_config_t* cfg, kv_ctx_t** out_ctx);
int kv_ctx_close(kv_ctx_t* ctx);

/*
 * kv_ctx_open_from_hashes — variant of kv_ctx_open used by the gRPC
 * NodeData service (Phase M-3 A). The wire only carries
 * `model_id_hash` (fixed64), never the canonical `model_id` string, so
 * the service can't reconstruct the same hash via FNV-1a on its end.
 * This entry point lets the caller supply both hashes directly and
 * leaves the string fields empty.
 *
 * `tenant_id_hash` plumbs through to the PriorityScheduler so distinct
 * tenants land in distinct round-robin buckets. Pass the same value
 * the engine-side ABI would compute via FNV-1a over the tenant string.
 */
int kv_ctx_open_from_hashes(int32_t  abi_version,
                            uint64_t tenant_id_hash,
                            uint64_t model_id_hash,
                            uint32_t flags,
                            kv_ctx_t** out_ctx);

/* ------------------------------------------------------------------------- */
/* Hot-path data-plane operations (LLD §6.1.2)                               */
/* ------------------------------------------------------------------------- */

/*
 * kv_lookup — longest-prefix-match over the in-memory ART (LLD §3.2).
 *
 * Inputs:
 *   tokens, n       : the request's token prefix
 * Outputs:
 *   meta            : Locator of the longest matching sealed prefix
 *   handle          : opaque handle to be passed to subsequent kv_fetch
 *   matched_tokens  : number of tokens covered by the match
 *
 * Returns KV_OK on hit; KV_E_NOT_FOUND on miss.
 * Latency target: p99 ≤ 10µs (LLD §9.1).
 */
int kv_lookup(kv_ctx_t* ctx,
              const uint32_t* tokens, size_t n,
              kv_locator_t* meta,
              kv_handle_t* handle,
              uint32_t* matched_tokens);

/*
 * kv_reserve — allocate a mutable buffer slot on the owning node (LLD §3.4).
 * Used at the start of streaming write. Slot lives in T1 Pinned memory and is
 * exposed to the caller via 'slot' as a NIXL-registered region.
 *
 * The slot is lent for 5 minutes, and each kv_publish starts them again. After
 * that it may go to another caller: do not write to it any more. kv_publish and
 * kv_seal then return KV_E_INVAL, and nothing of the write is kept.
 *
 * KV_E_NOMEM: every slot is lent; try again later. KV_E_INVAL: `bytes` is 0 or
 * more than a slot has (pinned_slot_bytes), so trying again cannot help.
 */
int kv_reserve(kv_ctx_t* ctx,
               const kv_locator_t* locator,
               size_t bytes,
               kv_handle_t* handle,
               kv_buffer_desc_t* slot);

/* kv_reserve with another time than 5 minutes. 0 means 5 minutes. */
int kv_reserve_ttl(kv_ctx_t* ctx,
                   const kv_locator_t* locator,
                   size_t bytes,
                   uint32_t ttl_seconds,
                   kv_handle_t* handle,
                   kv_buffer_desc_t* slot);

/*
 * kv_publish — advance the watermark for an in-progress streaming write.
 * Caller wrote bytes [0, watermark) into the slot returned by kv_reserve.
 * The server may begin NIXL Pull at any time after publish.
 */
int kv_publish(kv_ctx_t* ctx,
               kv_handle_t handle,
               kv_buffer_desc_t src,
               uint64_t watermark);

/*
 * kv_fetch — async transfer of a value into 'dst', always as a whole.
 * With n > 0 every range must be the one the value was written with (see the
 * locator from kv_lookup); any other gives KV_E_INVAL.
 * Returns immediately with a completion handle. Caller must kv_wait().
 * Internal tier resolution and Priority Scheduler placement happens here
 * (LLD §3.5 / §5.1).
 */
int kv_fetch(kv_ctx_t* ctx,
             kv_handle_t handle,
             const kv_range_t* ranges, size_t n,
             kv_buffer_desc_t dst,
             kv_completion_t* completion);

/* Phase G-3 — scrape the dylib's Prometheus-format metrics into a
 * caller-supplied buffer. Writes at most `cap` bytes (NUL-terminated
 * iff there's room) and reports the full content length in *out_len.
 * Callers can pass cap=0, buf=NULL to size the buffer in one round-
 * trip. Returns KV_OK on success; KV_E_INVAL on bad args.            */
int kv_metrics_scrape(char* buf, size_t cap, size_t* out_len);

/* ------------------------------------------------------------------------- */
/* KV-tensor compression — CacheGen-class lossy codec (Phase KVZ).           */
/*                                                                           */
/* Operates on fp32 KV laid out row-major [n_tokens][elems_per_token]. The   */
/* pipeline is closed-loop DPCM along the token axis + per-token symmetric   */
/* quantization (int8/int4) + optional zstd entropy coding. Reconstruction   */
/* is approximate (lossy), bounded by the per-token quantization step.       */
/* These are stateless free functions — no kv_ctx_t needed.                  */
/* ------------------------------------------------------------------------- */

/* Encode `data` into `out`. `bits` is 8 or 4 (the rate-distortion knob);
 * `delta`!=0 enables token-axis DPCM. Writes at most `out_cap` bytes and sets
 * *out_len to the full blob length. Pass out=NULL, out_cap=0 to size first.
 * Returns KV_OK; KV_E_NOMEM if out_cap < *out_len (blob NOT written);
 * KV_E_INVAL on bad args; KV_E_INTERNAL on codec failure. */
int kv_kvtensor_encode(const float* data, uint32_t n_tokens,
                       uint32_t elems_per_token, int32_t bits, int32_t delta,
                       uint8_t* out, size_t out_cap, size_t* out_len);

/* Decode a blob from kv_kvtensor_encode into `out` (fp32, up to
 * `out_cap_elems` floats). Fills *out_n_tokens / *out_elems_per_token with the
 * decoded shape. Pass out=NULL to read the shape only (cheap header peek,
 * returns KV_OK). Returns KV_OK; KV_E_NOMEM if out is non-NULL but
 * out_cap_elems < n_tokens*elems_per_token (shape still filled);
 * KV_E_INVAL on a malformed blob. */
int kv_kvtensor_decode(const uint8_t* blob, size_t blob_len,
                       float* out, size_t out_cap_elems,
                       uint32_t* out_n_tokens, uint32_t* out_elems_per_token);

/* Total stored byte length of a read handle's cached chunk (Phase KVZ-3).
 * `handle` must be a handle returned by kv_lookup. Lets a caller size a
 * kv_fetch buffer exactly when the stored payload is variable-size (e.g.
 * KV-tensor-compressed via the codec above). Returns KV_OK; KV_E_NOT_FOUND
 * for an unknown handle; KV_E_INVAL on bad args / non-read handle. */
int kv_lookup_stored_bytes(kv_ctx_t* ctx, kv_handle_t handle, size_t* out_bytes);

/* Phase S-3 — same as kv_fetch but lets the caller pick the
 * PriorityScheduler class. Defaults via kv_fetch are P1 (the engine
 * data path). P0 callers preempt P1/P2 under contention; P2 callers
 * yield to higher classes — see LLD §5.1.                            */
int kv_fetch_with_priority(kv_ctx_t* ctx,
                            kv_handle_t handle,
                            const kv_range_t* ranges, size_t n,
                            kv_buffer_desc_t dst,
                            kv_priority_t priority,
                            kv_completion_t* completion);

/*
 * kv_wait — block until 'completion' is done or 'timeout_ms' elapses.
 * Returns KV_OK on completion, KV_E_TIMEOUT otherwise.
 */
int kv_wait(kv_ctx_t* ctx, kv_completion_t completion, uint32_t timeout_ms);

/* Copy bytes into the slot of a write handle, for a caller that has them in
 * its own memory. It also starts the time again after which the slot expires.
 * KV_E_INVAL if the handle is unknown or has expired, or if the bytes go past
 * what was reserved. kv_publish has to follow when all of them are there. */
int kv_write(kv_ctx_t* ctx, kv_handle_t handle, uint64_t offset, const void* data, size_t len);

/* Give the bytes of the entry that a read handle stands for to `sink`, all at
 * once. They are only valid until it returns. Its result is the result of this
 * call. KV_E_NOT_FOUND, without calling it, if the entry has gone. */
typedef int (*kv_sink_t)(void* user, const void* data, size_t len);
int kv_read(kv_ctx_t* ctx, kv_handle_t handle, kv_sink_t sink, void* user);

/*
 * kv_seal — atomically seal a streaming-write handle, making it visible to
 * future lookups and emitting a KV_EVENT_ADD (LLD §3.4 atomic sealing).
 *
 * The caller passes the full token sequence covered by this write so the
 * server can compute the chunk_path used for LPM. Only whole 16-token chunks
 * become indexed; any tail < 16 tokens is dropped per LLD §3.2.
 */
int kv_seal(kv_ctx_t* ctx,
            kv_handle_t handle,
            const uint32_t* tokens, size_t n_tokens);

/*
 * kv_release — give a handle back. A handle does not keep the data: it can be
 * evicted at any time, and kv_fetch then returns KV_E_NOT_FOUND.
 */
int kv_release(kv_ctx_t* ctx, kv_handle_t handle);

/* ------------------------------------------------------------------------- */
/* Event subscription (LLD §2.2)                                             */
/* ------------------------------------------------------------------------- */

typedef void (*kv_event_callback_t)(const kv_event_t* event, void* user);

/* Subscribe to KV events on this context's node. The callback fires on
 * a dedicated poller thread; do not block inside it for more than a
 * few microseconds. Returns KV_OK on success, KV_E_BUSY if a
 * subscription is already active on this context (one subscription
 * per ctx — open a second ctx if you need a second sink).            */
int kv_subscribe_events(kv_ctx_t* ctx,
                        kv_event_callback_t cb,
                        void* user);

/* Stop the active subscription on this context. Idempotent; safe to
 * call even when no subscription exists. Blocks until the poller
 * thread observes the cancel and exits.                              */
int kv_unsubscribe_events(kv_ctx_t* ctx);

/* ------------------------------------------------------------------------- */
/* NIXL RemoteMrDescriptor exchange (Phase M-3 B)                            */
/* ------------------------------------------------------------------------- */

/* Export `local_mr_key` (a key previously returned by Reserve.slot.mr_key
 * or by an internal RegisterRegion) as an opaque descriptor that a peer
 * backend can import via kv_import_remote_mr. On success returns KV_OK
 * and writes the descriptor bytes into `out_buf` up to `buf_cap`, with
 * the true length written to `*out_len`. If `out_buf` is null or
 * `buf_cap < *out_len`, returns KV_E_NOMEM with `*out_len` set so the
 * caller can size a second call. */
int kv_export_mr(kv_ctx_t* ctx,
                 uint32_t  local_mr_key,
                 uint8_t*  out_buf,
                 size_t    buf_cap,
                 size_t*   out_len);

/* Where in the region of `local_mr_key` the bytes [addr, addr + len) start. A
 * descriptor from kv_export_mr is always for the whole region, so a peer needs
 * this to reach one slot in it. KV_E_INVAL if the key is unknown or the bytes
 * are not all in its region. */
int kv_mr_offset(kv_ctx_t*   ctx,
                 uint32_t    local_mr_key,
                 const void* addr,
                 size_t      len,
                 uint64_t*   out_offset);

/* Import a peer's descriptor (typically received from kv_export_mr on
 * another node) into this ctx's NIXL backend, yielding a local mr_key
 * usable as `dst.mr_key` in subsequent kv_fetch calls. Returns KV_OK
 * and writes the key to *out_mr_key on success. */
int kv_import_remote_mr(kv_ctx_t*      ctx,
                        const uint8_t* buf,
                        size_t         len,
                        uint32_t*      out_mr_key);

/* Forget a region from kv_import_remote_mr, which otherwise stays until the
 * process ends. A key of a region in this process is left alone: with the
 * loopback backend, kv_import_remote_mr returns the key that its owner uses. */
int kv_forget_remote_mr(kv_ctx_t* ctx, uint32_t mr_key);

/* 1 if the key is of a region in another process, 0 if not. With the loopback
 * backend it is always 0, also for a key from kv_import_remote_mr. */
int kv_is_remote_mr(kv_ctx_t* ctx, uint32_t mr_key);

/* Register a local memory region with the ctx's NIXL backend.
 * Engines typically register a long-lived fetch destination buffer
 * once at startup and pass the resulting key in
 * `kv_buffer_desc_t::mr_key` for every kv_fetch — so the hot path
 * never registers / unregisters per call (Phase M-5). The key is
 * stable until kv_unregister_local_mr is called (or kv_ctx_close on
 * the owning ctx). */
int kv_register_local_mr(kv_ctx_t* ctx,
                          void*     addr,
                          size_t    bytes,
                          uint32_t* out_mr_key);

/* Drop a key previously returned by kv_register_local_mr or
 * kv_import_remote_mr. Idempotent on unknown keys. */
int kv_unregister_local_mr(kv_ctx_t* ctx, uint32_t mr_key);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* KVCACHE_KV_ABI_H */
