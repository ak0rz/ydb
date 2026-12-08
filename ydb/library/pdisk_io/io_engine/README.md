# Shared IOEngine

This standalone library lets many callers share an I/O engine. Its common
interface uses standard C++ types and callbacks, without actors or PDisk types.
It does not depend on the parent `pdisk_io` target and is not the legacy
device-bound `IAsyncIoContext`.

Choose a concrete engine by linking one of these separate targets:

- `ydb/library/pdisk_io/io_engine/libaio`: `CreateLibaioIOEngine` uses libaio
  only, with a lazy internal blocking-discard pool. It does not link liburing.
- `ydb/library/pdisk_io/io_engine/uring`: `CreateUringIOEngine` uses one io_uring
  per worker for reads, writes and asynchronous discard. Its blocking-discard
  fallback starts only after async discard is found unsupported. It does not
  link libaio.
- `ydb/library/pdisk_io/io_engine/sector_map`: `CreateSectorMapIOEngine` binds
  in-memory `TSectorMap` devices, without libaio or liburing dependencies.

Both native factories throw `std::system_error` on setup failure, including
`ENOSYS` off Linux. Ring setup failure never silently substitutes libaio.
Backend configs and factories live in their concrete headers; `io_engine.h`
contains only the common caller contracts, not a common worker configuration.

## Source map

| Source | Responsibility |
| --- | --- |
| [io_engine.h](io_engine.h) | Public engine, opaque IOContext, request, result and callback contracts |
| [libaio/libaio_engine.h](libaio/libaio_engine.h), [libaio/libaio.cpp](libaio/libaio.cpp) | `TLibaioIOEngineConfig`, libaio factory and worker-owned native contexts |
| [uring/uring_engine.h](uring/uring_engine.h), [uring/uring.cpp](uring/uring.cpp) | `TUringIOEngineConfig`, io_uring factory and worker-owned rings |
| [sector_map/sector_map_engine.h](sector_map/sector_map_engine.h), [sector_map/sector_map_engine.cpp](sector_map/sector_map_engine.cpp) | `TSectorMapIOEngineConfig`, map context binding, inline I/O and shared delay workers |
| [io_engine.cpp](io_engine.cpp) | Implementation shared by the native engines: admission, credits, worker routing, completion prefixes/mailboxes, discard pool and lifecycle |
| [private.h](private.h) | Private `TWorkerPoolConfig`, worker-backend and `TDiscardFunction` helpers and test seams |
| [linux.h](linux.h), [linux.cpp](linux.cpp) | Eventfd wakeups and blocking `BLKDISCARD` syscall |
| [libaio/unsupported.cpp](libaio/unsupported.cpp), [uring/unsupported.cpp](uring/unsupported.cpp) | Explicit non-Linux factory failures |
| [ut/io_engine_ut.cpp](ut/io_engine_ut.cpp), [ut/helpers.h](ut/helpers.h) | Scripted tests and native-backend comparison/capability checks |
| [DESIGN.md](DESIGN.md) | Implementation rationale, validation status and EncryptionEngine follow-up |

## Contexts and limits

```cpp
#include <ydb/library/pdisk_io/io_engine/libaio/libaio_engine.h>

using namespace NKikimr::NPDisk;

auto engine = CreateLibaioIOEngine({.Workers = 4, .QueueDepth = 128});
auto io = engine->CreateIOContext(fd, {
    .MaxInFlight = 128,
    .MaxInFlightBytes = 0,
    .MaxPending = 1024,
});
```

For io_uring, include `ydb/library/pdisk_io/io_engine/uring/uring_engine.h`
and call `CreateUringIOEngine` instead. Both backend configs provide `Workers`,
`QueueDepth` and `BatchSize`. Worker counts are fixed at creation, with no live
resizing. The libaio config
adds `DiscardWorkers`; the io_uring config adds `FallbackDiscardWorkers`.
Defaults are in the respective backend headers.

The caller opens, locks and owns `fd`; keep it open until this context's
`CloseAsync()` future is ready. One IOContext is an admission, completion-order
and lifetime scope, not a libaio `io_context_t`, ring or native thread. Native
requests are distributed round-robin across shared workers, avoiding backed-up
queues where possible. Each native worker owns one context or ring, independent
of caller count.

The native engines reuse private worker-pool/context helpers. Reuse is optional:
each engine chooses its concrete caller context and threading model; only
compatible `IIOEngine`/`IIOContext` contracts are required.

All limits are per context, not per worker:

- `MaxPending` counts accepted requests (including discards) and completion
  barriers until their `IIOCompletion` callbacks retire. An attached `afterPrior`
  callback consumes a second slot.
- `MaxInFlight` limits dispatched read/write requests until their callbacks
  retire. `MaxInFlightBytes = 0` disables the additional byte limit. An oversized
  request is charged the byte limit so it can make progress alone.
- Discard is a separate lane, with at most one dispatched discard per context.
  It consumes pending slots, but not read/write in-flight credits.

### SectorMap contexts

Include [sector_map/sector_map_engine.h](sector_map/sector_map_engine.h) and bind
an existing `TIntrusivePtr<TSectorMap>` with
`ISectorMapIOEngine::CreateSectorMapContext(map, config)`. The context retains
the map; its caller prevents overlapping contexts on the same map and waits for
context retirement before unlocking. The SectorMap engine rejects
`CreateIOContext(fd)`; fd engines do not take maps.

Untimed reads and writes run inline when dispatchable. The engine uses the
same `TSectorMap` data operations, including compression, unwritten sectors and
fault injection. The per-context every-Nth-request fault cadence counts reads
and writes for which the map returns success. The injected error is reported
after the map operation, not instead of it.

Disk-mode throttling and cumulative random waits use a shared pool of
`DelayWorkers` (default 2, fixed at engine creation). The context selects its
timing mode and random-wait settings at binding. By default,
`SimulateTrimDelay = true` uses the same pool for the legacy 40 ms delay before
discard calls `TSectorMap::Trim`. Set `DelayWorkers = 0` and
`SimulateTrimDelay = false` for a fully inline engine on untimed maps. With zero
workers, enabling the trim delay or binding a timed map is an error, not a
request to turn off timing.

## Submission and ownership

`Submit(request, completion, afterPrior)` and `Barrier(completion)` do not wait
for capacity or native I/O. SectorMap work can execute inline. The admission
result defines ownership:

| Result | Contract |
| --- | --- |
| `Accepted` | Transfers both supplied completion objects. Each receives exactly one terminal callback, including cancellation. Either callback can race with the submission return. |
| `Busy` | No ownership transfer and no callback; retain the objects and retry after capacity notification. |
| `Closed` | No ownership transfer and no callback; this context cannot accept more work. |

Release smart-pointer ownership **before** passing a raw completion pointer;
reclaim it only on rejection. After acceptance, do not access that object.
A callback may destroy/recycle its own completion object; the engine does not
delete it separately. Keep data buffers valid through the terminal data callback,
including queued cancellation.

`IIOCompletion::Complete` is `noexcept` and serialized with other I/O/barrier
callbacks in the same context, without fixed thread affinity. Native engines
schedule these callbacks on workers; untimed SectorMap completions can run on
the submitting thread. Different contexts can complete concurrently.
Callbacks must be short and nonblocking: hand expensive work to another executor.
Do not assume actor activation; a caller may capture a sufficiently long-lived
`TActorSystem*` and use its explicit `Send`, but must not use activation/TLS-bound
actor APIs.

`NotifyWhenReady(callback, requiredSlots)` arms one level-checked waiter per
context after `Busy`, including a concurrent capacity release or close. It is a
retry notification, not a reservation; retry can still return `Busy` or `Closed`.
These notifications are outside the serialized `IIOCompletion` lane and may run
immediately on the calling thread. They must not throw, block or wait for
close/stop.
`CloseAsync()` and `StopAsync()` retire notifications registered before admission
closes, including an already-running immediate caller-thread hint. Notifications
registered after context/engine admission closes run synchronously as caller-owned
hints; they are not lifecycle-tracked and cannot extend a completed future.

`TIOResult::Error` is zero or a positive errno. Successful data I/O covers the
entire requested size. For native I/O, a nonnegative short result, including
EOF with data still requested, becomes `EIO`; the engine does not continue
partial data I/O. `SubmittedAt`/`CompletedAt` describe backend timing when
available, not the full software queue delay.

## Completion barriers, not submission fences

`Barrier` atomically captures the context's accepted read/write prefix, including
work still queued for dispatch. It completes after that prefix's terminal data
callbacks have returned. Later requests can still submit and complete; they
neither extend the target nor have to finish first. There are no generation
gates or strict submission fences.

The optional `afterPrior` callback on a read/write submission atomically binds
the prefix ending at that request. This is how PDisk attaches a last-write
`FlushAction` without accidentally including later writes. It is invalid for
discard.

A barrier is **not `fsync`**, does not promise durability, and excludes discard
and other contexts, even on the same device. It establishes completion, not
aggregate success: inspect individual results. `afterPrior` carries its attached
request's result; PDisk-specific propagation of earlier failures belongs to the
adapter.

## Discard and close

- **libaio:** discard uses an engine-owned blocking `BLKDISCARD` pool, started
  lazily on the first discard. `DiscardWorkers = 0` disables discard and reports
  `EOPNOTSUPP`.
- **io_uring:** workers submit `io_uring_prep_cmd_discard` on their existing
  rings, sharing each ring's `QueueDepth` capacity with reads/writes. Native
  asynchronous block discard requires Linux 6.12+ and device/runtime support.
  An unsupported command disables async discard for that context and selects
  the lazy, engine-owned blocking pool. `FallbackDiscardWorkers = 0` disables
  this fallback and reports `EOPNOTSUPP` when async discard is unsupported.
- **SectorMap:** discard calls `TSectorMap::Trim`, with the
  [simulated delay](#sectormap-contexts) enabled by default.

No blocking discard ioctl runs on a native I/O worker. Data I/O does not start
discard threads; successful async discard does not start fallback threads.
Excess accepted discard remains queued rather than exceeding native capacity.

Discard does not implicitly exclude overlapping reads/writes or order device
range reuse. The caller, including PDisk's allocation/reuse policy, owns those
decisions. Read/write barriers exclude discard, but context close waits for it.

`CloseAsync()` idempotently closes context admission, cancels queued work, drains
running data I/O and discard, and retires accepted callbacks and pre-closure
capacity notifications. It removes this context's queued work without waiting for
unrelated contexts to drain. Native cancellation callbacks are delivered
asynchronously; SectorMap cancellation callbacks can retire inline during
close or stop. Both use the same per-context completion rules.
The returned `std::shared_future<void>` is the device/state retirement boundary.
Other contexts continue; retained closed contexts reject new work.

Only the engine owner calls `StopAsync()`, which closes all remaining contexts
and returns a shared future for worker shutdown. Engine destruction waits and
joins workers. Never wait for close/stop from an engine callback or destroy the
last engine owner there. A stuck native operation can delay shutdown indefinitely;
a timeout does not make its buffer safe to release.

## PDisk opt-in seam

- A non-null engine passed to `CreatePDisk(..., ioEngine)` or
  `CreatePDiskSubsystem(ioEngine)` takes precedence over configuration, subject
  to device compatibility, and is retained across reconstruction and restart.
  Without injection, a non-legacy selection requires the configured subsystem,
  not a direct `CreatePDisk` call. Each new PDisk incarnation gets a fresh
  IOContext. PDisk shutdown retires that context, not the shared engine.
- The [PDisk adapter](../../../core/blobstorage/pdisk/blobstorage_pdisk_blockdevice_engine.cpp)
  owns device locking and result translation. It locks a map instead of opening
  a file, and drains before unlocking. `DuplicateFd()` returns no handle for a
  map. At least one per-PDisk completion/decryption worker is required; engine
  callbacks hand off `TCompletionAction` execution/release to those workers.
  Shared engines reject SPDK.
- Runtime boot formatting and format reencryption use the selected engine.
  Standalone CLI defaults are unchanged.
- PDisk's `void` submission interface stages and retries core `Busy` admission.
  Producer high-water throttling includes queued/running completion retention.
  Reentrant completion producers are accounted but bypass waiting to avoid
  self-deadlock; this is **not an absolute hard bound** on the adapter's
  reentrant submission queue. Core admission limits remain bounded.
- Cached reads use the same decorator around either transport, and per-device
  accounting is shared without assigning shared-worker CPU time to every PDisk.
  The legacy `IAsyncIoContext` and DDisk's direct `TUringRouter` are unchanged.

### Node configuration

Production registers `CreateConfiguredPDiskSubsystem` with
`TBlobStorageConfig.PDiskIoEngineConfig`. The subsystem creates at most one
shared engine per backend on first use. Engine settings and the node default
are fixed at node startup.

`TPDiskConfig.IoBackend` overrides the node default. Where NodeWarden applies
`PDiskConfigOverlay`, its explicit setting takes precedence over the per-drive
setting. Valid values are `LEGACY`, `LIBAIO`, `IO_URING` and `SECTOR_MAP`.
`LEGACY` is the node default; explicitly setting it on a drive opts out even
when the node default selects a shared engine. Incompatible selections and
initialization failures are errors, not automatic backend fallbacks.

A requested restart with fresh PDisk config reselects from the same configured
engine pool. Without fresh config it keeps the existing selection. An explicit
engine injection is not reselected.

The `libaio` and `io_uring` settings are separate. Both accept `workers`,
`queue_depth`, `batch_size` and `discard_workers`; for `io_uring`,
`discard_workers` configures only its blocking-discard fallback.

Merge these fragments into an existing startup configuration (inside `config`
if using a `metadata`/`config` wrapper), keeping the storage topology settings.
For single-node configurations that rely on implicit static-group generation,
supplying `blob_storage_config` also means supplying the service set.
The first opts out of the node's io_uring default for one drive:

```yaml
blob_storage_config:
  pdisk_io_engine_config:
    default_backend: IO_URING
    io_uring:
      workers: 4
      queue_depth: 128
      batch_size: 32
      discard_workers: 1
hosts:
  - host: node.example
    drive:
      - path: /dev/disk/by-partlabel/ydb_disk_02
        type: SSD
        pdisk_config:
          io_backend: LEGACY
```

An untimed emulated drive can opt in independently of the node default:

```yaml
blob_storage_config:
  pdisk_io_engine_config:
    sector_map:
      delay_workers: 0
      simulate_trim_delay: false
hosts:
  - host: test-node.example
    drive:
      - path: "SectorMap:test-disk:100:NONE"
        type: SSD
        pdisk_config:
          io_backend: SECTOR_MAP
```

For a disk defined in the static service set rather than the host drive config,
set `io_backend` in that disk's `pdisk_config`.

## Tests

From the YDB checkout, following the repository build instructions:

```bash
./ya make --build relwithdebinfo -tA ydb/library/pdisk_io/io_engine/ut \
    --test-param=require_io_uring=1 2>&1 | tail -n 80
```

Without `require_io_uring=1`, native io_uring tests can print `SKIP` when kernel
or sandbox restrictions prevent setup. The flag makes unavailable io_uring fail
the capability check rather than accepting a skip.

Scripted tests cover 256 contexts on fixed workers, cross-worker routing,
non-gating barriers and attached prefixes, shared limits/capacity notification,
serialized I/O callbacks and close waiting for their retirement, close/stop waiting
for an already-running capacity hint, and concurrent producers racing stop with
exactly-once accepted completion. They also cover
partial native submission/retry, short completions, initialization rollback,
bounded native async-discard depth and queued-discard close isolation from
occupied async slots or another context's blocking fallback.

Linux native-file workloads compare both backends for read/write, EOF/short
results, saturated queues and close; io_uring also covers oversized-request
rejection. They assert no discard workers start before discard, then verify lazy
pool startup on unsupported regular-file discard. Scripted async-discard success
with fallback configured asserts that no fallback threads start.

The standalone SectorMap tests are in `ydb/library/pdisk_io/io_engine/sector_map/ut`.
The PDisk comparison matrix repeats six integration scenarios for each native
backend. Scripted discard success is not proof of native block-discard support.
See [validation status](DESIGN.md#validation-status) for results, dependency
isolation and remaining validation gaps.
