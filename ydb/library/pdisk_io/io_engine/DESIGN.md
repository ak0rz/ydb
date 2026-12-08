# Shared IOEngine design

This records the implemented I/O seam and the separate EncryptionEngine
follow-up. The [README](README.md) is the public ownership/API guide; validation
limits below are part of the current implementation status.

## Scope and ownership

```text
LEGACY (no engine)                 Shared engine (configured or injected)
        |                                      |
legacy block device               cached block-device decorator
                                               |
                                  PDisk adapter + completion workers
                                               |
                                  one IOContext per incarnation
                                  admission / prefixes / lifetime
                                      /                       \
                  shared native workers                 SectorMap
                  one libaio context or ring each       inline I/O or shared delay workers
```

Worker counts are independent of PDisk count and fixed at engine creation.
A caller IOContext is lightweight metadata, not a native context or thread;
a hot native context can use several workers. The engine owns transport
scheduling and I/O retirement; PDisk retains allocation, log/chunk ordering,
nonces, encryption, device controls and error policy. The common interface is
standard C++ and runtime-agnostic, without actor or PDisk dependencies.

The three [standalone targets](README.md#shared-ioengine) expose their own configs
and factories. The generic `io_engine.h` contains only caller contracts.
The native engines reuse the private worker-pool/context implementation and
`TWorkerPoolConfig`. The SectorMap engine implements the same context contract
without a native transport.

This does not replace `IAsyncIoContext`, migrate DDisk's direct `TUringRouter`,
or change disk formats. The node configuration defaults to `LEGACY`, and there
is no live worker resizing.

## Core mechanics

The native worker-pool/context implementation provides:

- **Admission and credits.** Context admission is ordered against engine stop.
  Under its state lock, a context records accepted requests before publication
  and assigns monotonically increasing read/write tickets. Pending, in-flight
  request and byte limits are context-wide across all workers. Callback retention
  still consumes credits; the separate discard lane consumes pending slots.
- **Native workers.** Each worker owns setup, batched submission, nonblocking
  reaping and destruction of its libaio context or io_uring. Round-robin dispatch
  avoids backed-up worker queues where possible; per-context queues rotate fairly.
  Eventfd notifications wake idle workers for both producers and completions.
  libaio partial acceptance, zero progress, `EAGAIN` and `EINTR` retain unsubmitted
  requests for retry. Prepared io_uring SQEs remain backend-owned across partial
  or transient submission results, avoiding duplicate I/O. A short completed data
  request is `EIO`, not success.
- **Serialized completion.** Results enter a context mailbox with one active,
  batch-bounded drainer. The drainer can move between workers; `IIOCompletion`
  callbacks for that context cannot overlap. No context lock spans a callback.
  Request/ticket state is separate from the callback object, which may delete itself.
- **Capacity notifications.** Readiness hints are outside that serialized lane.
  Context/engine active-notification accounting makes close/stop wait for
  notifications registered before admission closes, including immediate
  caller-thread callbacks already running. Post-closure registrations are
  synchronous caller-owned hints, not tracked work extending lifecycle futures.
  Ready callbacks must not throw, block or wait for close/stop.
- **Prefixes, not fences.** A read/write ticket retires after its terminal callback
  returns. The smallest outstanding ticket determines the completed prefix, so a
  stuck early request does not accumulate an unbounded set of later completed
  tickets. A barrier captures a fixed accepted prefix under the admission lock.
  Later I/O remains eligible; no generation gates or fence-release tokens exist.
  `afterPrior` atomically attaches a barrier to the submitted request's ticket,
  rather than snapshotting a changing tail in a later callback.
- **Failure safety.** Initialization failure retires already-started backends.
  An ordinary request error stays a result. Fatal loss of the completion channel
  or ambiguous native ownership is fail-stop, not permission to free buffers
  potentially still in use by the kernel.

Barriers do not aggregate earlier errors or issue a durability syscall. The
adapter owns PDisk's earlier-failure propagation to flush actions. libaio
submission can itself block on some filesystems/devices; multiple workers reduce
coupling but do not guarantee latency isolation among callers sharing a worker.

### SectorMap dispatch

The map context retains a `TSectorMap` and uses its `Read`, `Write` and `Trim`.
That preserves the map's data, compression and fault behavior. As in legacy
`aio_map`, reads and writes that return success from the map advance one
per-context counter even if the every-Nth-request rule then reports an error.

Each context has a sequential data lane and a separate discard lane. When
dispatchable, untimed work runs inline instead of using a per-map I/O thread.
Timed work uses an engine-wide deadline queue and fixed delay pool (two workers
by default). Random waits accumulate per context; disk-mode throttling still
happens inside `TSectorMap`. The same pool services the default 40 ms trim delay.
With zero workers, trim delay must be disabled and timed maps are rejected.

Both lanes publish to one serialized completion drainer per context; it can
run on a producer, a delay worker or in teardown. The engine lock does not
span map calls or completion callbacks. Credits and read/write tickets retire
after their callbacks return, so barriers keep the same prefix semantics
regardless of how work is dispatched. A barrier does not gate later data I/O.

## PDisk integration

Production registers `CreateConfiguredPDiskSubsystem` using
`TBlobStorageConfig.PDiskIoEngineConfig` at node startup.
[`TPDiskIOEngines`](../../../core/blobstorage/pdisk/blobstorage_pdisk_io_engines.cpp)
stores that config and lazily creates one shared engine per selected backend
within the subsystem. Selection uses the effective per-disk `IoBackend` before
the node default. NodeWarden applies `PDiskConfigOverlay` after the drive config;
an unset override leaves the earlier setting intact. Explicit `LEGACY` selects
the legacy transport even when the node default is not `LEGACY`. Incompatibility
and setup failure are surfaced without trying another backend. See the
[configuration examples](README.md#node-configuration).

Non-null injection via `CreatePDisk` or `CreatePDiskSubsystem` bypasses selection
but not validation. Shared engines require at least one PDisk completion
worker, reject SPDK and require the device kind to match (fd or map).
`TPDiskActor` passes the chosen engine through reconstruction, runtime boot
formatting and format reencryption. Standalone CLI defaults are unchanged.

The [block-device adapter](../../../core/blobstorage/pdisk/blobstorage_pdisk_blockdevice_engine.cpp)
opens the fd with the existing direct/synchronous flags and owns and locks it.
For a map it uses `TSectorMap::Lock` instead; `DuplicateFd` returns no handle.
In both cases the adapter creates its incarnation's IOContext and translates
PDisk actions.
The [cached-read implementation](../../../core/blobstorage/pdisk/blobstorage_pdisk_blockdevice_async.cpp)
is an `IBlockDevice` decorator shared by the legacy and engine-backed paths.
[TPDiskIoAccounting](../../../core/blobstorage/pdisk/blobstorage_pdisk_io_accounting.h)
shares per-device timing/seek/overestimation policy, not mutable state between
devices or duplicated attribution of shared-worker CPU time.

Opt-in removes per-PDisk native submit/get/trim workers, **not** its processing
or completion/decryption workers. Raw engine callbacks perform short accounting
and queue publication only. Arbitrary `TCompletionAction::Exec`/`Release` runs
on retained completion workers for completed work, with a serialized lane for
log/cache continuations and additional lanes only for eligible actions.
`NoopAsync` is not a barrier.
Synchronous compatibility methods wait on a raw-completion signal, not on a job
queued behind themselves on a completion lane.

Because `IBlockDevice` async methods return `void`, the adapter cannot expose
`Busy` as rejection. It retains FIFO submissions and retries on level-checked
capacity notification. Earlier staged writes reach core admission before a
following barrier snapshots its prefix. An attached flush uses `afterPrior`.
Producer high-water throttling accounts for staged I/O, attached flushes,
no-op/cache-hit work and queued/running completion retention. Reentrant producers
on the device's completion workers bypass waiting, while remaining accounted,
to avoid waiting for their own progress. Therefore the adapter does not promise
an absolute hard bound for reentrant submission backlog; core limits remain hard.
Raw engine callbacks never wait for this producer budget.

## Discard

The engines are separate implementations, not a hybrid transport:

- **libaio** never uses io_uring. Discard uses an internal shared blocking
  `BLKDISCARD` pool, whose `DiscardWorkers` threads start lazily on first discard.
  Zero workers disables discard.
- **io_uring** uses each worker's existing ring for reads, writes and
  `io_uring_prep_cmd_discard`. Native ownership shares that ring's `QueueDepth`
  capacity; excess accepted work remains queued. Only an unsupported discard
  result selects the internal blocking pool and starts `FallbackDiscardWorkers`
  threads. Zero fallback workers reports unsupported instead. Async-discard
  disablement is per context, not engine-wide.
- **SectorMap** calls `TSectorMap::Trim`, without a device syscall or a native
  discard pool. `SimulateTrimDelay` controls its emulated delay.

Linux 6.12+ provides the async block-discard command, but kernel version alone
does not prove runtime/device support. Data I/O and successful async discard
start no discard threads. Blocking discard never runs on native I/O workers.
Ring setup failure throws; it does not select the blocking pool or substitute
libaio.

Discard completions use the context's serialized mailbox. Context close waits
for this lane as well as data I/O, while read/write barriers deliberately exclude
it. Neither the async command nor fallback implements implicit exclusion against
overlapping I/O. PDisk still decides when a range may be discarded or reused.
The adapter retains PDisk's best-effort trim/error-disable policy.

## Retirement and restart

PDisk shutdown stops request production and its separate DDisk router, then:

1. Closes adapter admission and fences its publishers.
2. Closes the IOContext, canceling queued work and draining running data/discard
   work, raw callbacks and pre-closure capacity notifications.
3. Retires adapter-staged submissions and drains completion/decryption workers.
4. Unlocks the map or unlocks/closes the engine-borrowed fd only after these users
   have retired.

Closing one context does not stop shared workers or require unrelated contexts
to drain. Native close actively sweeps worker and fallback-pool queues,
posting `ECANCELED` through the context mailbox without waiting for occupied
async-discard slots or another context's blocking fallback. Racing enqueues/retries
check closing under the queue lock so they cannot republish canceled work.
Already native-owned I/O and running discard still drain. Private
`TDiscardFunction` injection makes blocking-fallback isolation deterministic in tests.

SectorMap close removes the context's pending deadline jobs and cancels queued
operations without waiting for their simulated delay to elapse. Cancellation can
retire inline through the same serialized completion path; running map calls
still drain.

For a requested PDisk restart carrying fresh config, the configured path selects
again from the same shared pool before replacing the old incarnation. Without
fresh config the selection is retained; an injected engine remains selected
subject to compatibility with any new config.
Retained old contexts stay closed, even when a new incarnation reuses
the same PDisk ID/path/fd number. Engine stop closes all contexts, drains accepted
callbacks and pre-closure capacity notifications, and retires workers; destruction
joins them. Neither waiting for these lifecycle futures nor destroying the last
engine owner is allowed in an engine callback. Permanently stuck native work has
no safe bounded-shutdown guarantee.

## Future EncryptionEngine

**Not implemented.** Writes currently encrypt in PDisk's existing preparation
path; reads decrypt on retained PDisk completion workers. A separate shared crypto
executor can later serve many PDisks without moving crypto onto native I/O workers.

```text
write: reserve logical I/O order -> encrypt -> native write -> prefix completion
read:  native read -> verify/decrypt -> assemble result -> caller completion
```

Requirements for that extraction:

- Retain an immutable per-PDisk encryption context identifying its incarnation,
  key epoch, format and modes. Jobs lease that context/key material until they
  retire; old jobs must never observe a replacement incarnation's keys.
- Keep mutable cipher/hash scratch per job, or worker-local and reinitialized per
  job, not in a shared mutable per-PDisk cipher.
- Allocate nonces and logical log/sector order in PDisk's serialized policy path,
  before dispatching crypto. Carry explicit offsets, nonce ranges and sector
  identity. Preserve existing footer/hash/nonce formats, integrity ordering,
  padding and canary bytes; this is not a new on-disk format.
- Reserve logical I/O order **before asynchronous encryption**. Out-of-order
  crypto completion must not let a later flush overtake an earlier logical write.
  Add a deferred-ready reservation API when implementing this stage: encryption
  makes the reserved request eligible, and failure/cancellation retires the
  reservation. The current API has no such reservation yet; simply submitting
  writes from crypto continuations would assign the wrong order.
- Lease buffers across the entire chain, including verification, encryption,
  native I/O and final delivery. Completion of one stage alone does not permit
  reuse by the caller or wiping key material still leased by another stage.
- Compose stages by enqueueing continuations, never by waiting on a crypto or I/O
  worker. Stop, cancellation and failure must still produce one final caller
  completion: no native write after failed encryption and no successful read
  after failed verification.

Sharing the retained completion executor is another follow-up, not an implicit
part of this I/O extraction.

## Validation status

Verified on the reordered series on 2026-12-08:

| Build and selection | Passed |
| --- | --- |
| Normal targeted regression | 71 tests across 4 suites |
| Focused engine and PDisk tests, AddressSanitizer | 45 tests across 3 suites |
| Focused engine and PDisk tests, ThreadSanitizer | 45 tests across 3 suites |

Every test invocation above used `--test-param=require_io_uring=1`: native
io_uring read/write ran, rather than passing via a capability skip.
The [engine coverage](README.md#tests) includes native workloads on both backends
and scripted scheduling/lifetime tests.

The [PDisk matrix](../../../core/blobstorage/pdisk/blobstorage_pdisk_io_engine_ut.cpp)
repeats these six scenarios for each native backend:

- Multi-device sharing, independent stop, lock reacquisition and synchronous
  I/O from the device's own completion worker.
- Slow completion processing without stalling the shared native worker.
- Synchronous-error accounting and device isolation.
- Encrypted/plain format assertions before and after restart, with one engine
  shared across separate actor systems.
- An injected multi-piece chunk-write error cannot acknowledge success or stop
  another PDisk.
- Explicit errors for pairing SectorMap devices with native engines and for zero
  PDisk completion workers.

The SectorMap suite checks inline data and discard, cumulative latency,
fault cadence, caller-local admission and retirement, and both directions of
prefix ordering. In PDisk it covers format, I/O and restart through the
configured subsystem, plus device-local faults, locking and backend
compatibility. Run the focused suites from the YDB root:

```bash
for sanitizer in address thread; do
    ./ya make --build relwithdebinfo -tA --sanitize="$sanitizer" \
        ydb/library/pdisk_io/io_engine/ut ydb/library/pdisk_io/io_engine/sector_map/ut \
        ydb/core/blobstorage/pdisk/ut \
        -F 'TSharedIOEngine::*' -F 'TSectorMapIOEngine::*' -F 'TPDiskSharedIOEngine::*' \
        -F 'TPDiskSectorMapIOEngine::*' -F 'TPDiskConfiguredIOEngine::*' \
        --test-param=require_io_uring=1 2>&1 | tail -n 80
done
```

The normal regression adds selected legacy/null-engine completion, block-device,
real-file, SectorMap compression and failure tests:

```bash
./ya make --build relwithdebinfo -tA \
    ydb/library/pdisk_io/ut ydb/library/pdisk_io/io_engine/ut \
    ydb/library/pdisk_io/io_engine/sector_map/ut \
    ydb/core/blobstorage/pdisk/ut \
    -F 'TSharedIOEngine::*' -F 'TSectorMapIOEngine::*' -F 'TPDiskSharedIOEngine::*' \
    -F 'TPDiskSectorMapIOEngine::*' -F 'TPDiskConfiguredIOEngine::*' \
    -F 'TBlockDeviceTest::*' -F 'TSectorMapCompression::*' \
    -F 'TPDiskTest::TestRealFile' -F 'TPDiskFailureInjection::*' \
    -F 'TAsyncIoCompletion::*' \
    --test-param=require_io_uring=1 2>&1 | tail -n 80
```

Dependency isolation was verified by traversing JSON dependency-graph node names:
the libaio target contains `contrib/libs/libaio` and no `contrib/libs/liburing`;
the io_uring target contains liburing and no libaio; SectorMap includes neither.
Generate the graph with:

```bash
./ya dump json-dep-graph --build relwithdebinfo --ignore-recurses --no-tools \
    ydb/library/pdisk_io/io_engine/libaio
```

Repeat for `ydb/library/pdisk_io/io_engine/uring` and `io_engine/sector_map`. The library build's
`--dump-json-graph` output omits dependency archive nodes and is not sufficient
for this check.

Scripted async-discard success and native regular-file unsupported-discard
fallback are validated, including lazy thread startup. Successful native async
block-device discard is **not validated**. No large-node performance benchmark
has been run. The PDisk subsystem startup path was exercised by tests, but the
full server build was blocked by missing dependencies in the sparse checkout.
