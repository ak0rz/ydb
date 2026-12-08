#include "blobstorage_pdisk_blockdevice_engine.h"
#include "blobstorage_pdisk_completion_impl.h"
#include "blobstorage_pdisk_io_accounting.h"
#include "blobstorage_pdisk_thread.h"
#include "blobstorage_pdisk_util_idlecounter.h"

#include <ydb/library/pdisk_io/io_engine/sector_map/sector_map_engine.h>
#include <ydb/library/pdisk_io/wcache.h>
#include <ydb/core/blobstorage/lwtrace_probes/blobstorage_probes.h>

#include <util/system/sanitizers.h>

#include <atomic>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <utility>
#include <vector>

#define YDB_LOG_THIS_FILE_COMPONENT BS_PDISK

namespace NKikimr::NPDisk {

LWTRACE_USING(BLOBSTORAGE_PROVIDER);

namespace {

struct TEngineDeviceState;
thread_local TEngineDeviceState* CompletionDevice = nullptr;

EIoResult MapIOError(int error) {
    switch (error) {
        case 0: return EIoResult::Ok;
        case EBADF: return EIoResult::BadFileNumber;
        case EFAULT: return EIoResult::BadAddress;
        case EINVAL: return EIoResult::InvalidArgument;
        case ENOMEM: return EIoResult::OutOfMemory;
        case ENOSPC: return EIoResult::NoSpaceLeft;
        case ENODEV: return EIoResult::NoDevice;
        case EILSEQ: return EIoResult::InvalidSequence;
#ifdef ENODATA
        case ENODATA: return EIoResult::NoData;
#endif
#ifdef EREMOTEIO
        case EREMOTEIO: return EIoResult::RemoteIOError;
#endif
        default: return EIoResult::IOError;
    }
}

struct TEngineDeviceState : public std::enable_shared_from_this<TEngineDeviceState> {
    struct TWork {
        TCompletionAction* Action = nullptr;
        bool Release = false;
    };

    struct TCompletionWorker : TPDiskSimpleThread {
        TCompletionWorker(TEngineDeviceState& owner, std::size_t index)
            : TPDiskSimpleThread(owner.Affinity)
            , Owner(owner)
            , Index(index)
        {}

        void* DoThreadProc() override {
            const TString name = TStringBuilder() << "PdCmpl_" << Index;
            ::TThread::SetCurrentThreadName(name.c_str());
            CompletionDevice = &Owner;
            auto cpu = Owner.Mon.PDiskGroup->GetCounter(name + "CPU", true);
            while (true) {
                TWork work;
                {
                    std::unique_lock guard(Mutex);
                    Ready.wait(guard, [&] { return Quit || !Queue.empty(); });
                    if (Queue.empty()) {
                        break;
                    }
                    work = Queue.front();
                    Queue.pop_front();
                    --Queued;
                }
                const auto start = HPNow();
                if (work.Release || !work.Action->CanHandleResult()) {
                    work.Action->Release(Owner.PCtx->ActorSystem);
                } else {
                    work.Action->Exec(Owner.PCtx->ActorSystem);
                }
                *Owner.Mon.DeviceCompletionThreadBusyTimeNs += HPNanoSeconds(HPNow() - start);
                *cpu = ThreadCPUTime();
                Owner.ReleaseSlot();
            }
            CompletionDevice = nullptr;
            return nullptr;
        }

        void Push(TWork work) {
            {
                std::lock_guard guard(Mutex);
                Queue.push_back(work);
                ++Queued;
            }
            Ready.notify_one();
        }

        void Stop() {
            {
                std::lock_guard guard(Mutex);
                Quit = true;
            }
            Ready.notify_one();
        }

        TEngineDeviceState& Owner;
        const std::size_t Index;
        std::mutex Mutex;
        std::condition_variable Ready;
        std::deque<TWork> Queue;
        std::atomic<std::size_t> Queued{0};
        bool Quit = false;
        bool Started = false;
    };

    struct TOperation final : IIOCompletion {
        std::shared_ptr<TEngineDeviceState> Owner;
        TIORequest Request;
        TCompletionAction* Action = nullptr;
        TCompletionAction* AfterPriorAction = nullptr;
        std::shared_ptr<std::promise<TIOResult>> Signal;
        bool Barrier = false;

        void Complete(const TIOResult& result) noexcept override {
            Owner->Complete(*this, result);
            delete this;
        }
    };

    struct TPublisherGuard {
        TEngineDeviceState& Owner;
        ~TPublisherGuard() {
            {
                std::lock_guard guard(Owner.SubmitMutex);
                --Owner.Publishers;
            }
            Owner.Space.notify_all();
        }
    };

    struct TSubmission {
        TIORequest Request;
        std::unique_ptr<TOperation> Operation;
        std::unique_ptr<TOperation> AfterPrior;
        bool Barrier = false;
    };

    TEngineDeviceState(const TString& path, TPDiskMon& mon, ui64 reordering,
            ui64 seekCost, ui64 inFlight, TDeviceMode::TFlags flags, ui32 maxQueued,
            ui32 completions, TIntrusivePtr<TSectorMap> sectorMap, ui64 bufferSize, bool readOnly, bool bytesFlight,
            std::optional<TCpuMask> affinity, std::shared_ptr<IIOEngine> engine)
        : Path(path)
        , Mon(mon)
        , Reordering(reordering)
        , SeekCost(seekCost)
        , InFlight(FastClp2(inFlight))
        , Flags(flags)
        , CompletionCount(completions)
        , SectorMap(std::move(sectorMap))
        , BufferSize(bufferSize)
        , ReadOnly(readOnly)
        , BytesFlight(bytesFlight)
        , Affinity(std::move(affinity))
        , Engine(std::move(engine))
        , MapEngine(dynamic_cast<ISectorMapIOEngine*>(Engine.get()))
        , Capacity(Max<ui64>(2, maxQueued) + 2 * InFlight + CompletionCount)
        , Idle(Mon.IdleLight)
    {
        Y_ENSURE(completions, "IOEngine requires at least one PDisk completion worker");
        Y_ENSURE(inFlight && bufferSize, "invalid IOEngine PDisk limits");
        Y_ENSURE(!(Flags & TDeviceMode::UseSpdk), "IOEngine does not support SPDK devices: " << Path);
        Y_ENSURE(bool(SectorMap) == bool(MapEngine),
            "SectorMap devices require the SectorMap IOEngine, and fd devices require an fd IOEngine: " << Path);
    }

    ~TEngineDeviceState() {
        Stop();
    }

    void Initialize(std::shared_ptr<TPDiskCtx> pCtx) {
        PCtx = std::move(pCtx);
        Accounting = std::make_unique<TPDiskIoAccounting>(PCtx, Mon, SeekCost, true);
        // Warm the cycle conversion on the creator, not on a shared I/O worker.
        HPCyclesNs(1);
        const auto error = TDeviceMode::Validate(Flags);
        Y_ENSURE(!error, error);
        if (SectorMap) {
            if (Flags & TDeviceMode::LockFile) {
                Locked = SectorMap->Lock();
                if (!Locked) {
                    LastErrno = EWOULDBLOCK;
                    Warning = "IOEngine could not lock SectorMap";
                    return;
                }
            }
        } else if (!OpenFile()) {
            return;
        }

        try {
            const TIOContextConfig config{
                .MaxInFlight = InFlight,
                .MaxInFlightBytes = BytesFlight ? 2 * BufferSize : 0,
                .MaxPending = Capacity,
            };
            Context = MapEngine ? MapEngine->CreateSectorMapContext(SectorMap, config)
                : CreateFileContext(config);
            for (std::size_t i = 0; i < CompletionCount; ++i) {
                auto worker = std::make_unique<TCompletionWorker>(*this, i);
                Workers.push_back(std::move(worker));
                Workers.back()->Start();
                Workers.back()->Started = true;
            }
            Initialized = true;
        } catch (const std::exception& exception) {
            LastErrno = ENODEV;
            Warning = TStringBuilder() << "IOEngine initialization failed: " << exception.what();
        }
    }

    bool OpenFile() {
#if defined(__linux__)
        File = TFileHandle(Path, OpenExisting | RdWr | DirectAligned | ::Sync);
        if (!File.IsOpen()) {
            LastErrno = errno;
            Warning = "IOEngine could not open device";
            return false;
        }
        if (Flags & TDeviceMode::LockFile) {
            for (unsigned attempt = 0; attempt < 5; ++attempt) {
                if (File.Flock(LOCK_EX | LOCK_NB) == 0) {
                    Locked = true;
                    break;
                }
                LastErrno = errno;
                if (errno != EWOULDBLOCK || attempt == 4) {
                    Warning = "IOEngine could not lock device";
                    return false;
                }
                Sleep(TDuration::Seconds(1));
            }
        }
        return true;
#else
        LastErrno = ENOSYS;
        Warning = "fd IOEngine-backed PDisk requires Linux";
        return false;
#endif
    }

    std::shared_ptr<IIOContext> CreateFileContext(const TIOContextConfig& config) {
#if defined(__linux__)
        return Engine->CreateIOContext(static_cast<FHANDLE>(File), config);
#else
        Y_UNUSED(config);
        Y_ABORT("fd IOEngine-backed PDisk requires Linux");
#endif
    }

    bool IsGood() const {
        return Initialized && !Stopping && !Error;
    }

    void Fail(const TString& reason) {
        if (!Stopping && !Error.exchange(true)) {
            PCtx->ActorSystem->Send(PCtx->PDiskActor,
                new TEvDeviceError(TStringBuilder() << PCtx->PDiskLogPrefix << reason));
            Context->CloseAsync();
            Space.notify_all();
        }
    }

    void ReleaseSlot() {
        {
            std::lock_guard guard(SubmitMutex);
            Y_ABORT_UNLESS(Outstanding);
            --Outstanding;
        }
        Space.notify_all();
    }

    bool Acquire(std::size_t count) {
        std::unique_lock guard(SubmitMutex);
        // The old void IBlockDevice interface cannot reject overload. Throttle
        // producers here, never a shared I/O worker. Completion reentrancy must
        // not wait on its own lane; it is charged to the same high-water mark.
        if (CompletionDevice != this) {
            Space.wait(guard, [&] {
                return !IsGood() || Outstanding + count <= Capacity;
            });
        }
        if (!IsGood()) {
            return false;
        }
        Outstanding += count;
        ++Publishers;
        return true;
    }

    void Dispatch(TCompletionAction* action, bool release, bool serial = false) {
        std::size_t lane = 0;
        if (!serial && action->CanBeExecutedInAdditionalCompletionThread) {
            for (std::size_t i = 1; i < Workers.size(); ++i) {
                if (Workers[i]->Queued < Workers[lane]->Queued) {
                    lane = i;
                }
            }
        }
        // No capacity wait and no arbitrary action execution on an I/O worker.
        Workers[lane]->Push({action, release});
    }

    void ChangeInFlight(const TIORequest& request, bool add, bool completed) {
        if (request.Operation == EIOOperation::Discard) {
            return;
        }
        const bool write = request.Operation == EIOOperation::Write;
        auto bytes = write ? Mon.DeviceInFlightBytesWrite : Mon.DeviceInFlightBytesRead;
        auto operations = write ? Mon.DeviceInFlightWrites : Mon.DeviceInFlightReads;
        if (add) {
            *bytes += request.Size;
            operations->Inc();
            if (write) {
                Mon.MaxDeviceInFlightWrites.Collect(*operations);
            } else {
                Mon.MaxDeviceInFlightReads.Collect(*operations);
            }
            Mon.DeviceTakeoffs->Inc();
        } else {
            *bytes -= request.Size;
            operations->Dec();
            Mon.DeviceLandings->Inc();
            if (completed) {
                if (write) {
                    *Mon.DeviceBytesWritten += request.Size;
                    Mon.DeviceWrites->Inc();
                    Mon.DeviceWritesSizes.Increment(request.Size);
                } else {
                    *Mon.DeviceBytesRead += request.Size;
                    Mon.DeviceReads->Inc();
                }
            }
        }
    }

    void Complete(TOperation& operation, const TIOResult& result) {
        const bool canceled = result.Error == ECANCELED;
        if (!operation.Barrier) {
            Idle.Decrement();
            ChangeInFlight(operation.Request, false, !canceled);
            if (result.Error && !canceled && operation.Request.Operation != EIOOperation::Discard) {
                LastErrno = result.Error;
                Mon.DeviceIoErrors->Inc();
            }
        }
        const auto now = std::chrono::steady_clock::now();
        auto completedAt = HPNow();
        if (result.CompletedAt != std::chrono::steady_clock::time_point{}) {
            const auto delay = std::chrono::duration_cast<std::chrono::nanoseconds>(now - result.CompletedAt).count();
            completedAt -= HPCyclesNs(Max<i64>(0, delay));
        }
        auto submittedAt = completedAt;
        if (result.SubmittedAt != std::chrono::steady_clock::time_point{}) {
            const auto duration = std::chrono::duration_cast<std::chrono::nanoseconds>(
                result.CompletedAt - result.SubmittedAt).count();
            submittedAt -= HPCyclesNs(Max<i64>(0, duration));
        }
        if (!operation.Barrier && operation.Request.Operation != EIOOperation::Discard && !canceled) {
            AtomicSet(Mon.LastDoneOperationTimestamp, completedAt);
            if (!result.Error && operation.Request.Size) {
                Mon.DeviceIoCompletionGeneration->fetch_add(1, std::memory_order_relaxed);
            }
            if (operation.Request.Operation == EIOOperation::Read && operation.Request.Size) {
                NSan::Unpoison(operation.Request.Data, operation.Request.Size);
                REQUEST_VALGRIND_MAKE_MEM_DEFINED(operation.Request.Data, operation.Request.Size);
            }
            TDeviceIoSample sample;
            sample.SubmitCycles = submittedAt;
            sample.CompleteCycles = completedAt;
            sample.Offset = operation.Request.Offset;
            sample.Size = operation.Request.Size;
            sample.IsWrite = operation.Request.Operation == EIOOperation::Write;
            sample.BaseCostNs = operation.Action ? operation.Action->CostNs : 0;
            Accounting->Account(sample);
            const auto duration = HPMilliSecondsFloat(completedAt - submittedAt);
            if (sample.IsWrite) {
                Mon.DeviceWriteDuration.Increment(duration);
            } else {
                Mon.DeviceReadDuration.Increment(duration);
            }
            Mon.L6.Set(duration > Reordering, AtomicGetAndIncrement(Mon.SeqnoL6));
        }
        if (operation.Signal) {
            if (result.Error && !Stopping && operation.Request.Operation != EIOOperation::Discard) {
                Fail(TStringBuilder() << "synchronous IOEngine operation failed: " << result.Error);
            }
            if (operation.Request.Operation == EIOOperation::Discard) {
                HandleDiscardResult(result);
            }
            ReleaseSlot();
            operation.Signal->set_value(result);
            return;
        }

        auto* action = operation.Action;
        action->SetResult(MapIOError(result.Error));
        action->GetTime = completedAt;
        action->SubmitTime = submittedAt;
        if (operation.Barrier) {
            LWTRACK(PDiskDeviceGetFromWaiting, action->Orbit);
        } else {
            LWTRACK(PDiskDeviceGetFromDevice, action->Orbit);
            if (operation.AfterPriorAction) {
                // The context cannot invoke this prefix callback until the
                // current data callback has retired.
                operation.AfterPriorAction->GetTime = completedAt;
                operation.AfterPriorAction->SubmitTime = submittedAt;
                LWTRACK(PDiskDeviceGetFromDevice, operation.AfterPriorAction->Orbit);
            }
        }
        if (result.Error) {
            action->SetErrorReason(TStringBuilder() << "IOEngine error# " << result.Error
                << " offset# " << operation.Request.Offset << " size# " << operation.Request.Size);
        }
        if (operation.Request.Operation == EIOOperation::Discard && !operation.Barrier) {
            HandleDiscardResult(result);
            // Preserve PDisk's best-effort trim policy.
            if (!canceled) {
                action->SetResult(EIoResult::Ok);
            }
        } else if (!operation.Barrier) {
            if (result.Error && !canceled) {
                if (!action->CanHandleResult() && !FailedCompletionReason) {
                    FailedCompletionReason = action->ErrorReason;
                    Fail(FailedCompletionReason);
                }
            }
        } else {
            Mon.DeviceFlushDuration.Increment(HPMilliSecondsFloat(HPNow() - action->GetTime));
            if (FailedCompletionReason) {
                action->SetResult(EIoResult::IOError);
                action->SetErrorReason(TStringBuilder() << "an earlier device operation failed: "
                    << FailedCompletionReason);
            }
        }
        Dispatch(action, canceled);
    }

    void HandleDiscardResult(const TIOResult& result) {
        if (result.Error == EOPNOTSUPP || result.Error == ENOTTY) {
            TrimEnabled = false;
        }
        if (result.SubmittedAt != std::chrono::steady_clock::time_point{}) {
            Mon.DeviceTrimDuration.Increment(std::chrono::duration<double, std::milli>(
                result.CompletedAt - result.SubmittedAt).count());
        }
    }

    void Reject(TSubmission submission) {
        auto release = [&](std::unique_ptr<TOperation>& operation) {
            if (!operation) {
                return;
            }
            if (!operation->Barrier) {
                Idle.Decrement();
                ChangeInFlight(operation->Request, false, false);
            }
            if (operation->Signal) {
                ReleaseSlot();
                TIOResult result;
                result.Error = ECANCELED;
                operation->Signal->set_value(result);
            } else {
                operation->Action->SetResult(EIoResult::IOError);
                operation->Action->SetErrorReason("IOEngine device is stopped");
                Dispatch(operation->Action, true);
            }
        };
        release(submission.Operation);
        release(submission.AfterPrior);
    }

    void Pump() {
        while (true) {
            TSubmission submission;
            {
                std::lock_guard guard(SubmitMutex);
                if (Stopping || Pending.empty()) {
                    Pumping = false;
                    Space.notify_all();
                    return;
                }
                submission = std::move(Pending.front());
                Pending.pop_front();
            }
            auto* operation = submission.Operation.release();
            auto* prefix = submission.AfterPrior.release();
            const auto admitted = submission.Barrier ? Context->Barrier(operation)
                : Context->Submit(submission.Request, operation, prefix);
            if (admitted == EIOAdmission::Accepted) {
                continue; // Both callbacks can already have destroyed their objects.
            }
            submission.Operation.reset(operation);
            submission.AfterPrior.reset(prefix);
            if (admitted == EIOAdmission::Closed) {
                if (!Stopping) {
                    Fail("IOEngine context closed unexpectedly");
                }
                Reject(std::move(submission));
                continue;
            }
            const std::size_t slots = prefix ? 2 : 1;
            {
                std::lock_guard guard(SubmitMutex);
                Pending.push_front(std::move(submission));
                Waiting = true;
                Pumping = false;
                Space.notify_all();
            }
            Context->NotifyWhenReady([weak = weak_from_this()] {
                if (auto self = weak.lock()) {
                    bool pump = false;
                    {
                        std::lock_guard guard(self->SubmitMutex);
                        self->Waiting = false;
                        if (!self->Stopping && !self->Pumping && !self->Pending.empty()) {
                            self->Pumping = true;
                            pump = true;
                        }
                    }
                    if (pump) {
                        self->Pump();
                    }
                }
            }, slots);
            return;
        }
    }

    void Queue(const TIORequest& request, TCompletionAction* action, bool barrier,
            NWilson::TTraceId* traceId = nullptr,
            std::shared_ptr<std::promise<TIOResult>> signal = {}) {
        Y_VERIFY(action || signal);
        if (!barrier && request.Operation != EIOOperation::Discard && request.Data && request.Size) {
            Y_VERIFY(intptr_t(request.Data) % 512 == 0);
            if (request.Operation == EIOOperation::Read) {
                REQUEST_VALGRIND_CHECK_MEM_IS_ADDRESSABLE(request.Data, request.Size);
            } else {
                REQUEST_VALGRIND_CHECK_MEM_IS_DEFINED(request.Data, request.Size);
            }
        }
        auto* flush = action ? std::exchange(action->FlushAction, nullptr) : nullptr;
        const std::size_t slots = flush ? 2 : 1;
        if (!Acquire(slots)) {
            if (flush) {
                flush->Release(PCtx->ActorSystem);
            }
            if (action) {
                action->Release(PCtx->ActorSystem);
            }
            if (signal) {
                TIOResult result;
                result.Error = ECANCELED;
                signal->set_value(result);
            }
            return;
        }
        TPublisherGuard publisher{*this};
        TSubmission submission;
        submission.Request = request;
        submission.Barrier = barrier;
        auto make = [&](TCompletionAction* completion, bool isBarrier) {
            auto operation = std::make_unique<TOperation>();
            operation->Owner = shared_from_this();
            operation->Request = request;
            operation->Action = completion;
            operation->Barrier = isBarrier;
            return operation;
        };
        submission.Operation = make(action, barrier);
        submission.Operation->Signal = std::move(signal);
        if (traceId && action) {
            action->TraceId = std::move(*traceId);
        }
        if (flush) {
            submission.AfterPrior = make(flush, true);
            submission.Operation->AfterPriorAction = flush;
        }
        bool pump = false;
        {
            std::lock_guard guard(SubmitMutex);
            if (!barrier) {
                Idle.Increment();
                ChangeInFlight(request, true, false);
            }
            Pending.push_back(std::move(submission));
            if (!Pumping && !Waiting) {
                Pumping = true;
                pump = true;
            }
        }
        if (pump) {
            Pump();
        }
    }

    void Sync(const TIORequest& request) {
        auto promise = std::make_shared<std::promise<TIOResult>>();
        auto done = promise->get_future();
        Queue(request, nullptr, false, nullptr, promise);
        done.get(); // Signaled directly by native completion, never by this lane.
    }

    void Noop(TCompletionAction* action, bool serial = false) {
        Y_VERIFY(action);
        if (!Acquire(1)) {
            action->Release(PCtx->ActorSystem);
            return;
        }
        TPublisherGuard publisher{*this};
        action->SetResult(EIoResult::Ok);
        Dispatch(action, false, serial);
    }

    void Stop() {
        std::lock_guard stopGuard(StopMutex);
        if (Stopped) {
            return;
        }
        Y_ABORT_UNLESS(CompletionDevice != this, "cannot stop a PDisk from its completion worker");
        Stopping = true;
        Space.notify_all();
        {
            std::unique_lock guard(SubmitMutex);
            Space.wait(guard, [&] { return !Pumping && !Publishers; });
        }
        if (Context) {
            Context->CloseAsync().get();
        }
        std::deque<TSubmission> pending;
        {
            std::lock_guard guard(SubmitMutex);
            pending.swap(Pending);
        }
        for (auto& submission : pending) {
            Reject(std::move(submission));
        }
        for (auto& worker : Workers) {
            worker->Stop();
        }
        for (auto& worker : Workers) {
            if (worker->Started) {
                worker->Join();
            }
        }
        Workers.clear();
        {
            std::lock_guard guard(FileMutex);
            if (Locked) {
                if (SectorMap) {
                    SectorMap->Unlock();
                } else {
                    File.Flock(LOCK_UN);
                }
                Locked = false;
            }
            if (File.IsOpen()) {
                File.Close();
            }
        }
        Initialized = false;
        Stopped = true;
    }

    const TString Path;
    TPDiskMon& Mon;
    const ui64 Reordering;
    const ui64 SeekCost;
    const std::size_t InFlight;
    const TDeviceMode::TFlags Flags;
    const ui32 CompletionCount;
    const TIntrusivePtr<TSectorMap> SectorMap;
    const ui64 BufferSize;
    const bool ReadOnly;
    const bool BytesFlight;
    const std::optional<TCpuMask> Affinity;
    const std::shared_ptr<IIOEngine> Engine;
    ISectorMapIOEngine* const MapEngine;
    const std::size_t Capacity;
    std::shared_ptr<TPDiskCtx> PCtx;
    std::shared_ptr<IIOContext> Context;
    TFileHandle File;
    TIdleCounter Idle;
    std::unique_ptr<TPDiskIoAccounting> Accounting;
    std::vector<std::unique_ptr<TCompletionWorker>> Workers;
    std::mutex SubmitMutex;
    std::condition_variable Space;
    std::deque<TSubmission> Pending;
    std::size_t Outstanding = 0;
    std::size_t Publishers = 0;
    bool Pumping = false;
    bool Waiting = false;
    std::mutex StopMutex;
    std::mutex FileMutex;
    bool Stopped = false;
    bool Locked = false;
    std::atomic<bool> Stopping{false};
    std::atomic<bool> Initialized{false};
    std::atomic<bool> Error{false};
    std::atomic<bool> TrimEnabled{true};
    std::atomic<int> LastErrno{0};
    TString Warning;
    TString FailedCompletionReason; // IOContext serializes its raw callbacks.
    std::optional<TDriveData> DriveData;
};

class TEngineBlockDevice final : public IBlockDevice {
public:
    explicit TEngineBlockDevice(std::shared_ptr<TEngineDeviceState> state)
        : State(std::move(state))
    {}

    ~TEngineBlockDevice() override { State->Stop(); }
    void Initialize(std::shared_ptr<TPDiskCtx> pCtx) override { State->Initialize(std::move(pCtx)); }
    bool IsGood() override { return State->IsGood(); }
    int GetLastErrno() override { return State->LastErrno; }
    ui32 GetPDiskId() override { return State->PCtx->PDiskId; }
    bool GetIsTrimEnabled() override { return State->TrimEnabled; }
    void Stop() override { State->Stop(); }
    void ClearCache() override {}
    void EraseCacheRange(ui64, ui64) override {}

    void PreadAsync(void* data, ui32 size, ui64 offset, TCompletionAction* action,
            TReqId, NWilson::TTraceId* traceId) override {
        State->Queue({EIOOperation::Read, data, size, offset}, action, false, traceId);
    }
    void CachedPreadAsync(void* data, ui32 size, ui64 offset, TCompletionAction* action,
            TReqId reqId, NWilson::TTraceId* traceId) override {
        PreadAsync(data, size, offset, action, reqId, traceId);
    }
    void PwriteAsync(const void* data, ui64 size, ui64 offset, TCompletionAction* action,
            TReqId, NWilson::TTraceId* traceId) override {
        Y_VERIFY(!State->ReadOnly);
        State->Queue({EIOOperation::Write, const_cast<void*>(data), size, offset}, action, false, traceId);
    }
    void FlushAsync(TCompletionAction* action, TReqId) override {
        Y_VERIFY(!State->ReadOnly);
        State->Queue({}, action, true);
    }
    void NoopAsync(TCompletionAction* action, TReqId) override { State->Noop(action); }
    void NoopAsyncHackForLogReader(TCompletionAction* action, TReqId) override { State->Noop(action, true); }
    void TrimAsync(ui64 size, ui64 offset, TCompletionAction* action, TReqId) override {
        Y_VERIFY(!State->ReadOnly);
        if (!State->TrimEnabled) {
            State->Noop(action);
            return;
        }
        State->Queue({EIOOperation::Discard, nullptr, size, offset}, action, false);
    }
    void PreadSync(void* data, ui32 size, ui64 offset, TReqId, NWilson::TTraceId*) override {
        State->Sync({EIOOperation::Read, data, size, offset});
    }
    void PwriteSync(const void* data, ui64 size, ui64 offset, TReqId, NWilson::TTraceId*) override {
        Y_VERIFY(!State->ReadOnly);
        State->Sync({EIOOperation::Write, const_cast<void*>(data), size, offset});
    }
    void TrimSync(ui64 size, ui64 offset) override {
        Y_VERIFY(!State->ReadOnly);
        State->Sync({EIOOperation::Discard, nullptr, size, offset});
    }
    TFileHandle DuplicateFd() override {
        std::lock_guard guard(State->FileMutex);
        return !State->Stopping && State->File.IsOpen()
            ? TFileHandle(State->File.Duplicate()) : TFileHandle{};
    }
    void SetWriteCache(bool enabled) override {
        std::lock_guard guard(State->FileMutex);
        if (!State->Stopping && State->File.IsOpen()) {
            TStringStream details;
            ::NKikimr::NPDisk::SetWriteCache(State->File, State->Path, enabled, &details);
        }
    }
    TDriveData GetDriveData() override {
        if (!State->DriveData) {
            TStringStream details;
            State->DriveData = ::NKikimr::NPDisk::GetDriveData(State->Path, &details);
        }
        return State->DriveData.value_or(TDriveData{});
    }
    TString DebugInfo() override {
        return TStringBuilder() << " IOEngine Path# " << State->Path.Quote()
            << " IsGood# " << State->IsGood() << " LastErrno# " << State->LastErrno.load()
            << " Warning# " << State->Warning.Quote();
    }

private:
    const std::shared_ptr<TEngineDeviceState> State;
};

} // anonymous namespace

IBlockDevice* CreateIOEngineBlockDevice(const TString& path, TPDiskMon& mon,
        ui64 reorderingCycles, ui64 seekCostNs, ui64 deviceInFlight,
        TDeviceMode::TFlags flags, ui32 maxQueuedCompletionActions, ui32 completionThreadsCount,
        TIntrusivePtr<TSectorMap> sectorMap, ui64 bufferSize, bool readOnly, bool useBytesFlightControl,
        std::optional<TCpuMask> threadAffinity, std::shared_ptr<IIOEngine> engine) {
    return new TEngineBlockDevice(std::make_shared<TEngineDeviceState>(path, mon,
        reorderingCycles, seekCostNs, deviceInFlight, flags, maxQueuedCompletionActions,
        completionThreadsCount, std::move(sectorMap), bufferSize, readOnly, useBytesFlightControl,
        std::move(threadAffinity), std::move(engine)));
}

} // namespace NKikimr::NPDisk
