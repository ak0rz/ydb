#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>

namespace NKikimr::NPDisk {

enum class EIOOperation {
    Read,
    Write,
    Discard,
};

enum class EIOAdmission {
    Accepted,
    Busy,
    Closed,
};

struct TIORequest {
    EIOOperation Operation = EIOOperation::Read;
    void* Data = nullptr;
    std::uint64_t Size = 0;
    std::uint64_t Offset = 0;
};

struct TIOResult {
    // Positive errno, or zero. A successful data request covers its entire size.
    int Error = 0;
    std::uint64_t BytesTransferred = 0;
    std::chrono::steady_clock::time_point SubmittedAt;
    std::chrono::steady_clock::time_point CompletedAt;
};

class IIOCompletion {
public:
    virtual ~IIOCompletion() = default;
    // Serialized with other completions on the same IOContext, but not bound to
    // a particular thread. Must not block. May destroy this completion object.
    virtual void Complete(const TIOResult& result) noexcept = 0;
};

struct TIOContextConfig {
    std::size_t MaxInFlight = 128;
    // Zero disables the byte limit. An oversized request is charged this limit.
    std::uint64_t MaxInFlightBytes = 0;
    // Includes queued operations, running callbacks, and completion barriers.
    std::size_t MaxPending = 1024;
};

class IIOContext {
public:
    virtual ~IIOContext() = default;

    // Accepted transfers both completion objects; either callback may race with
    // the return. Busy/Closed transfer neither and deliver no callbacks.
    // afterPrior, when supplied, waits for the read/write prefix ending at this
    // request, without delaying later I/O dispatch. Not valid for discard.
    // Buffers must remain valid through completion, including queued cancellation.
    virtual EIOAdmission Submit(const TIORequest& request, IIOCompletion* completion,
        IIOCompletion* afterPrior = nullptr) = 0;

    // Snapshot this context's accepted read/write prefix. Not fsync; excludes
    // discard and requests issued through other contexts on the same device.
    virtual EIOAdmission Barrier(IIOCompletion* completion) = 0;

    // At most one waiter per context. Called outside locks when there is space
    // or admission closes. May run immediately on the calling thread.
    // Must not throw, block or wait for close/stop. Notifications registered before
    // closure are retired by CloseAsync; calls after closure are caller-thread
    // hints and cannot extend an already completed close.
    virtual void NotifyWhenReady(std::function<void()> callback,
        std::size_t requiredSlots = 1) = 0;

    // Idempotently closes admission, cancels queued work, and waits for running
    // operations AND callbacks, including discard. Never wait
    // for this future from an engine callback. Retained closed contexts are safe.
    virtual std::shared_future<void> CloseAsync() = 0;
};

struct TIOEngineStats {
    std::uint64_t Accepted = 0;
    std::uint64_t Completed = 0;
    std::uint64_t NativeSubmissions = 0;
    std::uint64_t AsyncDiscards = 0;
    std::uint64_t FallbackDiscards = 0;
    std::size_t Workers = 0;
    std::size_t StartedDiscardWorkers = 0;
};

class IIOEngine {
public:
    virtual ~IIOEngine() = default;

    // For fd-backed engines, the caller owns fd and must keep it open until
    // CloseAsync has completed. Other engines can expose a typed binding instead.
    // No file opening, locking, actor-system or PDisk dependency is introduced.
    // The context's concrete type, state tracking and execution model belong to
    // the engine implementation; callers rely only on the IIOContext contract.
    virtual std::shared_ptr<IIOContext> CreateIOContext(int fd,
        const TIOContextConfig& config = {}) = 0;

    // Only the engine owner stops it. Closing one context never stops workers.
    // StopAsync also closes every remaining context. Destruction joins workers;
    // do not destroy the last engine owner from an engine callback.
    virtual std::shared_future<void> StopAsync() = 0;
    virtual TIOEngineStats GetStats() const = 0;
};

} // namespace NKikimr::NPDisk
