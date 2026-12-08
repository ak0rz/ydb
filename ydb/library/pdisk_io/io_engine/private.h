#pragma once

#include "io_engine.h"

#include <span>
#include <vector>

namespace NKikimr::NPDisk::NIOEnginePrivate {

struct TBackendRequest {
    TIORequest Request;
    int Fd = -1;
    void* Cookie = nullptr;
};

struct TBackendCompletion {
    void* Cookie = nullptr;
    std::int64_t Result = 0; // byte count / zero for discard / negative errno
};

// Private syscall seam. Wake must be thread-safe; all other calls belong to one
// worker. Accepted native requests remain owned until GetEvents returns them.
class IWorkerBackend {
public:
    virtual ~IWorkerBackend() = default;
    virtual void Setup(std::size_t queueDepth) = 0;
    virtual int Submit(std::span<const TBackendRequest> requests) = 0;
    virtual bool SupportsAsyncDiscard() const = 0;
    virtual int SubmitDiscard(const TBackendRequest& request) = 0;
    virtual int GetEvents(std::span<TBackendCompletion> events) = 0;
    virtual bool HasPendingSubmissions() const { return false; }
    virtual void Wake() noexcept = 0;
    virtual void Wait(bool retry) = 0;
    virtual void Destroy() = 0;
};

using TBackendFactory = std::function<std::unique_ptr<IWorkerBackend>(std::size_t worker)>;
using TDiscardFunction = std::function<int(int fd, std::uint64_t offset, std::uint64_t size)>;

// Optional shared implementation utility, not a threading requirement of
// IIOEngine/IIOContext. Concrete engines own their configuration and may choose
// a different executor/threading model.
struct TWorkerPoolConfig {
    std::size_t Workers = 1;
    std::size_t QueueDepth = 128;
    std::size_t BatchSize = 32;
    std::size_t DiscardWorkers = 1;
};

int DiscardSync(int fd, std::uint64_t offset, std::uint64_t size);

std::shared_ptr<IIOEngine> CreateIOEngine(const TWorkerPoolConfig& config,
    TBackendFactory factory, TDiscardFunction discard = DiscardSync);

} // namespace NKikimr::NPDisk::NIOEnginePrivate
