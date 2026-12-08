#include "../private.h"
#include "../linux.h"
#include "uring_engine.h"
#include "../../liburing_compat.h"

#include <cerrno>
#include <climits>
#include <exception>
#include <cstring>
#include <limits>
#include <system_error>

namespace NKikimr::NPDisk::NIOEnginePrivate {
namespace {

class TUringBackend final : public IWorkerBackend {
public:
    ~TUringBackend() override {
        Destroy();
    }

    void Setup(std::size_t queueDepth) override {
        if (queueDepth > INT_MAX) {
            throw std::invalid_argument("io_uring queue depth is too large");
        }
        const int result = io_uring_queue_init(queueDepth, &Ring, 0);
        if (result < 0) {
            throw std::system_error(-result, std::generic_category(), "IOEngine io_uring_queue_init");
        }
        Initialized = true;
        QueueDepth = queueDepth;
        const int registered = io_uring_register_eventfd(&Ring, Wakeup.GetFd());
        if (registered < 0) {
            throw std::system_error(-registered, std::generic_category(), "IOEngine io_uring_register_eventfd");
        }
    }

    int Submit(std::span<const TBackendRequest> requests) override {
        std::size_t prepared = 0;
        for (const auto& request : requests) {
            if (request.Request.Size > std::numeric_limits<unsigned>::max()) {
                if (!prepared) {
                    return -EINVAL;
                }
                break;
            }
            auto* sqe = GetSqe();
            if (!sqe) {
                break;
            }
            const auto size = static_cast<unsigned>(request.Request.Size);
            if (request.Request.Operation == EIOOperation::Read) {
                io_uring_prep_read(sqe, request.Fd, request.Request.Data, size, request.Request.Offset);
            } else {
                io_uring_prep_write(sqe, request.Fd, request.Request.Data, size, request.Request.Offset);
            }
            io_uring_sqe_set_data(sqe, request.Cookie);
            ++prepared;
        }
        Flush();
        // Prepared SQEs have transferred ownership even if enter submitted only
        // a prefix or returned EINTR/EAGAIN. Requeueing them would duplicate I/O.
        return prepared;
    }

    bool SupportsAsyncDiscard() const override {
        return true;
    }

    int SubmitDiscard(const TBackendRequest& request) override {
        auto* sqe = GetSqe();
        if (!sqe) {
            return -EAGAIN;
        }
        io_uring_prep_cmd_discard(sqe, request.Fd, request.Request.Offset, request.Request.Size);
        io_uring_sqe_set_data(sqe, request.Cookie);
        Flush();
        return 1;
    }

    int GetEvents(std::span<TBackendCompletion> events) override {
        Flush();
        std::size_t count = 0;
        while (count < events.size()) {
            io_uring_cqe* cqe = nullptr;
            const int result = io_uring_peek_cqe(&Ring, &cqe);
            if (result == -EAGAIN) {
                break;
            }
            if (result == -EINTR) {
                return count ? static_cast<int>(count) : -EINTR;
            }
            if (result < 0 || !cqe || !Outstanding) {
                std::terminate();
            }
            events[count++] = {io_uring_cqe_get_data(cqe), cqe->res};
            io_uring_cqe_seen(&Ring, cqe);
            --Outstanding;
        }
        return count;
    }

    bool HasPendingSubmissions() const override {
        return Initialized && io_uring_sq_ready(&Ring);
    }

    void Wake() noexcept override {
        Wakeup.Wake();
    }

    void Wait(bool retry) override {
        Wakeup.Wait(retry);
    }

    void Destroy() override {
        if (Initialized) {
            if (Outstanding) {
                // A timeout or failed enter cannot retire caller-owned buffers.
                std::terminate();
            }
            io_uring_queue_exit(&Ring);
            Initialized = false;
        }
    }

private:
    io_uring_sqe* GetSqe() {
        if (Outstanding == QueueDepth) {
            return nullptr;
        }
        auto* sqe = io_uring_get_sqe(&Ring);
        if (sqe) {
            std::memset(sqe, 0, sizeof(*sqe));
            ++Outstanding;
        }
        return sqe;
    }

    void Flush() {
        if (io_uring_sq_ready(&Ring)) {
            const int result = io_uring_submit(&Ring);
            if (result < 0 && result != -EINTR && result != -EAGAIN) {
                std::terminate();
            }
        }
    }

    TWorkerWakeup Wakeup;
    io_uring Ring{};
    std::size_t QueueDepth = 0;
    std::size_t Outstanding = 0;
    bool Initialized = false;
};

} // anonymous namespace

std::unique_ptr<IWorkerBackend> CreateUringBackend() {
    return std::make_unique<TUringBackend>();
}

} // namespace NKikimr::NPDisk::NIOEnginePrivate

namespace NKikimr::NPDisk {

std::shared_ptr<IIOEngine> CreateUringIOEngine(const TUringIOEngineConfig& config) {
    return NIOEnginePrivate::CreateIOEngine({
        .Workers = config.Workers,
        .QueueDepth = config.QueueDepth,
        .BatchSize = config.BatchSize,
        .DiscardWorkers = config.FallbackDiscardWorkers,
    }, [](std::size_t) {
        return NIOEnginePrivate::CreateUringBackend();
    });
}

} // namespace NKikimr::NPDisk
