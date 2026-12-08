#include "../private.h"
#include "../linux.h"
#include "libaio_engine.h"

#include <libaio.h>

#include <cerrno>
#include <climits>
#include <system_error>
#include <unordered_map>

namespace NKikimr::NPDisk::NIOEnginePrivate {
namespace {

class TLibaioBackend final : public IWorkerBackend {
public:
    ~TLibaioBackend() override {
        Destroy();
    }

    void Setup(std::size_t queueDepth) override {
        if (queueDepth > INT_MAX) {
            throw std::invalid_argument("libaio queue depth is too large");
        }
        const int result = io_setup(static_cast<int>(queueDepth), &Aio);
        if (result < 0) {
            throw std::system_error(-result, std::generic_category(), "IOEngine io_setup");
        }
    }

    int Submit(std::span<const TBackendRequest> requests) override {
        std::vector<iocb*> blocks;
        blocks.reserve(requests.size());
        for (const auto& request : requests) {
            auto block = std::make_unique<iocb>();
            if (request.Request.Operation == EIOOperation::Read) {
                io_prep_pread(block.get(), request.Fd, request.Request.Data,
                    request.Request.Size, request.Request.Offset);
            } else {
                io_prep_pwrite(block.get(), request.Fd, request.Request.Data,
                    request.Request.Size, request.Request.Offset);
            }
            block->data = request.Cookie;
            io_set_eventfd(block.get(), Wakeup.GetFd());
            blocks.push_back(block.get());
            Blocks.emplace(request.Cookie, std::move(block));
        }
        const int result = io_submit(Aio, blocks.size(), blocks.data());
        const std::size_t accepted = result > 0 ? result : 0;
        for (std::size_t i = accepted; i < requests.size(); ++i) {
            Blocks.erase(requests[i].Cookie);
        }
        return result;
    }

    bool SupportsAsyncDiscard() const override {
        return false;
    }

    int SubmitDiscard(const TBackendRequest&) override {
        return -EOPNOTSUPP;
    }

    int GetEvents(std::span<TBackendCompletion> events) override {
        std::vector<io_event> native(events.size());
        timespec timeout{};
        int count = io_getevents(Aio, 0, native.size(), native.data(), &timeout);
        if (count < 0) {
            return count;
        }
        for (int i = 0; i < count; ++i) {
            const auto cookie = native[i].data;
            events[i] = {cookie, static_cast<std::int64_t>(native[i].res)};
            if (native[i].res2) {
                events[i].Result = -EIO;
            }
            Blocks.erase(cookie);
        }
        return count;
    }

    void Wake() noexcept override {
        Wakeup.Wake();
    }

    void Wait(bool retry) override {
        Wakeup.Wait(retry);
    }

    void Destroy() override {
        if (Aio) {
            if (io_destroy(Aio) < 0) {
                std::terminate();
            }
            Aio = {};
        }
        Blocks.clear();
    }

private:
    TWorkerWakeup Wakeup;
    io_context_t Aio{};
    std::unordered_map<void*, std::unique_ptr<iocb>> Blocks;
};

} // anonymous namespace

std::unique_ptr<IWorkerBackend> CreateLibaioBackend() {
    return std::make_unique<TLibaioBackend>();
}

} // namespace NKikimr::NPDisk::NIOEnginePrivate

namespace NKikimr::NPDisk {

std::shared_ptr<IIOEngine> CreateLibaioIOEngine(const TLibaioIOEngineConfig& config) {
    return NIOEnginePrivate::CreateIOEngine({
        .Workers = config.Workers,
        .QueueDepth = config.QueueDepth,
        .BatchSize = config.BatchSize,
        .DiscardWorkers = config.DiscardWorkers,
    }, [](std::size_t) {
        return NIOEnginePrivate::CreateLibaioBackend();
    });
}

} // namespace NKikimr::NPDisk
