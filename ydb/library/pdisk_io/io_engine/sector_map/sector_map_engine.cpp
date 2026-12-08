#include "sector_map_engine.h"

#include <ydb/library/pdisk_io/sector_map.h>

#include <algorithm>
#include <cerrno>
#include <condition_variable>
#include <deque>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace NKikimr::NPDisk {
namespace {

using TClock = std::chrono::steady_clock;
using namespace std::chrono_literals;

class TContext;

struct TJob {
    std::shared_ptr<TContext> Context;
    bool Discard;
};

using TJobs = std::multimap<TClock::time_point, TJob>;

struct TState {
    const TSectorMapIOEngineConfig Config;

    // Protects admission, context bookkeeping and the deadline queue, never
    // map access or callbacks. In particular a stalled map cannot hold this lock.
    std::mutex Mutex;
    std::condition_variable Wake;
    TJobs Jobs;
    std::vector<std::weak_ptr<TContext>> Contexts;
    bool Stopping = false;
    bool Stopped = false;
    TIOEngineStats Stats;
    std::size_t RunningWorkers = 0;
    std::size_t ActiveNotifications = 0;
    std::promise<void> StopPromise;
    const std::shared_future<void> StopFuture = StopPromise.get_future().share();

    explicit TState(TSectorMapIOEngineConfig config)
        : Config(config)
    {}

    void Run();
    std::shared_future<void> Stop();

    bool Drained() const {
        return Stopping && Stats.Completed == Stats.Accepted && !ActiveNotifications;
    }

    void CheckStop() {
        if (Drained() && !Stopped) {
            if (RunningWorkers) {
                Wake.notify_all();
            } else {
                Stopped = true;
                StopPromise.set_value();
            }
        }
    }
};

struct TOperation {
    TIORequest Request;
    IIOCompletion* Completion = nullptr;
    TIOResult Result;
    TIOResult* PrefixResult = nullptr;
    std::uint64_t Ticket = 0;
    std::uint64_t ChargedBytes = 0;
    TClock::time_point Deadline;
    bool PrevInProgress = false;
    bool Dispatched = false;
};

struct TLane {
    std::deque<TOperation> Queue;
    std::optional<TJobs::iterator> Job;
    bool Running = false;
};

class TContext final : public IIOContext, public std::enable_shared_from_this<TContext> {
public:
    TContext(std::shared_ptr<TState> state, TIntrusivePtr<TSectorMap> map, TIOContextConfig config)
        : State(std::move(state))
        , Map(std::move(map))
        , Config(config)
        , RandomWait(Map->ImitateRandomWait)
        , TimedData(RandomWait.has_value() || Map->GetDiskModeParams())
    {
        if (TimedData && !State->Config.DelayWorkers) {
            throw std::invalid_argument("SectorMap latency simulation requires delay workers");
        }
    }

    EIOAdmission Submit(const TIORequest&, IIOCompletion*, IIOCompletion*) override;
    EIOAdmission Barrier(IIOCompletion*) override;
    void NotifyWhenReady(std::function<void()>, std::size_t) override;
    std::shared_future<void> CloseAsync() override;

    void BeginClose();
    void Progress(std::unique_lock<std::mutex>&);
    TLane& Lane(bool discard) { return discard ? Discards : Data; }
    void RunOperation(std::unique_lock<std::mutex>&, bool discard);

private:
    bool Asynchronous(bool discard) const {
        return TimedData || (discard && State->Config.SimulateTrimDelay);
    }

    std::uint64_t Charge(const TOperation& operation) const {
        return std::min(operation.Request.Size, Config.MaxInFlightBytes);
    }

    bool CanDispatch(bool discard);
    TIOResult Execute(const TOperation&) noexcept;
    TIOResult& AddBarrier(IIOCompletion*);
    void ReleaseBarriers();
    void CheckClose();
    void RunNotification(std::unique_lock<std::mutex>&, std::function<void()>, bool tracked) noexcept;

    const std::shared_ptr<TState> State;
    const TIntrusivePtr<TSectorMap> Map;
    const TIOContextConfig Config;
    const std::optional<std::pair<TDuration, TDuration>> RandomWait;
    const bool TimedData;
    TClock::time_point LatestDeadline;
    std::uint64_t ErrorCounter = 0; // Only the single running data operation uses it.

    TLane Data;
    TLane Discards;
    bool DiscardInFlight = false;
    std::size_t InFlight = 0;
    std::uint64_t InFlightBytes = 0;
    std::size_t Pending = 0;
    std::uint64_t LastTicket = 0;
    std::set<std::uint64_t> Outstanding;
    std::deque<std::pair<std::uint64_t, TOperation>> Barriers;
    std::deque<TOperation> Results;
    bool Draining = false;
    bool Closing = false;
    bool Closed = false;
    std::function<void()> Ready;
    std::size_t ReadySlots = 1;
    std::size_t ActiveNotifications = 0;
    std::promise<void> ClosePromise;
    const std::shared_future<void> CloseFuture = ClosePromise.get_future().share();
};

TClock::time_point AddDelay(TClock::time_point base, ui64 microseconds) {
    const auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(
        TClock::time_point::max() - base);
    return base + std::chrono::microseconds(std::min<ui64>(microseconds, remaining.count()));
}

EIOAdmission TContext::Submit(const TIORequest& request, IIOCompletion* completion, IIOCompletion* afterPrior) {
    const bool discard = request.Operation == EIOOperation::Discard;
    if (!completion || completion == afterPrior || (discard && afterPrior)
            || (!discard && request.Operation != EIOOperation::Read && request.Operation != EIOOperation::Write)) {
        throw std::invalid_argument("invalid SectorMap operation or completion");
    }
    auto self = shared_from_this();
    std::unique_lock lock(State->Mutex);
    if (Closing) {
        return EIOAdmission::Closed;
    }
    const std::size_t slots = afterPrior ? 2 : 1;
    if (slots > Config.MaxPending - Pending) {
        return EIOAdmission::Busy;
    }

    TOperation op;
    op.Request = request;
    op.Completion = completion;
    if (!discard) {
        op.PrevInProgress = Data.Running || !Data.Queue.empty();
        if (RandomWait) {
            const auto range = RandomWait->second.MicroSeconds();
            const auto base = std::max(LatestDeadline, TClock::now());
            const auto minimum = AddDelay(base, RandomWait->first.MicroSeconds());
            LatestDeadline = op.Deadline = AddDelay(minimum, range ? RandomNumber<ui64>(range) : 0);
        }
        op.Ticket = ++LastTicket;
        Outstanding.insert(op.Ticket);
        if (afterPrior) {
            op.PrefixResult = &AddBarrier(afterPrior);
        }
    }
    Lane(discard).Queue.push_back(std::move(op));
    Pending += slots;
    State->Stats.Accepted += slots;
    Progress(lock);
    return EIOAdmission::Accepted;
}

TIOResult& TContext::AddBarrier(IIOCompletion* completion) {
    auto& op = Barriers.emplace_back(LastTicket, TOperation{}).second;
    op.Completion = completion;
    op.Result.SubmittedAt = TClock::now();
    // A deque append leaves references valid. An attached barrier cannot be
    // released until this very operation retires and has filled in its result.
    return op.Result;
}

EIOAdmission TContext::Barrier(IIOCompletion* completion) {
    if (!completion) {
        throw std::invalid_argument("missing SectorMap barrier completion");
    }
    auto self = shared_from_this();
    std::unique_lock lock(State->Mutex);
    if (Closing) {
        return EIOAdmission::Closed;
    }
    if (Pending == Config.MaxPending) {
        return EIOAdmission::Busy;
    }
    AddBarrier(completion);
    ++Pending;
    ++State->Stats.Accepted;
    ReleaseBarriers();
    Progress(lock);
    return EIOAdmission::Accepted;
}

void TContext::ReleaseBarriers() {
    const auto prefix = Outstanding.empty() ? LastTicket : *Outstanding.begin() - 1;
    while (!Barriers.empty() && Barriers.front().first <= prefix) {
        auto& op = Barriers.front().second;
        if (op.Result.CompletedAt == TClock::time_point{}) {
            op.Result.CompletedAt = TClock::now();
        }
        if (Closing && !op.Result.Error) {
            op.Result.Error = ECANCELED;
        }
        Results.push_back(std::move(op));
        Barriers.pop_front();
    }
}

bool TContext::CanDispatch(bool discard) {
    auto& lane = Lane(discard);
    return !Closing && !lane.Running && !lane.Job && !lane.Queue.empty()
        && (discard ? !DiscardInFlight : InFlight < Config.MaxInFlight
            && Charge(lane.Queue.front()) <= Config.MaxInFlightBytes - InFlightBytes);
}

TIOResult TContext::Execute(const TOperation& op) noexcept {
    const auto& [operation, data, size, offset] = op.Request;
    auto result = op.Result;
    if (size % NSectorMap::SECTOR_SIZE || offset % NSectorMap::SECTOR_SIZE
            || size > static_cast<ui64>(std::numeric_limits<i64>::max())
            || size > std::numeric_limits<ui64>::max() - offset
            || (operation != EIOOperation::Discard && size && !data)) {
        result.Error = EINVAL;
    } else {
        try {
            if (operation == EIOOperation::Discard) {
                Map->Trim(size, offset);
            } else {
                const bool read = operation == EIOOperation::Read;
                const bool ok = read ? Map->Read(static_cast<ui8*>(data), size, offset, op.PrevInProgress)
                    : Map->Write(static_cast<const ui8*>(data), size, offset, op.PrevInProgress);
                if (!ok) {
                    result.Error = EIO;
                } else {
                    // Match aio_map: only successful map operations advance the
                    // shared read/write cadence. An nth-request fault happens
                    // after the map has already performed the operation.
                    const auto index = ErrorCounter++;
                    const auto fails = [index](ui64 n) { return n && index % n == n - 1; };
                    if (fails(Map->IoErrorEveryNthRequests.load())
                            || (read && fails(Map->ReadIoErrorEveryNthRequests.load()))) {
                        result.Error = EIO;
                    } else {
                        result.BytesTransferred = size;
                    }
                }
            }
        } catch (...) {
            result.Error = EIO;
        }
    }
    result.CompletedAt = TClock::now();
    return result;
}

void TContext::RunOperation(std::unique_lock<std::mutex>& lock, bool discard) {
    auto& lane = Lane(discard);
    auto op = std::move(lane.Queue.front());
    lane.Queue.pop_front();
    lane.Running = true;
    op.Dispatched = true;
    if (discard) {
        DiscardInFlight = true;
    } else {
        ++InFlight;
        op.ChargedBytes = Charge(op);
        InFlightBytes += op.ChargedBytes;
    }
    if (op.Result.SubmittedAt == TClock::time_point{}) {
        op.Result.SubmittedAt = TClock::now();
    }
    lock.unlock();
    op.Result = Execute(op);
    lock.lock();
    lane.Running = false;
    Results.push_back(std::move(op));
}

void TContext::Progress(std::unique_lock<std::mutex>& lock) {
    // The caller retains the context across unlocks. Keep execution and callback
    // lanes separate: a pending barrier or active callback is not a data fence.
    bool ownsDrainer = false;
    while (true) {
        for (bool discard : {false, true}) {
            if (Asynchronous(discard) && CanDispatch(discard)) {
                auto& lane = Lane(discard);
                auto& op = lane.Queue.front();
                op.Result.SubmittedAt = TClock::now();
                const auto deadline = discard && State->Config.SimulateTrimDelay
                    ? op.Result.SubmittedAt + 40ms : std::max(op.Deadline, op.Result.SubmittedAt);
                lane.Job = State->Jobs.emplace(deadline, TJob{shared_from_this(), discard});
                State->Wake.notify_all();
            }
        }

        // A sole inline producer must retire posted results (and any prefix
        // they release) before running later I/O itself. Other producers can
        // still dispatch while this producer owns the completion lane.
        if ((ownsDrainer || !Draining) && !Results.empty()) {
            ownsDrainer = Draining = true;
            auto op = std::move(Results.front());
            Results.pop_front();
            lock.unlock();
            op.Completion->Complete(op.Result);
            lock.lock();

            if (op.Ticket) {
                if (op.PrefixResult) {
                    *op.PrefixResult = op.Result;
                }
                Outstanding.erase(op.Ticket);
                ReleaseBarriers();
            }
            if (op.Dispatched) {
                if (op.Request.Operation == EIOOperation::Discard) {
                    DiscardInFlight = false;
                } else {
                    --InFlight;
                    InFlightBytes -= op.ChargedBytes;
                }
            }
            --Pending;
            ++State->Stats.Completed;
            continue;
        }
        if (ownsDrainer) {
            ownsDrainer = Draining = false;
        }
        if (Ready && (Closing || ReadySlots <= Config.MaxPending - Pending)) {
            ++ActiveNotifications;
            ++State->ActiveNotifications;
            RunNotification(lock, std::exchange(Ready, {}), true);
        } else if (CanDispatch(false)) {
            RunOperation(lock, false);
        } else if (CanDispatch(true)) {
            RunOperation(lock, true);
        } else {
            CheckClose();
            State->CheckStop();
            return;
        }
    }
}

void TContext::BeginClose() {
    if (std::exchange(Closing, true)) {
        return;
    }
    for (auto* lane : {&Data, &Discards}) {
        if (lane->Job) {
            State->Jobs.erase(*lane->Job);
            lane->Job.reset();
        }
        for (auto& op : lane->Queue) {
            op.Result.Error = ECANCELED;
            op.Result.CompletedAt = TClock::now();
            Results.push_back(std::move(op));
        }
        lane->Queue.clear();
    }
    ReleaseBarriers();
    CheckClose();
}

void TContext::CheckClose() {
    if (Closing && !Closed && !Pending && !Ready && !ActiveNotifications) {
        Closed = true;
        ClosePromise.set_value();
    }
}

std::shared_future<void> TContext::CloseAsync() {
    auto self = shared_from_this();
    std::unique_lock lock(State->Mutex);
    BeginClose();
    Progress(lock);
    return CloseFuture;
}

void TContext::NotifyWhenReady(std::function<void()> callback, std::size_t slots) {
    if (!callback || !slots || slots > Config.MaxPending) {
        throw std::invalid_argument("invalid SectorMap capacity notification");
    }
    auto self = shared_from_this();
    std::unique_lock lock(State->Mutex);
    if (!Closing) {
        if (Ready) {
            throw std::logic_error("SectorMap context already has a capacity waiter");
        }
        if (slots > Config.MaxPending - Pending) {
            Ready = std::move(callback);
            ReadySlots = slots;
            return;
        }
        ++ActiveNotifications;
        ++State->ActiveNotifications;
    }
    RunNotification(lock, std::move(callback), !Closing);
}

void TContext::RunNotification(std::unique_lock<std::mutex>& lock, std::function<void()> callback,
        bool tracked) noexcept {
    lock.unlock();
    callback();
    callback = {};
    lock.lock();
    if (tracked) {
        --ActiveNotifications;
        --State->ActiveNotifications;
        CheckClose();
        State->CheckStop();
    }
}

void TState::Run() {
    std::unique_lock lock(Mutex);
    while (!Drained()) {
        if (Jobs.empty()) {
            Wake.wait(lock);
        } else if (const auto deadline = Jobs.begin()->first; deadline > TClock::now()) {
            Wake.wait_until(lock, deadline);
        } else {
            auto job = std::move(Jobs.begin()->second);
            Jobs.erase(Jobs.begin());
            job.Context->Lane(job.Discard).Job.reset();
            job.Context->RunOperation(lock, job.Discard);
            job.Context->Progress(lock);
            lock.unlock();
            job.Context.reset(); // A last reference may also release the map.
            lock.lock();
        }
    }
    --RunningWorkers;
    CheckStop();
}

std::shared_future<void> TState::Stop() {
    std::vector<std::shared_ptr<TContext>> contexts;
    std::unique_lock lock(Mutex);
    if (!std::exchange(Stopping, true)) {
        for (const auto& weak : Contexts) {
            if (auto context = weak.lock()) {
                contexts.push_back(std::move(context));
                contexts.back()->BeginClose();
            }
        }
        Contexts.clear();
        for (const auto& context : contexts) {
            context->Progress(lock);
        }
        CheckStop();
    }
    return StopFuture;
}

class TSectorMapEngine final : public ISectorMapIOEngine {
public:
    explicit TSectorMapEngine(TSectorMapIOEngineConfig config)
        : State(std::make_shared<TState>(config))
    {}

    void Start() {
        const auto count = State->Config.DelayWorkers;
        Threads.reserve(count);
        std::lock_guard lock(State->Mutex);
        for (std::size_t i = 0; i < count; ++i) {
            Threads.emplace_back([state = State] { state->Run(); });
            ++State->RunningWorkers;
            ++State->Stats.Workers;
        }
    }

    ~TSectorMapEngine() override {
        State->Stop().wait();
        for (auto& thread : Threads) {
            thread.join();
        }
    }

    std::shared_ptr<IIOContext> CreateSectorMapContext(TIntrusivePtr<TSectorMap> map,
            const TIOContextConfig& config) override {
        if (!map || !config.MaxInFlight || config.MaxPending < 2) {
            throw std::invalid_argument("invalid SectorMap context map or limits");
        }
        auto context = std::make_shared<TContext>(State, std::move(map), config);
        std::lock_guard lock(State->Mutex);
        if (State->Stopping) {
            throw std::logic_error("SectorMap engine is stopped");
        }
        std::erase_if(State->Contexts, [](const auto& weak) { return weak.expired(); });
        State->Contexts.emplace_back(context);
        return context;
    }

    std::shared_future<void> StopAsync() override { return State->Stop(); }

    TIOEngineStats GetStats() const override {
        std::lock_guard lock(State->Mutex);
        return State->Stats;
    }

private:
    const std::shared_ptr<TState> State;
    std::vector<std::thread> Threads;
};

} // namespace

std::shared_ptr<IIOContext> ISectorMapIOEngine::CreateIOContext(int, const TIOContextConfig&) {
    throw std::invalid_argument("SectorMap IOEngine requires a map, not a file descriptor");
}

std::shared_ptr<ISectorMapIOEngine> CreateSectorMapIOEngine(const TSectorMapIOEngineConfig& config) {
    if (config.SimulateTrimDelay && !config.DelayWorkers) {
        throw std::invalid_argument("SectorMap trim delay requires delay workers");
    }
    auto engine = std::make_shared<TSectorMapEngine>(config);
    engine->Start();
    return engine;
}

} // namespace NKikimr::NPDisk
