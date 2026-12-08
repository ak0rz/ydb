#include "private.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <cstdlib>
#include <deque>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <utility>

namespace NKikimr::NPDisk::NIOEnginePrivate {
namespace {

using TClock = std::chrono::steady_clock;
class TState;
class TContext;

struct TRequest {
    std::shared_ptr<TContext> Context;
    TIORequest IO;
    int Fd = -1;
    IIOCompletion* Completion = nullptr;
    std::shared_ptr<TRequest> AfterPrior;
    TIOResult Result;
    std::uint64_t Ticket = 0;
    std::uint64_t Target = 0;
    std::uint64_t ChargedBytes = 0;
    bool Barrier = false;
    bool Dispatched = false;
};

class TContext final : public IIOContext, public std::enable_shared_from_this<TContext> {
public:
    TContext(std::shared_ptr<TState> state, int fd, TIOContextConfig config);
    EIOAdmission Submit(const TIORequest&, IIOCompletion*, IIOCompletion*) override;
    EIOAdmission Barrier(IIOCompletion*) override;
    void NotifyWhenReady(std::function<void()>, std::size_t) override;
    std::shared_future<void> CloseAsync() override;
    void PostResult(const std::shared_ptr<TRequest>& request, TIOResult result);
    void Drain();

    std::atomic<bool> Closing{false};
    std::atomic<bool> AsyncDiscardDisabled{false};

private:
    void DispatchLocked();
    void ReleaseBarriersLocked();
    bool StartDrainerLocked();
    std::function<void()> TakeReadyLocked();
    void RunReady(std::function<void()> callback, bool tracked = true);
    void FinishReady();
    bool FinishCloseLocked();

    const std::shared_ptr<TState> State;
    const int Fd;
    const TIOContextConfig Config;
    std::mutex Mutex;
    std::uint64_t LastTicket = 0;
    std::set<std::uint64_t> Outstanding;
    std::multimap<std::uint64_t, std::shared_ptr<TRequest>> Barriers;
    std::deque<std::shared_ptr<TRequest>> PendingData;
    std::deque<std::shared_ptr<TRequest>> PendingDiscards;
    std::deque<std::shared_ptr<TRequest>> Results;
    std::size_t Pending = 0;
    std::size_t InFlight = 0;
    std::uint64_t InFlightBytes = 0;
    bool DiscardInFlight = false;
    bool Draining = false;
    bool CloseCompleted = false;
    std::function<void()> Ready;
    std::size_t ReadySlots = 1;
    std::size_t ActiveNotifications = 0;
    std::promise<void> ClosePromise;
    const std::shared_future<void> CloseFuture = ClosePromise.get_future().share();
};

class TWorker {
public:
    TWorker(TState& state, std::unique_ptr<IWorkerBackend> backend)
        : State(state)
        , Backend(std::move(backend))
    {
        Initialized = InitPromise.get_future().share();
    }

    void Enqueue(const std::shared_ptr<TRequest>& request, bool front = false);
    void EnqueueTask(std::function<void()> task);
    void CancelQueued(TContext* context);
    void Start();
    void Join();
    void Wake() noexcept { Backend->Wake(); }
    std::shared_future<void> Initialized;
    std::atomic<std::size_t> Load{0};

private:
    void Run();
    bool SubmitData();
    bool SubmitDiscard();
    bool Reap();
    bool RunTasks();
    void Complete(const std::shared_ptr<TRequest>&, std::int64_t result);

    TState& State;
    std::unique_ptr<IWorkerBackend> Backend;
    std::thread Thread;
    std::promise<void> InitPromise;
    std::mutex Mutex;
    std::unordered_map<TContext*, std::deque<std::shared_ptr<TRequest>>> Queues;
    std::deque<TContext*> ReadyContexts;
    std::deque<std::shared_ptr<TRequest>> Discards;
    std::deque<std::function<void()>> Tasks;
    std::unordered_map<TRequest*, std::shared_ptr<TRequest>> Active;
    std::size_t DataInFlight = 0;
    std::size_t DiscardsInFlight = 0;
    bool Retry = false;
};

class TState : public std::enable_shared_from_this<TState> {
public:
    TState(TWorkerPoolConfig config, TDiscardFunction discard)
        : Config(config)
        , Discard(std::move(discard))
    {}

    void Start(const TBackendFactory& factory);
    void Join();
    std::shared_ptr<IIOContext> CreateContext(int fd, const TIOContextConfig& config);
    std::shared_future<void> Stop();
    void Dispatch(const std::shared_ptr<TRequest>& request);
    void Task(std::function<void()> task);
    void FallbackDiscard(const std::shared_ptr<TRequest>& request);
    void CancelQueued(TContext* context);
    void AcceptedWork(std::size_t count);
    void FinishedWork();
    void NotificationStarted();
    void NotificationFinished();
    void ThreadExited();
    void MaybeStop();
    TIOEngineStats Stats() const;

    const TWorkerPoolConfig Config;
    // All admissions (including context creation) are ordered against Stop.
    std::mutex AdmissionMutex;
    std::atomic<bool> Stopping{false};
    std::atomic<bool> Quit{false};
    std::atomic<std::size_t> Running{0};
    std::atomic<std::uint64_t> NativeSubmissions{0};
    std::atomic<std::uint64_t> AsyncDiscards{0};
    std::atomic<std::uint64_t> FallbackDiscards{0};

private:
    void RunDiscard();

    std::vector<std::unique_ptr<TWorker>> Workers;
    std::vector<std::weak_ptr<TContext>> Contexts;
    std::atomic<std::size_t> NextWorker{0};
    std::atomic<std::size_t> NextTaskWorker{0};
    std::atomic<std::uint64_t> Pending{0};
    std::atomic<std::uint64_t> Accepted{0};
    std::atomic<std::uint64_t> Completed{0};
    std::atomic<std::size_t> Notifications{0};
    std::atomic<bool> StopPrepared{false};
    std::atomic<bool> StopCompleted{false};
    std::promise<void> StopPromise;
    const std::shared_future<void> StopFuture = StopPromise.get_future().share();
    std::mutex DiscardMutex;
    std::condition_variable DiscardReady;
    std::deque<std::shared_ptr<TRequest>> DiscardQueue;
    std::vector<std::thread> DiscardThreads;
    std::atomic<std::size_t> StartedDiscardWorkers{0};
    const TDiscardFunction Discard;
};

TContext::TContext(std::shared_ptr<TState> state, int fd, TIOContextConfig config)
    : State(std::move(state))
    , Fd(fd)
    , Config(config)
{
    if (fd < 0 || !config.MaxInFlight || config.MaxPending < 2) {
        throw std::invalid_argument("invalid IOContext descriptor or limits");
    }
}

bool TContext::StartDrainerLocked() {
    if (Draining || Results.empty()) {
        return false;
    }
    Draining = true;
    return true;
}

void TContext::DispatchLocked() {
    while (!PendingData.empty() && InFlight < Config.MaxInFlight) {
        auto request = PendingData.front();
        const auto bytes = Config.MaxInFlightBytes
            ? std::min(request->IO.Size, Config.MaxInFlightBytes) : 0;
        if (Config.MaxInFlightBytes && bytes > Config.MaxInFlightBytes - InFlightBytes) {
            break;
        }
        PendingData.pop_front();
        request->Dispatched = true;
        request->ChargedBytes = bytes;
        ++InFlight;
        InFlightBytes += bytes;
        State->Dispatch(request);
    }
    if (!DiscardInFlight && !PendingDiscards.empty()) {
        auto request = PendingDiscards.front();
        PendingDiscards.pop_front();
        request->Dispatched = true;
        DiscardInFlight = true;
        State->Dispatch(request);
    }
}

EIOAdmission TContext::Submit(const TIORequest& io, IIOCompletion* completion,
        IIOCompletion* afterPrior) {
    if (!completion || completion == afterPrior
            || (afterPrior && io.Operation == EIOOperation::Discard)) {
        throw std::invalid_argument("invalid I/O completion");
    }
    if (io.Operation != EIOOperation::Read && io.Operation != EIOOperation::Write
            && io.Operation != EIOOperation::Discard) {
        throw std::invalid_argument("invalid I/O operation");
    }
    auto request = std::make_shared<TRequest>();
    request->Context = shared_from_this();
    request->IO = io;
    request->Fd = Fd;
    request->Completion = completion;
    if (afterPrior) {
        request->AfterPrior = std::make_shared<TRequest>();
        request->AfterPrior->Context = request->Context;
        request->AfterPrior->Completion = afterPrior;
        request->AfterPrior->Barrier = true;
    }
    std::lock_guard admission(State->AdmissionMutex);
    std::lock_guard guard(Mutex);
    if (Closing || State->Stopping) {
        return EIOAdmission::Closed;
    }
    const std::size_t count = afterPrior ? 2 : 1;
    if (Pending + count > Config.MaxPending) {
        return EIOAdmission::Busy;
    }
    if (io.Operation == EIOOperation::Discard) {
        PendingDiscards.push_back(request);
    } else {
        request->Ticket = ++LastTicket;
        Outstanding.insert(request->Ticket);
        PendingData.push_back(request);
        if (afterPrior) {
            request->AfterPrior->Target = request->Ticket;
            Barriers.emplace(request->Ticket, request->AfterPrior);
        }
    }
    Pending += count;
    State->AcceptedWork(count);
    DispatchLocked();
    return EIOAdmission::Accepted;
}

EIOAdmission TContext::Barrier(IIOCompletion* completion) {
    if (!completion) {
        throw std::invalid_argument("missing barrier completion");
    }
    auto request = std::make_shared<TRequest>();
    request->Context = shared_from_this();
    request->Completion = completion;
    request->Barrier = true;
    request->Result.SubmittedAt = TClock::now();
    bool schedule = false;
    {
        std::lock_guard admission(State->AdmissionMutex);
        std::lock_guard guard(Mutex);
        if (Closing || State->Stopping) {
            return EIOAdmission::Closed;
        }
        if (Pending == Config.MaxPending) {
            return EIOAdmission::Busy;
        }
        request->Target = LastTicket;
        Barriers.emplace(LastTicket, request);
        ++Pending;
        State->AcceptedWork(1);
        ReleaseBarriersLocked();
        schedule = StartDrainerLocked();
    }
    if (schedule) {
        State->Task([self = shared_from_this()] { self->Drain(); });
    }
    return EIOAdmission::Accepted;
}

void TContext::ReleaseBarriersLocked() {
    const auto prefix = Outstanding.empty() ? LastTicket : *Outstanding.begin() - 1;
    while (!Barriers.empty() && Barriers.begin()->first <= prefix) {
        auto request = std::move(Barriers.begin()->second);
        Barriers.erase(Barriers.begin());
        if (request->Result.CompletedAt == TClock::time_point{}) {
            request->Result.CompletedAt = TClock::now();
        }
        if (Closing && !request->Result.Error) {
            request->Result.Error = ECANCELED;
        }
        Results.push_back(std::move(request));
    }
}

std::function<void()> TContext::TakeReadyLocked() {
    if (Ready && (Closing || Pending + ReadySlots <= Config.MaxPending)) {
        ++ActiveNotifications;
        State->NotificationStarted();
        return std::exchange(Ready, {});
    }
    return {};
}

bool TContext::FinishCloseLocked() {
    if (Closing && !Pending && !ActiveNotifications && !CloseCompleted) {
        CloseCompleted = true;
        return true;
    }
    return false;
}

void TContext::NotifyWhenReady(std::function<void()> callback, std::size_t slots) {
    if (!callback || !slots || slots > Config.MaxPending) {
        throw std::invalid_argument("invalid capacity notification");
    }
    bool tracked = false;
    {
        std::lock_guard admission(State->AdmissionMutex);
        std::lock_guard guard(Mutex);
        if (Ready) {
            throw std::logic_error("IOContext already has a capacity waiter");
        }
        if (!Closing && !State->Stopping) {
            if (Pending + slots > Config.MaxPending) {
                Ready = std::move(callback);
                ReadySlots = slots;
                return;
            }
            ++ActiveNotifications;
            State->NotificationStarted();
            tracked = true;
        }
    }
    RunReady(std::move(callback), tracked);
}

void TContext::RunReady(std::function<void()> callback, bool tracked) {
    // A hint may release its caller's last context reference.
    auto self = shared_from_this();
    try {
        callback();
        callback = {};
    } catch (...) {
        callback = {};
        if (tracked) {
            self->FinishReady();
        }
        throw;
    }
    if (tracked) {
        self->FinishReady();
    }
}

void TContext::FinishReady() {
    bool finish;
    {
        std::lock_guard guard(Mutex);
        --ActiveNotifications;
        finish = FinishCloseLocked();
    }
    if (finish) {
        ClosePromise.set_value();
    }
    State->NotificationFinished();
}

std::shared_future<void> TContext::CloseAsync() {
    bool schedule = false;
    bool finish = false;
    std::function<void()> ready;
    {
        std::lock_guard guard(Mutex);
        Closing = true;
        auto cancel = [this](auto& queue) {
            while (!queue.empty()) {
                auto request = std::move(queue.front());
                queue.pop_front();
                request->Result.Error = ECANCELED;
                request->Result.CompletedAt = TClock::now();
                Results.push_back(std::move(request));
            }
        };
        cancel(PendingData);
        cancel(PendingDiscards);
        ReleaseBarriersLocked();
        schedule = StartDrainerLocked();
        ready = TakeReadyLocked();
        finish = FinishCloseLocked();
    }
    State->CancelQueued(this);
    if (schedule) {
        State->Task([self = shared_from_this()] { self->Drain(); });
    }
    if (ready) {
        RunReady(std::move(ready));
    }
    if (finish) {
        ClosePromise.set_value();
    }
    return CloseFuture;
}

void TContext::PostResult(const std::shared_ptr<TRequest>& request, TIOResult result) {
    bool schedule = false;
    {
        std::lock_guard guard(Mutex);
        request->Result = result;
        Results.push_back(request);
        schedule = StartDrainerLocked();
    }
    if (schedule) {
        State->Task([self = shared_from_this()] { self->Drain(); });
    }
}

void TContext::Drain() {
    for (std::size_t i = 0; i < State->Config.BatchSize; ++i) {
        std::shared_ptr<TRequest> request;
        {
            std::lock_guard guard(Mutex);
            if (Results.empty()) {
                Draining = false;
                return;
            }
            request = std::move(Results.front());
            Results.pop_front();
        }
        auto* completion = std::exchange(request->Completion, nullptr);
        completion->Complete(request->Result);
        std::function<void()> ready;
        bool finish = false;
        {
            std::lock_guard guard(Mutex);
            if (request->Ticket) {
                if (request->AfterPrior) {
                    request->AfterPrior->Result = request->Result;
                }
                Outstanding.erase(request->Ticket);
            }
            if (request->Dispatched) {
                if (request->IO.Operation == EIOOperation::Discard) {
                    DiscardInFlight = false;
                } else {
                    --InFlight;
                    InFlightBytes -= request->ChargedBytes;
                }
            }
            --Pending;
            ReleaseBarriersLocked();
            if (!Closing) {
                DispatchLocked();
            }
            ready = TakeReadyLocked();
            finish = FinishCloseLocked();
        }
        if (ready) {
            RunReady(std::move(ready));
        }
        if (finish) {
            ClosePromise.set_value();
        }
        State->FinishedWork();
    }
    {
        std::lock_guard guard(Mutex);
        if (Results.empty()) {
            Draining = false;
            return;
        }
    }
    // Keep ownership across a bounded handoff, but never publish empty work
    // after the last callback has allowed the engine to stop.
    State->Task([self = shared_from_this()] { self->Drain(); });
}

void TWorker::Start() {
    ++State.Running;
    try {
        Thread = std::thread([this] { Run(); });
    } catch (...) {
        --State.Running;
        throw;
    }
}

void TWorker::Join() {
    if (Thread.joinable()) {
        if (Thread.get_id() == std::this_thread::get_id()) {
            std::terminate();
        }
        Thread.join();
    }
}

void TWorker::Enqueue(const std::shared_ptr<TRequest>& request, bool front) {
    bool canceled = false;
    {
        std::lock_guard guard(Mutex);
        canceled = request->Context->Closing;
        if (canceled) {
            // A retry must not republish work after Close has swept this queue.
        } else if (request->IO.Operation == EIOOperation::Discard) {
            Discards.push_back(request);
        } else {
            auto [it, inserted] = Queues.try_emplace(request->Context.get());
            if (inserted) {
                ReadyContexts.push_back(it->first);
            }
            if (front) {
                it->second.push_front(request);
            } else {
                it->second.push_back(request);
            }
        }
        if (!canceled) {
            ++Load;
        }
    }
    if (canceled) {
        Complete(request, -ECANCELED);
        return;
    }
    Wake();
}

void TWorker::CancelQueued(TContext* context) {
    std::vector<std::shared_ptr<TRequest>> canceled;
    {
        std::lock_guard guard(Mutex);
        if (auto it = Queues.find(context); it != Queues.end()) {
            for (auto& request : it->second) {
                canceled.push_back(std::move(request));
            }
            Queues.erase(it);
            std::erase(ReadyContexts, context);
        }
        std::erase_if(Discards, [&](const auto& request) {
            if (request->Context.get() != context) {
                return false;
            }
            canceled.push_back(request);
            return true;
        });
        Load -= canceled.size();
    }
    for (const auto& request : canceled) {
        Complete(request, -ECANCELED);
    }
}

void TWorker::EnqueueTask(std::function<void()> task) {
    {
        std::lock_guard guard(Mutex);
        Tasks.push_back(std::move(task));
    }
    Wake();
}

bool TWorker::RunTasks() {
    bool progress = false;
    for (std::size_t i = 0; i < State.Config.BatchSize; ++i) {
        std::function<void()> task;
        {
            std::lock_guard guard(Mutex);
            if (Tasks.empty()) {
                break;
            }
            task = std::move(Tasks.front());
            Tasks.pop_front();
        }
        task();
        progress = true;
    }
    return progress;
}

void TWorker::Complete(const std::shared_ptr<TRequest>& request, std::int64_t result) {
    auto completion = request->Result;
    completion.CompletedAt = TClock::now();
    if (result < 0) {
        completion.Error = static_cast<int>(-result);
    } else if (request->IO.Operation != EIOOperation::Discard
            && static_cast<std::uint64_t>(result) != request->IO.Size) {
        completion.Error = EIO;
    } else if (request->IO.Operation == EIOOperation::Discard && result != 0) {
        completion.Error = EIO;
    } else {
        completion.BytesTransferred = static_cast<std::uint64_t>(result);
    }
    request->Context->PostResult(request, completion);
}

bool TWorker::SubmitData() {
    std::vector<std::shared_ptr<TRequest>> requests;
    const auto limit = std::min(State.Config.BatchSize, State.Config.QueueDepth - DataInFlight);
    {
        std::lock_guard guard(Mutex);
        while (requests.size() < limit && !ReadyContexts.empty()) {
            auto* context = ReadyContexts.front();
            ReadyContexts.pop_front();
            auto it = Queues.find(context);
            requests.push_back(std::move(it->second.front()));
            it->second.pop_front();
            --Load;
            if (it->second.empty()) {
                Queues.erase(it);
            } else {
                ReadyContexts.push_back(context);
            }
        }
    }
    bool progress = false;
    std::erase_if(requests, [&](const auto& request) {
        if (request->Context->Closing) {
            Complete(request, -ECANCELED);
            progress = true;
            return true;
        }
        return false;
    });
    if (requests.empty()) {
        return progress;
    }
    std::vector<TBackendRequest> batch;
    for (const auto& request : requests) {
        request->Result.SubmittedAt = TClock::now();
        batch.push_back({request->IO, request->Fd, request.get()});
        Active.emplace(request.get(), request);
    }
    const int result = Backend->Submit(batch);
    if (result > static_cast<int>(requests.size())) {
        std::terminate();
    }
    const auto accepted = result > 0 ? static_cast<std::size_t>(result) : 0;
    DataInFlight += accepted;
    Load += accepted;
    State.NativeSubmissions += accepted;
    for (std::size_t i = accepted; i < requests.size(); ++i) {
        Active.erase(requests[i].get());
        if (i == 0 && result < 0 && result != -EAGAIN && result != -EINTR) {
            Complete(requests[i], result);
            progress = true;
        } else {
            Enqueue(requests[i], true);
            Retry = true;
        }
    }
    return progress || accepted;
}

bool TWorker::SubmitDiscard() {
    if (DiscardsInFlight == State.Config.QueueDepth) {
        return false;
    }
    std::shared_ptr<TRequest> request;
    {
        std::lock_guard guard(Mutex);
        if (Discards.empty()) {
            return false;
        }
        request = std::move(Discards.front());
        Discards.pop_front();
        --Load;
    }
    if (request->Context->Closing) {
        Complete(request, -ECANCELED);
        return true;
    }
    if (!Backend->SupportsAsyncDiscard() || request->Context->AsyncDiscardDisabled) {
        State.FallbackDiscard(request);
        return true;
    }
    request->Result.SubmittedAt = TClock::now();
    Active.emplace(request.get(), request);
    const int result = Backend->SubmitDiscard({request->IO, request->Fd, request.get()});
    if (result == 1) {
        ++DiscardsInFlight;
        ++Load;
        return true;
    }
    Active.erase(request.get());
    if (result == -EAGAIN || result == -EINTR || result == 0) {
        Enqueue(request);
        Retry = true;
        return false;
    }
    if (result == -EOPNOTSUPP || result == -ENOTTY || result == -EINVAL) {
        request->Context->AsyncDiscardDisabled = true;
        State.FallbackDiscard(request);
    } else {
        Complete(request, result);
    }
    return true;
}

bool TWorker::Reap() {
    std::vector<TBackendCompletion> events(State.Config.BatchSize);
    const int count = Backend->GetEvents(events);
    if (count == -EINTR) {
        return false;
    }
    // A broken completion channel cannot authorize freeing kernel-owned memory.
    if (count < 0 || count > static_cast<int>(events.size())) {
        std::terminate();
    }
    for (int i = 0; i < count; ++i) {
        auto it = Active.find(static_cast<TRequest*>(events[i].Cookie));
        if (it == Active.end()) {
            std::terminate();
        }
        auto request = std::move(it->second);
        Active.erase(it);
        --Load;
        const auto result = events[i].Result;
        if (request->IO.Operation != EIOOperation::Discard) {
            --DataInFlight;
            Complete(request, result);
        } else {
            --DiscardsInFlight;
            if (result == -EOPNOTSUPP || result == -ENOTTY || result == -EINVAL) {
                request->Context->AsyncDiscardDisabled = true;
                State.FallbackDiscard(request);
            } else {
                if (result == 0) {
                    ++State.AsyncDiscards;
                }
                Complete(request, result);
            }
        }
    }
    return count != 0;
}

void TWorker::Run() {
    try {
        Backend->Setup(State.Config.QueueDepth);
        InitPromise.set_value();
    } catch (...) {
        Backend->Destroy();
        InitPromise.set_exception(std::current_exception());
        State.ThreadExited();
        return;
    }
    while (!State.Quit) {
        Retry = false;
        bool progress = Reap();
        progress = RunTasks() || progress;
        progress = SubmitData() || progress;
        progress = SubmitDiscard() || progress;
        if (!progress && !State.Quit) {
            Backend->Wait(Retry || Backend->HasPendingSubmissions());
        }
    }
    if (!Active.empty()) {
        std::terminate();
    }
    Backend->Destroy();
    State.ThreadExited();
}

void TState::Start(const TBackendFactory& factory) {
    try {
        for (std::size_t i = 0; i < Config.Workers; ++i) {
            Workers.push_back(std::make_unique<TWorker>(*this, factory(i)));
        }
        for (auto& worker : Workers) {
            worker->Start();
        }
        for (auto& worker : Workers) {
            worker->Initialized.get();
        }
    } catch (...) {
        Quit = true;
        for (auto& worker : Workers) {
            worker->Wake();
        }
        Join();
        throw;
    }
}

void TState::Join() {
    for (auto& worker : Workers) {
        worker->Join();
    }
    for (auto& thread : DiscardThreads) {
        if (thread.joinable()) {
            thread.join();
        }
    }
}

std::shared_ptr<IIOContext> TState::CreateContext(int fd, const TIOContextConfig& config) {
    std::lock_guard guard(AdmissionMutex);
    if (Stopping) {
        throw std::logic_error("IOEngine is stopping");
    }
    auto context = std::make_shared<TContext>(shared_from_this(), fd, config);
    std::erase_if(Contexts, [](const auto& item) { return item.expired(); });
    Contexts.push_back(context);
    return context;
}

void TState::AcceptedWork(std::size_t count) {
    Pending += count;
    Accepted += count;
}

void TState::FinishedWork() {
    ++Completed;
    --Pending;
    MaybeStop();
}

void TState::NotificationStarted() {
    ++Notifications;
}

void TState::NotificationFinished() {
    --Notifications;
    MaybeStop();
}

void TState::ThreadExited() {
    --Running;
    if (Quit && Running == 0 && !StopCompleted.exchange(true)) {
        StopPromise.set_value();
    }
}

void TState::MaybeStop() {
    if (StopPrepared && Pending == 0 && Notifications == 0 && !Quit.exchange(true)) {
        for (auto& worker : Workers) {
            worker->Wake();
        }
        DiscardReady.notify_all();
        if (Running == 0 && !StopCompleted.exchange(true)) {
            StopPromise.set_value();
        }
    }
}

std::shared_future<void> TState::Stop() {
    std::vector<std::shared_ptr<TContext>> contexts;
    {
        std::lock_guard guard(AdmissionMutex);
        if (Stopping.exchange(true)) {
            return StopFuture;
        }
        for (auto& item : Contexts) {
            if (auto context = item.lock()) {
                contexts.push_back(std::move(context));
            }
        }
    }
    for (auto& context : contexts) {
        context->CloseAsync();
    }
    StopPrepared = true;
    MaybeStop();
    return StopFuture;
}

void TState::Dispatch(const std::shared_ptr<TRequest>& request) {
    const auto first = NextWorker.fetch_add(1) % Workers.size();
    auto selected = first;
    // Preserve round-robin when queues are healthy, but avoid a backed-up worker.
    for (std::size_t i = 0; i < Workers.size(); ++i) {
        const auto candidate = (first + i) % Workers.size();
        if (Workers[candidate]->Load < Config.QueueDepth) {
            selected = candidate;
            break;
        }
        if (Workers[candidate]->Load < Workers[selected]->Load) {
            selected = candidate;
        }
    }
    Workers[selected]->Enqueue(request);
}

void TState::Task(std::function<void()> task) {
    Workers[NextTaskWorker.fetch_add(1) % Workers.size()]->EnqueueTask(std::move(task));
}

void TState::FallbackDiscard(const std::shared_ptr<TRequest>& request) {
    if (!Config.DiscardWorkers) {
        auto result = request->Result;
        result.Error = EOPNOTSUPP;
        result.CompletedAt = TClock::now();
        request->Context->PostResult(request, result);
        return;
    }
    bool canceled = false;
    {
        std::lock_guard guard(DiscardMutex);
        canceled = request->Context->Closing;
        if (!canceled && DiscardThreads.empty()) {
            for (std::size_t i = 0; i < Config.DiscardWorkers; ++i) {
                ++Running;
                DiscardThreads.emplace_back([this] { RunDiscard(); });
                ++StartedDiscardWorkers;
            }
        }
        if (!canceled) {
            DiscardQueue.push_back(request);
        }
    }
    if (canceled) {
        TIOResult result;
        result.Error = ECANCELED;
        result.CompletedAt = TClock::now();
        request->Context->PostResult(request, result);
    } else {
        DiscardReady.notify_one();
    }
}

void TState::CancelQueued(TContext* context) {
    for (auto& worker : Workers) {
        worker->CancelQueued(context);
    }
    std::vector<std::shared_ptr<TRequest>> canceled;
    {
        std::lock_guard guard(DiscardMutex);
        std::erase_if(DiscardQueue, [&](const auto& request) {
            if (request->Context.get() != context) {
                return false;
            }
            canceled.push_back(request);
            return true;
        });
    }
    for (const auto& request : canceled) {
        TIOResult result;
        result.Error = ECANCELED;
        result.CompletedAt = TClock::now();
        request->Context->PostResult(request, result);
    }
}

void TState::RunDiscard() {
    while (true) {
        std::shared_ptr<TRequest> request;
        {
            std::unique_lock guard(DiscardMutex);
            DiscardReady.wait(guard, [&] { return Quit || !DiscardQueue.empty(); });
            if (DiscardQueue.empty()) {
                break;
            }
            request = std::move(DiscardQueue.front());
            DiscardQueue.pop_front();
        }
        TIOResult result;
        result.SubmittedAt = TClock::now();
        if (request->Context->Closing) {
            result.Error = ECANCELED;
        } else {
            ++FallbackDiscards;
            result.Error = Discard(request->Fd, request->IO.Offset, request->IO.Size);
        }
        result.CompletedAt = TClock::now();
        request->Context->PostResult(request, result);
    }
    ThreadExited();
}

TIOEngineStats TState::Stats() const {
    return {
        Accepted.load(), Completed.load(), NativeSubmissions.load(),
        AsyncDiscards.load(), FallbackDiscards.load(), Config.Workers,
        StartedDiscardWorkers.load(),
    };
}

class TEngine final : public IIOEngine {
public:
    explicit TEngine(std::shared_ptr<TState> state)
        : State(std::move(state))
    {}

    ~TEngine() override {
        State->Stop().wait();
        State->Join();
    }

    std::shared_ptr<IIOContext> CreateIOContext(int fd, const TIOContextConfig& config) override {
        return State->CreateContext(fd, config);
    }

    std::shared_future<void> StopAsync() override {
        return State->Stop();
    }

    TIOEngineStats GetStats() const override {
        return State->Stats();
    }

private:
    const std::shared_ptr<TState> State;
};

} // anonymous namespace

std::shared_ptr<IIOEngine> CreateIOEngine(const TWorkerPoolConfig& config,
        TBackendFactory factory, TDiscardFunction discard) {
    if (!config.Workers || !config.QueueDepth || !config.BatchSize) {
        throw std::invalid_argument("invalid IOEngine worker configuration");
    }
    auto state = std::make_shared<TState>(config, std::move(discard));
    state->Start(factory);
    return std::make_shared<TEngine>(std::move(state));
}

} // namespace NKikimr::NPDisk::NIOEnginePrivate
