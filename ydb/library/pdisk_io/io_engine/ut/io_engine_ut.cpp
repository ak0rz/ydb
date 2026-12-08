#include "../private.h"
#include "helpers.h"

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/system/file.h>
#include <util/system/tempfile.h>

#include <atomic>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <limits>
#include <mutex>
#include <optional>
#include <set>
#include <system_error>
#include <thread>
#include <utility>

using namespace NKikimr::NPDisk;
using namespace NKikimr::NPDisk::NIOEnginePrivate;
using namespace std::chrono_literals;

namespace {

class TCompletion final : public IIOCompletion {
public:
    explicit TCompletion(std::function<void(const TIOResult&)> callback)
        : Callback(std::move(callback))
    {}

    void Complete(const TIOResult& result) noexcept override {
        auto callback = std::move(Callback);
        delete this; // Exercise the operation's terminal ownership guarantee.
        callback(result);
    }

private:
    std::function<void(const TIOResult&)> Callback;
};

struct TAnswer {
    std::shared_ptr<std::promise<TIOResult>> Promise = std::make_shared<std::promise<TIOResult>>();
    std::future<TIOResult> Future = Promise->get_future();

    IIOCompletion* Callback(std::shared_ptr<void> buffer = {}) {
        return new TCompletion([promise = Promise, buffer = std::move(buffer)](const TIOResult& result) {
            promise->set_value(result);
        });
    }

    TIOResult Get() {
        UNIT_ASSERT_C(Future.wait_for(10s) == std::future_status::ready, "I/O completion timed out");
        return Future.get();
    }

    bool IsReady() {
        return Future.wait_for(0s) == std::future_status::ready;
    }
};

void Submit(IIOContext& context, EIOOperation operation, std::uint64_t offset,
        TAnswer& answer, TAnswer* afterPrior = nullptr, void* data = nullptr,
        std::uint64_t size = 4096, std::shared_ptr<void> buffer = {}) {
    auto* completion = answer.Callback(std::move(buffer));
    auto* prefix = afterPrior ? afterPrior->Callback() : nullptr;
    const auto result = context.Submit({operation, data, size, offset}, completion, prefix);
    if (result != EIOAdmission::Accepted) {
        delete completion;
        delete prefix;
    }
    UNIT_ASSERT_C(result == EIOAdmission::Accepted, "request rejected");
}

void Barrier(IIOContext& context, TAnswer& answer) {
    auto* completion = answer.Callback();
    const auto result = context.Barrier(completion);
    if (result != EIOAdmission::Accepted) {
        delete completion;
    }
    UNIT_ASSERT_C(result == EIOAdmission::Accepted, "barrier rejected");
}

struct TScript {
    struct TRecord {
        TBackendRequest Request;
        std::size_t Worker = 0;
        bool Completed = false;
    };

    struct TSlot {
        std::deque<TBackendCompletion> Events;
        bool Wake = false;
    };

    explicit TScript(std::size_t workers)
        : Slots(workers)
    {}

    void CompleteLocked(TRecord& record, std::int64_t result) {
        UNIT_ASSERT(!record.Completed);
        record.Completed = true;
        auto& slot = Slots[record.Worker];
        slot.Events.push_back({record.Request.Cookie, result});
        slot.Wake = true;
        Changed.notify_all();
    }

    static std::int64_t Success(const TBackendRequest& request) {
        return request.Request.Operation == EIOOperation::Discard ? 0 : request.Request.Size;
    }

    void CompleteOffset(std::uint64_t offset, std::optional<std::int64_t> result = {}) {
        std::lock_guard guard(Mutex);
        for (auto& record : Records) {
            if (record.Request.Request.Offset == offset && !record.Completed) {
                CompleteLocked(record, result.value_or(Success(record.Request)));
                return;
            }
        }
        UNIT_FAIL("no outstanding request at offset " << offset);
    }

    void WaitRequests(std::size_t count) {
        std::unique_lock guard(Mutex);
        UNIT_ASSERT_C(Changed.wait_for(guard, 10s, [&] { return Records.size() >= count; }),
            "native submission timed out");
    }

    void WaitDiscards(std::size_t count) {
        std::unique_lock guard(Mutex);
        UNIT_ASSERT_C(Changed.wait_for(guard, 10s, [&] { return DiscardAttempts >= count; }),
            "discard submission timed out");
    }

    void ReleaseAll() {
        std::lock_guard guard(Mutex);
        AutoComplete = true;
        for (auto& record : Records) {
            if (!record.Completed) {
                CompleteLocked(record, Success(record.Request));
            }
        }
    }

    std::mutex Mutex;
    std::condition_variable Changed;
    std::vector<TSlot> Slots;
    std::vector<TRecord> Records;
    std::size_t MaxBatch = std::numeric_limits<std::size_t>::max();
    std::size_t FailSetupWorker = std::numeric_limits<std::size_t>::max();
    bool RetryOnce = false;
    bool SupportsDiscard = false;
    std::size_t DiscardAttempts = 0;
    bool AutoComplete = false;
    std::atomic<std::size_t> Setups{0};
    std::atomic<std::size_t> Destroys{0};
};

class TScriptBackend final : public IWorkerBackend {
public:
    TScriptBackend(std::shared_ptr<TScript> script, std::size_t worker)
        : Script(std::move(script))
        , Worker(worker)
    {}

    void Setup(std::size_t) override {
        if (Worker == Script->FailSetupWorker) {
            throw std::system_error(EAGAIN, std::generic_category(), "scripted io_setup");
        }
        Initialized = true;
        ++Script->Setups;
    }

    int Submit(std::span<const TBackendRequest> requests) override {
        std::lock_guard guard(Script->Mutex);
        if (std::exchange(Script->RetryOnce, false)) {
            return -EAGAIN;
        }
        const auto count = std::min(requests.size(), Script->MaxBatch);
        for (std::size_t i = 0; i < count; ++i) {
            Script->Records.push_back({requests[i], Worker});
            if (Script->AutoComplete) {
                Script->CompleteLocked(Script->Records.back(), TScript::Success(requests[i]));
            }
        }
        Script->Changed.notify_all();
        return count;
    }

    int SubmitDiscard(const TBackendRequest& request) override {
        {
            std::lock_guard guard(Script->Mutex);
            ++Script->DiscardAttempts;
            Script->Changed.notify_all();
            if (!Script->SupportsDiscard) {
                return -EOPNOTSUPP;
            }
        }
        return Submit(std::span(&request, 1));
    }

    bool SupportsAsyncDiscard() const override {
        return true;
    }

    int GetEvents(std::span<TBackendCompletion> events) override {
        std::lock_guard guard(Script->Mutex);
        auto& queue = Script->Slots[Worker].Events;
        std::size_t count = 0;
        while (count < events.size() && !queue.empty()) {
            events[count++] = queue.front();
            queue.pop_front();
        }
        return count;
    }

    void Wake() noexcept override {
        std::lock_guard guard(Script->Mutex);
        Script->Slots[Worker].Wake = true;
        Script->Changed.notify_all();
    }

    void Wait(bool retry) override {
        std::unique_lock guard(Script->Mutex);
        auto ready = [&] { return Script->Slots[Worker].Wake; };
        if (retry) {
            Script->Changed.wait_for(guard, 1ms, ready);
        } else {
            Script->Changed.wait(guard, ready);
        }
        Script->Slots[Worker].Wake = false;
    }

    void Destroy() override {
        if (std::exchange(Initialized, false)) {
            ++Script->Destroys;
        }
    }

private:
    const std::shared_ptr<TScript> Script;
    const std::size_t Worker;
    bool Initialized = false;
};

struct TFixture {
    explicit TFixture(std::size_t workers = 2, std::size_t maxBatch = 32,
            std::size_t discardWorkers = 0)
        : Script(std::make_shared<TScript>(workers))
        , Engine(CreateIOEngine({.Workers = workers, .QueueDepth = 8,
              .BatchSize = maxBatch, .DiscardWorkers = discardWorkers},
              [script = Script](std::size_t worker) {
                  return std::make_unique<TScriptBackend>(script, worker);
              }))
    {}

    ~TFixture() {
        Script->ReleaseAll();
        Engine->StopAsync().wait();
    }

    const std::shared_ptr<TScript> Script;
    const std::shared_ptr<IIOEngine> Engine;
};

struct TNativeFixture {
    TTempFileHandle Temp = TTempFileHandle::InCurrentDir("shared-io-engine");
    TFileHandle File;
    std::shared_ptr<IIOEngine> Engine;

    explicit TNativeFixture(bool uring,
            const NIOEngineTest::TNativeEngineConfig& config = {.Workers = 2, .QueueDepth = 8}) {
        Temp.Resize(8192);
        Temp.Flush();
        File = TFileHandle(Temp.Name(), OpenExisting | RdWr | DirectAligned | Sync);
        UNIT_ASSERT(File.IsOpen());
        Engine = NIOEngineTest::CreateNativeEngine(uring, config);
    }

    ~TNativeFixture() {
        if (Engine) {
            Engine->StopAsync().wait();
        }
    }
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(TSharedIOEngine) {
    Y_UNIT_TEST(HundredsOfContextsDoNotCreateMoreWorkers) {
        TFixture fixture;
        fixture.Script->AutoComplete = true;
        std::vector<std::shared_ptr<IIOContext>> contexts;
        std::vector<std::unique_ptr<TAnswer>> answers;
        for (unsigned i = 0; i < 256; ++i) {
            contexts.push_back(fixture.Engine->CreateIOContext(7));
            answers.push_back(std::make_unique<TAnswer>());
            Submit(*contexts.back(), EIOOperation::Read, i * 4096, *answers.back());
        }
        for (auto& answer : answers) {
            UNIT_ASSERT_VALUES_EQUAL(answer->Get().Error, 0);
        }
        for (auto& context : contexts) {
            UNIT_ASSERT(context->CloseAsync().wait_for(10s) == std::future_status::ready);
        }
        UNIT_ASSERT_VALUES_EQUAL(fixture.Script->Setups.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Engine->GetStats().Workers, 2);
    }

    Y_UNIT_TEST(OneContextUsesSeveralWorkersAndBarrierDoesNotGateSubmission) {
        TFixture fixture;
        auto context = fixture.Engine->CreateIOContext(7);
        TAnswer a, b, barrier, later;
        Submit(*context, EIOOperation::Write, 0, a);
        Submit(*context, EIOOperation::Read, 4096, b);
        Barrier(*context, barrier);
        Submit(*context, EIOOperation::Write, 8192, later);
        fixture.Script->WaitRequests(3);
        {
            std::lock_guard guard(fixture.Script->Mutex);
            std::set<std::size_t> workers;
            for (const auto& record : fixture.Script->Records) {
                workers.insert(record.Worker);
            }
            UNIT_ASSERT_VALUES_EQUAL(workers.size(), 2);
        }
        fixture.Script->CompleteOffset(4096);
        fixture.Script->CompleteOffset(8192);
        UNIT_ASSERT_VALUES_EQUAL(b.Get().Error, 0);
        UNIT_ASSERT_VALUES_EQUAL(later.Get().Error, 0);
        UNIT_ASSERT(!barrier.IsReady());
        fixture.Script->CompleteOffset(0);
        UNIT_ASSERT_VALUES_EQUAL(a.Get().Error, 0);
        UNIT_ASSERT_VALUES_EQUAL(barrier.Get().Error, 0);
    }

    Y_UNIT_TEST(BarrierCountsQueuedWorkButNotLaterWork) {
        TFixture fixture;
        auto context = fixture.Engine->CreateIOContext(7, {.MaxInFlight = 1, .MaxPending = 8});
        TAnswer a, queued, barrier, later;
        Submit(*context, EIOOperation::Write, 0, a);
        Submit(*context, EIOOperation::Write, 4096, queued);
        Barrier(*context, barrier);
        Submit(*context, EIOOperation::Write, 8192, later);
        fixture.Script->WaitRequests(1);
        fixture.Script->CompleteOffset(0);
        UNIT_ASSERT_VALUES_EQUAL(a.Get().Error, 0);
        fixture.Script->WaitRequests(2);
        UNIT_ASSERT(!barrier.IsReady());
        fixture.Script->CompleteOffset(4096);
        UNIT_ASSERT_VALUES_EQUAL(queued.Get().Error, 0);
        UNIT_ASSERT_VALUES_EQUAL(barrier.Get().Error, 0);
        fixture.Script->WaitRequests(3);
        UNIT_ASSERT(!later.IsReady());
        fixture.Script->CompleteOffset(8192);
        UNIT_ASSERT_VALUES_EQUAL(later.Get().Error, 0);
    }

    Y_UNIT_TEST(AttachedBarrierTargetsItsWriteAndPreservesNativeError) {
        TFixture fixture;
        auto context = fixture.Engine->CreateIOContext(7);
        TAnswer first, last, prefix, later;
        Submit(*context, EIOOperation::Write, 0, first);
        Submit(*context, EIOOperation::Write, 4096, last, &prefix);
        Submit(*context, EIOOperation::Write, 8192, later);
        fixture.Script->WaitRequests(3);
        fixture.Script->CompleteOffset(4096, -ENOSPC);
        UNIT_ASSERT_VALUES_EQUAL(last.Get().Error, ENOSPC);
        UNIT_ASSERT(!prefix.IsReady());
        fixture.Script->CompleteOffset(0);
        UNIT_ASSERT_VALUES_EQUAL(first.Get().Error, 0);
        UNIT_ASSERT_VALUES_EQUAL(prefix.Get().Error, ENOSPC);
        UNIT_ASSERT(!later.IsReady());
        fixture.Script->CompleteOffset(8192);
        later.Get();
    }

    Y_UNIT_TEST(ContextLimitsAreSharedAcrossWorkersAndCapacityNotificationIsLevelTriggered) {
        TFixture fixture;
        auto context = fixture.Engine->CreateIOContext(7,
            {.MaxInFlight = 2, .MaxInFlightBytes = 8192, .MaxPending = 2});
        TAnswer a, b, rejected;
        Submit(*context, EIOOperation::Write, 0, a);
        Submit(*context, EIOOperation::Write, 4096, b);
        auto* completion = rejected.Callback();
        UNIT_ASSERT(context->Submit({EIOOperation::Read, nullptr, 4096, 8192}, completion)
            == EIOAdmission::Busy);
        delete completion;
        auto ready = std::make_shared<std::promise<void>>();
        auto readyFuture = ready->get_future();
        context->NotifyWhenReady([ready] { ready->set_value(); });
        fixture.Script->WaitRequests(2);
        fixture.Script->CompleteOffset(4096);
        b.Get();
        UNIT_ASSERT(readyFuture.wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT(!rejected.IsReady());
        Submit(*context, EIOOperation::Read, 8192, rejected);
        fixture.Script->WaitRequests(3);
        fixture.Script->CompleteOffset(8192);
        rejected.Get();
        fixture.Script->CompleteOffset(0);
        a.Get();
    }

    Y_UNIT_TEST(CloseCancelsQueuedWorkAndDoesNotStopOtherContexts) {
        TFixture fixture;
        auto a = fixture.Engine->CreateIOContext(7, {.MaxInFlight = 1});
        auto b = fixture.Engine->CreateIOContext(8);
        TAnswer running, queued, barrier, independent;
        Submit(*a, EIOOperation::Write, 0, running);
        fixture.Script->WaitRequests(1);
        Submit(*a, EIOOperation::Write, 4096, queued);
        Barrier(*a, barrier);
        Submit(*b, EIOOperation::Read, 8192, independent);
        fixture.Script->WaitRequests(2);
        auto closed = a->CloseAsync();
        UNIT_ASSERT_VALUES_EQUAL(queued.Get().Error, ECANCELED);
        UNIT_ASSERT(closed.wait_for(0s) != std::future_status::ready);
        fixture.Script->CompleteOffset(8192);
        UNIT_ASSERT_VALUES_EQUAL(independent.Get().Error, 0);
        fixture.Script->CompleteOffset(0);
        running.Get();
        UNIT_ASSERT_VALUES_EQUAL(barrier.Get().Error, ECANCELED);
        UNIT_ASSERT(closed.wait_for(10s) == std::future_status::ready);
        TAnswer rejected;
        auto* completion = rejected.Callback();
        UNIT_ASSERT(a->Barrier(completion) == EIOAdmission::Closed);
        delete completion;
        UNIT_ASSERT(!rejected.IsReady());
    }

    Y_UNIT_TEST(PartialSubmissionRetryAndShortCompletion) {
        TFixture fixture(1);
        fixture.Script->MaxBatch = 1;
        fixture.Script->RetryOnce = true;
        auto context = fixture.Engine->CreateIOContext(7);
        TAnswer a, b, c;
        Submit(*context, EIOOperation::Write, 0, a);
        Submit(*context, EIOOperation::Read, 4096, b);
        Submit(*context, EIOOperation::Read, 8192, c);
        fixture.Script->WaitRequests(3);
        fixture.Script->CompleteOffset(0);
        fixture.Script->CompleteOffset(4096, 2048);
        fixture.Script->CompleteOffset(8192, 0);
        UNIT_ASSERT_VALUES_EQUAL(a.Get().Error, 0);
        UNIT_ASSERT_VALUES_EQUAL(b.Get().Error, EIO);
        UNIT_ASSERT_VALUES_EQUAL(c.Get().Error, EIO);
    }

    Y_UNIT_TEST(AsyncDiscardIsIndependentOfReadWriteBarriers) {
        TFixture fixture(2, 32, 1);
        fixture.Script->SupportsDiscard = true;
        auto context = fixture.Engine->CreateIOContext(7);
        TAnswer discard, barrier, read;
        Submit(*context, EIOOperation::Discard, 0, discard);
        fixture.Script->WaitRequests(1);
        Barrier(*context, barrier);
        UNIT_ASSERT_VALUES_EQUAL(barrier.Get().Error, 0);
        UNIT_ASSERT(!discard.IsReady());
        Submit(*context, EIOOperation::Read, 4096, read);
        fixture.Script->WaitRequests(2);
        fixture.Script->CompleteOffset(4096);
        read.Get();
        auto closed = context->CloseAsync();
        UNIT_ASSERT(closed.wait_for(0s) != std::future_status::ready);
        fixture.Script->CompleteOffset(0);
        UNIT_ASSERT_VALUES_EQUAL(discard.Get().Error, 0);
        UNIT_ASSERT(closed.wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Engine->GetStats().AsyncDiscards, 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Engine->GetStats().StartedDiscardWorkers, 0);
    }

    Y_UNIT_TEST(AsyncDiscardDepthIsBoundedAndQueuedContextsCanClose) {
        auto script = std::make_shared<TScript>(1);
        script->SupportsDiscard = true;
        auto engine = CreateIOEngine({.Workers = 1, .QueueDepth = 2, .DiscardWorkers = 0},
            [script](std::size_t worker) {
                return std::make_unique<TScriptBackend>(script, worker);
            });
        Y_DEFER {
            script->ReleaseAll();
            engine->StopAsync().get();
        };
        auto a = engine->CreateIOContext(7);
        auto b = engine->CreateIOContext(8);
        auto queued = engine->CreateIOContext(9);
        auto control = engine->CreateIOContext(10);
        TAnswer first, second, canceled, observed;
        Submit(*a, EIOOperation::Discard, 0, first);
        Submit(*b, EIOOperation::Discard, 4096, second);
        Submit(*queued, EIOOperation::Discard, 8192, canceled);
        script->WaitDiscards(2);
        Barrier(*control, observed);
        observed.Get();
        {
            std::lock_guard guard(script->Mutex);
            UNIT_ASSERT_VALUES_EQUAL(script->DiscardAttempts, 2);
        }
        UNIT_ASSERT(queued->CloseAsync().wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT_VALUES_EQUAL(canceled.Get().Error, ECANCELED);
        UNIT_ASSERT(!first.IsReady() && !second.IsReady());
        script->CompleteOffset(0);
        script->CompleteOffset(4096);
        UNIT_ASSERT_VALUES_EQUAL(first.Get().Error, 0);
        UNIT_ASSERT_VALUES_EQUAL(second.Get().Error, 0);
    }

    Y_UNIT_TEST(CloseCancelsQueuedDiscardWithoutWaitingForAnotherDevice) {
        auto script = std::make_shared<TScript>(1);
        auto entered = std::make_shared<std::promise<void>>();
        auto enteredFuture = entered->get_future();
        auto release = std::make_shared<std::promise<void>>();
        auto released = release->get_future().share();
        auto unwanted = std::make_shared<std::atomic<std::size_t>>(0);
        auto engine = CreateIOEngine({.Workers = 1, .QueueDepth = 8, .DiscardWorkers = 1},
            [script](std::size_t worker) {
                return std::make_unique<TScriptBackend>(script, worker);
            }, [entered, released, unwanted](int, std::uint64_t offset, std::uint64_t) {
                if (offset == 0) {
                    entered->set_value();
                    released.wait();
                } else {
                    ++*unwanted;
                }
                return 0;
            });
        bool signaled = false;
        auto signal = [&] {
            if (!std::exchange(signaled, true)) {
                release->set_value();
            }
        };
        Y_DEFER {
            signal();
            script->ReleaseAll();
            engine->StopAsync().get();
        };
        auto busy = engine->CreateIOContext(7);
        auto closing = engine->CreateIOContext(8);
        auto independent = engine->CreateIOContext(9);
        TAnswer active, queued, processed;
        Submit(*busy, EIOOperation::Discard, 0, active);
        UNIT_ASSERT(enteredFuture.wait_for(10s) == std::future_status::ready);
        Submit(*closing, EIOOperation::Discard, 4096, queued);
        script->WaitDiscards(2);
        // One native worker: this callback runs only after it has returned from
        // queueing the second discard behind the first blocking ioctl.
        Barrier(*independent, processed);
        processed.Get();
        auto closed = closing->CloseAsync();
        UNIT_ASSERT(closed.wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT_VALUES_EQUAL(queued.Get().Error, ECANCELED);
        UNIT_ASSERT(!active.IsReady());
        UNIT_ASSERT_VALUES_EQUAL(unwanted->load(), 0);
        signal();
        UNIT_ASSERT_VALUES_EQUAL(active.Get().Error, 0);
    }

    Y_UNIT_TEST(InitializationFailureRetiresAlreadyStartedBackends) {
        auto script = std::make_shared<TScript>(3);
        script->FailSetupWorker = 1;
        UNIT_ASSERT_EXCEPTION(CreateIOEngine({.Workers = 3},
            [script](std::size_t worker) {
                return std::make_unique<TScriptBackend>(script, worker);
            }), std::system_error);
        UNIT_ASSERT_VALUES_EQUAL(script->Setups.load(), script->Destroys.load());
    }

    Y_UNIT_TEST(CallbacksAreSerializedAndCloseWaitsForTheRunningCallback) {
        TFixture fixture;
        auto context = fixture.Engine->CreateIOContext(7);
        auto entered = std::make_shared<std::promise<void>>();
        auto enteredFuture = entered->get_future();
        auto release = std::make_shared<std::promise<void>>();
        auto released = release->get_future().share();
        bool signaled = false;
        auto signal = [&] {
            if (!std::exchange(signaled, true)) {
                release->set_value();
            }
        };
        Y_DEFER { signal(); };
        auto running = std::make_shared<std::atomic<bool>>(false);
        auto overlap = std::make_shared<std::atomic<bool>>(false);
        auto* first = new TCompletion([entered, released, running](const TIOResult&) {
            *running = true;
            entered->set_value();
            released.wait(); // Deliberately block to test the lifetime guarantee.
            *running = false;
        });
        UNIT_ASSERT(context->Submit({EIOOperation::Read, nullptr, 4096, 0}, first)
            == EIOAdmission::Accepted);
        TAnswer second;
        auto* callback = new TCompletion([running, overlap, promise = second.Promise](const TIOResult& result) {
            *overlap = running->load();
            promise->set_value(result);
        });
        UNIT_ASSERT(context->Submit({EIOOperation::Read, nullptr, 4096, 4096}, callback)
            == EIOAdmission::Accepted);
        fixture.Script->WaitRequests(2);
        fixture.Script->CompleteOffset(0);
        UNIT_ASSERT(enteredFuture.wait_for(10s) == std::future_status::ready);
        fixture.Script->CompleteOffset(4096);
        auto close = context->CloseAsync();
        UNIT_ASSERT(close.wait_for(0s) != std::future_status::ready);
        signal();
        UNIT_ASSERT_VALUES_EQUAL(second.Get().Error, 0);
        UNIT_ASSERT(close.wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT(!overlap->load());
    }

    Y_UNIT_TEST(CloseAndStopWaitForAnAlreadyRunningCapacityNotification) {
        TFixture fixture;
        auto context = fixture.Engine->CreateIOContext(7);
        auto entered = std::make_shared<std::promise<void>>();
        auto enteredFuture = entered->get_future();
        auto release = std::make_shared<std::promise<void>>();
        auto released = release->get_future().share();
        std::thread notifier;
        bool signaled = false;
        auto signal = [&] {
            if (!std::exchange(signaled, true)) {
                release->set_value();
            }
        };
        Y_DEFER {
            signal();
            if (notifier.joinable()) {
                notifier.join();
            }
        };
        notifier = std::thread([context, entered, released] {
            context->NotifyWhenReady([entered, released] {
                entered->set_value();
                released.wait(); // Simulate preemption during a caller-thread hint.
            });
        });
        UNIT_ASSERT(enteredFuture.wait_for(10s) == std::future_status::ready);
        auto closed = context->CloseAsync();
        auto stopped = fixture.Engine->StopAsync();
        UNIT_ASSERT(closed.wait_for(0s) != std::future_status::ready);
        UNIT_ASSERT(stopped.wait_for(0s) != std::future_status::ready);
        signal();
        notifier.join();
        UNIT_ASSERT(closed.wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT(stopped.wait_for(10s) == std::future_status::ready);
    }

    Y_UNIT_TEST(StopRacingConcurrentProducersCompletesEveryAcceptedRequest) {
        TFixture fixture;
        fixture.Script->AutoComplete = true;
        auto context = fixture.Engine->CreateIOContext(7, {.MaxPending = 32});
        auto completed = std::make_shared<std::atomic<std::size_t>>(0);
        auto accepted = std::make_shared<std::atomic<std::size_t>>(0);
        auto first = std::make_shared<std::promise<void>>();
        auto started = first->get_future();
        auto once = std::make_shared<std::atomic<bool>>(false);
        std::vector<std::jthread> producers;
        for (unsigned i = 0; i < 4; ++i) {
            producers.emplace_back([context, completed, accepted, first, once, i] {
                for (unsigned j = 0; j < 10000; ++j) {
                    auto* callback = new TCompletion([completed](const TIOResult&) { ++*completed; });
                    const auto result = context->Submit(
                        {EIOOperation::Read, nullptr, 4096, (i * 10000ull + j) * 4096}, callback);
                    if (result == EIOAdmission::Accepted) {
                        ++*accepted;
                        if (!once->exchange(true)) {
                            first->set_value();
                        }
                    } else {
                        delete callback;
                        if (result == EIOAdmission::Closed) {
                            break;
                        }
                        std::this_thread::yield();
                    }
                }
            });
        }
        UNIT_ASSERT(started.wait_for(10s) == std::future_status::ready);
        auto stopped = fixture.Engine->StopAsync();
        producers.clear();
        UNIT_ASSERT(stopped.wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT_VALUES_EQUAL(completed->load(), accepted->load());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Engine->GetStats().Accepted, fixture.Engine->GetStats().Completed);
    }

#if defined(__linux__)
    void NativeWriteReadShortReadAndDiscard(bool uring) {
        TNativeFixture fixture(uring);
        if (!fixture.Engine) {
            return;
        }
        auto context = fixture.Engine->CreateIOContext(static_cast<FHANDLE>(fixture.File));
        std::shared_ptr<void> buffer(std::aligned_alloc(4096, 8192), std::free);
        UNIT_ASSERT(buffer);
        std::memset(buffer.get(), 'x', 8192);
        TAnswer write, barrier, read, eof, shortRead, discard;
        Submit(*context, EIOOperation::Write, 0, write, nullptr, buffer.get(), 4096, buffer);
        UNIT_ASSERT_VALUES_EQUAL(write.Get().Error, 0);
        Barrier(*context, barrier);
        UNIT_ASSERT_VALUES_EQUAL(barrier.Get().Error, 0);
        std::memset(buffer.get(), 0, 8192);
        Submit(*context, EIOOperation::Read, 0, read, nullptr, buffer.get(), 4096, buffer);
        UNIT_ASSERT_VALUES_EQUAL(read.Get().BytesTransferred, 4096);
        UNIT_ASSERT_VALUES_EQUAL(std::memcmp(buffer.get(), TString(4096, 'x').data(), 4096), 0);
        Submit(*context, EIOOperation::Read, 8192, eof, nullptr, buffer.get(), 4096, buffer);
        UNIT_ASSERT_VALUES_EQUAL(eof.Get().Error, EIO);
        Submit(*context, EIOOperation::Read, 4096, shortRead, nullptr, buffer.get(), 8192, buffer);
        UNIT_ASSERT_VALUES_EQUAL(shortRead.Get().Error, EIO);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Engine->GetStats().StartedDiscardWorkers, 0);
        Submit(*context, EIOOperation::Discard, 0, discard);
        const auto result = discard.Get();
        UNIT_ASSERT_C(result.Error == ENOTTY || result.Error == EOPNOTSUPP,
            "regular-file discard should be unsupported, got " << result.Error);
        UNIT_ASSERT(context->CloseAsync().wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Engine->GetStats().StartedDiscardWorkers, 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Engine->GetStats().AsyncDiscards, 0);
    }

    Y_UNIT_TEST(NativeLibaioWriteReadShortReadAndBlockingDiscard) {
        NativeWriteReadShortReadAndDiscard(false);
    }

    Y_UNIT_TEST(NativeUringWriteReadShortReadAndDiscard) {
        NativeWriteReadShortReadAndDiscard(true);
    }

    void NativeSaturatedQueueAndClose(bool uring) {
        TNativeFixture fixture(uring, {.Workers = 2, .QueueDepth = 2, .BatchSize = 8});
        if (!fixture.Engine) {
            return;
        }
        struct TRead {
            std::shared_ptr<IIOContext> Context;
            std::unique_ptr<TAnswer> Answer;
        };
        std::vector<TRead> reads;
        for (unsigned i = 0; i < 32; ++i) {
            auto context = fixture.Engine->CreateIOContext(static_cast<FHANDLE>(fixture.File),
                {.MaxInFlight = 1, .MaxPending = 4});
            auto answer = std::make_unique<TAnswer>();
            std::shared_ptr<void> buffer(std::aligned_alloc(4096, 4096), std::free);
            UNIT_ASSERT(buffer);
            Submit(*context, EIOOperation::Read, 0, *answer, nullptr, buffer.get(), 4096, buffer);
            if (i % 3 == 0) {
                context->CloseAsync();
            }
            reads.push_back({std::move(context), std::move(answer)});
        }
        for (auto& read : reads) {
            const auto result = read.Answer->Get();
            UNIT_ASSERT(result.Error == 0 || result.Error == ECANCELED);
            if (!result.Error) {
                UNIT_ASSERT_VALUES_EQUAL(result.BytesTransferred, 4096);
            }
            UNIT_ASSERT(read.Context->CloseAsync().wait_for(10s) == std::future_status::ready);
        }
    }

    Y_UNIT_TEST(NativeLibaioSaturatedQueueAndClose) {
        NativeSaturatedQueueAndClose(false);
    }

    Y_UNIT_TEST(NativeUringSaturatedQueueAndClose) {
        NativeSaturatedQueueAndClose(true);
    }

    Y_UNIT_TEST(NativeUringOversizedRequestDoesNotTruncateItsLength) {
        TNativeFixture fixture(true);
        if (!fixture.Engine) {
            return;
        }
        auto context = fixture.Engine->CreateIOContext(static_cast<FHANDLE>(fixture.File));
        std::shared_ptr<void> buffer(std::aligned_alloc(4096, 4096), std::free);
        UNIT_ASSERT(buffer);
        std::memset(buffer.get(), 'x', 4096);
        TAnswer rejected, read;
        const auto size = std::uint64_t{std::numeric_limits<unsigned>::max()} + 4097;
        Submit(*context, EIOOperation::Write, 0, rejected, nullptr, buffer.get(), size, buffer);
        UNIT_ASSERT_VALUES_EQUAL(rejected.Get().Error, EINVAL);
        Submit(*context, EIOOperation::Read, 0, read, nullptr, buffer.get(), 4096, buffer);
        UNIT_ASSERT_VALUES_EQUAL(read.Get().Error, 0);
        UNIT_ASSERT_VALUES_EQUAL(std::memcmp(buffer.get(), TString(4096, '\0').data(), 4096), 0);
        context->CloseAsync().get();
    }
#endif
}
