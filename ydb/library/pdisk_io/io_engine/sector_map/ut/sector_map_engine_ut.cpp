#include <ydb/library/pdisk_io/io_engine/sector_map/sector_map_engine.h>
#include <ydb/library/pdisk_io/sector_map.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/system/event.h>

#include <array>
#include <cerrno>
#include <thread>

namespace NKikimr::NPDisk {
namespace {

using namespace std::chrono_literals;
constexpr ui64 Sector = NSectorMap::SECTOR_SIZE;
using TBuffer = std::array<ui8, Sector>;

class TCompletion final : public IIOCompletion {
public:
    std::future<TIOResult> GetFuture() { return Promise.get_future(); }

    void Complete(const TIOResult& result) noexcept override {
        Promise.set_value(result);
        delete this;
    }

private:
    std::promise<TIOResult> Promise;
};

class TCallback final : public IIOCompletion {
public:
    explicit TCallback(std::function<void()> callback)
        : Callback(std::move(callback))
    {}

    void Complete(const TIOResult&) noexcept override { Callback(); }

private:
    std::function<void()> Callback;
};

auto Submit(const std::shared_ptr<IIOContext>& context, TIORequest request) {
    auto* callback = new TCompletion;
    auto future = callback->GetFuture();
    const auto admitted = context->Submit(request, callback);
    if (admitted != EIOAdmission::Accepted) {
        delete callback;
    }
    UNIT_ASSERT(admitted == EIOAdmission::Accepted);
    return future;
}

TIOResult Wait(std::future<TIOResult> result) {
    UNIT_ASSERT(result.wait_for(10s) == std::future_status::ready);
    return result.get();
}

} // namespace

Y_UNIT_TEST_SUITE(TSectorMapIOEngine) {
    Y_UNIT_TEST(WorkerlessReadWriteAndTrim) {
        auto engine = CreateSectorMapIOEngine({.DelayWorkers = 0, .SimulateTrimDelay = false});
        for (const auto codec : {NSectorMap::ECompression::None, NSectorMap::ECompression::Lz4,
                NSectorMap::ECompression::Snappy}) {
            auto map = MakeIntrusive<TSectorMap>(8 * Sector, NSectorMap::DM_NONE, codec);
            auto context = engine->CreateSectorMapContext(map);
            TBuffer data, read;
            data.fill(0x15);
            auto write = Submit(context, {EIOOperation::Write, data.data(), Sector, Sector});
            UNIT_ASSERT(write.wait_for(0s) == std::future_status::ready);
            UNIT_ASSERT_VALUES_EQUAL(write.get().BytesTransferred, Sector);
            auto loaded = Submit(context, {EIOOperation::Read, read.data(), Sector, Sector});
            UNIT_ASSERT(loaded.wait_for(0s) == std::future_status::ready);
            UNIT_ASSERT_VALUES_EQUAL(loaded.get().BytesTransferred, Sector);
            UNIT_ASSERT(read == data);

            auto trim = Submit(context, {EIOOperation::Discard, nullptr, Sector, Sector});
            UNIT_ASSERT(trim.wait_for(0s) == std::future_status::ready);
            UNIT_ASSERT_VALUES_EQUAL(trim.get().Error, 0);
            UNIT_ASSERT_VALUES_EQUAL(Wait(Submit(context, {EIOOperation::Read, read.data(), Sector, Sector})).Error, 0);
            data.fill(0x33);
            UNIT_ASSERT(read == data);
            UNIT_ASSERT_VALUES_EQUAL(map->AllocatedBytes.load(), 0);
            context->CloseAsync().get();
        }
        UNIT_ASSERT_VALUES_EQUAL(engine->GetStats().Workers, 0);
        UNIT_ASSERT_VALUES_EQUAL(engine->GetStats().NativeSubmissions, 0);
        UNIT_ASSERT_VALUES_EQUAL(engine->GetStats().Completed, 12);
    }

    Y_UNIT_TEST(RequestCadenceAndMapFaults) {
        auto engine = CreateSectorMapIOEngine({.DelayWorkers = 0, .SimulateTrimDelay = false});
        auto map = MakeIntrusive<TSectorMap>(8 * Sector, NSectorMap::DM_NONE);
        auto context = engine->CreateSectorMapContext(map);
        TBuffer data, read;
        data.fill(0x74);
        const TIORequest write{EIOOperation::Write, data.data(), Sector, Sector};
        const TIORequest load{EIOOperation::Read, read.data(), Sector, Sector};
        map->ReadErrorOffset = Sector; // A failed map operation does not advance the cadence.
        map->IoErrorEveryNthRequests = 2;
        auto result = [&](TIORequest request) { return Wait(Submit(context, request)).Error; };
        UNIT_ASSERT_VALUES_EQUAL(result(load), EIO);
        map->ReadErrorOffset = Max<ui64>();
        UNIT_ASSERT_VALUES_EQUAL(result(write), 0);
        data.fill(0x21);
        UNIT_ASSERT_VALUES_EQUAL(result(write), EIO);
        // The legacy cadence reports the second write as an error AFTER changing the map.
        UNIT_ASSERT_VALUES_EQUAL(result(load), 0);
        UNIT_ASSERT(read == data);
        map->IoErrorEveryNthRequests = 0;
        map->ReadIoErrorEveryNthRequests = 2;
        UNIT_ASSERT_VALUES_EQUAL(result(load), EIO); // fourth successful map operation
        UNIT_ASSERT_VALUES_EQUAL(result(write), 0); // increments the same counter
        UNIT_ASSERT_VALUES_EQUAL(result(load), EIO);
        map->ReadIoErrorEveryNthRequests = 0;
        map->FailureProbabilities.WriteErrorProbability = 1.0;
        UNIT_ASSERT_VALUES_EQUAL(result(write), EIO);
        UNIT_ASSERT_VALUES_EQUAL(map->EmulatedWriteErrors.load(), 1);
        map->FailureProbabilities.WriteErrorProbability = 0.0;
        map->FailureProbabilities.SilentWriteFailProbability = 1.0;
        data.fill(0x56);
        UNIT_ASSERT_VALUES_EQUAL(result(write), 0);
        UNIT_ASSERT_VALUES_EQUAL(map->EmulatedSilentWriteFails.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result(load), 0);
        UNIT_ASSERT_VALUES_EQUAL(read.front(), 0x21);
    }

    Y_UNIT_TEST(RandomWaitIsCumulativeAndTrimRetainsItsLegacyDelay) {
        auto engine = CreateSectorMapIOEngine({.DelayWorkers = 2});
        auto map = MakeIntrusive<TSectorMap>(8 * Sector, NSectorMap::DM_NONE);
        map->ImitateRandomWait = {TDuration::MilliSeconds(80), TDuration::Zero()};
        auto context = engine->CreateSectorMapContext(map);
        TBuffer data{};
        auto trim = Submit(context, {EIOOperation::Discard, nullptr, Sector, 0});
        const auto started = std::chrono::steady_clock::now();
        auto first = Submit(context, {EIOOperation::Write, data.data(), Sector, Sector});
        auto* callback = new TCompletion;
        auto barrier = callback->GetFuture();
        UNIT_ASSERT(context->Barrier(callback) == EIOAdmission::Accepted);
        auto second = Submit(context, {EIOOperation::Write, data.data(), Sector, 2 * Sector});
        const auto discard = Wait(std::move(trim));
        const auto firstResult = Wait(std::move(first));
        const auto prefix = Wait(std::move(barrier));
        const auto secondResult = Wait(std::move(second));
        UNIT_ASSERT(discard.CompletedAt - discard.SubmittedAt >= 40ms);
        UNIT_ASSERT(firstResult.CompletedAt >= started + 80ms);
        UNIT_ASSERT(prefix.CompletedAt >= firstResult.CompletedAt);
        UNIT_ASSERT(secondResult.CompletedAt >= started + 160ms);
        UNIT_ASSERT_VALUES_EQUAL(secondResult.Error, 0);
        UNIT_ASSERT_VALUES_EQUAL(engine->GetStats().Workers, 2);
    }

    Y_UNIT_TEST(InlineBarrierDoesNotFenceLaterDispatchOrOverlapCallbacks) {
        auto engine = CreateSectorMapIOEngine({.DelayWorkers = 0, .SimulateTrimDelay = false});
        auto map = MakeIntrusive<TSectorMap>(8 * Sector, NSectorMap::DM_NONE);
        auto context = engine->CreateSectorMapContext(map);
        TBuffer data{};
        std::promise<void> entered, release;
        auto released = release.get_future().share();
        auto done = entered.get_future();
        TCallback barrier([&] { entered.set_value(); released.wait(); });
        EIOAdmission admitted = EIOAdmission::Closed;
        std::jthread thread([&] { admitted = context->Barrier(&barrier); });
        Y_DEFER { if (released.wait_for(0s) != std::future_status::ready) { release.set_value(); } };
        UNIT_ASSERT(done.wait_for(10s) == std::future_status::ready);
        auto later = Submit(context, {EIOOperation::Write, data.data(), Sector, 0});
        UNIT_ASSERT(map->AllocatedBytes.load() > 0);
        UNIT_ASSERT(later.wait_for(0s) == std::future_status::timeout);
        auto closed = context->CloseAsync();
        UNIT_ASSERT(closed.wait_for(0s) == std::future_status::timeout);
        release.set_value();
        thread.join();
        UNIT_ASSERT(admitted == EIOAdmission::Accepted);
        UNIT_ASSERT_VALUES_EQUAL(Wait(std::move(later)).Error, 0);
        UNIT_ASSERT(closed.wait_for(10s) == std::future_status::ready);
    }

    Y_UNIT_TEST(CapturedPrefixDoesNotWaitForLaterInlineIO) {
        auto engine = CreateSectorMapIOEngine({.DelayWorkers = 0, .SimulateTrimDelay = false});
        auto map = MakeIntrusive<TSectorMap>(8 * Sector, NSectorMap::DM_NONE);
        auto context = engine->CreateSectorMapContext(map);
        TBuffer first{}, later{};
        TManualEvent firstEntered, laterEntered, releaseFirst, releaseLater;
        unsigned reads = 0;
        map->SetReadCallback([&] {
            if (++reads == 1) {
                firstEntered.Signal();
                releaseFirst.WaitI();
            } else {
                laterEntered.Signal();
                releaseLater.WaitI();
            }
        });
        TCallback completion([] {});
        EIOAdmission admitted = EIOAdmission::Closed;
        std::jthread producer([&] {
            admitted = context->Submit({EIOOperation::Read, first.data(), Sector, 0}, &completion);
        });
        Y_DEFER { releaseFirst.Signal(); releaseLater.Signal(); };
        UNIT_ASSERT(firstEntered.WaitT(TDuration::Seconds(10)));

        auto* callback = new TCompletion;
        auto prefix = callback->GetFuture();
        UNIT_ASSERT(context->Barrier(callback) == EIOAdmission::Accepted);
        auto laterResult = Submit(context, {EIOOperation::Read, later.data(), Sector, Sector});
        releaseFirst.Signal();
        UNIT_ASSERT(laterEntered.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT(prefix.wait_for(0s) == std::future_status::ready);
        UNIT_ASSERT_VALUES_EQUAL(prefix.get().Error, 0);
        UNIT_ASSERT(laterResult.wait_for(0s) == std::future_status::timeout);
        releaseLater.Signal();
        producer.join();
        UNIT_ASSERT(admitted == EIOAdmission::Accepted);
        UNIT_ASSERT_VALUES_EQUAL(Wait(std::move(laterResult)).Error, 0);
    }

    Y_UNIT_TEST(DiscardDoesNotGatePrefixAndCloseDoesNotWaitForAnotherMap) {
        auto engine = CreateSectorMapIOEngine({.DelayWorkers = 1});
        auto slow = MakeIntrusive<TSectorMap>(8 * Sector, NSectorMap::DM_HDD);
        auto a = engine->CreateSectorMapContext(slow);
        auto b = engine->CreateSectorMapContext(MakeIntrusive<TSectorMap>(8 * Sector, NSectorMap::DM_NONE));
        TBuffer buffer{};
        std::promise<std::thread::id> entered;
        std::promise<void> release;
        auto worker = entered.get_future();
        auto released = release.get_future().share();
        Y_DEFER {
            release.set_value();
            engine->StopAsync().get();
        };
        slow->SetReadCallback([&] { entered.set_value(std::this_thread::get_id()); released.wait(); });
        auto read = Submit(a, {EIOOperation::Read, buffer.data(), Sector, 0});
        UNIT_ASSERT(worker.wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT(worker.get() != std::this_thread::get_id());

        auto trim = Submit(b, {EIOOperation::Discard, nullptr, Sector, 0});
        auto* callback = new TCompletion;
        auto prefix = callback->GetFuture();
        UNIT_ASSERT(b->Barrier(callback) == EIOAdmission::Accepted);
        UNIT_ASSERT_VALUES_EQUAL(Wait(std::move(prefix)).Error, 0);
        UNIT_ASSERT(trim.wait_for(0s) == std::future_status::timeout);
        UNIT_ASSERT(b->CloseAsync().wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT_VALUES_EQUAL(Wait(std::move(trim)).Error, ECANCELED);
        UNIT_ASSERT(read.wait_for(0s) == std::future_status::timeout);
    }

    Y_UNIT_TEST(CloseCancelsQueuedTimingWorkAndNotifiesOnlyItsCaller) {
        auto engine = CreateSectorMapIOEngine({.DelayWorkers = 1});
        auto slow = MakeIntrusive<TSectorMap>(8 * Sector, NSectorMap::DM_NONE);
        slow->ImitateRandomWait = {TDuration::Minutes(1), TDuration::Zero()};
        auto a = engine->CreateSectorMapContext(slow, {.MaxPending = 2});
        auto b = engine->CreateSectorMapContext(MakeIntrusive<TSectorMap>(8 * Sector, NSectorMap::DM_NONE));
        TBuffer data{};
        const TIORequest write{EIOOperation::Write, data.data(), Sector, 0};
        auto* completion = new TCompletion;
        auto* after = new TCompletion;
        auto result = completion->GetFuture();
        auto prefix = after->GetFuture();
        UNIT_ASSERT(a->Submit(write, completion, after) == EIOAdmission::Accepted);
        TCompletion rejected;
        UNIT_ASSERT(a->Submit(write, &rejected) == EIOAdmission::Busy);
        bool notified = false;
        a->NotifyWhenReady([&] { notified = true; });
        UNIT_ASSERT(!notified);
        UNIT_ASSERT_VALUES_EQUAL(Wait(Submit(b, write)).Error, 0);
        UNIT_ASSERT(a->CloseAsync().wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT(notified);
        UNIT_ASSERT_VALUES_EQUAL(Wait(std::move(result)).Error, ECANCELED);
        UNIT_ASSERT_VALUES_EQUAL(Wait(std::move(prefix)).Error, ECANCELED);
        UNIT_ASSERT(a->Submit(write, &rejected) == EIOAdmission::Closed);
        UNIT_ASSERT_VALUES_EQUAL(slow->AllocatedBytes.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(Wait(Submit(b, write)).Error, 0);
        engine->StopAsync().get();
        UNIT_ASSERT(b->Submit(write, &rejected) == EIOAdmission::Closed);
    }

    Y_UNIT_TEST(StopRetiresRunningCallerThreadNotification) {
        auto engine = CreateSectorMapIOEngine({.DelayWorkers = 0, .SimulateTrimDelay = false});
        auto context = engine->CreateSectorMapContext(MakeIntrusive<TSectorMap>());
        std::promise<void> entered, release;
        auto started = entered.get_future();
        auto released = release.get_future().share();
        std::jthread thread([&] {
            context->NotifyWhenReady([&] { entered.set_value(); released.wait(); });
        });
        Y_DEFER { if (released.wait_for(0s) != std::future_status::ready) { release.set_value(); } };
        UNIT_ASSERT(started.wait_for(10s) == std::future_status::ready);
        auto stop = engine->StopAsync();
        auto close = context->CloseAsync();
        UNIT_ASSERT(stop.wait_for(0s) == std::future_status::timeout);
        UNIT_ASSERT(close.wait_for(0s) == std::future_status::timeout);
        release.set_value();
        UNIT_ASSERT(stop.wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT(close.wait_for(0s) == std::future_status::ready);
    }
}

} // namespace NKikimr::NPDisk
