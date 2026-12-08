#include <ydb/core/base/appdata.h>

#include "blobstorage_pdisk_actorsystem_creator.h"
#include "blobstorage_pdisk_blockdevice.h"
#include "blobstorage_pdisk_impl.h"
#include "blobstorage_pdisk_ut_env.h"
#include "blobstorage_pdisk_ut_helpers.h"

#include <ydb/library/pdisk_io/io_engine/io_engine.h>
#include <ydb/library/pdisk_io/io_engine/ut/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/system/event.h>
#include <util/folder/tempdir.h>

#include <future>
#include <thread>

#if defined(__linux__)
namespace NKikimr {
namespace {

using namespace NPDisk;
using namespace std::chrono_literals;

class TCallbackAction final : public TCompletionAction {
public:
    explicit TCallbackAction(std::function<void()> callback)
        : Callback(std::move(callback))
    {}

    void Exec(TActorSystem*) override {
        Callback();
        delete this;
    }
    void Release(TActorSystem*) override {
        delete this;
    }

private:
    std::function<void()> Callback;
};

struct TWriteFailure {
    std::atomic<bool> Armed{false};
    std::atomic<unsigned> Injected{0};
    ui64 Begin = 0;
    ui64 End = 0;
};

class TFailingContext final : public IIOContext {
    struct TCompletion final : IIOCompletion {
        IIOCompletion* Original;
        std::shared_ptr<TWriteFailure> Failure;

        TCompletion(IIOCompletion* original, std::shared_ptr<TWriteFailure> failure)
            : Original(original)
            , Failure(std::move(failure))
        {}

        void Complete(const TIOResult& result) noexcept override {
            auto failed = result;
            if (!failed.Error) {
                failed.Error = EIO;
                ++Failure->Injected;
            }
            auto* original = Original;
            delete this;
            original->Complete(failed);
        }
    };

public:
    TFailingContext(std::shared_ptr<IIOContext> context, std::shared_ptr<TWriteFailure> failure)
        : Context(std::move(context))
        , Failure(std::move(failure))
    {}

    EIOAdmission Submit(const TIORequest& request, IIOCompletion* completion,
            IIOCompletion* afterPrior) override {
        if (request.Operation != EIOOperation::Write || !Failure->Armed.load()
                || request.Offset < Failure->Begin || request.Offset >= Failure->End
                || !Failure->Armed.exchange(false)) {
            return Context->Submit(request, completion, afterPrior);
        }
        auto* wrapped = new TCompletion(completion, Failure);
        const auto admitted = Context->Submit(request, wrapped, afterPrior);
        if (admitted != EIOAdmission::Accepted) {
            delete wrapped; // Rejection did not transfer the original callbacks.
            Failure->Armed = true;
        }
        return admitted;
    }

    EIOAdmission Barrier(IIOCompletion* completion) override { return Context->Barrier(completion); }
    std::shared_future<void> CloseAsync() override { return Context->CloseAsync(); }
    void NotifyWhenReady(std::function<void()> callback, std::size_t slots) override {
        Context->NotifyWhenReady(std::move(callback), slots);
    }

private:
    const std::shared_ptr<IIOContext> Context;
    const std::shared_ptr<TWriteFailure> Failure;
};

class TFailingEngine final : public IIOEngine {
public:
    TFailingEngine(std::shared_ptr<IIOEngine> engine, std::shared_ptr<TWriteFailure> failure)
        : Engine(std::move(engine))
        , Failure(std::move(failure))
    {}

    std::shared_ptr<IIOContext> CreateIOContext(int fd, const TIOContextConfig& config) override {
        return std::make_shared<TFailingContext>(Engine->CreateIOContext(fd, config), Failure);
    }
    std::shared_future<void> StopAsync() override { return Engine->StopAsync(); }
    TIOEngineStats GetStats() const override { return Engine->GetStats(); }

private:
    const std::shared_ptr<IIOEngine> Engine;
    const std::shared_ptr<TWriteFailure> Failure;
};

struct TDevices {
    TActorSystemCreator Actors;
    TIntrusivePtr<NMonitoring::TDynamicCounters> Counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TPDiskMon MonA{Counters, 1, nullptr};
    TPDiskMon MonB{Counters, 2, nullptr};
    TTempDir DirA;
    TTempDir DirB;
    TString PathA = CreateFile(DirA().c_str(), 4 << 20);
    TString PathB = CreateFile(DirB().c_str(), 4 << 20);
    TAlignedData DataA{4096};
    TAlignedData DataB{4096};
    std::shared_ptr<IIOEngine> Engine;
    THolder<IBlockDevice> A;
    THolder<IBlockDevice> B;

    explicit TDevices(std::shared_ptr<IIOEngine> engine)
        : Engine(std::move(engine))
    {
        A.Reset(CreateRealBlockDevice(PathA, MonA, 0, 0, 4, TDeviceMode::LockFile,
            2, 1, {}, 4096, nullptr, false, false, std::nullopt, Engine));
        B.Reset(CreateRealBlockDevice(PathB, MonB, 0, 0, 4, TDeviceMode::LockFile,
            2, 1, {}, 4096, nullptr, false, false, std::nullopt, Engine));
        A->Initialize(std::make_shared<TPDiskCtx>(Actors.GetActorSystem(), 1, TActorId{}));
        B->Initialize(std::make_shared<TPDiskCtx>(Actors.GetActorSystem(), 2, TActorId{}));
        UNIT_ASSERT_C(A->IsGood(), A->DebugInfo());
        UNIT_ASSERT_C(B->IsGood(), B->DebugInfo());
    }

    ~TDevices() {
        A.Destroy();
        B.Destroy();
        Engine->StopAsync().get();
    }
};

void WriteChunk(TActorTestContext& ctx, TVDiskMock& owner, TChunkIdx chunk, const TString& data) {
    ctx.TestResponse<TEvChunkWriteResult>(new TEvChunkWrite(
        owner.PDiskParams->Owner, owner.PDiskParams->OwnerRound, chunk, 0,
        new TEvChunkWrite::TAlignedParts(TString(data)), nullptr, false, 0), NKikimrProto::OK);
}

void CheckChunk(TActorTestContext& ctx, TVDiskMock& owner, TChunkIdx chunk, const TString& data) {
    const auto read = ctx.TestResponse<TEvChunkReadResult>(new TEvChunkRead(
        owner.PDiskParams->Owner, owner.PDiskParams->OwnerRound, chunk, 0,
        data.size(), 0, nullptr), NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(read->Data.ToString(), data);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TPDiskSharedIOEngine) {
    void RunBlockDevicesShareEngineAndCloseIndependently(bool uring) {
        auto engine = NIOEngineTest::CreateNativeEngine(uring, {.Workers = 1, .QueueDepth = 8});
        if (!engine) {
            return;
        }
        TDevices devices(std::move(engine));
        memset(devices.DataA.Get(), 'a', devices.DataA.Size());
        memset(devices.DataB.Get(), 'b', devices.DataB.Size());
        devices.A->PwriteSync(devices.DataA.Get(), devices.DataA.Size(), 0, {}, nullptr);
        devices.B->PwriteSync(devices.DataB.Get(), devices.DataB.Size(), 0, {}, nullptr);
        devices.A->Stop();
        TFileHandle replacement(devices.PathA, OpenExisting | RdWr | DirectAligned | Sync);
        UNIT_ASSERT(replacement.IsOpen());
        UNIT_ASSERT_VALUES_EQUAL(replacement.Flock(LOCK_EX | LOCK_NB), 0);

        auto done = std::make_shared<std::promise<void>>();
        auto result = done->get_future();
        devices.B->NoopAsync(new TCallbackAction([&devices, done] {
            // Must not queue a signal behind this very completion callback.
            memset(devices.DataB.Get(), 0, devices.DataB.Size());
            devices.B->PreadSync(devices.DataB.Get(), devices.DataB.Size(), 0, {}, nullptr);
            done->set_value();
        }), {});
        UNIT_ASSERT(result.wait_for(10s) == std::future_status::ready);
        UNIT_ASSERT_VALUES_EQUAL(devices.DataB.Get()[0], static_cast<ui8>('b'));
        UNIT_ASSERT_VALUES_EQUAL(devices.Engine->GetStats().Workers, 1);
    }

    void RunSlowCompletionLaneDoesNotBlockSharedIOWorker(bool uring) {
        auto engine = NIOEngineTest::CreateNativeEngine(uring, {.Workers = 1, .QueueDepth = 8});
        if (!engine) {
            return;
        }
        TManualEvent entered, release;
        TDevices devices(std::move(engine));
        Y_DEFER { release.Signal(); };
        devices.A->NoopAsync(new TCallbackAction([&] {
            entered.Signal();
            release.WaitI();
        }), {});
        entered.WaitI();
        memset(devices.DataA.Get(), 'a', devices.DataA.Size());
        const auto before = devices.MonA.DeviceIoCompletionGeneration->load();
        for (unsigned i = 0; i < 4; ++i) {
            devices.A->PwriteAsync(devices.DataA.Get(), devices.DataA.Size(), i * 4096,
                new TCallbackAction([] {}), {}, nullptr);
        }
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (devices.MonA.DeviceIoCompletionGeneration->load() < before + 4
                && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        UNIT_ASSERT_VALUES_EQUAL(devices.MonA.DeviceIoCompletionGeneration->load(), before + 4);
        // A's completion queue is over its old MaxQueuedActions threshold.
        // The same single engine worker must nevertheless complete B's I/O.
        devices.B->PreadSync(devices.DataB.Get(), devices.DataB.Size(), 0, {}, nullptr);
        UNIT_ASSERT(devices.B->IsGood());
    }

    void RunSynchronousErrorsRemainDeviceLocalAndAreAccounted(bool uring) {
        auto engine = NIOEngineTest::CreateNativeEngine(uring, {.Workers = 1, .QueueDepth = 8});
        if (!engine) {
            return;
        }
        TDevices devices(std::move(engine));
        devices.A->PreadSync(devices.DataA.Get(), devices.DataA.Size(), 4 << 20, {}, nullptr);
        UNIT_ASSERT(!devices.A->IsGood());
        UNIT_ASSERT_VALUES_EQUAL(devices.A->GetLastErrno(), EIO);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui64>(*devices.MonA.DeviceIoErrors), 1);
        devices.B->PreadSync(devices.DataB.Get(), devices.DataB.Size(), 0, {}, nullptr);
        UNIT_ASSERT(devices.B->IsGood());
    }

    void RunEncryptedAndPlainPDisksShareEngineAcrossRestart(bool uring) {
        auto engine = NIOEngineTest::CreateNativeEngine(uring, {.Workers = 2, .QueueDepth = 32});
        if (!engine) {
            return;
        }
        for (bool plain : {false, true}) {
            TActorTestContext::TSettings settings;
            settings.UseSectorMap = false;
            settings.SmallDisk = true;
            settings.ChunkSize = 1 << 20;
            settings.DiskSize = ui64{1} << 30;
            settings.PlainDataChunks = plain;
            settings.IOEngine = engine;
            TActorTestContext a(settings);
            TActorTestContext b(settings);
            TVDiskMock ownerA(&a), ownerB(&b);
            ownerA.InitFull();
            ownerB.InitFull();
            UNIT_ASSERT_VALUES_EQUAL(a.GetPDisk()->Format.IsPlainDataChunks(), plain);
            UNIT_ASSERT_VALUES_EQUAL(b.GetPDisk()->Format.IsPlainDataChunks(), plain);
            ownerA.ReserveChunk();
            ownerB.ReserveChunk();
            ownerA.CommitReservedChunks();
            ownerB.CommitReservedChunks();
            const auto chunkA = *ownerA.Chunks[EChunkState::COMMITTED].begin();
            const auto chunkB = *ownerB.Chunks[EChunkState::COMMITTED].begin();
            const TString dataA(64 << 10, 'a');
            const TString dataB(64 << 10, 'b');
            WriteChunk(a, ownerA, chunkA, dataA);
            WriteChunk(b, ownerB, chunkB, dataB);
            CheckChunk(a, ownerA, chunkA, dataA);
            CheckChunk(b, ownerB, chunkB, dataB);
            ownerA.SendEvLogSync(128 << 10);
            a.RestartPDiskSync();
            ownerA.InitFull();
            UNIT_ASSERT_VALUES_EQUAL(a.GetPDisk()->Format.IsPlainDataChunks(), plain);
            CheckChunk(a, ownerA, chunkA, dataA);
            WriteChunk(b, ownerB, chunkB, dataB);
            CheckChunk(b, ownerB, chunkB, dataB);
            ownerB.InitFull(); // A round may read its log only once.
        }
        UNIT_ASSERT(engine->GetStats().NativeSubmissions > 0);
        engine->StopAsync().get();
    }

    void RunAChunkWriteErrorCannotBecomeASuccessfulFlushOrStopAnotherPDisk(bool uring) {
        auto native = NIOEngineTest::CreateNativeEngine(uring, {.Workers = 2, .QueueDepth = 32});
        if (!native) {
            return;
        }
        auto failure = std::make_shared<TWriteFailure>();
        auto engine = std::make_shared<TFailingEngine>(std::move(native), failure);
        TActorTestContext::TSettings settings;
        settings.UseSectorMap = false;
        settings.SmallDisk = true;
        settings.ChunkSize = 1 << 20;
        settings.DiskSize = ui64{1} << 30;
        settings.IOEngine = engine;
        TActorTestContext a(settings), b(settings);
        TVDiskMock ownerA(&a), ownerB(&b);
        ownerA.InitFull();
        ownerB.InitFull();
        ownerA.ReserveChunk();
        ownerB.ReserveChunk();
        ownerA.CommitReservedChunks();
        ownerB.CommitReservedChunks();
        const auto chunkA = *ownerA.Chunks[EChunkState::COMMITTED].begin();
        const auto chunkB = *ownerB.Chunks[EChunkState::COMMITTED].begin();
        failure->Begin = ui64{chunkA} * a.GetPDisk()->Format.ChunkSize;
        failure->End = failure->Begin + a.GetPDisk()->Format.ChunkSize;
        failure->Armed = true;
        const TString data(768 << 10, 'a');
        a.Send(new TEvChunkWrite(ownerA.PDiskParams->Owner, ownerA.PDiskParams->OwnerRound,
            chunkA, 0, new TEvChunkWrite::TAlignedParts(TString(data)), nullptr, false, 0));
        const auto result = a.Recv<TEvChunkWriteResult>();
        UNIT_ASSERT(result->Status != NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(failure->Injected.load(), 1);
        const TString other(64 << 10, 'b');
        WriteChunk(b, ownerB, chunkB, other);
        CheckChunk(b, ownerB, chunkB, other);
    }

    void RunUnsupportedOptInModesDoNotSilentlyFallBack(bool uring) {
        auto engine = NIOEngineTest::CreateNativeEngine(uring);
        if (!engine) {
            return;
        }
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TPDiskMon mon(counters, 0, nullptr);
        auto map = MakeIntrusive<TSectorMap>(ui64{1} << 20, NSectorMap::DM_NONE);
        UNIT_ASSERT_EXCEPTION(THolder<IBlockDevice>(CreateRealBlockDevice(
            "", mon, 0, 0, 4, TDeviceMode::None, 8, 1, map, 4096, nullptr,
            false, false, std::nullopt, engine)), yexception);
        UNIT_ASSERT_EXCEPTION(THolder<IBlockDevice>(CreateRealBlockDevice(
            "", mon, 0, 0, 4, TDeviceMode::None, 8, 0, {}, 4096, nullptr,
            false, false, std::nullopt, engine)), yexception);
    }
    Y_UNIT_TEST(BlockDevicesShareEngineAndCloseIndependently) {
        RunBlockDevicesShareEngineAndCloseIndependently(false);
    }
    Y_UNIT_TEST(UringBlockDevicesShareEngineAndCloseIndependently) {
        RunBlockDevicesShareEngineAndCloseIndependently(true);
    }
    Y_UNIT_TEST(SlowCompletionLaneDoesNotBlockSharedIOWorker) {
        RunSlowCompletionLaneDoesNotBlockSharedIOWorker(false);
    }
    Y_UNIT_TEST(UringSlowCompletionLaneDoesNotBlockSharedIOWorker) {
        RunSlowCompletionLaneDoesNotBlockSharedIOWorker(true);
    }
    Y_UNIT_TEST(SynchronousErrorsRemainDeviceLocalAndAreAccounted) {
        RunSynchronousErrorsRemainDeviceLocalAndAreAccounted(false);
    }
    Y_UNIT_TEST(UringSynchronousErrorsRemainDeviceLocalAndAreAccounted) {
        RunSynchronousErrorsRemainDeviceLocalAndAreAccounted(true);
    }
    Y_UNIT_TEST(EncryptedAndPlainPDisksShareEngineAcrossRestart) {
        RunEncryptedAndPlainPDisksShareEngineAcrossRestart(false);
    }
    Y_UNIT_TEST(UringEncryptedAndPlainPDisksShareEngineAcrossRestart) {
        RunEncryptedAndPlainPDisksShareEngineAcrossRestart(true);
    }
    Y_UNIT_TEST(AChunkWriteErrorCannotBecomeASuccessfulFlushOrStopAnotherPDisk) {
        RunAChunkWriteErrorCannotBecomeASuccessfulFlushOrStopAnotherPDisk(false);
    }
    Y_UNIT_TEST(UringAChunkWriteErrorCannotBecomeASuccessfulFlushOrStopAnotherPDisk) {
        RunAChunkWriteErrorCannotBecomeASuccessfulFlushOrStopAnotherPDisk(true);
    }
    Y_UNIT_TEST(UnsupportedOptInModesDoNotSilentlyFallBack) {
        RunUnsupportedOptInModesDoNotSilentlyFallBack(false);
    }
    Y_UNIT_TEST(UringUnsupportedOptInModesDoNotSilentlyFallBack) {
        RunUnsupportedOptInModesDoNotSilentlyFallBack(true);
    }
}

} // namespace NKikimr
#endif
