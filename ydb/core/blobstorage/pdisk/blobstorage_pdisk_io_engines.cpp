#include "blobstorage_pdisk_io_engines.h"
#include "blobstorage_pdisk_config.h"

#include <ydb/library/pdisk_io/io_engine/libaio/libaio_engine.h>
#include <ydb/library/pdisk_io/io_engine/sector_map/sector_map_engine.h>
#include <ydb/library/pdisk_io/io_engine/uring/uring_engine.h>

namespace NKikimr::NPDisk {
namespace {

using TProtoPDisk = NKikimrBlobStorage::TPDiskConfig;

void ValidateDevice(const TPDiskConfig& disk, bool sectorMapEngine) {
    Y_ENSURE(!disk.UseSpdkNvmeDriver, "Shared I/O engines do not support SPDK: " << disk.Path);
    Y_ENSURE(bool(disk.SectorMap) == sectorMapEngine,
        "SectorMap devices require SECTOR_MAP and fd devices require LIBAIO or IO_URING: " << disk.Path);
    Y_ENSURE(disk.CompletionThreadsCount, "A shared I/O engine requires PDisk completion workers: " << disk.Path);
}

template<class T>
T NativeConfig(const NKikimrBlobStorage::TPDiskIoEngineConfig::TNative& source) {
    T config;
    if (source.HasWorkers()) {
        config.Workers = source.GetWorkers();
    }
    if (source.HasQueueDepth()) {
        config.QueueDepth = source.GetQueueDepth();
    }
    if (source.HasBatchSize()) {
        config.BatchSize = source.GetBatchSize();
    }
    return config;
}

} // namespace

TPDiskIOEngines::TPDiskIOEngines(const NKikimrBlobStorage::TPDiskIoEngineConfig& config)
    : Config(config)
{}

std::shared_ptr<IIOEngine> TPDiskIOEngines::Select(const TPDiskConfig& disk) {
    const auto backend = disk.IoBackend.value_or(Config.GetDefaultBackend());
    if (backend == TProtoPDisk::LEGACY) {
        return {};
    }
    ValidateDevice(disk, backend == TProtoPDisk::SECTOR_MAP);
    std::lock_guard guard(Mutex);
    try {
        switch (backend) {
            case TProtoPDisk::LIBAIO:
                if (!Libaio) {
                    const auto& settings = Config.GetLibaio();
                    auto config = NativeConfig<TLibaioIOEngineConfig>(settings);
                    if (settings.HasDiscardWorkers()) {
                        config.DiscardWorkers = settings.GetDiscardWorkers();
                    }
                    Libaio = CreateLibaioIOEngine(config);
                }
                return Libaio;
            case TProtoPDisk::IO_URING:
                if (!IoUring) {
                    const auto& settings = Config.GetIoUring();
                    auto config = NativeConfig<TUringIOEngineConfig>(settings);
                    if (settings.HasDiscardWorkers()) {
                        config.FallbackDiscardWorkers = settings.GetDiscardWorkers();
                    }
                    IoUring = CreateUringIOEngine(config);
                }
                return IoUring;
            case TProtoPDisk::SECTOR_MAP:
                if (!SectorMap) {
                    const auto& settings = Config.GetSectorMap();
                    TSectorMapIOEngineConfig config;
                    if (settings.HasDelayWorkers()) {
                        config.DelayWorkers = settings.GetDelayWorkers();
                    }
                    if (settings.HasSimulateTrimDelay()) {
                        config.SimulateTrimDelay = settings.GetSimulateTrimDelay();
                    }
                    SectorMap = CreateSectorMapIOEngine(config);
                }
                return SectorMap;
            default:
                throw std::invalid_argument("unknown PDisk I/O backend");
        }
    } catch (const std::exception& error) {
        ythrow yexception() << "Cannot initialize PDisk I/O backend " << TProtoPDisk::EIoBackend_Name(backend)
            << " for " << disk.Path.Quote() << ": " << error.what();
    }
}

void ValidatePDiskIOEngine(const TPDiskConfig& disk, const std::shared_ptr<IIOEngine>& engine) {
    if (engine) {
        ValidateDevice(disk, dynamic_cast<const ISectorMapIOEngine*>(engine.get()) != nullptr);
    } else {
        Y_ENSURE(!disk.IoBackend || *disk.IoBackend == TProtoPDisk::LEGACY,
            "A configured shared I/O engine requires the PDisk subsystem: " << disk.Path);
    }
}

} // namespace NKikimr::NPDisk
