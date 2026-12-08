#pragma once

#include <ydb/core/protos/blobstorage_pdisk_config.pb.h>

#include <memory>
#include <mutex>

namespace NKikimr {
struct TPDiskConfig;

namespace NPDisk {

class IIOEngine;

// Startup policy, not a per-PDisk engine factory. Actors may use the same pool
// to resolve a new per-disk selection when NodeWarden requests a restart.
class TPDiskIOEngines {
public:
    explicit TPDiskIOEngines(const NKikimrBlobStorage::TPDiskIoEngineConfig& config);

    std::shared_ptr<IIOEngine> Select(const TPDiskConfig& disk);

private:
    const NKikimrBlobStorage::TPDiskIoEngineConfig Config;
    std::mutex Mutex;
    std::shared_ptr<IIOEngine> Libaio;
    std::shared_ptr<IIOEngine> IoUring;
    std::shared_ptr<IIOEngine> SectorMap;
};

void ValidatePDiskIOEngine(const TPDiskConfig& disk, const std::shared_ptr<IIOEngine>& engine);

} // namespace NPDisk
} // namespace NKikimr
