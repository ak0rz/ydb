#pragma once
#include "defs.h"
#include <ydb/core/blobstorage/pdisk/subsystem/subsystem.h>
#include "blobstorage_pdisk_config.h"
#include "blobstorage_pdisk_defs.h"
#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NActors {
    struct TActorSetupCmd;
}

namespace NKikimr {

namespace NPDisk {
class IIOEngine;
}

std::unique_ptr<IPDiskSubsystem> CreatePDiskSubsystem(std::shared_ptr<NPDisk::IIOEngine> ioEngine = {});
std::unique_ptr<IPDiskSubsystem> CreateConfiguredPDiskSubsystem(
    const NKikimrBlobStorage::TPDiskIoEngineConfig& config);

} // NKikimr
