#pragma once

#include "blobstorage_pdisk_blockdevice.h"

namespace NKikimr::NPDisk {

// PDisk-specific adapter; the reusable engine itself has no actor dependencies.
IBlockDevice* CreateIOEngineBlockDevice(const TString& path, TPDiskMon& mon,
    ui64 reorderingCycles, ui64 seekCostNs, ui64 deviceInFlight,
    TDeviceMode::TFlags flags, ui32 maxQueuedCompletionActions, ui32 completionThreadsCount,
    TIntrusivePtr<TSectorMap> sectorMap, ui64 bufferSize, bool readOnly, bool useBytesFlightControl,
    std::optional<TCpuMask> threadAffinity, std::shared_ptr<IIOEngine> engine);

} // namespace NKikimr::NPDisk
