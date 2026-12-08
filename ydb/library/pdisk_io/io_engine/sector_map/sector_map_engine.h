#pragma once

#include "../io_engine.h"

#include <util/generic/ptr.h>

namespace NKikimr::NPDisk {

class TSectorMap;

struct TSectorMapIOEngineConfig {
    // Fixed at engine creation. Zero permits only untimed maps and trim.
    std::size_t DelayWorkers = 2;
    bool SimulateTrimDelay = true; // Retain the legacy 40 ms discard delay.
};

class ISectorMapIOEngine : public IIOEngine {
public:
    // The caller owns device locking and must prevent overlapping contexts on
    // the same map. The context retains the map; its timing mode (disk
    // throttling and random-wait settings) is fixed at binding.
    virtual std::shared_ptr<IIOContext> CreateSectorMapContext(TIntrusivePtr<TSectorMap> map,
        const TIOContextConfig& config = {}) = 0;

    std::shared_ptr<IIOContext> CreateIOContext(int, const TIOContextConfig& = {}) final;
};

std::shared_ptr<ISectorMapIOEngine> CreateSectorMapIOEngine(const TSectorMapIOEngineConfig& config = {});

} // namespace NKikimr::NPDisk
