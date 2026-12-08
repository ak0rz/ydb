#pragma once

#include "../io_engine.h"

namespace NKikimr::NPDisk {

// Backend-specific configuration, not part of the caller-context interface.
struct TUringIOEngineConfig {
    std::size_t Workers = 1;
    std::size_t QueueDepth = 128;
    std::size_t BatchSize = 32;
    // Started only after async discard is found unsupported. Zero disables fallback.
    std::size_t FallbackDiscardWorkers = 1;
};

// Link io_engine/uring. Does not substitute libaio if ring setup fails.
// Throws std::system_error on setup failure (ENOSYS off Linux).
std::shared_ptr<IIOEngine> CreateUringIOEngine(const TUringIOEngineConfig& config = {});

} // namespace NKikimr::NPDisk
