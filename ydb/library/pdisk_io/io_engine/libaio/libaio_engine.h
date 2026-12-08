#pragma once

#include "../io_engine.h"

namespace NKikimr::NPDisk {

// Backend-specific configuration, not part of the caller-context interface.
struct TLibaioIOEngineConfig {
    std::size_t Workers = 1;
    std::size_t QueueDepth = 128;
    std::size_t BatchSize = 32;
    // Lazily started internal pool for blocking BLKDISCARD. Zero disables discard.
    std::size_t DiscardWorkers = 1;
};

// Link io_engine/libaio. This implementation never uses io_uring.
// Throws std::system_error on setup failure (ENOSYS off Linux).
std::shared_ptr<IIOEngine> CreateLibaioIOEngine(const TLibaioIOEngineConfig& config = {});

} // namespace NKikimr::NPDisk
