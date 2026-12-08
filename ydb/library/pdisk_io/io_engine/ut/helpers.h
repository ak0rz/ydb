#pragma once

#include "../io_engine.h"
#include "../libaio/libaio_engine.h"
#include "../uring/uring_engine.h"

#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/output.h>

#include <cerrno>
#include <system_error>

namespace NKikimr::NPDisk::NIOEngineTest {

// Common workload settings for comparison tests only. Production configurations
// belong to the concrete engines, not the IIOEngine interface.
struct TNativeEngineConfig {
    std::size_t Workers = 1;
    std::size_t QueueDepth = 128;
    std::size_t BatchSize = 32;
    std::size_t DiscardWorkers = 1;
};

inline std::shared_ptr<IIOEngine> CreateNativeEngine(bool uring, const TNativeEngineConfig& config = {}) {
    if (!uring) {
        return CreateLibaioIOEngine({
            .Workers = config.Workers, .QueueDepth = config.QueueDepth,
            .BatchSize = config.BatchSize, .DiscardWorkers = config.DiscardWorkers,
        });
    }
    try {
        return CreateUringIOEngine({
            .Workers = config.Workers, .QueueDepth = config.QueueDepth,
            .BatchSize = config.BatchSize, .FallbackDiscardWorkers = config.DiscardWorkers,
        });
    } catch (const std::system_error& error) {
        const auto code = error.code().value();
        if (code != ENOSYS && code != EPERM && code != EACCES && code != EOPNOTSUPP) {
            throw;
        }
        UNIT_ASSERT_C(GetTestParam("require_io_uring", "0") != "1",
            "require_io_uring=1: native io_uring engine is unavailable: " << error.what());
        Cerr << "SKIP: native io_uring engine is unavailable: " << error.what() << Endl;
        return {};
    }
}

} // namespace NKikimr::NPDisk::NIOEngineTest
