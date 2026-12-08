#include "uring_engine.h"

#include <cerrno>
#include <system_error>

namespace NKikimr::NPDisk {

std::shared_ptr<IIOEngine> CreateUringIOEngine(const TUringIOEngineConfig&) {
    throw std::system_error(ENOSYS, std::generic_category(), "io_uring requires Linux");
}

} // namespace NKikimr::NPDisk
