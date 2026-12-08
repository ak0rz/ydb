#include "libaio_engine.h"

#include <cerrno>
#include <system_error>

namespace NKikimr::NPDisk {

std::shared_ptr<IIOEngine> CreateLibaioIOEngine(const TLibaioIOEngineConfig&) {
    throw std::system_error(ENOSYS, std::generic_category(), "libaio requires Linux");
}

} // namespace NKikimr::NPDisk
