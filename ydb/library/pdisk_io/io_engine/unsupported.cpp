#include "private.h"

#include <cerrno>

namespace NKikimr::NPDisk::NIOEnginePrivate {

int DiscardSync(int, std::uint64_t, std::uint64_t) {
    return ENOSYS;
}

} // namespace NKikimr::NPDisk::NIOEnginePrivate
