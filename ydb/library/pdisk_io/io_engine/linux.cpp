#include "linux.h"
#include "private.h"

#include <cerrno>
#include <exception>
#include <system_error>

#include <linux/fs.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/ioctl.h>
#include <unistd.h>

namespace NKikimr::NPDisk::NIOEnginePrivate {

TWorkerWakeup::TWorkerWakeup()
    : Fd(eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK))
{
    if (Fd < 0) {
        throw std::system_error(errno, std::generic_category(), "IOEngine eventfd");
    }
}

TWorkerWakeup::~TWorkerWakeup() {
    close(Fd);
}

void TWorkerWakeup::Wake() noexcept {
    const std::uint64_t one = 1;
    while (write(Fd, &one, sizeof(one)) < 0) {
        if (errno == EINTR) {
            continue;
        }
        if (errno != EAGAIN) {
            std::terminate();
        }
        break;
    }
}

void TWorkerWakeup::Wait(bool retry) {
    pollfd descriptor{Fd, POLLIN, 0};
    int result;
    do {
        result = poll(&descriptor, 1, retry ? 1 : -1);
    } while (result < 0 && errno == EINTR);
    if (result < 0 || (descriptor.revents & (POLLERR | POLLNVAL))) {
        std::terminate();
    }
    std::uint64_t count;
    while (read(Fd, &count, sizeof(count)) < 0 && errno == EINTR) {
    }
}

int DiscardSync(int fd, std::uint64_t offset, std::uint64_t size) {
    std::uint64_t range[]{offset, size};
    int result;
    do {
        result = ioctl(fd, BLKDISCARD, range);
    } while (result < 0 && errno == EINTR);
    return result < 0 ? errno : 0;
}

} // namespace NKikimr::NPDisk::NIOEnginePrivate
