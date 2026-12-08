#pragma once

namespace NKikimr::NPDisk::NIOEnginePrivate {

class TWorkerWakeup {
public:
    TWorkerWakeup();
    ~TWorkerWakeup();
    TWorkerWakeup(const TWorkerWakeup&) = delete;
    TWorkerWakeup& operator=(const TWorkerWakeup&) = delete;

    int GetFd() const { return Fd; }
    void Wake() noexcept;
    void Wait(bool retry);

private:
    const int Fd;
};

} // namespace NKikimr::NPDisk::NIOEnginePrivate
