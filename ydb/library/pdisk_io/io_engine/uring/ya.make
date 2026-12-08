LIBRARY()

IF (OS_LINUX)
    SRCS(uring.cpp)
    PEERDIR(contrib/libs/liburing)
ELSE()
    SRCS(unsupported.cpp)
ENDIF()

PEERDIR(ydb/library/pdisk_io/io_engine)

END()
