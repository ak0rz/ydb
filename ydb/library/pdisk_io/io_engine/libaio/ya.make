LIBRARY()

IF (OS_LINUX)
    SRCS(libaio.cpp)
    PEERDIR(contrib/libs/libaio)
ELSE()
    SRCS(unsupported.cpp)
ENDIF()

PEERDIR(ydb/library/pdisk_io/io_engine)

END()
