UNITTEST_FOR(ydb/library/pdisk_io/io_engine)

SRCS(io_engine_ut.cpp)

PEERDIR(
    ydb/library/pdisk_io/io_engine/libaio
    ydb/library/pdisk_io/io_engine/uring
)

END()
