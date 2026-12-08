LIBRARY()

SRCS(sector_map_engine.cpp)

PEERDIR(
    ydb/library/pdisk_io/io_engine
    ydb/library/pdisk_io/sector_map
)

END()

RECURSE_FOR_TESTS(ut)
