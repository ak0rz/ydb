LIBRARY()

SRCDIR(ydb/library/pdisk_io)

SRCS(
    device_type.cpp
    sector_map.cpp
)

PEERDIR(
    contrib/libs/lz4
    contrib/libs/snappy
    ydb/library/actors/util
    ydb/library/pdisk_io/protos
    ydb/library/yverify_stream
)

END()
