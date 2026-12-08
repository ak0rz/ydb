LIBRARY()

SRCS(
    io_engine.cpp
)

IF (OS_LINUX)
    SRCS(linux.cpp)
ELSE()
    SRCS(unsupported.cpp)
ENDIF()

END()

RECURSE_FOR_TESTS(ut)
