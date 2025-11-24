include(CheckCSourceRuns)
include(${PROJECT_SOURCE_DIR}/src/GetSystemSizes.cmake)

check_c_source_runs("
#include <assert.h>
int main() {
    int n = 1;
    int m = 0;
    m = __atomic_fetch_add(&n, 1, __ATOMIC_SEQ_CST);
    assert(m == 1);
    return 0;
}"
CC_HAS_ATOMICS_BUILTIN)

set(CMAKE_REQUIRED_FLAGS "-Werror -Wall -Wextra -std=gnu11")
check_c_source_runs("
#include <stdint.h>
#if (__STDC_VERSION__ >= 201112L) && !defined(__STDC_NO_ATOMICS__)
#include <stdatomic.h>
#else
#error Atomics not available
#endif
int main() {
    uint64_t q = 0;
    uint64_t *p = &q;
    uint64_t x = 1;
    volatile atomic_uint_least64_t *a = (volatile atomic_uint_least64_t *)p;
    uint64_t r = atomic_fetch_add(a, x) + x;
    return (r == 0);
}"
CC_HAS_ATOMICS_C11)

set(CMAKE_REQUIRED_FLAGS)
if(NOT CC_HAS_ATOMICS_BUILTIN)
    message(FATAL_ERROR "Need compiler atomic built-ins")
endif()

# If you need debug, build with:
# cmake -DCMAKE_BUILD_TYPE=Debug ..
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wall -Wextra -pedantic -std=gnu11 -Wno-missing-field-initializers")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wstrict-overflow")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wno-unused-function")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wshadow -fno-strict-aliasing -Wunused-macros")

#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=address -fno-omit-frame-pointer -fno-optimize-sibling-calls")

#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=memory")
#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=undefined")
#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=dataflow")
#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=cfi")
#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=safe-stack")

if(CMAKE_BUILD_TYPE MATCHES Debug)
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -O0 -Wno-format")
else()
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -O3")
endif()

if ((NOT RING_PAGE_SIZE) OR (NOT RING_CACHELINE_SIZE))
    GetSystemSizes(RING_PAGE_SIZE RING_CACHELINE_SIZE)
    set(RING_PAGE_SIZE ${RING_PAGE_SIZE} CACHE STRING "Page Size")
    set(RING_CACHELINE_SIZE ${RING_CACHELINE_SIZE} CACHE STRING "Cache Line Size")
endif()

add_compile_options(-DPAGE_SIZE=${RING_PAGE_SIZE} -DCACHELINE_SIZE=${RING_CACHELINE_SIZE})

option(BuildTestBinary "Build test binary" On)

if(BuildTestBinary)
    add_executable(${PROJECT_NAME}Test ringTest.c)
    if(NOT APPLE)
        target_link_libraries(${PROJECT_NAME}Test m)
        target_link_libraries(${PROJECT_NAME}Test pthread)
    endif()

    if(APPLE AND CMAKE_BUILD_TYPE MATCHES Debug)
        add_custom_command(TARGET ${PROJECT_NAME}Test POST_BUILD COMMAND dsymutil ${PROJECT_NAME}Test COMMENT "Generating OS X Debug Info")
    endif()

    # Unit tests
    add_executable(${PROJECT_NAME}UnitTests ringUnitTests.c)
    if(NOT APPLE)
        target_link_libraries(${PROJECT_NAME}UnitTests m)
        target_link_libraries(${PROJECT_NAME}UnitTests pthread)
    endif()

    if(APPLE AND CMAKE_BUILD_TYPE MATCHES Debug)
        add_custom_command(TARGET ${PROJECT_NAME}UnitTests POST_BUILD COMMAND dsymutil ${PROJECT_NAME}UnitTests COMMENT "Generating OS X Debug Info")
    endif()

    # Stress tests
    add_executable(${PROJECT_NAME}StressTests ringStressTests.c)
    if(NOT APPLE)
        target_link_libraries(${PROJECT_NAME}StressTests m)
        target_link_libraries(${PROJECT_NAME}StressTests pthread)
    endif()

    if(APPLE AND CMAKE_BUILD_TYPE MATCHES Debug)
        add_custom_command(TARGET ${PROJECT_NAME}StressTests POST_BUILD COMMAND dsymutil ${PROJECT_NAME}StressTests COMMENT "Generating OS X Debug Info")
    endif()

    # Performance report
    add_executable(${PROJECT_NAME}PerfReport ringPerfReport.c)
    target_link_libraries(${PROJECT_NAME}PerfReport m)
    if(NOT APPLE)
        target_link_libraries(${PROJECT_NAME}PerfReport pthread)
    endif()

    if(APPLE AND CMAKE_BUILD_TYPE MATCHES Debug)
        add_custom_command(TARGET ${PROJECT_NAME}PerfReport POST_BUILD COMMAND dsymutil ${PROJECT_NAME}PerfReport COMMENT "Generating OS X Debug Info")
    endif()
endif()

# vi:ai et sw=4 ts=4:
