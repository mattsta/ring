#pragma once

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <unistd.h> /* sysconf */

/* If no explicit CACHELINE_SIZE, fall back to a safe default. */
#ifndef CACHELINE_SIZE
#define CACHELINE_SIZE 64
/* NOTE NOTE NOTE NOTE NOTE NOTE NOTE
 * Some weird architectures like ARM big.LITTLE platforms have MULTIPLE CACHE
 * SIZES in one package: the big cores have a 128 byte cache line while the
 * LITTLE cores have a 64 byte cache line, and the OS schedules and migrates
 * processes across both types of cores. Good luck there. */

/* for traditional platforms we could find this at runtime
 * (or at config time) also using:
 *  macOS: sysctlbyname("hw.cachelinesize", &cacheline_size,
 *                      &sizeof_cacheline_size, 0, 0)
 * linux: sysconf(_SC_LEVEL1_DCACHE_LINESIZE)
 */
#endif

#define RING_CONFLICT_FREE __attribute__((aligned(CACHELINE_SIZE)))

/* If PAGE_SIZE is defined, use it instead of sysconf() during runtime,
 * since at build time, *somebody* decided the correct PAGE_SIZE to use
 * on the target platform. */
#ifndef PAGE_SIZE_RUNTIME
#ifdef PAGE_SIZE
/* Redundant and lazy. Lazy and redundant. */
#define PAGE_SIZE_RUNTIME                                                      \
    (sysconf(_SC_PAGESIZE) > 0 ? sysconf(_SC_PAGESIZE) : PAGE_SIZE)
#else
#define PAGE_SIZE_RUNTIME PAGE_SIZE
#endif
#endif

/* If no explicit PAGE_SIZE, fall back to a safe default. */
#ifndef PAGE_SIZE
#define PAGE_SIZE 4096
#endif

#ifndef RING_CONTENT_TYPE
#define RING_CONTENT_TYPE void *
#endif

#define NOSTDATOMIC 1
#define STDATOMIC_ALL 0

#if __STDC_VERSION__ >= 201112L
#define RING_C11 1
#endif

#if RING_C11
_Static_assert(NOSTDATOMIC + STDATOMIC_ALL == 1,
               "Need only ONE global atomic mode set!");
#endif

#if STDATOMIC_ALL
#include <stdatomic.h>
#endif

#include "ringAtomic.h"

#if NOSTDATOMIC
#define ATOMWHAT
#elif STDATOMIC_ALL
#define ATOMWHAT _Atomic
#endif

typedef struct ringPositionIdx {
    ATOMWHAT uint64_t idx RING_CONFLICT_FREE;
} ringPositionIdx;

typedef struct ringPositionIdxAtomic {
    ATOMWHAT uint64_t idx RING_CONFLICT_FREE;
} ringPositionIdxAtomic;

#if RING_C11
_Static_assert(sizeof(ringPositionIdxAtomic) == CACHELINE_SIZE,
               "Counter atomic struct isn't cache line size?");
#endif

struct ringEntryContainer {
    RING_CONTENT_TYPE content RING_CONFLICT_FREE;
};

#if RING_C11
_Static_assert(sizeof(ringEntryContainer) % CACHELINE_SIZE == 0,
               "ringEntryContainer isn't cache line padded?");
#endif

/* metadata is READ ONLY after initial assignment */
typedef struct ringMetadata {
    size_t entryCount;            /* ONE */
    size_t entryCountMaxPosition; /* TWO */
    size_t readBarrierCount;      /* THREE */
    size_t consumerCount;         /* FOUR */
} ringMetadata RING_CONFLICT_FREE;

/* The following describes a SINGLE PUBLISHER, MULTI-CONSUMER ring.
 * Meaning: we don't need atomics around publisher-only variables. */

struct ring {
    /* read-only metadata; no changes after creation */
    ringMetadata meta;

    /* read/write only by publisher */
    /* cursor is HIGHEST WRITTEN ENTRY.
     * NOTE: zero is never used.  zero indicates no entries ever written. */
    ringPositionIdx publisherCurrentWriteCursor;

    /* writen by publisher, read on consumer register */
    /* cursor is LAST PROCESSED ENTRY */
    ringPositionIdxAtomic slowestConsumerCursor;

    /* write by publisher, read by consumer */
    /* barrier is HIGHEST ENTRY NEEDING PROCESSING */
    /* Array */
    ringPositionIdxAtomic *consumerBarrier;

    /* write by consumer, read by publisher */
    /* cursors are LOWEST UNPROCESSED ENTRY */
    /* cursors are initialized to lowest published position in the ring. */
    /* Array */
    ringPositionIdxAtomic *consumerEntryCursor;

    /* write by publisher, read by consumer,
     * write by consumer, read by publisher */
    ringEntryContainer *entry;
};
