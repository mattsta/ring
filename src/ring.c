#define RING_USE_MMAP 1

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <sys/mman.h>

#include <stdio.h> /* repr */
#include <string.h>

#include <assert.h>

#include <time.h> /* nanosleep for blocking multi-producer writes */

#include "ring.h"
#include "ringInternal.h"

#ifndef RING_MEMALIGN
#define SELF_MEMALIGN
#define RING_MEMALIGN(a, b, c) posix_memalign(a, b, c)
#endif

#ifndef RING_FREE
#define SELF_FREE
#define RING_FREE(a) free(a)
#endif

/* We include this file directly in other places and can't
 * guarantee up front what will or will not be used. */
#pragma GCC diagnostic ignored "-Wunused-function"

#include "ring.h"

#define CURSOR_COUNT r->meta.consumerCount
#define BARRIER_COUNT r->meta.readBarrierCount

/* With 10 million updates per second, it would take 58,000 years
 * for a 64-bit cursor to reach the "vacant cursor" signal value. */
static const uint64_t VACANT_CURSOR = UINT64_MAX;
static const uint64_t VACANT_BARRIER = 0;

/* 64 ns wait duration */
static const struct timespec ringBlockedMultiWriteWaitDuration = {0, 64};

static size_t ringEntriesUnconsumed(const ring *const r) {
    ringCursorIdx lowestCursor = VACANT_CURSOR;

    for (ringCursorIdx i = 0; i < CURSOR_COUNT; i++) {
        /* Track lowest cursor across all consumers */
        const ringCursorIdx cursor =
            aload_relax(&r->consumerEntryCursor[i].idx);
        if (cursor < lowestCursor) {
            lowestCursor = cursor;
#if 0
            printf("[%p; %zu] Setting lowest cursor to: %zu\n", (void *)r,
                   (size_t)i, (size_t)lowestCursor);
#endif
        }
    }

    /* 'lowestCursor' is EITHER:
     * - VACANT_CURSOR (UINT64_MAX)
     *   - OR -
     * - 1+
     *   - OR, maybe, sometimes, just if you are unlucky with timing -
     * - 0 is a transient value that quickly gets replaced by 1 */

    /* All entries available
     * - OR -
     * Lowest consumer cursor is current write extent
     * (consumer cursors are the NEXT write position, so we subtract one to
     * compare against the CURRENT extent)
     * - OR -
     * (we got unlucky and caught this lowestCursor between transitioning from
     * VACANT_CURSOR when publisherCurrentWriteCursor is 0 so lowestCursor would
     * become 1, but the flow from VACANT_CURSOR->0->1 isn't locked, so we
     * _could_ see a zero here if we are in weird timing scenarios.) */
    const ringCursorIdx writeCursor =
        aload_relax(&r->publisherCurrentWriteCursor.idx);
    if (lowestCursor == VACANT_CURSOR || (lowestCursor == 0) ||
        (writeCursor == (lowestCursor - 1))) {
        return 0;
    }

    /* We can't be negative here or else the world has broken... */
    assert(writeCursor >= lowestCursor);

    /* Consumer cursor is "next position to read", so unconsumed count
     * needs +1 to be inclusive of both the lowest and highest positions.
     * e.g., if writeCursor=8 and lowestCursor=1, entries 1-8 (8 total)
     * are unconsumed, not 7. */
    const ringCursorIdx unconsumedEntries = writeCursor - lowestCursor + 1;

#if 0
    printf("[%p] Unconsumed Entries: %zu\n", (void *)r,
           (size_t)unconsumedEntries);
#endif

    return unconsumedEntries;
}

size_t ringEntriesAvailableCount(const ring *const r) {
    return r->meta.entryCount - ringEntriesUnconsumed(r);
}

RING_API bool ringHasFreeEntries(const ring *const r) {
    return ringEntriesAvailableCount(r) > 0;
}

RING_API bool ringFullyProcessed(const ring *const r) {
    const size_t available = ringEntriesAvailableCount(r);
    const size_t total = r->meta.entryCount;

#if 0
    printf("[%p] Available: %zu; Total: %zu\n", (void *)r, available, total));
#endif

    assert(available <= total);
    return available == total;
}

#ifndef NDEBUG
#include <pthread.h>
RING_API void ringRepr(const ring *const r) {
    static pthread_mutex_t logLock = PTHREAD_MUTEX_INITIALIZER;

    pthread_mutex_lock(&logLock);
    printf("{{ring %p} {capacity %zu}} {slowestCursor %" PRIu64
           "} {highestWriteCursor %" PRIu64 "}\n",
           (void *)r, r->meta.entryCount,
           aload_relax(&r->slowestConsumerCursor.idx),
           aload_relax(&r->publisherCurrentWriteCursor.idx));

    for (ringBarrierIdx i = 0; i < BARRIER_COUNT; i++) {
        printf("{barrier %zu %" PRIu64 "}\n", i, r->consumerBarrier[i].idx);
    }

    for (size_t i = 0; i < CURSOR_COUNT; i++) {
        printf("{consumerCursor %zu %" PRIu64 "}\n", i,
               r->consumerEntryCursor[i].idx);
    }

    const ringCursorIdx unconsumedEntries = ringEntriesUnconsumed(r);

    printf("{unconsumed %" PRIu64 "}\n", unconsumedEntries);
    printf("{available %" PRIu64 "}\n", r->meta.entryCount - unconsumedEntries);
    pthread_mutex_unlock(&logLock);
}
#endif

static bool isPowerOfTwo(const uint64_t x) {
    return ((x != 0) && ((x & (~x + 1)) == x));
}

/* TODO: add ringFreeAdvisory to free ring only when all entries
 * have been consumed. */

static size_t countBarrierBytes(const ring *const r) {
    return sizeof(*r->consumerBarrier) * r->meta.readBarrierCount;
}

static size_t countCursorBytes(const ring *const r) {
    return sizeof(*r->consumerEntryCursor) * r->meta.consumerCount;
}

static size_t countEntryBytes(const ring *const r) {
    return sizeof(*r->entry) * r->meta.entryCount;
}

RING_API void ringFree(ring *const r) {
    if (r) {
#if RING_USE_MMAP
        munmap(r->consumerBarrier, countBarrierBytes(r));
        munmap(r->consumerEntryCursor, countCursorBytes(r));
        munmap(r->entry, countEntryBytes(r));
        munmap(r, sizeof(*r));
#else
        RING_FREE(r->consumerBarrier);
        RING_FREE(r->consumerEntryCursor);
        RING_FREE(r->entry);
        RING_FREE(r);
#endif
    }
}

static void *allocAligned(size_t len) {
    void *z = NULL;
#if RING_USE_MMAP
    if ((z = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_ANONYMOUS | MAP_SHARED,
                  0, 0)) == MAP_FAILED) {
        return NULL;
    }
#else
    if (RING_MEMALIGN(&z, PAGE_SIZE_RUNTIME, len) != 0) {
        return NULL;
    }
#endif

    return z;
}

RING_API void ringReset(ring *r) {
    const size_t barrierBytes = countBarrierBytes(r);
    const size_t cursorBytes = countCursorBytes(r);
    const size_t entryBytes = countEntryBytes(r);

/* Technically the memset of 'consumerBarrier' and 'consumerEntryCursor'
 * isn't necessary, but it doesn't hurt. */
#if 1
    memset(r->consumerBarrier, 0, barrierBytes);
    memset(r->consumerEntryCursor, 0, cursorBytes);
#endif

    /* The memset of 'entry' *IS* necessary because we assume
     * all fields are initialized to 0/false for some use cases. */
    memset(r->entry, 0, entryBytes);

    /* Unassigned cursors have a value of the maximum linear cursor position. */
    for (ringCursorIdx i = 0; i < CURSOR_COUNT; i++) {
        r->consumerEntryCursor[i].idx = VACANT_CURSOR;
    }

    /* Unused barriers are equivalent to never-written-against barriers. */
    for (ringBarrierIdx i = 0; i < BARRIER_COUNT; i++) {
        r->consumerBarrier[i].idx = VACANT_BARRIER;
    }
}

/* Ring creation is slow path (on startup, not during requests) */
RING_API ring *ringNew(const size_t maxConsumers, const size_t maxBarriers,
                       const size_t maxEntries) {
    /* Verify required data is of proper exponentiation */
    assert(isPowerOfTwo(maxEntries));
    assert(isPowerOfTwo(PAGE_SIZE));
    assert(isPowerOfTwo(PAGE_SIZE_RUNTIME));
    assert(isPowerOfTwo(CACHELINE_SIZE));

    /* Verify parameters are valid */
    assert(maxEntries > 1); /* modulus math breaks if maxEntries <= 1 */
    assert(maxConsumers > 0);
    assert(maxBarriers > 0);

    ring *r = allocAligned(sizeof(*r));
    if (!r) {
        return NULL;
    }

    /* Manually set to zero because we could be using mmap */
    *r = (ring){{0}};

    r->meta.readBarrierCount = maxBarriers;
    r->meta.consumerCount = maxConsumers;
    r->meta.entryCount = maxEntries;
    r->meta.entryCountMaxPosition = r->meta.entryCount - 1;

    const size_t barrierBytes = countBarrierBytes(r);
    const size_t cursorBytes = countCursorBytes(r);
    const size_t entryBytes = countEntryBytes(r);

    r->consumerBarrier = allocAligned(barrierBytes);
    r->consumerEntryCursor = allocAligned(cursorBytes);
    r->entry = allocAligned(entryBytes);

    /* Verify everything is cache line aligned */
    assert((uintptr_t)r->consumerBarrier % 64 == 0);
    assert((uintptr_t)r->consumerEntryCursor % 64 == 0);
    assert((uintptr_t)r->entry % 64 == 0);

    /* If any allocation failed, free the ring and return nothing. */
    if (!r->consumerBarrier || !r->consumerEntryCursor || !r->entry) {
        ringFree(r);
        assert(NULL && "Whoopsie?");
        return NULL;
    }

    ringReset(r);

    return r;
}

RING_API size_t ringBytes(const ring *const r) {
    const size_t barrierBytes = countBarrierBytes(r);
    const size_t cursorBytes = countCursorBytes(r);
    const size_t entryBytes = countEntryBytes(r);
    return barrierBytes + cursorBytes + entryBytes + sizeof(*r);
}

/* Because entryCount isn't a compile-time constant, the compiler can't
 * optimize a power-of-two mod operation properly, so we use manual
 * bitwise-and to calculate a modulo position using
 * (A & (B - 1)) == (A % B) (only works when B is a power of two).
 * To avoid constantly recalculating a fixed value, we cache the 'B - 1'
 * result as 'entryCountMaxPosition' */
#define RING_OFFSET(r, pos) ((pos) & (r)->meta.entryCountMaxPosition)

RING_API ringEntryContainer *ringEntryWrite(const ring *const r,
                                            const ringCursorIdx cursor) {
    return &r->entry[RING_OFFSET(r, cursor)];
}

RING_API const ringEntryContainer *ringEntryRead(const ring *const r,
                                                 const ringCursorIdx cursor) {
    return &r->entry[RING_OFFSET(r, cursor)];
}

/* Initialization function; slow path */
/* Returns initial cursor for consumer. Sets consumer ID in 'consumer' */
RING_API bool ringConsumerRegister(ring *const r, ringCursorIdx *const cursor,
                                   ringConsumerIdx *const consumer) {
    if (r == NULL || cursor == NULL || consumer == NULL) {
        return false;
    }

    ringCursorIdx vacant = VACANT_CURSOR;

    /* There is a race condition here between consumerEntryCursor[i] and its
     * final value (of either slowestConsumerCursor.idx OR 1) if you are
     * concurrently running something like ringRepr() while registering
     * consumers, but consumer registering should happen immediately at app
     * startup (one would imagine), so the likeyhood of false stats here are
     * low. */

    /* Find unused cursor slot for caller to occupy */
    for (ringCursorIdx i = 0; i < CURSOR_COUNT; i++) {
        /* If consumer position is vacant,
         * populate with slowest consumer position. */
        if (acmpxg_release_relax_weak(
                &r->consumerEntryCursor[i].idx, &vacant,
                aload_consume(&r->slowestConsumerCursor.idx))) {
            /* We are now officially consumer 'n' */
            *consumer = i;

            /* If consumer position is unset (0),
             * initialize cursor to position 1. */
            if (r->consumerEntryCursor[i].idx == 0) {
                astore_release(&r->consumerEntryCursor[i].idx, 1);
            }

            /* Start reading from 'cursor' */
            /* NOTE: at this point 'cursor' is UNPROCESSED by the consumer */
            *cursor = r->consumerEntryCursor[i].idx;
#if 0
            printf("[%p] INITIALIZING CONSUMER WITH IDX %" PRIu64 "\n",
                   (void *)r, *cursor);
#endif
            return true;
        }

        vacant = VACANT_CURSOR;
    }

    return false;
}

/* De-init function; slow path */
RING_API void ringConsumerUnregister(ring *const r,
                                     const ringConsumerIdx consumer) {
    astore_release(&r->consumerEntryCursor[consumer].idx, VACANT_CURSOR);
}

RING_API bool ringEntirelyConsumed(const ring *const r) {
    ringCursorIdx highestBarrier = 0;

    /* Discover highest barrier position across all barriers */
    for (ringBarrierIdx i = 0; i < BARRIER_COUNT; i++) {
        const ringCursorIdx barrier = aload_relax(&r->consumerBarrier[i].idx);
        if (barrier > highestBarrier) {
            highestBarrier = barrier;
        }
    }

    /* If any consumer is less than the highest barrier, we still
     * have unconsumed entries. */
    for (ringCursorIdx i = 0; i < CURSOR_COUNT; i++) {
        const ringCursorIdx cursor =
            aload_relax(&r->consumerEntryCursor[i].idx);
        if (cursor < highestBarrier) {
            return false;
        }
    }

    return true;
}

/* Fast path */
RING_API bool ringConsumerBarrierGetNext(const ring *const r,
                                         ringCursorIdx *const cursor,
                                         const ringBarrierIdx barrier) {
    /* If our current position is larger than the highest entryConsumer
     * released by the publisher (of this ringBarrierIdx), then we have
     * no entries to process and can't continue. */
    /* NOTE: this conditional means cursors read UP TO AND INCLUDING
     *       barrier indexes. */
    if (*cursor > aload_relax(&r->consumerBarrier[barrier].idx)) {
#if 0
        static int limit = 0;
        if (limit++ % 50000 == 0 && !ringEntirelyConsumed(r)) {
            printf("failing because barrier %zu is %zu but our cursor is %zu\n",
                   ringBarrierIdx, r->consumerBarrier[ringBarrierIdx].idx,
                   cursor->idx);
            ringRepr(r);
            printf("\n");
        }
#endif
        return false;
    }

    /* Entries beyond our current cursor exist, so process everything
     * between our existing cursor and the new barrier high water mark. */
    *cursor = aload_acq(&r->consumerBarrier[barrier].idx);

    return true;
}

/* Fast path */
RING_API void ringConsumerBarrierReleaseEntry(ring *const r,
                                              const ringConsumerIdx consumer,
                                              const ringCursorIdx cursor) {
    /* here, 'cursor' is the NEXT CURSOR POSITION to request. */
    /* Use atomic store to ensure visibility to publisher thread */
    astore_release(&r->consumerEntryCursor[consumer].idx, cursor);
}

#if __GNUC__ >= 3 || defined(__clang__)
#define ringLikely(x) __builtin_expect(!!(x), 1)
#define ringUnlikely(x) __builtin_expect(!!(x), 0)
#else
#define ringLikely(x) (x)
#define ringUnlikely(x) (x)
#endif

/* Fast path */
static inline __attribute__((always_inline)) bool
ringPublisherEntryGetNext_(ring *const r, ringCursorIdx *const restrict cursor,
                           const bool multi,
                           const ringConsumerIdx consumerCount) {
    if (r == NULL || cursor == NULL) {
        return false;
    }

playItAgainSam:
    (void)multi;
    ringCursorIdx slowestReaderCursor = VACANT_CURSOR;

    /* Note: on the first ring iteration, position '0' goes unused
     * because we're automatically advancing from 0->1 the first time
     * (because '0' means "no entries" not "1 entry") */
    ringCursorIdx currentCursor =
        multi ? aload_acq(&r->publisherCurrentWriteCursor.idx)
              : r->publisherCurrentWriteCursor.idx;
    const ringCursorIdx nextCursor = currentCursor + 1;

    /* Discover lowest cursor among all active consumers */
    /* Note: we expect a small number of consumer cursors (1 to 4).
     *       If you need a large number of cursors (> 16?) perhaps invest
     *       in a sorted data structure to store cursor positions. */
    if (consumerCount == 0) {
        slowestReaderCursor = aload_relax(&r->consumerEntryCursor[0].idx);
    } else {
        for (ringCursorIdx i = 0; i < CURSOR_COUNT; i++) {
            const ringCursorIdx seq =
                aload_relax(&r->consumerEntryCursor[i].idx);

            if (seq < slowestReaderCursor) {
                slowestReaderCursor = seq;
            }
        }
    }

    /* POLICY DECISION —
     *   If the slowest reader is VACANT_CURSOR then there are *no* readers!
     *
     * Two options here:
     *   - If we set 'slowestReaderCursor' to 1, then we only allow a backlog
     *     of up to r->meta.entryCount entries.
     *     - MEANING: with NO consumers, DO NOT overwrite entries.
     *     - 'slowestReaderCursor' == 1  = KEEP ALL ENTRIES FOR PROCESSING
     *     - BUT, position '1' is only valid as long as the ring hasn't
     *       wrapped around once.  To keep entries on a ring without current
     *       consumers (but having had them in the past), we calculate the
     *       "ring floor" (the lowest ring position still valid given
     *       the current offset and ring capacity).
     *
     *   - If we set 'slowestReaderCursor' to 'nextCursor' then we allow
     *     an unlimited number of entries because we allow infinite
     *     overwrite/discard of entries when no consumers are attached.
     *     - 'slowestReaderCursor' == 'nextCursor' => DROP UNPROCESSED ENTRIES.
     */
    /* This inner conditional is a "slow path", so additional calculations
     * or branches inside won't impact the average case behavior. */
    if (ringUnlikely(slowestReaderCursor == VACANT_CURSOR)) {
        /* Calculate the 'ring floor' given the current cursor offset by:
         *   (cursor) - (cursor % entryCount)
         *   e.g. with a ring size of 64 and a nextCursor of 10000,
         *        this gives us the oldest ring position we can access of:
         *        10000 - (10000 % 64) = 9984. */
        /* The reason we need this conditional (instead of always using the
         * "true" ring floor) is because the value for an empty cursor
         * is 1 (instead of 0), and the "true" ring floor would give us
         * 0, which breaks the 'unprocessedEntryCountAfterNextWrite' math. */
        if (currentCursor <= r->meta.entryCount) {
            /* We haven't processed at least 'entryCount' entries yet, so
             * we force a slow reader floor of 1 since 1 is the initial
             * cursor position of a consumer with unprocessed entries
             * (before the loop laps itself at least once). */
            slowestReaderCursor = 1;
        } else {
            /* else, we use the ring floor calculation based on the current
             * maximum written cursor position in the ring. */
            slowestReaderCursor = nextCursor - RING_OFFSET(r, nextCursor);
#if 0
            printf("SET SLOWEST READER TO: %" PRIu64
                   " (NEXT CURSOR WAS: %" PRIu64 ")\n",
                   slowestReaderCursor, nextCursor);
#endif
        }
#if 0
        printf("[%p] CALCULATED SLOWEST READER TO BE: %" PRIu64"\n",
               (void *)r, slowestReaderCursor);
        if (slowestReaderCursor != 1) {
            assert(NULL);
        }
#endif
    }

    /* Used for registering new consumers */
    /* Use atomic store for visibility to concurrent consumer registration */
    astore_release(&r->slowestConsumerCursor.idx, slowestReaderCursor);

#if 0
    printf("[%p] Testing if (nextCursor (%" PRIu64
           ") minus slowestReaderCursor (%" PRIu64 ")) => (%" PRId64
           " < entryCount (%zu"
           "))\n",
           (void *)r, nextCursor, slowestReaderCursor,
           (nextCursor - slowestReaderCursor), r->meta.entryCount);
#endif

    if (multi) {
        if (ringUnlikely(nextCursor < slowestReaderCursor)) {
            /* We've reached an inconsistency due to multiple concurrent
             * attempts at getting the next write position */
            goto playItAgainSam;
        }
    } else {
        assert(nextCursor >= slowestReaderCursor);
    }

    /* We use 'nextCursor' for unprocessed count math because we're about
     * to write *into* 'nextCursor'.  We want to make sure the current
     * max write slot + 1 (=> 'nextCursor') won't overwrite any
     * unprocessed entries. */
    const ringCursorIdx unprocessedEntryCountAfterNextWrite =
        nextCursor - slowestReaderCursor + 1;

    /* Valid range 'unprocessedEntryCountAfterNextWrite' are [1, 'entryCount'].
     * Invalid 'unprocessedEntryCountAfterNextWrite' is 'entryCount' + 1
     * It is an error if 'unprocessedEntryCountAfterNextWrite' is any larger. */
    assert(unprocessedEntryCountAfterNextWrite <= r->meta.entryCount + 1);

    /* If we have enough room to not overwrite unprocessed entries, continue. */
    if (ringLikely(unprocessedEntryCountAfterNextWrite <= r->meta.entryCount)) {
#if 0
        /* Debugging multiple rings at once follows */
        /* This strange math stores per-ring counts in a static shared array.
         * The counts are per-ring because our rings are (probably) 4k aligned
         * and (probably) sequentially allocated.
         * With 4k alignment, we pointers have 4 * 3 = 12 bits of low zeroes.
         * If we drop the low 12 bits of zeroes, we get the first non-zero 4-bit
         * quantity we can keep with a max (& 0x0f), then use that four bit
         * value (one of 16 possibilities) to index into 'total'. */
        static uint32_t total[16] = {0};
        const uint32_t totalWritten =
            ++total[((uintptr_t)ring >> (4 * 3)) & 0x0f];
        printf("[%p] SUCCESS (total written: %d)\n", (void *)r,
               totalWritten);

        /* For these tests, we were verifying (with no consumers) entries are
         * only written up to 'entryCount'.
         * e.g. with a 4 entry r, we aren't writing 5+ entries without
         *      consumers attached. */
        if (totalWritten > r->meta.entryCount) {
            assert(NULL);
        }
#endif

        if (multi) {
            /* Guarantee we only do ONE NON-CONTENDED INCREMENT.
             * This protects us from running two increments concurrently
             * then doing all the math above with wrongly assumed numbers.
             * We can **ONLY** advance when we are incrementing from
             * OUR PREVIOUS value to OUR NEXT value */

            /* This tests if 'publisherCurrentWriteCursor' == 'currentCursor'
             * if YES, atomic swap:
             *   replace 'publisherCurrentWriteCursor' with 'nextCursor'
             * ELSE:
             *   'currentCursor' set to value of 'publisherCurrentWriteCursor'
             */
            if (!acmpxg_release_relax_strong(
                    &r->publisherCurrentWriteCursor.idx, &currentCursor,
                    nextCursor)) {
                /* initial match failed, need to recalculate entire function */
                goto playItAgainSam;
            }
        } else {
            /* else, NOT MULTI */
            /* No atomics needed here since 'publisherCurrentWriteCursor' is
             * only accessed in one publisher */
            r->publisherCurrentWriteCursor.idx = nextCursor;
        }

        /* If we return 'true', 'cursor' is the next entry cursor to read. */
        *cursor = nextCursor;

        return true;
    }

    /* else, we don't have any free ring entries so we can't continue.
     * caller needs to loop until true */
    return false;
}

RING_API bool ringPublisherEntryGetNext(ring *const r,
                                        ringCursorIdx *const restrict cursor) {
    return ringPublisherEntryGetNext_(r, cursor, false, CURSOR_COUNT);
}

RING_API bool
ringPublisherMultiEntryGetNext(ring *const r,
                               ringCursorIdx *const restrict cursor) {
    return ringPublisherEntryGetNext_(r, cursor, true, CURSOR_COUNT);
}

RING_API bool ringPublisherMultiSingleConsumerEntryGetNext(
    ring *const r, ringCursorIdx *const restrict cursor) {
    return ringPublisherEntryGetNext_(r, cursor, true, 0);
}

/* Fast path */
RING_API void ringPublisherEntryCommit(ring *const r,
                                       const ringCursorIdx cursor,
                                       const ringBarrierIdx barrier) {
    /* This is a simple non-validating set because our ring is a
     * *single publisher* ring.  All commits (per barrier) are
     * run on a single thread and are monotonically increasing. */

    /* Note: this is the highest contention atomic in your ring for high
     * concurrency applications.
     *
     * If you need absolute sequential broadcast locking here with astore_seq(),
     * your stores will slow down a lot. */

#if 0
    astore_seq(&r->consumerBarrier[barrier].idx, cursor);
#else
    astore_release(&r->consumerBarrier[barrier].idx, cursor);
#endif
}

RING_API void ringPublisherMultiEntryCommit(ring *const r,
                                            const ringCursorIdx cursor,
                                            const ringBarrierIdx barrier) {
    /* For multi-publisher rings, we need to validate we aren't winding the
     * cursor backwards due to out of idx multi-threaded writes.
     *
     * If, by chance, we are committing too high, we wait until the cursors
     * lower than us catch up to our commit cursor. */
    do {
        /* 'requiredUpdatePosition' can't be const (or outside the loop) because
         * when the compare_exchange fails, it writes the current barrier value
         * into 'requiredUpdatePosition', which we need to reset every time we
         * retry this atomic swap again. */
        ringCursorIdx requiredUpdatePosition = cursor - 1;

        if (acmpxg_seq_relax_strong(&r->consumerBarrier[barrier].idx,
                                    &requiredUpdatePosition, cursor)) {
            return;
        }

        /* Sleep a bit and try again */
        nanosleep(&ringBlockedMultiWriteWaitDuration, NULL);
    } while (true);
}

/* Undefine macros we set in case users want to #include this file directly. */
#ifdef SELF_MEMALIGN
#undef RING_MEMALIGN
#undef SELF_MEMALIGN
#endif

#ifdef SELF_FREE
#undef RING_FREE
#undef SELF_FREE
#endif
