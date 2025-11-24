/* Comprehensive unit tests for ring buffer implementation */

#include <stddef.h>
#include <stdint.h>

typedef struct ringEntry {
    uint64_t value;
    uint64_t sequence;
} ringEntry;

#define RING_CONTENT_TYPE ringEntry
#define RING_API static
#include "ringComplete.h"

#include <assert.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* ====================================================================
 * Test Infrastructure
 * ==================================================================== */
static int tests_run = 0;
static int tests_passed = 0;

#define TEST(name) static void test_##name(void)
#define RUN_TEST(name)                                                         \
    do {                                                                       \
        printf("  Running %s...", #name);                                      \
        fflush(stdout);                                                        \
        test_##name();                                                         \
        tests_run++;                                                           \
        tests_passed++;                                                        \
        printf(" PASSED\n");                                                   \
    } while (0)

#define ASSERT(cond)                                                           \
    do {                                                                       \
        if (!(cond)) {                                                         \
            printf(" FAILED at line %d: %s\n", __LINE__, #cond);               \
            exit(1);                                                           \
        }                                                                      \
    } while (0)

#define ASSERT_EQ(a, b)                                                        \
    do {                                                                       \
        if ((a) != (b)) {                                                      \
            printf(" FAILED at line %d: %s != %s (%llu != %llu)\n", __LINE__,  \
                   #a, #b, (unsigned long long)(a), (unsigned long long)(b));  \
            exit(1);                                                           \
        }                                                                      \
    } while (0)

/* ====================================================================
 * Basic Lifecycle Tests
 * ==================================================================== */
TEST(create_and_free) {
    ring *r = ringNew(1, 1, 16);
    ASSERT(r != NULL);
    ASSERT_EQ(ringEntriesAvailableCount(r), 16);
    ASSERT(ringHasFreeEntries(r));
    ASSERT(ringFullyProcessed(r));
    ringFree(r);
}

TEST(create_various_sizes) {
    /* Test various power-of-two sizes */
    size_t sizes[] = {4, 8, 16, 32, 64, 128, 256, 512, 1024};
    for (size_t i = 0; i < sizeof(sizes) / sizeof(sizes[0]); i++) {
        ring *r = ringNew(2, 2, sizes[i]);
        ASSERT(r != NULL);
        ASSERT_EQ(ringEntriesAvailableCount(r), sizes[i]);
        ringFree(r);
    }
}

TEST(create_various_consumers) {
    /* Test various consumer counts */
    for (size_t consumers = 1; consumers <= 8; consumers++) {
        ring *r = ringNew(consumers, 2, 64);
        ASSERT(r != NULL);
        ringFree(r);
    }
}

TEST(create_various_barriers) {
    /* Test various barrier counts */
    for (size_t barriers = 1; barriers <= 8; barriers++) {
        ring *r = ringNew(2, barriers, 64);
        ASSERT(r != NULL);
        ringFree(r);
    }
}

TEST(ring_reset) {
    ring *r = ringNew(2, 2, 16);
    ASSERT(r != NULL);

    /* Register a consumer and do some operations */
    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &cursor, &consumer));

    /* Write some entries */
    for (int i = 0; i < 5; i++) {
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = i;
        ringPublisherEntryCommit(r, writeCursor, 0);
    }

    /* Reset should restore initial state */
    ringReset(r);
    ASSERT_EQ(ringEntriesAvailableCount(r), 16);
    ASSERT(ringFullyProcessed(r));

    ringFree(r);
}

TEST(ring_bytes) {
    ring *r = ringNew(2, 2, 64);
    ASSERT(r != NULL);
    size_t bytes = ringBytes(r);
    ASSERT(bytes > 0);
    ASSERT(bytes >= sizeof(ringEntry) * 64); /* At least entry storage */
    ringFree(r);
}

/* ====================================================================
 * Single Producer, Single Consumer Tests
 * ==================================================================== */
TEST(single_write_read) {
    ring *r = ringNew(1, 1, 16);

    /* Register consumer */
    ringCursorIdx consumerCursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &consumerCursor, &consumer));

    /* Write one entry */
    ringCursorIdx writeCursor;
    ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
    ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
    entry->content.value = 42;
    entry->content.sequence = 1;
    ringPublisherEntryCommit(r, writeCursor, 0);

    /* Read one entry */
    ringCursorIdx readCursor = consumerCursor;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor, 0));
    const ringEntryContainer *readEntry = ringEntryRead(r, consumerCursor);
    ASSERT_EQ(readEntry->content.value, 42);
    ASSERT_EQ(readEntry->content.sequence, 1);

    /* Release entry */
    ringConsumerBarrierReleaseEntry(r, consumer, readCursor);

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}

TEST(sequential_write_read) {
    ring *r = ringNew(1, 1, 64);

    ringCursorIdx consumerCursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &consumerCursor, &consumer));

    const int NUM_ENTRIES = 100;

    for (int i = 0; i < NUM_ENTRIES; i++) {
        /* Write */
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = i;
        entry->content.sequence = i + 1;
        ringPublisherEntryCommit(r, writeCursor, 0);

        /* Read - barrier returns the upper limit */
        ringCursorIdx readCursor = consumerCursor;
        ASSERT(ringConsumerBarrierGetNext(r, &readCursor, 0));

        /* Read entry at current consumer cursor position */
        const ringEntryContainer *readEntry = ringEntryRead(r, consumerCursor);
        ASSERT_EQ(readEntry->content.value, (uint64_t)i);
        ASSERT_EQ(readEntry->content.sequence, (uint64_t)(i + 1));

        /* Release and advance cursor for next iteration */
        ringConsumerBarrierReleaseEntry(r, consumer, readCursor);
        consumerCursor = readCursor + 1;
    }

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}

TEST(batch_write_read) {
    ring *r = ringNew(1, 1, 64);

    ringCursorIdx consumerCursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &consumerCursor, &consumer));

    /* Batch write */
    const int BATCH_SIZE = 32;
    for (int i = 0; i < BATCH_SIZE; i++) {
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = (uint64_t)i * 10;
        entry->content.sequence = (uint64_t)i;
        ringPublisherEntryCommit(r, writeCursor, 0);
    }

    /* Batch read */
    ringCursorIdx readCursor = consumerCursor;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor, 0));

    for (ringCursorIdx n = consumerCursor; n <= readCursor; n++) {
        const ringEntryContainer *readEntry = ringEntryRead(r, n);
        uint64_t expected_seq = n - consumerCursor;
        ASSERT_EQ(readEntry->content.value, expected_seq * 10);
        ASSERT_EQ(readEntry->content.sequence, expected_seq);
    }

    ringConsumerBarrierReleaseEntry(r, consumer, readCursor);

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}

/* ====================================================================
 * Ring Full/Empty Edge Cases
 * ==================================================================== */
TEST(ring_full_detection) {
    ring *r = ringNew(1, 1, 8);

    ringCursorIdx consumerCursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &consumerCursor, &consumer));

    /* Fill ring to capacity */
    for (int i = 0; i < 8; i++) {
        ASSERT(ringHasFreeEntries(r));
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = i;
        ringPublisherEntryCommit(r, writeCursor, 0);
    }

    /* Ring should be full now */
    ASSERT(!ringHasFreeEntries(r));
    ringCursorIdx writeCursor;
    ASSERT(!ringPublisherEntryGetNext(r, &writeCursor));

    /* Consume one entry - ring should have space again */
    ringCursorIdx readCursor = consumerCursor;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor, 0));
    consumerCursor++;
    ringConsumerBarrierReleaseEntry(r, consumer, consumerCursor);

    ASSERT(ringHasFreeEntries(r));
    ASSERT(ringPublisherEntryGetNext(r, &writeCursor));

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}

TEST(ring_empty_detection) {
    ring *r = ringNew(1, 1, 16);

    ringCursorIdx consumerCursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &consumerCursor, &consumer));

    /* Ring should be initially empty for consumer */
    ringCursorIdx readCursor = consumerCursor;
    ASSERT(!ringConsumerBarrierGetNext(r, &readCursor, 0));
    ASSERT(ringFullyProcessed(r));

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}

TEST(ring_wraparound) {
    ring *r = ringNew(1, 1, 8);

    ringCursorIdx consumerCursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &consumerCursor, &consumer));

    /* Write and consume many entries to force wraparound */
    const int NUM_ITERATIONS = 100;
    for (int i = 0; i < NUM_ITERATIONS; i++) {
        /* Write */
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = i;
        entry->content.sequence = writeCursor;
        ringPublisherEntryCommit(r, writeCursor, 0);

        /* Read - barrier returns the upper limit */
        ringCursorIdx readCursor = consumerCursor;
        ASSERT(ringConsumerBarrierGetNext(r, &readCursor, 0));

        /* Read entry at current consumer cursor position */
        const ringEntryContainer *readEntry = ringEntryRead(r, consumerCursor);
        ASSERT_EQ(readEntry->content.value, (uint64_t)i);

        /* Release and advance cursor for next iteration */
        ringConsumerBarrierReleaseEntry(r, consumer, readCursor);
        consumerCursor = readCursor + 1;
    }

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}

/* ====================================================================
 * Multi-Consumer Tests
 * ==================================================================== */
TEST(multi_consumer_registration) {
    ring *r = ringNew(4, 1, 64);

    ringCursorIdx cursors[4];
    ringConsumerIdx consumers[4];

    /* Register multiple consumers */
    for (int i = 0; i < 4; i++) {
        ASSERT(ringConsumerRegister(r, &cursors[i], &consumers[i]));
    }

    /* All should have same initial cursor */
    for (int i = 1; i < 4; i++) {
        ASSERT_EQ(cursors[i], cursors[0]);
    }

    /* Fifth registration should fail */
    ringCursorIdx extraCursor;
    ringConsumerIdx extraConsumer;
    ASSERT(!ringConsumerRegister(r, &extraCursor, &extraConsumer));

    /* Unregister and verify we can register again */
    ringConsumerUnregister(r, consumers[0]);
    ASSERT(ringConsumerRegister(r, &cursors[0], &consumers[0]));

    for (int i = 0; i < 4; i++) {
        ringConsumerUnregister(r, consumers[i]);
    }
    ringFree(r);
}

TEST(multi_consumer_slow_consumer) {
    ring *r = ringNew(2, 1, 8);

    ringCursorIdx cursor1, cursor2;
    ringConsumerIdx consumer1, consumer2;
    ASSERT(ringConsumerRegister(r, &cursor1, &consumer1));
    ASSERT(ringConsumerRegister(r, &cursor2, &consumer2));

    /* Write entries */
    for (int i = 0; i < 4; i++) {
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = i;
        ringPublisherEntryCommit(r, writeCursor, 0);
    }

    /* Consumer 1 reads all */
    ringCursorIdx readCursor1 = cursor1;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor1, 0));
    ringConsumerBarrierReleaseEntry(r, consumer1, readCursor1);

    /* Consumer 2 is slow, hasn't read */
    /* Can't write more than ring size - slowest consumer position */
    ringCursorIdx writeCursor;
    for (int i = 0; i < 4; i++) {
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = 100 + i;
        ringPublisherEntryCommit(r, writeCursor, 0);
    }

    /* Ring should be full due to slow consumer */
    ASSERT(!ringPublisherEntryGetNext(r, &writeCursor));

    /* Consumer 2 catches up */
    ringCursorIdx readCursor2 = cursor2;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor2, 0));
    ringConsumerBarrierReleaseEntry(r, consumer2, readCursor2);

    /* Now can write again */
    ASSERT(ringPublisherEntryGetNext(r, &writeCursor));

    ringConsumerUnregister(r, consumer1);
    ringConsumerUnregister(r, consumer2);
    ringFree(r);
}

/* ====================================================================
 * Multi-Barrier Tests
 * ==================================================================== */
TEST(multi_barrier_pipeline) {
    ring *r = ringNew(2, 2, 16);

    ringCursorIdx cursor1, cursor2;
    ringConsumerIdx consumer1, consumer2;
    ASSERT(ringConsumerRegister(r, &cursor1, &consumer1));
    ASSERT(ringConsumerRegister(r, &cursor2, &consumer2));

    /* Write entries to barrier 0 */
    for (int i = 0; i < 4; i++) {
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = i;
        ringPublisherEntryCommit(r, writeCursor, 0);
    }

    /* Consumer 1 reads from barrier 0 */
    ringCursorIdx readCursor1 = cursor1;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor1, 0));
    ASSERT_EQ(readCursor1, cursor1 + 3); /* 4 entries */

    /* Consumer 2 can't read from barrier 1 yet */
    ringCursorIdx readCursor2 = cursor2;
    ASSERT(!ringConsumerBarrierGetNext(r, &readCursor2, 1));

    /* Consumer 1 processes and commits to barrier 1 */
    for (ringCursorIdx n = cursor1; n <= readCursor1; n++) {
        ringEntryContainer *entry = ringEntryWrite(r, n);
        entry->content.value += 100; /* Modify */
    }
    ringPublisherEntryCommit(r, readCursor1, 1); /* Commit to barrier 1 */
    ringConsumerBarrierReleaseEntry(r, consumer1, readCursor1);

    /* Now consumer 2 can read from barrier 1 */
    readCursor2 = cursor2;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor2, 1));

    /* Verify modifications */
    for (ringCursorIdx n = cursor2; n <= readCursor2; n++) {
        const ringEntryContainer *entry = ringEntryRead(r, n);
        uint64_t expected = (n - cursor2) + 100;
        ASSERT_EQ(entry->content.value, expected);
    }

    ringConsumerUnregister(r, consumer1);
    ringConsumerUnregister(r, consumer2);
    ringFree(r);
}

/* ====================================================================
 * Multi-Producer Tests
 * ==================================================================== */
typedef struct {
    ring *r;
    int id;
    int count;
    int success_count;
} producerArgs;

static void *multiProducerThread(void *arg) {
    producerArgs *args = (producerArgs *)arg;
    args->success_count = 0;

    for (int i = 0; i < args->count; i++) {
        ringCursorIdx cursor;
        while (!ringPublisherMultiEntryGetNext(args->r, &cursor)) {
            /* Spin until we get a slot */
            usleep(1);
        }

        ringEntryContainer *entry = ringEntryWrite(args->r, cursor);
        entry->content.value = args->id * 10000 + i;
        entry->content.sequence = cursor;

        ringPublisherMultiEntryCommit(args->r, cursor, 0);
        args->success_count++;
    }

    return NULL;
}

TEST(multi_producer_basic) {
    ring *r = ringNew(1, 1, 256);

    ringCursorIdx consumerCursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &consumerCursor, &consumer));

    const int NUM_PRODUCERS = 4;
    const int ENTRIES_PER_PRODUCER = 50;
    pthread_t threads[NUM_PRODUCERS];
    producerArgs args[NUM_PRODUCERS];

    /* Start producers */
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        args[i] =
            (producerArgs){.r = r, .id = i, .count = ENTRIES_PER_PRODUCER};
        pthread_create(&threads[i], NULL, multiProducerThread, &args[i]);
    }

    /* Wait for producers */
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pthread_join(threads[i], NULL);
    }

    /* Verify all producers wrote successfully */
    int total_success = 0;
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        total_success += args[i].success_count;
    }
    ASSERT_EQ(total_success, NUM_PRODUCERS * ENTRIES_PER_PRODUCER);

    /* Verify we can read all entries */
    ringCursorIdx readCursor = consumerCursor;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor, 0));

    int entry_count = 0;
    for (ringCursorIdx n = consumerCursor; n <= readCursor; n++) {
        const ringEntryContainer *entry = ringEntryRead(r, n);
        (void)entry; /* Just verify we can read */
        entry_count++;
    }
    ASSERT_EQ(entry_count, NUM_PRODUCERS * ENTRIES_PER_PRODUCER);

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}

/* ====================================================================
 * Concurrent Producer/Consumer Tests
 * ==================================================================== */
typedef struct {
    ring *r;
    int count;
    int consumed;
    volatile bool *done;
} consumerThreadArgs;

static void *consumerThread(void *arg) {
    consumerThreadArgs *args = (consumerThreadArgs *)arg;

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    if (!ringConsumerRegister(args->r, &cursor, &consumer)) {
        return NULL;
    }

    while (!*args->done || !ringEntirelyConsumed(args->r)) {
        ringCursorIdx readCursor = cursor;
        if (ringConsumerBarrierGetNext(args->r, &readCursor, 0)) {
            for (ringCursorIdx n = cursor; n <= readCursor; n++) {
                const ringEntryContainer *entry = ringEntryRead(args->r, n);
                (void)entry;
                args->consumed++;
            }
            cursor = readCursor + 1;
            ringConsumerBarrierReleaseEntry(args->r, consumer, readCursor);
        } else {
            usleep(10);
        }
    }

    ringConsumerUnregister(args->r, consumer);
    return NULL;
}

TEST(concurrent_producer_consumer) {
    ring *r = ringNew(1, 1, 128);

    volatile bool done = false;
    consumerThreadArgs consumerArgs = {
        .r = r, .count = 1000, .consumed = 0, .done = &done};

    pthread_t consumerTid;
    pthread_create(&consumerTid, NULL, consumerThread, &consumerArgs);

    /* Give consumer time to register */
    usleep(1000);

    /* Producer writes */
    const int NUM_ENTRIES = 1000;
    for (int i = 0; i < NUM_ENTRIES; i++) {
        ringCursorIdx cursor;
        while (!ringPublisherEntryGetNext(r, &cursor)) {
            usleep(10);
        }

        ringEntryContainer *entry = ringEntryWrite(r, cursor);
        entry->content.value = i;
        entry->content.sequence = cursor;
        ringPublisherEntryCommit(r, cursor, 0);
    }

    done = true;
    pthread_join(consumerTid, NULL);

    ASSERT_EQ(consumerArgs.consumed, NUM_ENTRIES);

    ringFree(r);
}

/* ====================================================================
 * Stress Tests
 * ==================================================================== */
typedef struct {
    ring *r;
    int id;
    int iterations;
    volatile bool *running;
} stressProducerArgs;

typedef struct {
    ring *r;
    int id;
    int consumed;
    volatile bool *running;
} stressConsumerArgs;

static void *stressProducer(void *arg) {
    stressProducerArgs *args = (stressProducerArgs *)arg;

    for (int i = 0; i < args->iterations && *args->running; i++) {
        ringCursorIdx cursor;
        int attempts = 0;
        while (!ringPublisherMultiEntryGetNext(args->r, &cursor)) {
            if (++attempts > 10000) {
                usleep(1);
                attempts = 0;
            }
        }

        ringEntryContainer *entry = ringEntryWrite(args->r, cursor);
        entry->content.value = args->id * 1000000 + i;
        entry->content.sequence = cursor;

        ringPublisherMultiEntryCommit(args->r, cursor, 0);
    }

    return NULL;
}

static void *stressConsumer(void *arg) {
    stressConsumerArgs *args = (stressConsumerArgs *)arg;

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    if (!ringConsumerRegister(args->r, &cursor, &consumer)) {
        return NULL;
    }

    while (*args->running || !ringEntirelyConsumed(args->r)) {
        ringCursorIdx readCursor = cursor;
        if (ringConsumerBarrierGetNext(args->r, &readCursor, 0)) {
            for (ringCursorIdx n = cursor; n <= readCursor; n++) {
                args->consumed++;
            }
            cursor = readCursor + 1;
            ringConsumerBarrierReleaseEntry(args->r, consumer, readCursor);
        } else {
            usleep(10);
        }
    }

    ringConsumerUnregister(args->r, consumer);
    return NULL;
}

TEST(stress_multi_producer_multi_consumer) {
    ring *r = ringNew(4, 1, 1024);

    const int NUM_PRODUCERS = 4;
    const int NUM_CONSUMERS = 4;
    const int ITERATIONS = 10000;

    volatile bool running = true;

    pthread_t producers[NUM_PRODUCERS];
    pthread_t consumers[NUM_CONSUMERS];
    stressProducerArgs pArgs[NUM_PRODUCERS];
    stressConsumerArgs cArgs[NUM_CONSUMERS];

    /* Start consumers first */
    for (int i = 0; i < NUM_CONSUMERS; i++) {
        cArgs[i] = (stressConsumerArgs){
            .r = r, .id = i, .consumed = 0, .running = &running};
        pthread_create(&consumers[i], NULL, stressConsumer, &cArgs[i]);
    }

    /* Give consumers time to register */
    usleep(10000);

    /* Start producers */
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pArgs[i] = (stressProducerArgs){
            .r = r, .id = i, .iterations = ITERATIONS, .running = &running};
        pthread_create(&producers[i], NULL, stressProducer, &pArgs[i]);
    }

    /* Wait for producers */
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pthread_join(producers[i], NULL);
    }

    /* Signal consumers to finish */
    running = false;

    /* Wait for consumers */
    for (int i = 0; i < NUM_CONSUMERS; i++) {
        pthread_join(consumers[i], NULL);
    }

    /* Verify total consumed */
    int total_consumed = 0;
    for (int i = 0; i < NUM_CONSUMERS; i++) {
        total_consumed += cArgs[i].consumed;
    }

    /* Each consumer processes all entries, so total should be entries *
     * consumers */
    int expected = NUM_PRODUCERS * ITERATIONS * NUM_CONSUMERS;
    ASSERT_EQ(total_consumed, expected);

    ringFree(r);
}

/* ====================================================================
 * Edge Case Tests
 * ==================================================================== */
TEST(free_null_ring) {
    /* Should not crash */
    ringFree(NULL);
}

TEST(entry_entirely_consumed_empty) {
    ring *r = ringNew(1, 1, 16);
    ASSERT(ringEntirelyConsumed(r));
    ringFree(r);
}

TEST(no_consumers_registered) {
    ring *r = ringNew(2, 1, 16);

    /* Can write without consumers */
    for (int i = 0; i < 16; i++) {
        ringCursorIdx cursor;
        bool got = ringPublisherEntryGetNext(r, &cursor);
        if (got) {
            ringEntryContainer *entry = ringEntryWrite(r, cursor);
            entry->content.value = i;
            ringPublisherEntryCommit(r, cursor, 0);
        }
    }

    /* After filling ring without consumers, further writes should block */
    ringCursorIdx cursor;
    ASSERT(!ringPublisherEntryGetNext(r, &cursor));

    ringFree(r);
}

TEST(consumer_unregister_reregister) {
    ring *r = ringNew(2, 1, 32);

    /* Write some entries first */
    for (int i = 0; i < 10; i++) {
        ringCursorIdx cursor;
        ASSERT(ringPublisherEntryGetNext(r, &cursor));
        ringEntryContainer *entry = ringEntryWrite(r, cursor);
        entry->content.value = i;
        ringPublisherEntryCommit(r, cursor, 0);
    }

    /* Register, consume some, unregister */
    ringCursorIdx cursor1;
    ringConsumerIdx consumer1;
    ASSERT(ringConsumerRegister(r, &cursor1, &consumer1));

    ringCursorIdx readCursor = cursor1;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor, 0));

    /* Consume half */
    ringCursorIdx partialCursor = cursor1 + 4;
    ringConsumerBarrierReleaseEntry(r, consumer1, partialCursor);
    ringConsumerUnregister(r, consumer1);

    /* Re-register should get slowest cursor position */
    ringCursorIdx cursor2;
    ringConsumerIdx consumer2;
    ASSERT(ringConsumerRegister(r, &cursor2, &consumer2));

    /* Should be able to continue from where ring left off */
    ASSERT(cursor2 > 0);

    ringConsumerUnregister(r, consumer2);
    ringFree(r);
}

/* ====================================================================
 * Additional Edge Case Tests
 * ==================================================================== */
TEST(large_ring_size) {
    /* Test with larger ring */
    ring *r = ringNew(2, 2, 4096);
    ASSERT(r != NULL);
    ASSERT_EQ(ringEntriesAvailableCount(r), 4096);

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &cursor, &consumer));

    /* Write 2000 entries */
    for (int i = 0; i < 2000; i++) {
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = i;
        ringPublisherEntryCommit(r, writeCursor, 0);
    }

    ASSERT_EQ(ringEntriesAvailableCount(r), 4096 - 2000);

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}

TEST(fully_processed_after_consume) {
    ring *r = ringNew(1, 1, 8);

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &cursor, &consumer));

    /* Write 5 entries */
    for (int i = 0; i < 5; i++) {
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = i;
        ringPublisherEntryCommit(r, writeCursor, 0);
    }

    ASSERT(!ringFullyProcessed(r));

    /* Consume all entries - readCursor is barrier position (5),
     * but we release to readCursor+1 to indicate we're done with entry 5 */
    ringCursorIdx readCursor = cursor;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor, 0));
    ringConsumerBarrierReleaseEntry(r, consumer, readCursor + 1);

    ASSERT(ringFullyProcessed(r));

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}

TEST(multi_single_consumer_api) {
    /* Test ringPublisherMultiSingleConsumerEntryGetNext */
    ring *r = ringNew(1, 1, 64);

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &cursor, &consumer));

    /* Use the multi-producer API with single consumer optimization */
    for (int i = 0; i < 32; i++) {
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherMultiSingleConsumerEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = i;
        ringPublisherMultiEntryCommit(r, writeCursor, 0);
    }

    /* Verify entries */
    ringCursorIdx readCursor = cursor;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor, 0));
    ASSERT_EQ(readCursor - cursor + 1, 32);

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}

TEST(ring_repr_debug) {
#ifndef NDEBUG
    ring *r = ringNew(2, 2, 16);

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    ASSERT(ringConsumerRegister(r, &cursor, &consumer));

    for (int i = 0; i < 5; i++) {
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringEntryContainer *entry = ringEntryWrite(r, writeCursor);
        entry->content.value = i;
        ringPublisherEntryCommit(r, writeCursor, 0);
    }

    /* Just verify it doesn't crash */
    ringRepr(r);

    ringConsumerUnregister(r, consumer);
    ringFree(r);
#endif
}

TEST(entirely_consumed_with_activity) {
    ring *r = ringNew(2, 1, 16);

    ringCursorIdx cursor1, cursor2;
    ringConsumerIdx consumer1, consumer2;
    ASSERT(ringConsumerRegister(r, &cursor1, &consumer1));
    ASSERT(ringConsumerRegister(r, &cursor2, &consumer2));

    /* Write entries */
    for (int i = 0; i < 8; i++) {
        ringCursorIdx writeCursor;
        ASSERT(ringPublisherEntryGetNext(r, &writeCursor));
        ringPublisherEntryCommit(r, writeCursor, 0);
    }

    ASSERT(!ringEntirelyConsumed(r));

    /* First consumer processes all - release to next position */
    ringCursorIdx readCursor1 = cursor1;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor1, 0));
    ringConsumerBarrierReleaseEntry(r, consumer1, readCursor1 + 1);

    /* Still not entirely consumed - consumer2 hasn't processed */
    ASSERT(!ringEntirelyConsumed(r));

    /* Second consumer processes all - release to next position */
    ringCursorIdx readCursor2 = cursor2;
    ASSERT(ringConsumerBarrierGetNext(r, &readCursor2, 0));
    ringConsumerBarrierReleaseEntry(r, consumer2, readCursor2 + 1);

    /* Now entirely consumed */
    ASSERT(ringEntirelyConsumed(r));

    ringConsumerUnregister(r, consumer1);
    ringConsumerUnregister(r, consumer2);
    ringFree(r);
}

typedef struct {
    ring *r;
    volatile bool *running;
    int consumed;
} highContentionConsumerArgs;

static void *highContentionConsumer(void *arg) {
    highContentionConsumerArgs *args = (highContentionConsumerArgs *)arg;

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    if (!ringConsumerRegister(args->r, &cursor, &consumer)) {
        return NULL;
    }

    while (*args->running || !ringEntirelyConsumed(args->r)) {
        ringCursorIdx readCursor = cursor;
        if (ringConsumerBarrierGetNext(args->r, &readCursor, 0)) {
            for (ringCursorIdx n = cursor; n <= readCursor; n++) {
                args->consumed++;
            }
            cursor = readCursor + 1;
            ringConsumerBarrierReleaseEntry(args->r, consumer, readCursor + 1);
        } else {
            usleep(10);
        }
    }

    ringConsumerUnregister(args->r, consumer);
    return NULL;
}

TEST(high_contention_multi_producer) {
    ring *r = ringNew(1, 1, 512);

    volatile bool running = true;
    highContentionConsumerArgs cArgs = {
        .r = r, .running = &running, .consumed = 0};

    pthread_t consumer_tid;
    pthread_create(&consumer_tid, NULL, highContentionConsumer, &cArgs);
    usleep(1000); /* Let consumer register */

    const int NUM_PRODUCERS = 8;
    const int ENTRIES_PER_PRODUCER = 100;
    pthread_t threads[NUM_PRODUCERS];
    producerArgs args[NUM_PRODUCERS];

    for (int i = 0; i < NUM_PRODUCERS; i++) {
        args[i] =
            (producerArgs){.r = r, .id = i, .count = ENTRIES_PER_PRODUCER};
        pthread_create(&threads[i], NULL, multiProducerThread, &args[i]);
    }

    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pthread_join(threads[i], NULL);
    }

    int total = 0;
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        total += args[i].success_count;
    }
    ASSERT_EQ(total, NUM_PRODUCERS * ENTRIES_PER_PRODUCER);

    running = false;
    pthread_join(consumer_tid, NULL);

    ASSERT_EQ(cArgs.consumed, NUM_PRODUCERS * ENTRIES_PER_PRODUCER);

    ringFree(r);
}

/* ====================================================================
 * Main Test Runner
 * ==================================================================== */
int main(void) {
    printf("Running ring buffer unit tests...\n\n");

    printf("Lifecycle tests:\n");
    RUN_TEST(create_and_free);
    RUN_TEST(create_various_sizes);
    RUN_TEST(create_various_consumers);
    RUN_TEST(create_various_barriers);
    RUN_TEST(ring_reset);
    RUN_TEST(ring_bytes);

    printf("\nSingle producer/consumer tests:\n");
    RUN_TEST(single_write_read);
    RUN_TEST(sequential_write_read);
    RUN_TEST(batch_write_read);

    printf("\nEdge case tests:\n");
    RUN_TEST(ring_full_detection);
    RUN_TEST(ring_empty_detection);
    RUN_TEST(ring_wraparound);
    RUN_TEST(free_null_ring);
    RUN_TEST(entry_entirely_consumed_empty);
    RUN_TEST(no_consumers_registered);
    RUN_TEST(consumer_unregister_reregister);

    printf("\nMulti-consumer tests:\n");
    RUN_TEST(multi_consumer_registration);
    RUN_TEST(multi_consumer_slow_consumer);

    printf("\nMulti-barrier tests:\n");
    RUN_TEST(multi_barrier_pipeline);

    printf("\nMulti-producer tests:\n");
    RUN_TEST(multi_producer_basic);

    printf("\nConcurrent tests:\n");
    RUN_TEST(concurrent_producer_consumer);

    printf("\nStress tests:\n");
    RUN_TEST(stress_multi_producer_multi_consumer);

    printf("\nAdditional edge case tests:\n");
    RUN_TEST(large_ring_size);
    RUN_TEST(fully_processed_after_consume);
    RUN_TEST(multi_single_consumer_api);
    RUN_TEST(ring_repr_debug);
    RUN_TEST(entirely_consumed_with_activity);
    RUN_TEST(high_contention_multi_producer);

    printf("\n========================================\n");
    printf("Tests passed: %d/%d\n", tests_passed, tests_run);
    printf("========================================\n");

    return (tests_passed == tests_run) ? 0 : 1;
}
