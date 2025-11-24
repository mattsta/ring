/*
 * Ring Buffer Comprehensive Stress, Fuzz, and Adversarial Testing Suite
 * ======================================================================
 *
 * This test suite provides exhaustive verification of the ring buffer
 * implementation under all conceivable conditions including:
 *
 * 1. STRESS TESTS - High load, long duration, resource exhaustion
 * 2. FUZZ TESTS - Random operations, timing, and configurations
 * 3. ADVERSARIAL TESTS - Hostile usage patterns, edge cases
 * 4. INVARIANT VERIFICATION - Continuous correctness checking
 * 5. CHAOS TESTS - Random failures, delays, and interference
 *
 * Design Philosophy:
 * - Every test should be reproducible (seeded randomness)
 * - Tests should detect both correctness AND stability issues
 * - Tests should run within reasonable time but be thorough
 * - All invariants should be continuously verified
 */

#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>

/* Test entry with verification data */
typedef struct ringEntry {
    uint64_t value;       /* Primary data */
    uint64_t sequence;    /* Sequence number for ordering verification */
    uint64_t producer_id; /* Which producer wrote this */
    uint64_t checksum;    /* Simple integrity check */
    uint64_t timestamp;   /* For timing analysis */
    uint64_t padding[3];  /* Pad to cache line */
} ringEntry;

#define RING_CONTENT_TYPE ringEntry
#define RING_API static
#include "ringComplete.h"

#include <assert.h>
#include <errno.h>
#include <math.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

/* ====================================================================
 * Test Framework Infrastructure
 * ==================================================================== */

/* Global test state */
static struct {
    int tests_run;
    int tests_passed;
    int tests_failed;
    int assertions_checked;
    bool verbose;
    FILE *log_file;
} g_test_state = {0};

/* Timing utilities */
static uint64_t get_time_us(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (uint64_t)tv.tv_sec * 1000000ULL + tv.tv_usec;
}

static uint64_t get_time_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

/* Checksum for data integrity */
static uint64_t compute_checksum(uint64_t value, uint64_t sequence,
                                 uint64_t producer_id) {
    return (value ^ (sequence * 31)) ^ (producer_id * 17) ^
           0xDEADBEEFCAFEBABEULL;
}

static bool verify_checksum(const ringEntry *entry) {
    return entry->checksum ==
           compute_checksum(entry->value, entry->sequence, entry->producer_id);
}

/* Random number generator (xorshift64 for reproducibility) */
typedef struct {
    uint64_t state;
} rng_t;

static void rng_init(rng_t *rng, uint64_t seed) {
    rng->state = seed ? seed : 0x123456789ABCDEFULL;
}

static uint64_t rng_next(rng_t *rng) {
    uint64_t x = rng->state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng->state = x;
    return x;
}

static uint64_t rng_range(rng_t *rng, uint64_t min, uint64_t max) {
    return min + (rng_next(rng) % (max - min + 1));
}

/* Logging */
#define LOG(fmt, ...)                                                          \
    do {                                                                       \
        if (g_test_state.verbose) {                                            \
            printf(fmt, __VA_ARGS__);                                          \
        }                                                                      \
        if (g_test_state.log_file) {                                           \
            fprintf(g_test_state.log_file, fmt, __VA_ARGS__);                  \
            fflush(g_test_state.log_file);                                     \
        }                                                                      \
    } while (0)

#define LOG_ERROR(fmt, ...)                                                    \
    do {                                                                       \
        fprintf(stderr, "ERROR: " fmt, __VA_ARGS__);                           \
        if (g_test_state.log_file) {                                           \
            fprintf(g_test_state.log_file, "ERROR: " fmt, __VA_ARGS__);        \
            fflush(g_test_state.log_file);                                     \
        }                                                                      \
    } while (0)

/* Test macros */
#define TEST_BEGIN(name)                                                       \
    static bool test_##name(void) {                                            \
        const char *_test_name = #name;                                        \
        bool _test_passed = true;                                              \
        uint64_t _test_start = get_time_us();                                  \
        LOG("  [TEST] %s...\n", _test_name);

#define TEST_END()                                                             \
    uint64_t _test_duration = get_time_us() - _test_start;                     \
    if (_test_passed) {                                                        \
        printf("    PASSED (%" PRIu64 ".%03" PRIu64 " ms)\n",                  \
               _test_duration / 1000, _test_duration % 1000);                  \
    }                                                                          \
    return _test_passed;                                                       \
    }

#define VERIFY(cond, msg)                                                      \
    do {                                                                       \
        g_test_state.assertions_checked++;                                     \
        if (!(cond)) {                                                         \
            LOG_ERROR("VERIFY FAILED at %s:%d: %s\n  Condition: %s\n",         \
                      __FILE__, __LINE__, msg, #cond);                         \
            _test_passed = false;                                              \
        }                                                                      \
    } while (0)

#define VERIFY_EQ(a, b, msg)                                                   \
    do {                                                                       \
        g_test_state.assertions_checked++;                                     \
        if ((a) != (b)) {                                                      \
            LOG_ERROR("VERIFY_EQ FAILED at %s:%d: %s\n  Expected: %" PRIu64    \
                      ", Got: %" PRIu64 "\n",                                  \
                      __FILE__, __LINE__, msg, (uint64_t)(b), (uint64_t)(a));  \
            _test_passed = false;                                              \
        }                                                                      \
    } while (0)

#define RUN_TEST(name)                                                         \
    do {                                                                       \
        g_test_state.tests_run++;                                              \
        if (test_##name()) {                                                   \
            g_test_state.tests_passed++;                                       \
        } else {                                                               \
            g_test_state.tests_failed++;                                       \
            printf("    FAILED\n");                                            \
        }                                                                      \
    } while (0)

/* ====================================================================
 * Invariant Verification System
 * ==================================================================== */

typedef struct {
    /* Counters */
    _Atomic uint64_t entries_produced;
    _Atomic uint64_t entries_consumed;
    _Atomic uint64_t checksum_failures;
    _Atomic uint64_t ordering_failures;

    /* Timing stats */
    _Atomic uint64_t max_produce_latency_ns;
    _Atomic uint64_t max_consume_latency_ns;
    _Atomic uint64_t total_produce_latency_ns;
    _Atomic uint64_t total_consume_latency_ns;

    /* State tracking */
    _Atomic bool invariant_violation;
    char violation_message[256];
} invariant_tracker_t;

static void invariant_tracker_init(invariant_tracker_t *tracker) {
    memset(tracker, 0, sizeof(*tracker));
}

static void invariant_check_entry(invariant_tracker_t *tracker,
                                  const ringEntry *entry) {
    if (!verify_checksum(entry)) {
        atomic_fetch_add(&tracker->checksum_failures, 1);
        atomic_store(&tracker->invariant_violation, true);
        snprintf(tracker->violation_message, sizeof(tracker->violation_message),
                 "Checksum failure: value=%" PRIu64 ", seq=%" PRIu64
                 ", producer=%" PRIu64,
                 entry->value, entry->sequence, entry->producer_id);
    }
}

static void invariant_report(const invariant_tracker_t *tracker) {
    printf("\n  Invariant Report:\n");
    printf("    Entries produced:    %" PRIu64 "\n",
           atomic_load(&tracker->entries_produced));
    printf("    Entries consumed:    %" PRIu64 "\n",
           atomic_load(&tracker->entries_consumed));
    printf("    Checksum failures:   %" PRIu64 "\n",
           atomic_load(&tracker->checksum_failures));
    printf("    Ordering failures:   %" PRIu64 "\n",
           atomic_load(&tracker->ordering_failures));

    uint64_t produced = atomic_load(&tracker->entries_produced);
    if (produced > 0) {
        printf("    Avg produce latency: %" PRIu64 " ns\n",
               atomic_load(&tracker->total_produce_latency_ns) / produced);
        printf("    Max produce latency: %" PRIu64 " ns\n",
               atomic_load(&tracker->max_produce_latency_ns));
    }

    uint64_t consumed = atomic_load(&tracker->entries_consumed);
    if (consumed > 0) {
        printf("    Avg consume latency: %" PRIu64 " ns\n",
               atomic_load(&tracker->total_consume_latency_ns) / consumed);
        printf("    Max consume latency: %" PRIu64 " ns\n",
               atomic_load(&tracker->max_consume_latency_ns));
    }

    if (atomic_load(&tracker->invariant_violation)) {
        printf("    INVARIANT VIOLATION: %s\n", tracker->violation_message);
    }
}

/* ====================================================================
 * Thread Pool for Stress Testing
 * ==================================================================== */

typedef enum {
    ROLE_PRODUCER,
    ROLE_CONSUMER,
    ROLE_PRODUCER_CONSUMER, /* Both roles */
    ROLE_CHAOS_AGENT        /* Causes disruption */
} thread_role_t;

typedef struct {
    ring *r;
    int id;
    thread_role_t role;
    volatile bool *running;
    invariant_tracker_t *tracker;
    rng_t rng;

    /* Configuration */
    int operations;
    int min_delay_ns;
    int max_delay_ns;
    int barrier_id;
    bool use_multi_producer;

    /* Results */
    uint64_t produced;
    uint64_t consumed;
    uint64_t failed_produces;
    uint64_t failed_consumes;

    /* Consumer state */
    ringCursorIdx cursor;
    ringConsumerIdx consumer_id;
    bool registered;
} thread_context_t;

static void delay_random_ns(rng_t *rng, int min_ns, int max_ns) {
    if (max_ns > 0) {
        int delay = min_ns + (rng_next(rng) % (max_ns - min_ns + 1));
        struct timespec ts = {0, delay};
        nanosleep(&ts, NULL);
    }
}

static void *producer_thread(void *arg) {
    thread_context_t *ctx = (thread_context_t *)arg;
    uint64_t sequence = 0;

    while (*ctx->running && (ctx->operations == 0 ||
                             ctx->produced < (uint64_t)ctx->operations)) {
        ringCursorIdx cursor;
        bool got;

        uint64_t start = get_time_ns();

        if (ctx->use_multi_producer) {
            got = ringPublisherMultiEntryGetNext(ctx->r, &cursor);
        } else {
            got = ringPublisherEntryGetNext(ctx->r, &cursor);
        }

        if (got) {
            ringEntryContainer *entry = ringEntryWrite(ctx->r, cursor);
            entry->content.value = ctx->id * 1000000 + sequence;
            entry->content.sequence = sequence;
            entry->content.producer_id = ctx->id;
            entry->content.timestamp = get_time_ns();
            entry->content.checksum =
                compute_checksum(entry->content.value, entry->content.sequence,
                                 entry->content.producer_id);

            if (ctx->use_multi_producer) {
                ringPublisherMultiEntryCommit(ctx->r, cursor, ctx->barrier_id);
            } else {
                ringPublisherEntryCommit(ctx->r, cursor, ctx->barrier_id);
            }

            uint64_t latency = get_time_ns() - start;
            atomic_fetch_add(&ctx->tracker->total_produce_latency_ns, latency);

            uint64_t max_lat =
                atomic_load(&ctx->tracker->max_produce_latency_ns);
            while (latency > max_lat) {
                if (atomic_compare_exchange_weak(
                        &ctx->tracker->max_produce_latency_ns, &max_lat,
                        latency)) {
                    break;
                }
            }

            atomic_fetch_add(&ctx->tracker->entries_produced, 1);
            ctx->produced++;
            sequence++;
        } else {
            ctx->failed_produces++;
            delay_random_ns(&ctx->rng, 10, 100);
        }

        delay_random_ns(&ctx->rng, ctx->min_delay_ns, ctx->max_delay_ns);
    }

    return NULL;
}

static void *consumer_thread(void *arg) {
    thread_context_t *ctx = (thread_context_t *)arg;

    /* Register as consumer */
    if (!ringConsumerRegister(ctx->r, &ctx->cursor, &ctx->consumer_id)) {
        LOG_ERROR("Consumer %d failed to register\n", ctx->id);
        return NULL;
    }
    ctx->registered = true;

    uint64_t last_sequence[256] = {0}; /* Track per-producer sequences */

    while (*ctx->running || !ringEntirelyConsumed(ctx->r)) {
        ringCursorIdx readCursor = ctx->cursor;

        uint64_t start = get_time_ns();

        if (ringConsumerBarrierGetNext(ctx->r, &readCursor, ctx->barrier_id)) {
            for (ringCursorIdx n = ctx->cursor; n <= readCursor; n++) {
                const ringEntryContainer *entry = ringEntryRead(ctx->r, n);

                /* Verify integrity */
                invariant_check_entry(ctx->tracker, &entry->content);

                /* Check ordering per producer */
                uint64_t pid = entry->content.producer_id;
                if (pid < 256) {
                    if (entry->content.sequence < last_sequence[pid]) {
                        atomic_fetch_add(&ctx->tracker->ordering_failures, 1);
                    }
                    last_sequence[pid] = entry->content.sequence;
                }

                atomic_fetch_add(&ctx->tracker->entries_consumed, 1);
                ctx->consumed++;
            }

            uint64_t latency = get_time_ns() - start;
            atomic_fetch_add(&ctx->tracker->total_consume_latency_ns, latency);

            uint64_t max_lat =
                atomic_load(&ctx->tracker->max_consume_latency_ns);
            while (latency > max_lat) {
                if (atomic_compare_exchange_weak(
                        &ctx->tracker->max_consume_latency_ns, &max_lat,
                        latency)) {
                    break;
                }
            }

            ctx->cursor = readCursor + 1;
            ringConsumerBarrierReleaseEntry(ctx->r, ctx->consumer_id,
                                            readCursor + 1);
        } else {
            ctx->failed_consumes++;
            delay_random_ns(&ctx->rng, 10, 100);
        }

        delay_random_ns(&ctx->rng, ctx->min_delay_ns, ctx->max_delay_ns);
    }

    /* Final drain - retry a few times to catch any late commits */
    for (int drain_attempts = 0; drain_attempts < 100; drain_attempts++) {
        ringCursorIdx readCursor = ctx->cursor;
        if (ringConsumerBarrierGetNext(ctx->r, &readCursor, ctx->barrier_id)) {
            for (ringCursorIdx n = ctx->cursor; n <= readCursor; n++) {
                const ringEntryContainer *entry = ringEntryRead(ctx->r, n);
                invariant_check_entry(ctx->tracker, &entry->content);
                atomic_fetch_add(&ctx->tracker->entries_consumed, 1);
                ctx->consumed++;
            }
            ctx->cursor = readCursor + 1;
            ringConsumerBarrierReleaseEntry(ctx->r, ctx->consumer_id,
                                            readCursor + 1);
            drain_attempts = 0; /* Reset counter if we found something */
        } else {
            struct timespec ts = {0, 100000}; /* 100us */
            nanosleep(&ts, NULL);
        }
    }

    ringConsumerUnregister(ctx->r, ctx->consumer_id);
    ctx->registered = false;

    return NULL;
}

/* ====================================================================
 * STRESS TESTS
 * ==================================================================== */

TEST_BEGIN(stress_high_throughput) {
    const int RING_SIZE = 1024;
    const int NUM_PRODUCERS = 4;
    const int NUM_CONSUMERS = 4;
    const int ENTRIES_PER_PRODUCER = 100000;

    ring *r = ringNew(NUM_CONSUMERS, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    volatile bool running = true;
    invariant_tracker_t tracker;
    invariant_tracker_init(&tracker);

    pthread_t producers[NUM_PRODUCERS];
    pthread_t consumers[NUM_CONSUMERS];
    thread_context_t pctx[NUM_PRODUCERS];
    thread_context_t cctx[NUM_CONSUMERS];

    /* Start consumers first */
    for (int i = 0; i < NUM_CONSUMERS; i++) {
        cctx[i] = (thread_context_t){.r = r,
                                     .id = i,
                                     .role = ROLE_CONSUMER,
                                     .running = &running,
                                     .tracker = &tracker,
                                     .barrier_id = 0,
                                     .min_delay_ns = 0,
                                     .max_delay_ns = 0};
        rng_init(&cctx[i].rng, 0xC0FFEE + i);
        pthread_create(&consumers[i], NULL, consumer_thread, &cctx[i]);
    }

    usleep(1000); /* Let consumers register */

    /* Start producers */
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pctx[i] = (thread_context_t){.r = r,
                                     .id = i,
                                     .role = ROLE_PRODUCER,
                                     .running = &running,
                                     .tracker = &tracker,
                                     .operations = ENTRIES_PER_PRODUCER,
                                     .use_multi_producer = true,
                                     .barrier_id = 0,
                                     .min_delay_ns = 0,
                                     .max_delay_ns = 0};
        rng_init(&pctx[i].rng, 0xBEEF + i);
        pthread_create(&producers[i], NULL, producer_thread, &pctx[i]);
    }

    /* Wait for producers */
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pthread_join(producers[i], NULL);
    }

    running = false;

    /* Wait for consumers */
    for (int i = 0; i < NUM_CONSUMERS; i++) {
        pthread_join(consumers[i], NULL);
    }

    /* Verify results */
    uint64_t total_produced = 0, total_consumed = 0;
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        total_produced += pctx[i].produced;
    }
    for (int i = 0; i < NUM_CONSUMERS; i++) {
        total_consumed += cctx[i].consumed;
    }

    VERIFY_EQ(total_produced, (uint64_t)(NUM_PRODUCERS * ENTRIES_PER_PRODUCER),
              "Produced count mismatch");
    VERIFY_EQ(total_consumed, total_produced * NUM_CONSUMERS,
              "Consumed count mismatch");
    VERIFY_EQ(atomic_load(&tracker.checksum_failures), 0,
              "Checksum failures detected");
    VERIFY_EQ(atomic_load(&tracker.ordering_failures), 0,
              "Ordering failures detected");
    VERIFY(!atomic_load(&tracker.invariant_violation),
           "Invariant violation detected");

    if (g_test_state.verbose) {
        invariant_report(&tracker);
    }

    ringFree(r);
}
TEST_END()

TEST_BEGIN(stress_long_running) {
    const int RING_SIZE = 256;
    const int DURATION_SECONDS = 5;

    ring *r = ringNew(2, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    volatile bool running = true;
    invariant_tracker_t tracker;
    invariant_tracker_init(&tracker);

    pthread_t producer, consumer;
    thread_context_t pctx = {.r = r,
                             .id = 0,
                             .role = ROLE_PRODUCER,
                             .running = &running,
                             .tracker = &tracker,
                             .operations = 0, /* Run until stopped */
                             .use_multi_producer = false,
                             .barrier_id = 0,
                             .min_delay_ns = 0,
                             .max_delay_ns = 100};
    thread_context_t cctx = {.r = r,
                             .id = 0,
                             .role = ROLE_CONSUMER,
                             .running = &running,
                             .tracker = &tracker,
                             .barrier_id = 0,
                             .min_delay_ns = 0,
                             .max_delay_ns = 100};
    rng_init(&pctx.rng, 0x12345);
    rng_init(&cctx.rng, 0x67890);

    pthread_create(&consumer, NULL, consumer_thread, &cctx);
    usleep(1000);
    pthread_create(&producer, NULL, producer_thread, &pctx);

    /* Run for specified duration */
    sleep(DURATION_SECONDS);
    running = false;

    pthread_join(producer, NULL);
    pthread_join(consumer, NULL);

    VERIFY(pctx.produced > 0, "No entries produced");
    VERIFY(cctx.consumed == pctx.produced, "Consumed count mismatch");
    VERIFY_EQ(atomic_load(&tracker.checksum_failures), 0, "Checksum failures");
    VERIFY(!atomic_load(&tracker.invariant_violation), "Invariant violation");

    LOG("    Processed %" PRIu64 " entries in %d seconds (%.2f M/s)\n",
        pctx.produced, DURATION_SECONDS,
        (double)pctx.produced / DURATION_SECONDS / 1000000.0);

    if (g_test_state.verbose) {
        invariant_report(&tracker);
    }

    ringFree(r);
}
TEST_END()

TEST_BEGIN(stress_small_ring_high_contention) {
    /* Small ring with many threads = high contention */
    const int RING_SIZE = 16;
    const int NUM_PRODUCERS = 8;
    const int NUM_CONSUMERS = 4;
    const int ENTRIES_PER_PRODUCER = 10000;

    ring *r = ringNew(NUM_CONSUMERS, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    volatile bool running = true;
    invariant_tracker_t tracker;
    invariant_tracker_init(&tracker);

    pthread_t producers[NUM_PRODUCERS];
    pthread_t consumers[NUM_CONSUMERS];
    thread_context_t pctx[NUM_PRODUCERS];
    thread_context_t cctx[NUM_CONSUMERS];

    for (int i = 0; i < NUM_CONSUMERS; i++) {
        cctx[i] = (thread_context_t){.r = r,
                                     .id = i,
                                     .role = ROLE_CONSUMER,
                                     .running = &running,
                                     .tracker = &tracker,
                                     .barrier_id = 0,
                                     .min_delay_ns = 0,
                                     .max_delay_ns = 10};
        rng_init(&cctx[i].rng, 0xAAAA + i);
        pthread_create(&consumers[i], NULL, consumer_thread, &cctx[i]);
    }

    usleep(1000);

    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pctx[i] = (thread_context_t){.r = r,
                                     .id = i,
                                     .role = ROLE_PRODUCER,
                                     .running = &running,
                                     .tracker = &tracker,
                                     .operations = ENTRIES_PER_PRODUCER,
                                     .use_multi_producer = true,
                                     .barrier_id = 0,
                                     .min_delay_ns = 0,
                                     .max_delay_ns = 10};
        rng_init(&pctx[i].rng, 0xBBBB + i);
        pthread_create(&producers[i], NULL, producer_thread, &pctx[i]);
    }

    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pthread_join(producers[i], NULL);
    }

    running = false;

    for (int i = 0; i < NUM_CONSUMERS; i++) {
        pthread_join(consumers[i], NULL);
    }

    VERIFY_EQ(atomic_load(&tracker.checksum_failures), 0, "Checksum failures");
    VERIFY(!atomic_load(&tracker.invariant_violation), "Invariant violation");

    ringFree(r);
}
TEST_END()

TEST_BEGIN(stress_burst_traffic) {
    /* Simulate burst traffic patterns */
    const int RING_SIZE = 512;
    const int NUM_BURSTS = 20;
    const int BURST_SIZE = 100;

    ring *r = ringNew(1, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    volatile bool running = true;
    invariant_tracker_t tracker;
    invariant_tracker_init(&tracker);

    pthread_t consumer;
    thread_context_t cctx = {.r = r,
                             .id = 0,
                             .role = ROLE_CONSUMER,
                             .running = &running,
                             .tracker = &tracker,
                             .barrier_id = 0,
                             .min_delay_ns = 0,
                             .max_delay_ns = 0};
    rng_init(&cctx.rng, 0x11111);
    pthread_create(&consumer, NULL, consumer_thread, &cctx);
    usleep(1000);

    rng_t producer_rng;
    rng_init(&producer_rng, 0x22222);

    uint64_t total_produced = 0;

    for (int burst = 0; burst < NUM_BURSTS; burst++) {
        /* Burst: write many entries quickly */
        for (int i = 0; i < BURST_SIZE; i++) {
            ringCursorIdx cursor;
            while (!ringPublisherEntryGetNext(r, &cursor)) {
                usleep(1);
            }

            ringEntryContainer *entry = ringEntryWrite(r, cursor);
            entry->content.value = burst * BURST_SIZE + i;
            entry->content.sequence = total_produced;
            entry->content.producer_id = 0;
            entry->content.checksum = compute_checksum(
                entry->content.value, entry->content.sequence, 0);

            ringPublisherEntryCommit(r, cursor, 0);
            total_produced++;
        }

        /* Random delay between bursts */
        usleep(rng_range(&producer_rng, 1000, 10000));
    }

    running = false;
    pthread_join(consumer, NULL);

    VERIFY_EQ(cctx.consumed, total_produced, "Consumed all entries");
    VERIFY_EQ(atomic_load(&tracker.checksum_failures), 0,
              "No checksum failures");

    ringFree(r);
}
TEST_END()

/* ====================================================================
 * FUZZ TESTS
 * ==================================================================== */

TEST_BEGIN(fuzz_random_operations) {
    const int NUM_OPERATIONS = 50000;
    const int RING_SIZE = 128;

    rng_t rng;
    rng_init(&rng, 0xF0221);

    ring *r = ringNew(4, 2, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    ringCursorIdx cursors[4];
    ringConsumerIdx consumers[4];
    bool registered[4] = {false};
    uint64_t produced = 0;
    uint64_t consumed[4] = {0};

    for (int op = 0; op < NUM_OPERATIONS; op++) {
        int action = rng_range(&rng, 0, 100);

        if (action < 40) {
            /* Produce */
            ringCursorIdx cursor;
            if (ringPublisherEntryGetNext(r, &cursor)) {
                ringEntryContainer *entry = ringEntryWrite(r, cursor);
                entry->content.value = produced;
                entry->content.sequence = produced;
                entry->content.producer_id = 0;
                entry->content.checksum =
                    compute_checksum(produced, produced, 0);

                int barrier = rng_range(&rng, 0, 1);
                ringPublisherEntryCommit(r, cursor, barrier);
                produced++;
            }
        } else if (action < 70) {
            /* Consume from random consumer */
            int c = rng_range(&rng, 0, 3);
            if (registered[c]) {
                ringCursorIdx readCursor = cursors[c];
                int barrier = rng_range(&rng, 0, 1);
                if (ringConsumerBarrierGetNext(r, &readCursor, barrier)) {
                    for (ringCursorIdx n = cursors[c]; n <= readCursor; n++) {
                        const ringEntryContainer *entry = ringEntryRead(r, n);
                        VERIFY(verify_checksum(&entry->content),
                               "Checksum in fuzz");
                        consumed[c]++;
                    }
                    cursors[c] = readCursor + 1;
                    ringConsumerBarrierReleaseEntry(r, consumers[c],
                                                    readCursor + 1);
                }
            }
        } else if (action < 85) {
            /* Register consumer */
            for (int c = 0; c < 4; c++) {
                if (!registered[c]) {
                    if (ringConsumerRegister(r, &cursors[c], &consumers[c])) {
                        registered[c] = true;
                    }
                    break;
                }
            }
        } else if (action < 95) {
            /* Unregister consumer */
            int c = rng_range(&rng, 0, 3);
            if (registered[c]) {
                ringConsumerUnregister(r, consumers[c]);
                registered[c] = false;
            }
        } else {
            /* Query status */
            (void)ringEntriesAvailableCount(r);
            (void)ringHasFreeEntries(r);
            (void)ringFullyProcessed(r);
            (void)ringEntirelyConsumed(r);
        }
    }

    /* Cleanup */
    for (int c = 0; c < 4; c++) {
        if (registered[c]) {
            ringConsumerUnregister(r, consumers[c]);
        }
    }

    VERIFY(produced > 0, "Some entries produced");

    ringFree(r);
}
TEST_END()

TEST_BEGIN(fuzz_random_ring_sizes) {
    rng_t rng;
    rng_init(&rng, 0xF0222);

    const size_t sizes[] = {4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096};
    const int num_sizes = sizeof(sizes) / sizeof(sizes[0]);

    for (int test = 0; test < 50; test++) {
        size_t size = sizes[rng_range(&rng, 0, num_sizes - 1)];
        size_t consumers = rng_range(&rng, 1, 8);
        size_t barriers = rng_range(&rng, 1, 4);

        ring *r = ringNew(consumers, barriers, size);
        VERIFY(r != NULL, "Ring creation with random params");

        /* Do some operations */
        ringCursorIdx cursor;
        ringConsumerIdx consumer;

        if (ringConsumerRegister(r, &cursor, &consumer)) {
            int writes = rng_range(&rng, 1, size / 2);
            for (int i = 0; i < writes; i++) {
                ringCursorIdx wcursor;
                if (ringPublisherEntryGetNext(r, &wcursor)) {
                    ringEntryContainer *entry = ringEntryWrite(r, wcursor);
                    entry->content.value = i;
                    ringPublisherEntryCommit(r, wcursor, 0);
                }
            }

            /* Read back */
            ringCursorIdx readCursor = cursor;
            if (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
                ringConsumerBarrierReleaseEntry(r, consumer, readCursor + 1);
            }

            ringConsumerUnregister(r, consumer);
        }

        ringFree(r);
    }
}
TEST_END()

TEST_BEGIN(fuzz_random_timing) {
    const int RING_SIZE = 64;
    const int DURATION_MS = 2000;

    rng_t rng;
    rng_init(&rng, 0xF0223);

    ring *r = ringNew(2, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    volatile bool running = true;
    invariant_tracker_t tracker;
    invariant_tracker_init(&tracker);

    /* Threads with random delays */
    pthread_t producer, consumer;
    thread_context_t pctx = {
        .r = r,
        .id = 0,
        .role = ROLE_PRODUCER,
        .running = &running,
        .tracker = &tracker,
        .operations = 0,
        .use_multi_producer = false,
        .barrier_id = 0,
        .min_delay_ns = 0,
        .max_delay_ns = 10000 /* Up to 10us random delay */
    };
    thread_context_t cctx = {.r = r,
                             .id = 0,
                             .role = ROLE_CONSUMER,
                             .running = &running,
                             .tracker = &tracker,
                             .barrier_id = 0,
                             .min_delay_ns = 0,
                             .max_delay_ns = 10000};
    rng_init(&pctx.rng, rng_next(&rng));
    rng_init(&cctx.rng, rng_next(&rng));

    pthread_create(&consumer, NULL, consumer_thread, &cctx);
    usleep(1000);
    pthread_create(&producer, NULL, producer_thread, &pctx);

    usleep(DURATION_MS * 1000);
    running = false;

    /* Give threads time to finish current operations and consumer to drain
     */
    usleep(50000);
    pthread_join(producer, NULL);
    pthread_join(consumer, NULL);

    VERIFY(pctx.produced > 0, "Entries produced with random timing");
    VERIFY_EQ(cctx.consumed, pctx.produced, "All entries consumed");
    VERIFY_EQ(atomic_load(&tracker.checksum_failures), 0,
              "No checksum failures");

    ringFree(r);
}
TEST_END()

/* ====================================================================
 * ADVERSARIAL TESTS
 * ==================================================================== */

TEST_BEGIN(adversarial_slow_consumer) {
    const int RING_SIZE = 32;
    const int NUM_ENTRIES = 1000;

    ring *r = ringNew(1, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    VERIFY(ringConsumerRegister(r, &cursor, &consumer),
           "Consumer registration");

    uint64_t produced = 0;
    uint64_t consumed = 0;

    while (produced < NUM_ENTRIES || consumed < produced) {
        /* Try to produce */
        if (produced < NUM_ENTRIES) {
            ringCursorIdx wcursor;
            if (ringPublisherEntryGetNext(r, &wcursor)) {
                ringEntryContainer *entry = ringEntryWrite(r, wcursor);
                entry->content.value = produced;
                entry->content.sequence = produced;
                entry->content.producer_id = 0;
                entry->content.checksum =
                    compute_checksum(produced, produced, 0);
                ringPublisherEntryCommit(r, wcursor, 0);
                produced++;
            }
        }

        /* Deliberately slow consumer - only consume occasionally */
        if (rand() % 10 == 0) {
            ringCursorIdx readCursor = cursor;
            if (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
                for (ringCursorIdx n = cursor; n <= readCursor; n++) {
                    const ringEntryContainer *entry = ringEntryRead(r, n);
                    VERIFY(verify_checksum(&entry->content),
                           "Checksum in slow consumer");
                    consumed++;
                }
                cursor = readCursor + 1;
                ringConsumerBarrierReleaseEntry(r, consumer, readCursor + 1);
            }
        }
    }

    VERIFY_EQ(consumed, (uint64_t)NUM_ENTRIES,
              "All entries consumed by slow consumer");

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}
TEST_END()

TEST_BEGIN(adversarial_consumer_starvation) {
    /* Multiple consumers but one deliberately starved */
    const int RING_SIZE = 64;
    const int NUM_ENTRIES = 5000;

    ring *r = ringNew(3, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    ringCursorIdx cursors[3];
    ringConsumerIdx consumers[3];

    for (int i = 0; i < 3; i++) {
        VERIFY(ringConsumerRegister(r, &cursors[i], &consumers[i]),
               "Consumer registration");
    }

    uint64_t produced = 0;
    uint64_t consumed[3] = {0, 0, 0};

    while (produced < NUM_ENTRIES) {
        /* Produce */
        ringCursorIdx wcursor;
        while (!ringPublisherEntryGetNext(r, &wcursor)) {
            /* Must consume to make room */
            for (int i = 0; i < 3; i++) {
                ringCursorIdx readCursor = cursors[i];
                if (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
                    for (ringCursorIdx n = cursors[i]; n <= readCursor; n++) {
                        consumed[i]++;
                    }
                    cursors[i] = readCursor + 1;
                    ringConsumerBarrierReleaseEntry(r, consumers[i],
                                                    readCursor + 1);
                }
            }
        }

        ringEntryContainer *entry = ringEntryWrite(r, wcursor);
        entry->content.value = produced;
        ringPublisherEntryCommit(r, wcursor, 0);
        produced++;

        /* Consumers 0 and 1 consume eagerly, consumer 2 is starved */
        for (int i = 0; i < 2; i++) {
            ringCursorIdx readCursor = cursors[i];
            if (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
                for (ringCursorIdx n = cursors[i]; n <= readCursor; n++) {
                    consumed[i]++;
                }
                cursors[i] = readCursor + 1;
                ringConsumerBarrierReleaseEntry(r, consumers[i],
                                                readCursor + 1);
            }
        }
    }

    /* Let starved consumer catch up */
    while (consumed[2] < produced) {
        ringCursorIdx readCursor = cursors[2];
        if (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
            for (ringCursorIdx n = cursors[2]; n <= readCursor; n++) {
                consumed[2]++;
            }
            cursors[2] = readCursor + 1;
            ringConsumerBarrierReleaseEntry(r, consumers[2], readCursor + 1);
        }
    }

    for (int i = 0; i < 3; i++) {
        VERIFY_EQ(consumed[i], (uint64_t)NUM_ENTRIES,
                  "Consumer consumed all entries");
        ringConsumerUnregister(r, consumers[i]);
    }

    ringFree(r);
}
TEST_END()

TEST_BEGIN(adversarial_rapid_register_unregister) {
    const int RING_SIZE = 64;
    const int NUM_CYCLES = 1000;

    ring *r = ringNew(4, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    uint64_t produced = 0;

    for (int cycle = 0; cycle < NUM_CYCLES; cycle++) {
        /* Register */
        ringCursorIdx cursor;
        ringConsumerIdx consumer;
        bool registered = ringConsumerRegister(r, &cursor, &consumer);

        /* Write some entries */
        for (int i = 0; i < 5; i++) {
            ringCursorIdx wcursor;
            if (ringPublisherEntryGetNext(r, &wcursor)) {
                ringEntryContainer *entry = ringEntryWrite(r, wcursor);
                entry->content.value = produced++;
                ringPublisherEntryCommit(r, wcursor, 0);
            }
        }

        /* Consume if registered */
        if (registered) {
            ringCursorIdx readCursor = cursor;
            if (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
                ringConsumerBarrierReleaseEntry(r, consumer, readCursor + 1);
            }
            ringConsumerUnregister(r, consumer);
        }
    }

    VERIFY(produced > 0, "Entries produced through register/unregister cycles");

    ringFree(r);
}
TEST_END()

TEST_BEGIN(adversarial_all_slots_full) {
    const int RING_SIZE = 8;

    ring *r = ringNew(1, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    VERIFY(ringConsumerRegister(r, &cursor, &consumer),
           "Consumer registration");

    /* Fill ring completely */
    int written = 0;
    while (written < RING_SIZE) {
        ringCursorIdx wcursor;
        if (ringPublisherEntryGetNext(r, &wcursor)) {
            ringEntryContainer *entry = ringEntryWrite(r, wcursor);
            entry->content.value = written;
            ringPublisherEntryCommit(r, wcursor, 0);
            written++;
        } else {
            break;
        }
    }

    VERIFY_EQ(written, RING_SIZE, "Filled ring to capacity");
    VERIFY(!ringHasFreeEntries(r), "Ring reports full");

    /* Verify can't write more */
    ringCursorIdx wcursor;
    VERIFY(!ringPublisherEntryGetNext(r, &wcursor), "Cannot write when full");

    /* Consume one */
    ringCursorIdx readCursor = cursor;
    VERIFY(ringConsumerBarrierGetNext(r, &readCursor, 0),
           "Can read from full ring");
    cursor++;
    ringConsumerBarrierReleaseEntry(r, consumer, cursor);

    /* Now can write one more */
    VERIFY(ringHasFreeEntries(r), "Ring has space after consume");
    VERIFY(ringPublisherEntryGetNext(r, &wcursor),
           "Can write after freeing slot");

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}
TEST_END()

TEST_BEGIN(adversarial_memory_pressure) {
    /* Create and destroy many rings to test memory handling */
    const int NUM_RINGS = 100;
    const int OPERATIONS_PER_RING = 1000;

    rng_t rng;
    rng_init(&rng, 0x4E40E1);

    for (int i = 0; i < NUM_RINGS; i++) {
        size_t size = 1 << rng_range(&rng, 2, 10); /* 4 to 1024 */

        ring *r = ringNew(4, 2, size);
        VERIFY(r != NULL, "Ring creation under memory pressure");

        ringCursorIdx cursor;
        ringConsumerIdx consumer;

        if (ringConsumerRegister(r, &cursor, &consumer)) {
            for (int op = 0; op < OPERATIONS_PER_RING; op++) {
                ringCursorIdx wcursor;
                if (ringPublisherEntryGetNext(r, &wcursor)) {
                    ringEntryContainer *entry = ringEntryWrite(r, wcursor);
                    entry->content.value = op;
                    ringPublisherEntryCommit(r, wcursor, 0);
                }

                ringCursorIdx readCursor = cursor;
                if (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
                    cursor = readCursor + 1;
                    ringConsumerBarrierReleaseEntry(r, consumer, cursor);
                }
            }

            ringConsumerUnregister(r, consumer);
        }

        ringFree(r);
    }
}
TEST_END()

/* ====================================================================
 * CHAOS TESTS
 * ====================================================================
 */

static void *chaos_agent_thread(void *arg) {
    thread_context_t *ctx = (thread_context_t *)arg;

    while (*ctx->running) {
        int action = rng_range(&ctx->rng, 0, 100);

        if (action < 30) {
            /* Yield to cause scheduling disruption */
            sched_yield();
        } else if (action < 50) {
            /* Random sleep */
            usleep(rng_range(&ctx->rng, 1, 1000));
        } else if (action < 70) {
            /* Register/unregister consumer */
            ringCursorIdx cursor;
            ringConsumerIdx consumer;
            if (ringConsumerRegister(ctx->r, &cursor, &consumer)) {
                usleep(rng_range(&ctx->rng, 0, 100));
                ringConsumerUnregister(ctx->r, consumer);
            }
        } else {
            /* Query ring state */
            (void)ringEntriesAvailableCount(ctx->r);
            (void)ringHasFreeEntries(ctx->r);
            (void)ringEntirelyConsumed(ctx->r);
        }
    }

    return NULL;
}

TEST_BEGIN(chaos_concurrent_chaos) {
    const int RING_SIZE = 128;
    const int DURATION_MS = 3000;
    const int NUM_PRODUCERS = 2;
    const int NUM_CONSUMERS = 2;
    const int NUM_CHAOS_AGENTS = 2;

    ring *r = ringNew(NUM_CONSUMERS + NUM_CHAOS_AGENTS, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation failed");

    volatile bool running = true;
    invariant_tracker_t tracker;
    invariant_tracker_init(&tracker);

    pthread_t producers[NUM_PRODUCERS];
    pthread_t consumers[NUM_CONSUMERS];
    pthread_t chaos_agents[NUM_CHAOS_AGENTS];
    thread_context_t pctx[NUM_PRODUCERS];
    thread_context_t cctx[NUM_CONSUMERS];
    thread_context_t chaos_ctx[NUM_CHAOS_AGENTS];

    /* Start chaos agents first */
    for (int i = 0; i < NUM_CHAOS_AGENTS; i++) {
        chaos_ctx[i] = (thread_context_t){.r = r,
                                          .id = i,
                                          .role = ROLE_CHAOS_AGENT,
                                          .running = &running,
                                          .tracker = &tracker};
        rng_init(&chaos_ctx[i].rng, 0xC4A05 + i);
        pthread_create(&chaos_agents[i], NULL, chaos_agent_thread,
                       &chaos_ctx[i]);
    }

    /* Start consumers */
    for (int i = 0; i < NUM_CONSUMERS; i++) {
        cctx[i] = (thread_context_t){.r = r,
                                     .id = i,
                                     .role = ROLE_CONSUMER,
                                     .running = &running,
                                     .tracker = &tracker,
                                     .barrier_id = 0,
                                     .min_delay_ns = 0,
                                     .max_delay_ns = 100};
        rng_init(&cctx[i].rng, 0xC0005 + i);
        pthread_create(&consumers[i], NULL, consumer_thread, &cctx[i]);
    }

    usleep(1000);

    /* Start producers */
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pctx[i] = (thread_context_t){.r = r,
                                     .id = i,
                                     .role = ROLE_PRODUCER,
                                     .running = &running,
                                     .tracker = &tracker,
                                     .operations = 0,
                                     .use_multi_producer = true,
                                     .barrier_id = 0,
                                     .min_delay_ns = 0,
                                     .max_delay_ns = 100};
        rng_init(&pctx[i].rng, 0xBE0D + i);
        pthread_create(&producers[i], NULL, producer_thread, &pctx[i]);
    }

    usleep(DURATION_MS * 1000);
    running = false;

    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pthread_join(producers[i], NULL);
    }
    for (int i = 0; i < NUM_CONSUMERS; i++) {
        pthread_join(consumers[i], NULL);
    }
    for (int i = 0; i < NUM_CHAOS_AGENTS; i++) {
        pthread_join(chaos_agents[i], NULL);
    }

    VERIFY_EQ(atomic_load(&tracker.checksum_failures), 0,
              "No checksum failures under chaos");
    VERIFY(!atomic_load(&tracker.invariant_violation),
           "No invariant violations under chaos");

    uint64_t total_produced = 0;
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        total_produced += pctx[i].produced;
    }
    VERIFY(total_produced > 0, "Entries produced under chaos");

    LOG("    Processed %" PRIu64 " entries under chaos conditions\n",
        total_produced);

    ringFree(r);
}
TEST_END()

/* ====================================================================
 * BOUNDARY TESTS
 * ====================================================================
 */

TEST_BEGIN(boundary_minimum_ring_size) {
    ring *r = ringNew(1, 1, 4); /* Minimum practical size */
    VERIFY(r != NULL, "Minimum ring creation");

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    VERIFY(ringConsumerRegister(r, &cursor, &consumer),
           "Consumer registration");

    /* Verify can use all 4 slots */
    for (int cycle = 0; cycle < 100; cycle++) {
        for (int i = 0; i < 4; i++) {
            ringCursorIdx wcursor;
            VERIFY(ringPublisherEntryGetNext(r, &wcursor),
                   "Can write to minimum ring");
            ringEntryContainer *entry = ringEntryWrite(r, wcursor);
            entry->content.value = i;
            ringPublisherEntryCommit(r, wcursor, 0);
        }

        VERIFY(!ringHasFreeEntries(r), "Minimum ring full after 4 writes");

        ringCursorIdx readCursor = cursor;
        VERIFY(ringConsumerBarrierGetNext(r, &readCursor, 0),
               "Can read from minimum ring");
        cursor = readCursor + 1;
        ringConsumerBarrierReleaseEntry(r, consumer, cursor);
    }

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}
TEST_END()

TEST_BEGIN(boundary_maximum_consumers) {
    const int MAX_CONSUMERS = 64;

    ring *r = ringNew(MAX_CONSUMERS, 1, 256);
    VERIFY(r != NULL, "Max consumer ring creation");

    ringCursorIdx cursors[MAX_CONSUMERS];
    ringConsumerIdx consumers[MAX_CONSUMERS];
    int registered = 0;

    /* Register all consumers */
    for (int i = 0; i < MAX_CONSUMERS; i++) {
        if (ringConsumerRegister(r, &cursors[i], &consumers[i])) {
            registered++;
        }
    }

    VERIFY_EQ(registered, MAX_CONSUMERS, "All consumers registered");

    /* One more should fail */
    ringCursorIdx extra_cursor;
    ringConsumerIdx extra_consumer;
    VERIFY(!ringConsumerRegister(r, &extra_cursor, &extra_consumer),
           "Extra consumer rejected");

    /* Write and verify all consumers see entries */
    for (int i = 0; i < 50; i++) {
        ringCursorIdx wcursor;
        while (!ringPublisherEntryGetNext(r, &wcursor)) {
            /* Must consume to make room */
            for (int c = 0; c < MAX_CONSUMERS; c++) {
                ringCursorIdx readCursor = cursors[c];
                if (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
                    cursors[c] = readCursor + 1;
                    ringConsumerBarrierReleaseEntry(r, consumers[c],
                                                    cursors[c]);
                }
            }
        }

        ringEntryContainer *entry = ringEntryWrite(r, wcursor);
        entry->content.value = i;
        ringPublisherEntryCommit(r, wcursor, 0);
    }

    /* Let all consumers catch up */
    for (int c = 0; c < MAX_CONSUMERS; c++) {
        ringCursorIdx readCursor = cursors[c];
        while (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
            cursors[c] = readCursor + 1;
            ringConsumerBarrierReleaseEntry(r, consumers[c], cursors[c]);
            readCursor = cursors[c];
        }
        ringConsumerUnregister(r, consumers[c]);
    }

    ringFree(r);
}
TEST_END()

TEST_BEGIN(boundary_large_ring_exhaustion) {
    /* Test with a large ring to verify no issues at scale */
    const size_t LARGE_SIZE = 65536; /* 64K entries */

    ring *r = ringNew(1, 1, LARGE_SIZE);
    VERIFY(r != NULL, "Large ring creation");

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    VERIFY(ringConsumerRegister(r, &cursor, &consumer),
           "Consumer registration");

    /* Fill the entire ring */
    uint64_t written = 0;
    ringCursorIdx wcursor;
    while (ringPublisherEntryGetNext(r, &wcursor)) {
        ringEntryContainer *entry = ringEntryWrite(r, wcursor);
        entry->content.value = written;
        entry->content.sequence = written;
        entry->content.producer_id = 0;
        entry->content.checksum = compute_checksum(written, written, 0);
        ringPublisherEntryCommit(r, wcursor, 0);
        written++;
    }

    VERIFY_EQ(written, LARGE_SIZE, "Filled large ring");
    VERIFY(!ringHasFreeEntries(r), "Large ring reports full");

    /* Read and verify all */
    uint64_t read = 0;
    ringCursorIdx readCursor = cursor;
    while (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
        for (ringCursorIdx n = cursor; n <= readCursor; n++) {
            const ringEntryContainer *entry = ringEntryRead(r, n);
            VERIFY(verify_checksum(&entry->content),
                   "Large ring entry checksum");
            read++;
        }
        cursor = readCursor + 1;
        ringConsumerBarrierReleaseEntry(r, consumer, cursor);
        readCursor = cursor;
    }

    VERIFY_EQ(read, LARGE_SIZE, "Read all from large ring");
    VERIFY(ringFullyProcessed(r), "Large ring fully processed");

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}
TEST_END()

/* ====================================================================
 * PERFORMANCE REGRESSION TESTS
 * ====================================================================
 */

TEST_BEGIN(perf_baseline_throughput) {
    const int RING_SIZE = 1024;
    const int NUM_ENTRIES = 1000000;

    ring *r = ringNew(1, 1, RING_SIZE);
    VERIFY(r != NULL, "Ring creation");

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    VERIFY(ringConsumerRegister(r, &cursor, &consumer),
           "Consumer registration");

    uint64_t start = get_time_us();

    uint64_t produced = 0;
    uint64_t consumed = 0;

    while (produced < NUM_ENTRIES || consumed < produced) {
        /* Produce batch */
        for (int i = 0; i < 100 && produced < NUM_ENTRIES; i++) {
            ringCursorIdx wcursor;
            if (ringPublisherEntryGetNext(r, &wcursor)) {
                ringEntryContainer *entry = ringEntryWrite(r, wcursor);
                entry->content.value = produced;
                ringPublisherEntryCommit(r, wcursor, 0);
                produced++;
            }
        }

        /* Consume batch */
        ringCursorIdx readCursor = cursor;
        if (ringConsumerBarrierGetNext(r, &readCursor, 0)) {
            consumed += (readCursor - cursor + 1);
            cursor = readCursor + 1;
            ringConsumerBarrierReleaseEntry(r, consumer, cursor);
        }
    }

    uint64_t duration_us = get_time_us() - start;
    double throughput = (double)NUM_ENTRIES / duration_us * 1000000.0;

    LOG("    Baseline throughput: %.2f M ops/sec\n", throughput / 1000000.0);

    /* Verify minimum expected throughput (10M ops/sec is conservative)
     */
    VERIFY(throughput > 10000000.0, "Throughput above minimum threshold");

    ringConsumerUnregister(r, consumer);
    ringFree(r);
}
TEST_END()

/* ====================================================================
 * MAIN TEST RUNNER
 * ====================================================================
 */

int main(int argc, char *argv[]) {
    /* Parse arguments */
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-v") == 0 || strcmp(argv[i], "--verbose") == 0) {
            g_test_state.verbose = true;
        } else if (strcmp(argv[i], "-l") == 0 ||
                   strcmp(argv[i], "--log") == 0) {
            if (i + 1 < argc) {
                g_test_state.log_file = fopen(argv[++i], "w");
            }
        }
    }

    printf("=======================================================\n");
    printf("Ring Buffer Comprehensive Stress & Fuzz Test Suite\n");
    printf("=======================================================\n\n");

    printf("STRESS TESTS:\n");
    printf("-------------\n");
    RUN_TEST(stress_high_throughput);
    RUN_TEST(stress_long_running);
    RUN_TEST(stress_small_ring_high_contention);
    RUN_TEST(stress_burst_traffic);

    printf("\nFUZZ TESTS:\n");
    printf("-----------\n");
    RUN_TEST(fuzz_random_operations);
    RUN_TEST(fuzz_random_ring_sizes);
    RUN_TEST(fuzz_random_timing);

    printf("\nADVERSARIAL TESTS:\n");
    printf("------------------\n");
    RUN_TEST(adversarial_slow_consumer);
    RUN_TEST(adversarial_consumer_starvation);
    RUN_TEST(adversarial_rapid_register_unregister);
    RUN_TEST(adversarial_all_slots_full);
    RUN_TEST(adversarial_memory_pressure);

    printf("\nCHAOS TESTS:\n");
    printf("------------\n");
    RUN_TEST(chaos_concurrent_chaos);

    printf("\nBOUNDARY TESTS:\n");
    printf("---------------\n");
    RUN_TEST(boundary_minimum_ring_size);
    RUN_TEST(boundary_maximum_consumers);
    RUN_TEST(boundary_large_ring_exhaustion);

    printf("\nPERFORMANCE TESTS:\n");
    printf("------------------\n");
    RUN_TEST(perf_baseline_throughput);

    printf("\n=======================================================\n");
    printf("RESULTS: %d/%d tests passed, %d failed\n",
           g_test_state.tests_passed, g_test_state.tests_run,
           g_test_state.tests_failed);
    printf("Total assertions checked: %d\n", g_test_state.assertions_checked);
    printf("=======================================================\n");

    if (g_test_state.log_file) {
        fclose(g_test_state.log_file);
    }

    return g_test_state.tests_failed > 0 ? 1 : 0;
}
