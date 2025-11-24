/*
 * Ring Buffer Comprehensive Performance Report Generator
 * =======================================================
 *
 * Generates detailed performance metrics including:
 * - Throughput (operations/second)
 * - Latency (time per operation)
 * - Memory efficiency
 * - Scalability across configurations
 * - Contention analysis
 */

#include <inttypes.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>

/* Test entry structure */
typedef struct ringEntry {
    uint64_t value;
    uint64_t sequence;
    uint64_t timestamp;
    uint64_t padding[5]; /* Pad to cache line */
} ringEntry;

#define RING_CONTENT_TYPE ringEntry
#define RING_API static
#include "ringComplete.h"

#include <math.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

/* ====================================================================
 * Timing Utilities
 * ==================================================================== */

static uint64_t get_time_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static uint64_t get_time_us(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (uint64_t)tv.tv_sec * 1000000ULL + (uint64_t)tv.tv_usec;
}

/* ====================================================================
 * Statistics Utilities
 * ==================================================================== */

typedef struct {
    double min;
    double max;
    double sum;
    double sum_sq;
    uint64_t count;
} stats_t;

static void stats_init(stats_t *s) {
    s->min = 1e18;
    s->max = 0;
    s->sum = 0;
    s->sum_sq = 0;
    s->count = 0;
}

static void stats_add(stats_t *s, double v) {
    if (v < s->min) {
        s->min = v;
    }
    if (v > s->max) {
        s->max = v;
    }
    s->sum += v;
    s->sum_sq += v * v;
    s->count++;
}

static double stats_mean(const stats_t *s) {
    return s->count > 0 ? s->sum / (double)s->count : 0;
}

static double stats_stddev(const stats_t *s) {
    if (s->count < 2) {
        return 0;
    }
    double mean = stats_mean(s);
    double variance = (s->sum_sq / (double)s->count) - (mean * mean);
    return variance > 0 ? sqrt(variance) : 0;
}

/* ====================================================================
 * Performance Test Infrastructure
 * ==================================================================== */

typedef struct {
    ring *r;
    volatile bool *running;
    uint64_t operations;
    uint64_t total_latency_ns;
    uint64_t min_latency_ns;
    uint64_t max_latency_ns;
    int id;
    bool use_multi;
} perf_thread_ctx_t;

static void *producer_perf_thread(void *arg) {
    perf_thread_ctx_t *ctx = (perf_thread_ctx_t *)arg;
    uint64_t ops = 0;
    uint64_t total_lat = 0;
    uint64_t min_lat = UINT64_MAX;
    uint64_t max_lat = 0;

    while (*ctx->running) {
        uint64_t start = get_time_ns();
        ringCursorIdx cursor;
        bool got;

        if (ctx->use_multi) {
            got = ringPublisherMultiEntryGetNext(ctx->r, &cursor);
        } else {
            got = ringPublisherEntryGetNext(ctx->r, &cursor);
        }

        if (got) {
            ringEntryContainer *entry = ringEntryWrite(ctx->r, cursor);
            entry->content.value = ops;
            entry->content.sequence = (uint64_t)ctx->id;
            entry->content.timestamp = start;

            if (ctx->use_multi) {
                ringPublisherMultiEntryCommit(ctx->r, cursor, 0);
            } else {
                ringPublisherEntryCommit(ctx->r, cursor, 0);
            }

            uint64_t lat = get_time_ns() - start;
            total_lat += lat;
            if (lat < min_lat) {
                min_lat = lat;
            }
            if (lat > max_lat) {
                max_lat = lat;
            }
            ops++;
        }
    }

    ctx->operations = ops;
    ctx->total_latency_ns = total_lat;
    ctx->min_latency_ns = min_lat;
    ctx->max_latency_ns = max_lat;
    return NULL;
}

static void *consumer_perf_thread(void *arg) {
    perf_thread_ctx_t *ctx = (perf_thread_ctx_t *)arg;
    uint64_t ops = 0;
    uint64_t total_lat = 0;
    uint64_t min_lat = UINT64_MAX;
    uint64_t max_lat = 0;

    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    if (!ringConsumerRegister(ctx->r, &cursor, &consumer)) {
        return NULL;
    }

    while (*ctx->running || !ringEntirelyConsumed(ctx->r)) {
        uint64_t start = get_time_ns();
        ringCursorIdx readCursor = cursor;

        if (ringConsumerBarrierGetNext(ctx->r, &readCursor, 0)) {
            for (ringCursorIdx n = cursor; n <= readCursor; n++) {
                const ringEntryContainer *entry = ringEntryRead(ctx->r, n);
                (void)entry; /* Consume entry */
                ops++;
            }
            uint64_t lat = get_time_ns() - start;
            total_lat += lat;
            if (lat < min_lat) {
                min_lat = lat;
            }
            if (lat > max_lat) {
                max_lat = lat;
            }

            cursor = readCursor + 1;
            ringConsumerBarrierReleaseEntry(ctx->r, consumer, cursor);
        } else {
            struct timespec ts = {0, 100};
            nanosleep(&ts, NULL);
        }
    }

    /* Drain remaining */
    for (int drain = 0; drain < 100; drain++) {
        ringCursorIdx readCursor = cursor;
        if (ringConsumerBarrierGetNext(ctx->r, &readCursor, 0)) {
            for (ringCursorIdx n = cursor; n <= readCursor; n++) {
                ops++;
            }
            cursor = readCursor + 1;
            ringConsumerBarrierReleaseEntry(ctx->r, consumer, cursor);
            drain = 0;
        } else {
            struct timespec ts = {0, 1000};
            nanosleep(&ts, NULL);
        }
    }

    ringConsumerUnregister(ctx->r, consumer);
    ctx->operations = ops;
    ctx->total_latency_ns = total_lat;
    ctx->min_latency_ns = min_lat;
    ctx->max_latency_ns = max_lat;
    return NULL;
}

/* ====================================================================
 * Performance Test Configurations
 * ==================================================================== */

typedef struct {
    const char *name;
    int ring_size;
    int num_producers;
    int num_consumers;
    int duration_ms;
    bool multi_producer;
} perf_config_t;

typedef struct {
    double throughput_ops_per_sec;
    double avg_latency_ns;
    double min_latency_ns;
    double max_latency_ns;
    double stddev_latency_ns;
    uint64_t total_operations;
    size_t memory_bytes;
} perf_result_t;

static perf_result_t run_perf_test(const perf_config_t *config) {
    perf_result_t result = {0};

    ring *r =
        ringNew((size_t)config->num_consumers, 1, (size_t)config->ring_size);
    if (!r) {
        fprintf(stderr, "Failed to create ring\n");
        return result;
    }

    result.memory_bytes = ringBytes(r);
    volatile bool running = true;

    /* Create thread contexts */
    perf_thread_ctx_t *producers =
        calloc((size_t)config->num_producers, sizeof(perf_thread_ctx_t));
    perf_thread_ctx_t *consumers =
        calloc((size_t)config->num_consumers, sizeof(perf_thread_ctx_t));
    pthread_t *prod_threads =
        calloc((size_t)config->num_producers, sizeof(pthread_t));
    pthread_t *cons_threads =
        calloc((size_t)config->num_consumers, sizeof(pthread_t));

    /* Initialize contexts */
    for (int i = 0; i < config->num_producers; i++) {
        producers[i].r = r;
        producers[i].running = &running;
        producers[i].id = i;
        producers[i].use_multi = config->multi_producer;
    }
    for (int i = 0; i < config->num_consumers; i++) {
        consumers[i].r = r;
        consumers[i].running = &running;
        consumers[i].id = i;
    }

    /* Start consumers first */
    for (int i = 0; i < config->num_consumers; i++) {
        pthread_create(&cons_threads[i], NULL, consumer_perf_thread,
                       &consumers[i]);
    }
    usleep(1000); /* Let consumers register */

    /* Start producers */
    uint64_t start_time = get_time_us();
    for (int i = 0; i < config->num_producers; i++) {
        pthread_create(&prod_threads[i], NULL, producer_perf_thread,
                       &producers[i]);
    }

    /* Run for specified duration */
    usleep((unsigned int)config->duration_ms * 1000);
    running = false;

    /* Wait for threads */
    for (int i = 0; i < config->num_producers; i++) {
        pthread_join(prod_threads[i], NULL);
    }
    usleep(10000); /* Give consumers time to drain */
    for (int i = 0; i < config->num_consumers; i++) {
        pthread_join(cons_threads[i], NULL);
    }
    uint64_t elapsed_us = get_time_us() - start_time;

    /* Collect results */
    stats_t latency_stats;
    stats_init(&latency_stats);

    uint64_t total_ops = 0;
    uint64_t total_lat = 0;
    uint64_t min_lat = UINT64_MAX;
    uint64_t max_lat = 0;

    for (int i = 0; i < config->num_producers; i++) {
        total_ops += producers[i].operations;
        total_lat += producers[i].total_latency_ns;
        if (producers[i].min_latency_ns < min_lat) {
            min_lat = producers[i].min_latency_ns;
        }
        if (producers[i].max_latency_ns > max_lat) {
            max_lat = producers[i].max_latency_ns;
        }
        if (producers[i].operations > 0) {
            stats_add(&latency_stats, (double)producers[i].total_latency_ns /
                                          (double)producers[i].operations);
        }
    }

    result.total_operations = total_ops;
    result.throughput_ops_per_sec =
        (double)total_ops / ((double)elapsed_us / 1000000.0);
    result.avg_latency_ns =
        total_ops > 0 ? (double)total_lat / (double)total_ops : 0;
    result.min_latency_ns = (double)min_lat;
    result.max_latency_ns = (double)max_lat;
    result.stddev_latency_ns = stats_stddev(&latency_stats);

    /* Cleanup */
    free(producers);
    free(consumers);
    free(prod_threads);
    free(cons_threads);
    ringFree(r);

    return result;
}

/* ====================================================================
 * Report Generation
 * ==================================================================== */

static void print_separator(void) {
    printf("-------------------------------------------------------------------"
           "-------------\n");
}

static void print_header(const char *title) {
    printf("\n");
    print_separator();
    printf("  %s\n", title);
    print_separator();
}

static void run_and_report(const perf_config_t *config, int runs) {
    printf("\n  %-40s ", config->name);
    fflush(stdout);

    stats_t throughput_stats, latency_stats;
    stats_init(&throughput_stats);
    stats_init(&latency_stats);
    size_t memory = 0;

    for (int i = 0; i < runs; i++) {
        perf_result_t r = run_perf_test(config);
        stats_add(&throughput_stats, r.throughput_ops_per_sec);
        stats_add(&latency_stats, r.avg_latency_ns);
        memory = r.memory_bytes;
        printf(".");
        fflush(stdout);
    }

    printf("\n");
    printf("    Throughput:    %12.2f M ops/sec (stddev: %.2f%%)\n",
           stats_mean(&throughput_stats) / 1e6,
           100.0 * stats_stddev(&throughput_stats) /
               stats_mean(&throughput_stats));
    printf("    Latency avg:   %12.2f ns\n", stats_mean(&latency_stats));
    printf("    Latency range: %12.2f - %.2f ns\n", latency_stats.min,
           latency_stats.max);
    printf("    Memory:        %12zu bytes (%.2f KB)\n", memory,
           (double)memory / 1024.0);
}

int main(int argc, char *argv[]) {
    int runs = 3;
    int duration_ms = 1000;

    /* Parse arguments */
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-r") == 0 && i + 1 < argc) {
            runs = atoi(argv[++i]);
        } else if (strcmp(argv[i], "-d") == 0 && i + 1 < argc) {
            duration_ms = atoi(argv[++i]);
        } else if (strcmp(argv[i], "-h") == 0 ||
                   strcmp(argv[i], "--help") == 0) {
            printf("Usage: %s [-r runs] [-d duration_ms]\n", argv[0]);
            printf("  -r runs        Number of test runs to average (default: "
                   "3)\n");
            printf("  -d duration_ms Test duration in milliseconds (default: "
                   "1000)\n");
            return 0;
        }
    }

    printf("\n");
    printf("==================================================================="
           "=============\n");
    printf("                    RING BUFFER PERFORMANCE REPORT\n");
    printf("==================================================================="
           "=============\n");
    printf("  Configuration: %d runs, %d ms duration per run\n", runs,
           duration_ms);
    printf("  Platform: %s\n",
#if defined(__APPLE__)
           "macOS"
#elif defined(__linux__)
           "Linux"
#else
           "Unknown"
#endif
    );
    printf("  Architecture: %s\n",
#if defined(__aarch64__)
           "ARM64"
#elif defined(__x86_64__)
           "x86_64"
#else
           "Unknown"
#endif
    );

    /* Throughput Tests */
    print_header("THROUGHPUT TESTS");

    perf_config_t configs[] = {
        {"Single Producer, Single Consumer (small ring)", 64, 1, 1, duration_ms,
         false},
        {"Single Producer, Single Consumer (medium ring)", 1024, 1, 1,
         duration_ms, false},
        {"Single Producer, Single Consumer (large ring)", 8192, 1, 1,
         duration_ms, false},
        {"Single Producer, Single Consumer (larger ring)", 32768, 1, 1,
         duration_ms, false},
        {"Single Producer, Multi Consumer (2)", 16384, 1, 2, duration_ms, false},
        {"Single Producer, Multi Consumer (4)", 16384, 1, 4, duration_ms, false},
        {"Multi Producer (2), Single Consumer", 16384, 2, 1, duration_ms, true},
        {"Multi Producer (4), Single Consumer", 16384, 4, 1, duration_ms, true},
        {"Multi Producer (2), Multi Consumer (2)", 16384, 2, 2, duration_ms,
         true},
        {"Multi Producer (4), Multi Consumer (4)", 16384, 4, 4, duration_ms,
         true},
    };

    for (size_t i = 0; i < sizeof(configs) / sizeof(configs[0]); i++) {
        run_and_report(&configs[i], runs);
    }

    /* Scalability Tests */
    print_header("SCALABILITY TESTS (Ring Size Impact)");

    int ring_sizes[] = {16, 64, 256, 1024, 4096, 16384, 1 << 18, 1 << 20, 1 << 25};
    for (size_t i = 0; i < sizeof(ring_sizes) / sizeof(ring_sizes[0]); i++) {
        char name[64];
        snprintf(name, sizeof(name), "Ring size: %d entries", ring_sizes[i]);
        perf_config_t cfg = {name, ring_sizes[i], 1, 1, duration_ms, false};
        run_and_report(&cfg, runs);
    }

    /* Contention Tests */
    print_header("CONTENTION TESTS (Producer Scaling)");

    for (int producers = 1; producers <= 8; producers *= 2) {
        char name[64];
        snprintf(name, sizeof(name), "%d producer(s), 1 consumer", producers);
        perf_config_t cfg = {name, 1 << 20,        producers,
                             1,    duration_ms, producers > 1};
        run_and_report(&cfg, runs);
    }

    /* Memory Efficiency */
    print_header("MEMORY EFFICIENCY");

    printf("\n  Ring Size vs Memory Usage:\n");
    printf("  %-20s %15s %15s %15s\n", "Entries", "Memory (bytes)",
           "Bytes/Entry", "Overhead");
    print_separator();

    int sizes[] = {16, 64, 256, 1024, 4096, 16384, 32768, 65536, 1 << 20, 1 << 25};
    for (size_t i = 0; i < sizeof(sizes) / sizeof(sizes[0]); i++) {
        ring *r = ringNew(1, 1, (size_t)sizes[i]);
        if (r) {
            size_t bytes = ringBytes(r);
            double per_entry = (double)bytes / (double)sizes[i];
            double overhead = per_entry - (double)sizeof(ringEntry);
            printf("  %-20d %15zu %15.2f %15.2f\n", sizes[i], bytes, per_entry,
                   overhead);
            ringFree(r);
        }
    }

    /* Summary */
    print_header("SUMMARY");

    printf("\n  Best throughput configuration:\n");
    double best_throughput = 0;
    const char *best_name = "";
    for (size_t i = 0; i < sizeof(configs) / sizeof(configs[0]); i++) {
        perf_result_t r = run_perf_test(&configs[i]);
        if (r.throughput_ops_per_sec > best_throughput) {
            best_throughput = r.throughput_ops_per_sec;
            best_name = configs[i].name;
        }
    }
    printf("    %s: %.2f M ops/sec\n", best_name, best_throughput / 1e6);

    printf("\n================================================================="
           "===============\n");
    printf("                         END OF PERFORMANCE REPORT\n");
    printf("==================================================================="
           "=============\n\n");

    return 0;
}
