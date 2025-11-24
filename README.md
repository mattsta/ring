# Lock-Free Ring Buffer (Disruptor Pattern)

A high-performance, lock-free ring buffer implementation in C, inspired by the LMAX Disruptor pattern. Designed for ultra-low latency inter-thread communication in system services and high-throughput applications.

## Performance Characteristics

| Configuration                       | Throughput    | Latency |
| ----------------------------------- | ------------- | ------- |
| Single Producer, Single Consumer    | 12+ M ops/sec | ~40 ns  |
| Single Producer, Multi Consumer (4) | 10+ M ops/sec | ~65 ns  |
| Multi Producer (2), Single Consumer | 5+ M ops/sec  | ~330 ns |
| Full Integration (10 threads)       | 11+ M ops/sec | ~88 ns  |

## Table of Contents

- [Architecture](#architecture)
- [Key Concepts](#key-concepts)
- [API Reference](#api-reference)
- [Use Cases](#use-cases)
- [Performance Optimizations](#performance-optimizations)
- [Real-World Examples](#real-world-examples)
- [Building](#building)

---

## Architecture

### Overview

```
+---------------------------------------------------------------------+
|                         Ring Buffer                                  |
|  +-----+-----+-----+-----+-----+-----+-----+-----+                   |
|  |  0  |  1  |  2  |  3  |  4  |  5  |  6  |  7  |  (power of 2)     |
|  +-----+-----+-----+-----+-----+-----+-----+-----+                   |
|       ^                       ^           ^                          |
|       |                       |           |                          |
|  slowestConsumer         consumer      publisher                     |
|     cursor               cursor      writeCursor                     |
+---------------------------------------------------------------------+

Producer writes at 'publisherWriteCursor', advances cursor
Consumers read up to 'consumerBarrier[N]', advance their cursors
Ring wraps around using bitwise AND (cursor & (size-1))
```

### Memory Layout

Each component is **cache-line aligned** (64 bytes) to prevent false sharing:

```c
struct ring {
    ringMetadata meta;                    // Read-only after creation
    ringPositionIdx publisherWriteCursor; // Written by publisher only
    ringPositionIdxAtomic slowestCursor;  // Tracks slowest consumer
    ringPositionIdxAtomic *barriers;      // Publisher -> Consumer signals
    ringPositionIdxAtomic *consumerCursors; // Consumer -> Publisher signals
    ringEntryContainer *entries;          // The actual data slots
};
```

### Data Flow

```
+----------+    +----------+    +----------+    +----------+
| Producer |--->|  Ring    |--->| Consumer |--->| Consumer |
|          |    | Barrier 0|    | (Stage 1)|    | (Stage 2)|
+----------+    +----------+    +----------+    +----------+
                     |               |               |
                     |          Barrier 1        Barrier N
                     |               |               |
                     +---------------+---------------+
```

---

## Key Concepts

### 1. Barriers (Multi-Stage Processing)

Barriers enable **pipeline processing** where entries pass through multiple stages:

```c
// Stage 0: Raw data arrives
ringPublisherEntryCommit(r, cursor, 0);  // Commit to barrier 0

// Stage 1: First consumer processes, commits to barrier 1
ringConsumerBarrierGetNext(r, &cursor, 0);  // Read from barrier 0
// ... process ...
ringPublisherEntryCommit(r, cursor, 1);     // Commit to barrier 1

// Stage 2: Second consumer reads from barrier 1
ringConsumerBarrierGetNext(r, &cursor, 1);  // Read from barrier 1
```

### 2. Consumer Cursors

Each consumer maintains its own cursor position. The **slowest consumer** determines when entries can be recycled:

```c
// Consumer registration gives you a unique cursor
ringCursorIdx cursor;
ringConsumerIdx consumerId;
ringConsumerRegister(r, &cursor, &consumerId);

// After processing, release entries
ringConsumerBarrierReleaseEntry(r, consumerId, processedCursor);
```

### 3. Single vs Multi Publisher

| Mode             | Use Case               | Performance               |
| ---------------- | ---------------------- | ------------------------- |
| Single Publisher | One thread writes      | Fastest (no contention)   |
| Multi Publisher  | Multiple threads write | Uses CAS loop, ~2x slower |

```c
// Single publisher (default)
ringPublisherEntryGetNext(r, &cursor);
ringPublisherEntryCommit(r, cursor, barrier);

// Multi publisher (thread-safe)
ringPublisherMultiEntryGetNext(r, &cursor);
ringPublisherMultiEntryCommit(r, cursor, barrier);
```

---

## API Reference

### Ring Lifecycle

```c
// Create ring: maxConsumers, maxBarriers, maxEntries (must be power of 2)
ring *r = ringNew(4, 2, 65536);

// Get memory usage
size_t bytes = ringBytes(r);

// Reset ring to initial state
ringReset(r);

// Free ring
ringFree(r);
```

### Producer API

```c
ringCursorIdx cursor;

// Get next write slot (returns false if full)
while (!ringPublisherEntryGetNext(r, &cursor)) {
    // Ring full - wait or do other work
}

// Write data to slot
ringEntryContainer *entry = ringEntryWrite(r, cursor);
entry->content = myData;

// Make entry visible to consumers
ringPublisherEntryCommit(r, cursor, barrierIdx);
```

### Consumer API

```c
ringCursorIdx cursor;
ringConsumerIdx consumerId;

// Register as consumer
ringConsumerRegister(r, &cursor, &consumerId);

// Get available entries
ringCursorIdx upperLimit = cursor;
while (!ringConsumerBarrierGetNext(r, &upperLimit, barrierIdx)) {
    // No entries available - wait
}

// Process entries from cursor to upperLimit
for (ringCursorIdx i = cursor; i <= upperLimit; i++) {
    const ringEntryContainer *entry = ringEntryRead(r, i);
    process(entry->content);
}

// Release processed entries
ringConsumerBarrierReleaseEntry(r, consumerId, upperLimit);
cursor = upperLimit + 1;

// Unregister when done
ringConsumerUnregister(r, consumerId);
```

### Status Functions

```c
bool canWrite = ringHasFreeEntries(r);       // Has free slots?
size_t available = ringEntriesAvailableCount(r); // Count of free slots
bool empty = ringFullyProcessed(r);          // All entries consumed?
bool consumed = ringEntirelyConsumed(r);     // All consumers caught up?
```

---

## Use Cases

### 1. High-Frequency Trading / Financial Systems

Ultra-low latency order processing with sub-microsecond message passing.

### 2. Network Packet Processing

Zero-copy packet handling for network appliances, firewalls, load balancers.

### 3. Logging and Telemetry

Async logging without blocking main threads. Metrics aggregation from multiple sources.

### 4. Audio/Video Processing

Real-time media pipelines: Capture -> Decode -> Process -> Encode -> Output

### 5. Database Write-Ahead Logging

Durable transaction logging with minimal latency impact on transactions.

### 6. Event Sourcing / CQRS

Domain event pipelines: Validation -> Persistence -> Projection updates

---

## Performance Optimizations

### 1. Cache Line Alignment

Every cursor and entry is aligned to 64-byte cache lines to prevent false sharing:

```c
#define RING_CONFLICT_FREE __attribute__((aligned(CACHELINE_SIZE)))
```

### 2. Lock-Free Atomics

Uses GCC built-in atomics with minimal memory ordering:

```c
// Relaxed for reads that don't need ordering
#define aload_relax(p) __atomic_load_n(p, __ATOMIC_RELAXED)

// Acquire/Release for synchronization points
#define aload_acq(p) __atomic_load_n(p, __ATOMIC_ACQUIRE)
#define astore_release(p, v) __atomic_store_n(p, v, __ATOMIC_RELEASE)
```

### 3. Power-of-Two Sizing

Ring size must be power of 2 for fast modulo via bitwise AND:

```c
// Fast: cursor & (entryCount - 1)
// Instead of slow: cursor % entryCount
#define RING_OFFSET(r, pos) ((pos) & (r)->meta.entryCountMaxPosition)
```

### 4. Branch Prediction Hints

```c
#define ringLikely(x)   __builtin_expect(!!(x), 1)
#define ringUnlikely(x) __builtin_expect(!!(x), 0)
```

### 5. Memory-Mapped Allocation

Uses mmap for page-aligned allocations with better TLB behavior.

### 6. Single Publisher Fast Path

No atomics needed when only one thread writes.

---

## Real-World Examples

### Example 1: HTTP Request Pipeline

```c
typedef struct {
    int clientFd;
    char *requestData;
    size_t requestLen;
    uint64_t arrivalTime;
} HttpRequest;

#define RING_CONTENT_TYPE HttpRequest
#include "ringComplete.h"

// Accept thread -> Parser thread -> Worker pool -> Response writer
ring *acceptRing = ringNew(2, 1, 8192);

void *acceptThread(void *arg) {
    ringCursorIdx cursor;
    while (running) {
        int fd = accept(serverFd, NULL, NULL);
        while (!ringPublisherEntryGetNext(acceptRing, &cursor)) {
            usleep(100);  // Backpressure
        }
        ringEntryWrite(acceptRing, cursor)->content.clientFd = fd;
        ringPublisherEntryCommit(acceptRing, cursor, 0);
    }
    return NULL;
}
```

### Example 2: Multi-Producer Metrics Collection

```c
typedef struct {
    uint64_t timestamp;
    uint32_t metricId;
    double value;
} MetricSample;

#define RING_CONTENT_TYPE MetricSample
#include "ringComplete.h"

ring *metricsRing = ringNew(1, 1, 65536);

// Called from ANY thread - lock-free!
void recordMetric(uint32_t id, double value) {
    ringCursorIdx cursor;
    if (!ringPublisherMultiEntryGetNext(metricsRing, &cursor)) {
        return;  // Drop if full
    }
    MetricSample *s = &ringEntryWrite(metricsRing, cursor)->content;
    s->timestamp = getTimestamp();
    s->metricId = id;
    s->value = value;
    ringPublisherMultiEntryCommit(metricsRing, cursor, 0);
}
```

### Example 3: Database WAL Pipeline

```c
typedef struct {
    uint64_t txnId;
    uint64_t lsn;
    void *record;
    size_t recordLen;
} WALEntry;

#define RING_CONTENT_TYPE WALEntry
#include "ringComplete.h"

// Two-stage: Transaction -> WAL Writer -> Replication
ring *walRing = ringNew(2, 2, 32768);

void *walWriter(void *arg) {
    ringCursorIdx cursor;
    ringConsumerIdx id;
    ringConsumerRegister(walRing, &cursor, &id);

    while (running) {
        ringCursorIdx upper = cursor;
        if (!ringConsumerBarrierGetNext(walRing, &upper, 0)) {
            usleep(100);
            continue;
        }

        // Batch write entries to disk
        for (ringCursorIdx i = cursor; i <= upper; i++) {
            const WALEntry *e = &ringEntryRead(walRing, i)->content;
            writeToWAL(e);
        }
        fsync(walFd);

        // Signal replication can proceed (barrier 1)
        ringPublisherEntryCommit(walRing, upper, 1);
        ringConsumerBarrierReleaseEntry(walRing, id, upper);
        cursor = upper + 1;
    }
    return NULL;
}
```

### Example 4: Real-Time Audio Mixer

```c
typedef struct {
    float samples[1024];
    uint32_t channelId;
} AudioFrame;

#define RING_CONTENT_TYPE AudioFrame
#include "ringComplete.h"

ring *inputRings[MAX_CHANNELS];  // Per-channel input
ring *outputRing;                 // Mixed output

void *mixerThread(void *arg) {
    float mixBuffer[1024];

    while (running) {
        memset(mixBuffer, 0, sizeof(mixBuffer));

        for (int ch = 0; ch < channels; ch++) {
            ringCursorIdx cursor, upper;
            if (ringConsumerBarrierGetNext(inputRings[ch], &upper, 0)) {
                const AudioFrame *f =
                    &ringEntryRead(inputRings[ch], upper)->content;
                for (int i = 0; i < 1024; i++) {
                    mixBuffer[i] += f->samples[i] * gain[ch];
                }
            }
        }

        // Output mixed frame
        ringCursorIdx out;
        if (ringPublisherEntryGetNext(outputRing, &out)) {
            memcpy(ringEntryWrite(outputRing, out)->content.samples,
                   mixBuffer, sizeof(mixBuffer));
            ringPublisherEntryCommit(outputRing, out, 0);
        }
    }
    return NULL;
}
```

---

## Building

### Prerequisites

- GCC 4.9+ or Clang 3.5+ (for atomic built-ins)
- CMake 3.10+
- POSIX system (Linux, macOS, BSD)

### Build Commands

```bash
mkdir build && cd build
cmake ..
make

# Run tests
./src/ringUnitTests      # 28 unit tests
./src/ringStressTests    # 17 stress/fuzz tests
./src/ringTest           # Integration benchmark (~11M ops/sec)

# Performance report
./src/ringPerfReport -r 5 -d 1000
```

### Integration

```c
// Define your entry type BEFORE including
typedef struct { uint64_t id; void *data; } MyEntry;
#define RING_CONTENT_TYPE MyEntry
#include "ringComplete.h"
```

---

## History

Originally created by referencing https://github.com/colding/disruptorC but everything has been rewritten multiple times since then for more modern coding standards, better separation of concerns, and improved performance characteristics.
