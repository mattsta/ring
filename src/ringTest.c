#define LISTENERS 2
#define DIRECTORS 1
#define WORKERS 4
#define REPLIERS 4

#define count(thing) (sizeof(thing) / sizeof(*thing))

#include <stddef.h>
#include <stdint.h>
typedef struct ringEntry {
    void *request;
    uintptr_t flag;
    size_t workerId;
    size_t shutdown;
    size_t isComplete;
    size_t commandIndex;
    size_t commandTotal;
    /* KEEP <= 64 bytes total */
} ringEntry;

#define ENTRIES_TO_GENERATE (10000000 / LISTENERS)
#define RING_ENTRY_CAPACITY (1 << 16)

/* Synthesize ring and include code directly */
#define RING_CONTENT_TYPE ringEntry
#define RING_API static /* don't export ring functions */
#include "ringComplete.h"

#include <locale.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#include <assert.h>

#include "perf.h"

/* ====================================================================
 * Thread Management
 * ==================================================================== */
static bool createThread(pthread_t *const thread_id, void *thread_arg,
                         void *(*thread_func)(void *)) {
    pthread_attr_t thread_attr;

    if (pthread_attr_init(&thread_attr)) {
        return false;
    }

    if (pthread_attr_setdetachstate(&thread_attr, PTHREAD_CREATE_JOINABLE)) {
        pthread_attr_destroy(&thread_attr);
        return false;
    }

    if (pthread_create(thread_id, &thread_attr, thread_func, thread_arg)) {
        pthread_attr_destroy(&thread_attr);
        return false;
    }

    return true;
}

/* ====================================================================
 * Director Management (CONSUMER / PRODUCER)
 * ==================================================================== */
typedef struct workerData {
    ring *ring;
    size_t workerId;
} workerData;

typedef struct directorData {
    /* ring groups */
    ring **ring;
    ring **worker;
    ring **replier;

    /* ring group counts */
    size_t ringCount;
    size_t workerCount;
    size_t replierCount;

    /* barrier positions for 'ring' rings */
    size_t *barrier;

    /* tracking for debugging */
    size_t finished[512];
    size_t finishedCount;
    size_t workerIdx;
    size_t replierIdx;

    /* Track entries actually completed (sent to repliers) */
    size_t completedEntries;
} directorData;

typedef enum exitStatus {
    EXIT_STATUS_LISTENER_DONE = 1,
    EXIT_STATUS_PLEASE_EXIT,
    EXIT_STATUS_WAITING_TO_PROCESS_REMAINING_ENTRIES,
    EXIT_STATUS_WORKER_DONE_AND_EXITED
} exitStatus;

typedef enum directorResult {
    DIRECTOR_RESULT_NO_AVAILABLE_SLOTS = 1,
    DIRECTOR_RESULT_TERMINATE_DIRECTOR,
    DIRECTOR_CHECK_EXIT,
    DIRECTOR_RESULT_OK
} directorResult;

static directorResult directorProcessEntry(directorData *d,
                                           const ring *const currentRing,
                                           ringCursorIdx n,
                                           const ringEntryContainer *entry,
                                           const ringConsumerIdx consumer) {
    if (!entry->content.isComplete) {
        /* publish to director ring */
        ringCursorIdx workerCursor;
        const ringEntry *content = &entry->content;
        (void)content;
        ringEntry saveContent = {0};

        /* Decide which WORKER to use */
        /* GROWTH: send to worker owning the data key(s);
         *   - may require migrating keys OR exception records */
        size_t w = d->workerIdx++ % WORKERS;
        //        printf("Dispatching %d to %zu\n", entry->content.flag, w);

        /* Get position on worker we can write to */
        while (!ringPublisherEntryGetNext(d->worker[w], &workerCursor)) {
            /* Ooops!
             *
             * Either:
             *   - We're trying to write to the ring we're reading from and
             *     the ring is full, so we can't write anything.
             *     - If so, copy existing entry to local storage, mark extracted
             *       entry as free (since we took a private copy of it),
             *       then re-append the entry to the ring for future processing.
             *   - OR -
             *   - We're trying to write to a different ring with no
             *     available entries.
             *     - If so, just quit and try again later after the worker
             *       thread has had a chance to process more entries.
             *
             *  The condition on this while loop is evaluated either:
             *    - once (first attempt was success, loop not entered)
             *    - OR -
             *    - twice (first failed, do recovery processing, second passes)
             *    (that's all.  either once or twice; no more). */

            if (currentRing == d->worker[w]) {
                /* Save current entry to local storage so
                 * we can remove it from the target ring */
                saveContent = entry->content;

                /* Here, ring has 0 free entries */
                assert(!ringHasFreeEntries(d->worker[w]));

                /* Release entry from target worker */
                ringConsumerBarrierReleaseEntry(d->worker[w], consumer, n);

                /* Now ring has one or more free entries */
                assert(ringHasFreeEntries(d->worker[w]));
            } else {
                /* If there are no available entires *and* we're not writing
                 * to the same ring we're reading from, we need to give the
                 * ring worker time to catch up before we can write. */
                return DIRECTOR_RESULT_NO_AVAILABLE_SLOTS;
            }
        }

        /* Get entry we can write to */
        ringEntryContainer *workerEntry =
            ringEntryWrite(d->worker[w], workerCursor);

        /* Update content in entry */
        workerEntry->content = saveContent;
        workerEntry->content.workerId = w;

        /* Mark entry as ready for consumer */
        ringPublisherEntryCommit(d->worker[w], workerCursor, 0);
    } else {
        /* Done processing entry! Send to Replier. */

#if 0
        d->finishedCount++;
        if (d->finishedCount < 512) {
            d->finished[d->finishedCount] = entry->content.flag;
        }
#endif

        /* SEND TO REPLIER */

        {
            ringCursorIdx replierCursor;

            /* Get position on worker we can write to */
            /* GROWTH: send to replier owning this client */
            const size_t r = d->replierIdx++ % REPLIERS;

            if (!ringPublisherEntryGetNext(d->replier[r], &replierCursor)) {
                return DIRECTOR_RESULT_NO_AVAILABLE_SLOTS;
            }

            /* Get entry we can write to */
            ringEntryContainer *replierEntry =
                ringEntryWrite(d->replier[r], replierCursor);

            /* Update content in entry */
            replierEntry->content = entry->content;
            replierEntry->content.workerId = r;

            /* Mark entry as ready for consumer */
            ringPublisherEntryCommit(d->replier[r], replierCursor, 0);

            /* Track actual completions (not shutdown or worker exit signals) */
            if (entry->content.shutdown == 0) {
                d->completedEntries++;
            }
        }

        /* Check for worker exit signal first */
        if (entry->content.shutdown == EXIT_STATUS_WORKER_DONE_AND_EXITED) {
            return DIRECTOR_CHECK_EXIT;
        }

        /* Received a shutdown ACK from the listener. */
        if (entry->content.shutdown == EXIT_STATUS_LISTENER_DONE) {
            d->finishedCount++;

            /* Note: Don't terminate yet - wait until all entries are completed.
             * This fixes a race where workers exit before processing all
             * entries. */
        }

        /* Only terminate after ALL entries have been completed */
        if (d->finishedCount == LISTENERS &&
            d->completedEntries == ENTRIES_TO_GENERATE * LISTENERS) {
            return DIRECTOR_RESULT_TERMINATE_DIRECTOR;
        }
    }

    return DIRECTOR_RESULT_OK;
}

static void directorSendShutdown(ring *r, size_t id) {
    ringCursorIdx workerCursor;

    /* Get position on worker we can write to */
    while (!ringPublisherEntryGetNext(r, &workerCursor)) {
    }

    /* Get entry we can write to */
    ringEntryContainer *workerEntry = ringEntryWrite(r, workerCursor);

    /* Update content in entry */
    //    workerEntry->content.data = calloc(1,
    //    sizeof(*workerEntry->content.data));
    workerEntry->content.shutdown = EXIT_STATUS_PLEASE_EXIT;
    workerEntry->content.workerId = id;

    /* Mark entry as complete for processing */
    ringPublisherEntryCommit(r, workerCursor, 0);
}

static void directorShutdownWorkers(const directorData *d) {
    for (size_t w = 0; w < d->workerCount; w++) {
        directorSendShutdown(d->worker[w], w);
    }

    for (size_t r = 0; r < d->replierCount; r++) {
        directorSendShutdown(d->replier[r], r);
    }
}

static void *directorThread(void *arg) {
    directorData *d = (directorData *)arg;
    ringCursorIdx cursor[d->ringCount];
    ringConsumerIdx consumer[d->ringCount];

    /* Register with ring */
    for (size_t i = 0; i < d->ringCount; i++) {
        printf("Registering with %zu of %zu\n", i, d->ringCount);

        if (!ringConsumerRegister(d->ring[i], &cursor[i], &consumer[i])) {
            assert(NULL);
        }

        printf("Done registering %zu (%p) as consumer %zu\n", i,
               (void *)d->ring[i], consumer[i]);
    }

    size_t processedCount = 0;
    PERF_TIMERS_SETUP;
    while (true) {
        /* PROCESS FROM LISTENERS */
        for (size_t i = 0; i < d->ringCount; i++) {
            /* Get (or wait) for available entry */
            ringCursorIdx cursorUpperLimit = cursor[i];
            if (!ringConsumerBarrierGetNext(d->ring[i], &cursorUpperLimit,
                                            d->barrier[i])) {
                /* do something better; maybe
                 * launch a mutex or a select on something we'll write
                 * against later */
                nanosleep(&(const struct timespec){0, 64}, NULL);
                continue;
            }

#if 0
            printf("[%p] Processing from %" PRIu64" to %"PRIu64"\n", (void *)d->ring[i], cursor[i], cursorUpperLimit[i]);
#endif
            bool checkExit = false;
            ringCursorIdx n = cursor[i];
            for (; n <= cursorUpperLimit; n++) {
                processedCount++;

                /* Get entry */
                const ringEntryContainer *entry = ringEntryRead(d->ring[i], n);

                directorResult processed =
                    directorProcessEntry(d, d->ring[i], n, entry, consumer[i]);

                if (processed == DIRECTOR_RESULT_NO_AVAILABLE_SLOTS) {
                    /* We can't send the entry to a worker, so we need to wait
                     * until we have more free entries. */

                    processedCount--;
                    break;
                } else if (processed == DIRECTOR_RESULT_TERMINATE_DIRECTOR) {
                    processedCount -= LISTENERS; /* each listener sends an EXIT
                                                    to trigger TERMINATE */
                    directorShutdownWorkers(d);
                } else if (processed == DIRECTOR_CHECK_EXIT) {
                    processedCount--;
                    checkExit = true;
                }
            }

            if (checkExit) {
                /* Check if all entries have been completed (sent to repliers).
                 * Note: processedCount tracks ALL director processings which
                 * includes entries bouncing back from workers multiple times.
                 * completedEntries tracks only entries that actually finished.
                 */
                if (d->completedEntries != ENTRIES_TO_GENERATE * LISTENERS) {
                    printf("Waiting for completions: %zu / %d\n",
                           d->completedEntries,
                           ENTRIES_TO_GENERATE * LISTENERS);
                } else {
                    PERF_TIMERS_FINISH_PRINT_RESULTS(d->completedEntries,
                                                     "director");
                    printf("Director done (Completed %zu entries, Processed "
                           "%zu total)\n",
                           d->completedEntries, processedCount);
                    return NULL;
                }
            }

/* Mark entries as completely processed */
#if 0
            if (i == 2) {
                printf("[%zu] Ring %p releasing consumer %zu cursor %zu\n",
                        processedCount, d->ring[i], consumer[i],
                        cursorUpperLimit[i]);
#if 0
                printf("Remaining cursors:\n");
                for (size_t j = 0; j < d->ringCount; j++) {
                    printf("[%zu] = %zu\n", j, cursorUpperLimit[j]);
                }
#endif
            }
#endif

            /* Advance cursor for processed entries */
            cursor[i] = n;

/* Always decrement 'n' here because either:
 *   - completed successfully and 'n' is now 'cursorUpperLimit + 1'
 *     - OR -
 *   - broke early and 'n' is cursor position we did *not* evaluate.
 * In either case, 'n' is always one larger than the
 * cursor position we need to record on the ring to
 * note how many entries we've processed. */
#if 0
            printf("Marking maximum consumed cursor as: %zu\n", n);
#endif
            n--;
            ringConsumerBarrierReleaseEntry(d->ring[i], consumer[i], n);
        }
    }
}

/* ====================================================================
 * Worker Management (CONSUMER)
 * ==================================================================== */
static void *workerThread(void *arg) {
    workerData *const d = (workerData *)arg;
    ringCursorIdx cursor = -1;
    ringCursorIdx cursorUpperLimit = -1;
    ringConsumerIdx consumer = -1;

    printf("[%zu] Attempting to register for barrier...\n", d->workerId);
    if (!ringConsumerRegister(d->ring, &cursor, &consumer)) {
        assert(NULL);
    }

    cursorUpperLimit = cursor;
    printf("[%zu] Registered for barrier at position %zu\n", d->workerId,
           consumer);

    size_t processedCount = 0;
    bool done = false;
    PERF_TIMERS_SETUP;
    while (!done) {
        /* Get (or wait) for available entry [LOWER BOUND] */
        while (!ringConsumerBarrierGetNext(d->ring, &cursorUpperLimit, 0)) {
            nanosleep(&(const struct timespec){0, 64}, NULL);
        }
        //        printf("[%zu] Grabbed an entry...\n", d->workerId);

        ringEntryContainer *entry;
        for (ringCursorIdx n = cursor; n <= cursorUpperLimit; n++) {
            processedCount++;

            /* Get entry */
            entry = ringEntryWrite(d->ring, n);

            assert(entry->content.workerId == d->workerId &&
                   "Found unowned entry on worker!");

            if (entry->content.shutdown != EXIT_STATUS_PLEASE_EXIT) {
                entry->content.shutdown = 0;
                if (rand() % 2 == 0) {
                    /* send half the entries back to the director */
                    entry->content.isComplete = false;
                } else {
                    /* Consume the other half of entries */

                    /* Mark entry as done back at director */
                    entry->content.isComplete = true;
                }
            } else {
                /* recieved an exit signal, so begin exit process */
                ringConsumerUnregister(d->ring, consumer);

                assert(n == cursorUpperLimit);

#if 0
                /* Mark worker as closed */
                entry->content.shutdown = EXIT_STATUS_WAITING_TO_PROCESS_REMAINING_ENTRIES;
                entry->content.isComplete = true;
                printf("Setting REMAINING To: %zu\n", n);
                ringPublisherEntryCommit(d->ring, n, 1);
#endif

                /* This isn't a content message, so uncount it from
                 * our total processed. */
                processedCount--;

                PERF_TIMERS_FINISH_PRINT_RESULTS(processedCount, "worker");
                printf("[%zu] Worker done (Processed %zu)\n", d->workerId,
                       processedCount);
                done = true;
            }
        }

        if (done) {
            entry->content.shutdown = EXIT_STATUS_WORKER_DONE_AND_EXITED;
            entry->content.isComplete = true;
            //            printf("Setting SHUTDOWN To: %zu\n",
            //            cursorUpperLimit);
        }

        /* Mark entry as completely processed [UPPER BOUND] */
        ringConsumerBarrierReleaseEntry(d->ring, consumer, cursorUpperLimit);

        /* Mark entry as ready for secondary processing */
        ringPublisherEntryCommit(d->ring, cursorUpperLimit, 1);

        /* Advance the index for items we've processed */
        ++cursorUpperLimit;
        cursor = cursorUpperLimit;
    }

    return NULL;
}

/* ====================================================================
 * Replier Management (CONSUMER)
 * ==================================================================== */
typedef struct replierData {
    ring *ring;
    size_t replierId;
} replierData;

static void *replierThread(void *arg) {
    replierData *d = (replierData *)arg;
    ringCursorIdx cursor = -1;
    ringCursorIdx cursorUpperLimit = -1;
    ringConsumerIdx consumer = -1;

    if (!ringConsumerRegister(d->ring, &cursor, &consumer)) {
        assert(NULL);
    }
    cursorUpperLimit = cursor;

    size_t processedCount = 0;
    PERF_TIMERS_SETUP;
    while (true) {
        /* Get (or wait) for available entry */
        while (!ringConsumerBarrierGetNext(d->ring, &cursorUpperLimit, 0)) {
            nanosleep(&(const struct timespec){0, 64}, NULL);
        }

        ringCursorIdx n = cursor;
        for (; n <= cursorUpperLimit; n++) {
            processedCount++;

            /* Get entry */
            const ringEntryContainer *const entry = ringEntryRead(d->ring, n);

            /* If entry is the exit signal, then exit */
            if (entry->content.shutdown == EXIT_STATUS_PLEASE_EXIT) {
                ringConsumerUnregister(d->ring, consumer);
                PERF_TIMERS_FINISH_PRINT_RESULTS(processedCount, "replier");
                printf("Replier %zu done\n", d->replierId);
                return NULL;
            }
        }

        /* Advance the index for items we've processed */
        cursorUpperLimit = n;
        cursor = cursorUpperLimit;

        /* Mark entry as completely processed */
        n--;
        ringConsumerBarrierReleaseEntry(d->ring, consumer, n);
    }
}

/* ====================================================================
 * Listener Management (PRODUCER)
 * ==================================================================== */
typedef struct listenerData {
    ring *ring;
    size_t listenerId;
} listenerData;

static void *listenerThread(void *arg) {
    listenerData *const d = (listenerData *)arg;
    ring *const r = d->ring;
    uint64_t reps = ENTRIES_TO_GENERATE;

    ringCursorIdx cursor;
    ringEntryContainer *entry;

    PERF_TIMERS_SETUP;
    while (reps--) {
        /* Get position we can write to */
        while (!ringPublisherEntryGetNext(r, &cursor)) {
            nanosleep(&(const struct timespec){0, 64}, NULL);
        }

        /* Get entry we can write to */
        entry = ringEntryWrite(r, cursor);

        /* Update content in entry */
        const uint32_t boost[16] = {1, 10, 100, 1000, 10000};
        entry->content.flag =
            cursor * ((d->listenerId + 1) * boost[d->listenerId]);
        entry->content.isComplete = false;

        /* Mark entry as ready for processing */
        ringPublisherEntryCommit(r, cursor, 0);
    }
    PERF_TIMERS_FINISH_PRINT_RESULTS(ENTRIES_TO_GENERATE, "listener");

#if 1
    /* Send stop entry to the processor(s) */
    while (!ringPublisherEntryGetNext(r, &cursor)) {
    }
    entry = ringEntryWrite(r, cursor);
    entry->content.isComplete = true;
    entry->content.shutdown = EXIT_STATUS_LISTENER_DONE;
    ringPublisherEntryCommit(r, cursor, 0);
#endif

    printf("Listener done (Sent %d)\n", ENTRIES_TO_GENERATE);
    return NULL;
}

/* ====================================================================
 * Main Runner
 * ==================================================================== */
/* We want:
 *   - spawn 1 to Q initial publishers
 *   - spawn 1 director (consumes)
 *   - spawn 1 to N workers (consumes from directory then
 *       publishes back to director
 *        - OR -
 *       publishes to result provider)
 *   - spawn 1 to Q result providers */
static void quadfour(void) {
    pthread_t listener[LISTENERS];
    pthread_t director[DIRECTORS];
    pthread_t worker[WORKERS];
    pthread_t replier[REPLIERS];

    ring *ringListener[LISTENERS];
    ring *ringWorker[WORKERS];
    ring *ringReplier[REPLIERS];
    ring *ringAll[LISTENERS + WORKERS];

    size_t barrier[LISTENERS + WORKERS];

    const int32_t allRingsCount = LISTENERS + WORKERS + REPLIERS;
    setlocale(LC_ALL, ""); /* allows automatic number comma formatting */

    workerData workerD[WORKERS] = {{0}};
    listenerData listenerD[LISTENERS] = {{0}};
    directorData directorD = {0};
    replierData replierD[REPLIERS] = {{0}};

    /* Workers */
    for (size_t i = 0; i < count(ringWorker); i++) {
        ringWorker[i] = ringNew(2, 2, RING_ENTRY_CAPACITY);
        ringAll[i] = ringWorker[i];
        barrier[i] = 1;
        printf("All %zu == Worker\n", count(ringListener) + i);
    }
    printf("Size of worker ring: %'zu bytes\n", ringBytes(ringWorker[0]));

    /* Listeners */
    for (size_t i = 0; i < count(ringListener); i++) {
        ringListener[i] = ringNew(1, 1, RING_ENTRY_CAPACITY / 2);
        ringAll[count(ringWorker) + i] = ringListener[i];
        barrier[count(ringWorker) + i] = 0;
        printf("All %zu == Listener\n", i);
    }
    printf("Size of listener ring: %'zu bytes\n", ringBytes(ringListener[0]));

    /* Repliers */
    for (size_t i = 0; i < count(ringReplier); i++) {
        ringReplier[i] = ringNew(1, 1, RING_ENTRY_CAPACITY / 2);
    }
    printf("Size of replier ring: %'zu bytes\n", ringBytes(ringReplier[0]));
    printf("Size of all %d rings: %'zu bytes\n", allRingsCount,
           ringBytes(ringListener[0]) * LISTENERS +
               ringBytes(ringWorker[0]) * WORKERS +
               ringBytes(ringReplier[0]) * REPLIERS);

    PERF_TIMERS_SETUP;
    for (size_t i = 0; i < count(listener); i++) {
        printf("Launching listener %zu...\n", i);
        listenerD[i] = (listenerData){.ring = ringListener[i], .listenerId = i};
        if (!createThread(&listener[i], &listenerD[i], listenerThread)) {
            printf("could not create listener thread\n");
            return;
        }
    }

    for (size_t i = 0; i < count(worker); i++) {
        printf("Launching worker %zu...\n", i);
        workerD[i] = (workerData){.ring = ringWorker[i], .workerId = i};
        if (!createThread(&worker[i], &workerD[i], workerThread)) {
            printf("could not create worker thread\n");
            return;
        }
    }

    for (size_t i = 0; i < count(replier); i++) {
        printf("Launching replier %zu...\n", i);
        replierD[i] = (replierData){.ring = ringReplier[i], .replierId = i};
        if (!createThread(&replier[i], &replierD[i], replierThread)) {
            printf("could not create replier thread\n");
            return;
        }
    }

    printf("Launching director...\n");
    directorD = (directorData){.ring = ringAll,
                               .ringCount = LISTENERS + WORKERS,
                               .worker = ringWorker,
                               .workerCount = WORKERS,
                               .replier = ringReplier,
                               .replierCount = REPLIERS,
                               .barrier = barrier,
                               .finished = {0},
                               .finishedCount = 0,
                               .completedEntries = 0};
    if (!createThread(&director[0], &directorD, directorThread)) {
        printf("could not create director thread\n");
        return;
    }

    /* Wait for threads to exit cleanly */
    for (size_t i = 0; i < count(listener); i++) {
        pthread_join(listener[i], NULL);
        printf("Listener %zu exited\n", i);
    }

    for (size_t i = 0; i < count(replier); i++) {
        pthread_join(replier[i], NULL);
        printf("Replier %zu exited\n", i);
    }

    for (size_t i = 0; i < count(director); i++) {
        pthread_join(director[i], NULL);
        printf("Director %zu exited\n", i);
    }

    for (size_t i = 0; i < count(worker); i++) {
        pthread_join(worker[i], NULL);
        printf("Worker %zu exited\n", i);
    }
    PERF_TIMERS_FINISH_PRINT_RESULTS(ENTRIES_TO_GENERATE * LISTENERS,
                                     "total throughput");

    for (size_t i = 0; i < count(ringAll); i++) {
        ringFree(ringAll[i]);
    }

    for (size_t i = 0; i < count(ringReplier); i++) {
        ringFree(ringReplier[i]);
    }
}

int main(int argc, char *argv[]) {
    (void)argc;
    (void)argv;

    quadfour();
    return EXIT_SUCCESS;
}
