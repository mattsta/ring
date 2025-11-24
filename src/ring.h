#pragma once

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>

#ifndef RING_API
#define RING_API
#endif

#include "ringTypes.h"

RING_API ring *ringNew(size_t maxConsumers, size_t maxBarriers,
                       size_t maxEntries);
RING_API void ringFree(ring *r);
RING_API void ringReset(ring *r);

RING_API size_t ringEntriesAvailableCount(const ring *r);
RING_API bool ringHasFreeEntries(const ring *r);
RING_API bool ringFullyProcessed(const ring *r);
RING_API bool ringEntirelyConsumed(const ring *r);

RING_API size_t ringBytes(const ring *r);

RING_API bool ringConsumerRegister(ring *r, ringCursorIdx *cursor,
                                   ringConsumerIdx *consumer);
RING_API void ringConsumerUnregister(ring *r, ringConsumerIdx consumer);

RING_API ringEntryContainer *ringEntryWrite(const ring *r,
                                            ringCursorIdx cursor);

RING_API const ringEntryContainer *ringEntryRead(const ring *r,
                                                 ringCursorIdx cursor);

RING_API bool ringConsumerBarrierGetNext(const ring *r, ringCursorIdx *cursor,
                                         ringBarrierIdx barrier);
RING_API void ringConsumerBarrierReleaseEntry(ring *r, ringConsumerIdx consumer,
                                              ringCursorIdx cursor);

RING_API bool ringPublisherEntryGetNext(ring *r, ringCursorIdx *cursor);
RING_API void ringPublisherEntryCommit(ring *r, ringCursorIdx cursor,
                                       ringBarrierIdx barrier);

RING_API bool ringPublisherMultiEntryGetNext(ring *r, ringCursorIdx *cursor);
RING_API void ringPublisherMultiEntryCommit(ring *r, ringCursorIdx cursor,
                                            ringBarrierIdx barrier);
RING_API bool
ringPublisherMultiSingleConsumerEntryGetNext(ring *r, ringCursorIdx *cursor);

#ifndef NDEBUG
RING_API void ringRepr(const ring *r);
#endif
