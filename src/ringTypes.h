#pragma once

#include <stdint.h>

typedef size_t ringBarrierIdx;
typedef size_t ringConsumerIdx;
typedef uint64_t ringCursorIdx;

/* Opaque things for public API */
typedef struct ring ring;
typedef struct ringEntryContainer ringEntryContainer;
