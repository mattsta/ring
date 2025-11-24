#pragma once

#include <locale.h>
#include <math.h> /* sqrt */
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/time.h>

static inline uint64_t _perf_ustime(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);

    uint64_t us = (uint64_t)tv.tv_sec * 1e6;
    us += tv.tv_usec;

    return us;
}

static inline uint64_t _perf_rdtsc(void) {
#if defined(__x86_64__) || defined(__i386__)
    uint32_t lo = 0;
    uint32_t hi = 0;

    /* ask for something that can't be executed out-of-order
     * to force the next _perf_rdtsc to not get re-ordered. */
    __sync_synchronize();
    __asm__ __volatile__("rdtsc" : "=a"(lo), "=d"(hi));
    return ((uint64_t)hi << 32) | lo;
#elif defined(__aarch64__)
    uint64_t val;
    /* Use ARM64 cycle counter (requires kernel support) */
    __asm__ __volatile__("mrs %0, cntvct_el0" : "=r"(val));
    return val;
#else
    /* Fallback: use gettimeofday-based counter */
    return _perf_ustime();
#endif
}

#define PERF_TIMERS_SETUP                                                      \
    uint64_t _perf_start_time = _perf_ustime();                                \
    uint64_t _perf_start_rdtsc = _perf_rdtsc();                                \
    double _perfRunningMean = 0;                                               \
    double _perfRunningVariance = 0;                                           \
    bool _perfStatIsTime = false; /* stat is time or stat is rdtsc */

/* Simple flag to let you switch output from:
 *   0.775890 seconds at 172,985,510.83/s (15.00 cycles per test)
 * to:
 *   15.38 cycles per test is 168,644,261.64/s (took 0.795863 seconds)
 * to:
 *   3444.3/s for 200 seconds (17.32 cycles per test) */
enum firstThing { FIRST_SECONDS, FIRST_CYCLES, FIRST_RATE };
#define PERF_FIRST FIRST_CYCLES

#ifndef DOUBLE_NEWLINE
#define DOUBLE_NEWLINE 1
#endif

#define PERF_TIMERS_STAT_START uint64_t _perfStat_start = _perf_ustime()

#define _PERF_TIMERS_STAT_STOP(i, dataPoint)                                   \
    do {                                                                       \
        double delta = (double)(dataPoint) - _perfRunningMean;                 \
        _perfRunningMean += delta / (i + 1); /* assume zero-based indexing */  \
        _perfRunningVariance += delta * ((dataPoint) - _perfRunningMean);      \
    } while (0)

#define PERF_TIMERS_STAT_STOP(i)                                               \
    do {                                                                       \
        uint64_t _perfStat_stop = _perf_ustime();                              \
        double _perfStat_duration_us =                                         \
            (double)(_perfStat_stop - _perfStat_start);                        \
        _perfStatIsTime = true;                                                \
        _PERF_TIMERS_STAT_STOP(i, _perfStat_duration_us);                      \
    } while (0)

#define PERF_TIMERS_CYCLE_STAT_START                                           \
    uint64_t _perfStat_cycle_start = _perf_rdtsc();

#define PERF_TIMERS_CYCLE_STAT_STOP(i)                                         \
    do {                                                                       \
        uint64_t _perfStat_cycle_stop = _perf_rdtsc();                         \
        uint64_t _perfStat_cycle_duration =                                    \
            _perfStat_cycle_stop - _perfStat_cycle_start;                      \
        _PERF_TIMERS_STAT_STOP(i, _perfStat_cycle_duration);                   \
    } while (0)

#define PERF_TIMERS_STAT_RESULT(totalLoops)                                    \
    double _perfStatStddev = sqrt(_perfRunningVariance / (totalLoops));

/* GCC -pedantic complains about the %'0.2f format specifier, so let's disable
 * format warnings for that one line of code. */
#define PERF_TIMERS_RESULT_PRINT(i, units)                                     \
    do {                                                                       \
        setlocale(LC_ALL, "");                                                 \
        PERF_TIMERS_STAT_RESULT(i);                                            \
        double total_time_seconds =                                            \
            (_perf_stop_time - _perf_start_time) / 1e6;                        \
        double speed = ((uint64_t)(i)) / total_time_seconds;                   \
        double cycles =                                                        \
            (double)(_perf_stop_rdtsc - _perf_start_rdtsc) / ((uint64_t)(i));  \
        char deviations[640] = {0};                                            \
                                                                               \
        if (_perfRunningVariance > 0) {                                        \
            if (_perfStatIsTime) {                                             \
                if (_perfRunningMean > 1000) {                                 \
                    snprintf(deviations, sizeof(deviations),                   \
                             "median %f ms ± %f ms ", _perfRunningMean / 1e3,  \
                             _perfStatStddev / 1e3);                           \
                } else {                                                       \
                    snprintf(deviations, sizeof(deviations),                   \
                             "median %f us ± %f us ", _perfRunningMean,        \
                             _perfStatStddev);                                 \
                }                                                              \
            }                                                                  \
        }                                                                      \
                                                                               \
        _Pragma("GCC diagnostic push");                                        \
        _Pragma("GCC diagnostic ignored \"-Wformat\"");                        \
        if (PERF_FIRST == FIRST_SECONDS) {                                     \
            printf("%lf seconds at %'0.2f/s (%0.2f cycles per %s)\n",          \
                   total_time_seconds, speed, cycles, units);                  \
        } else if (PERF_FIRST == FIRST_RATE) {                                 \
            printf("%'0.2f/s for %lf seconds (%0.2f cycles per %s)\n", speed,  \
                   total_time_seconds, cycles, units);                         \
        } else {                                                               \
            if (speed > 10000) {                                               \
                printf("%0.4f cycles at %'0.0f/s %s(%lf seconds in %s)\n",     \
                       cycles, speed, deviations, total_time_seconds, units);  \
            } else {                                                           \
                printf("%0.4f cycles at %'0.2f/s %s(%lf seconds in %s)\n",     \
                       cycles, speed, deviations, total_time_seconds, units);  \
            }                                                                  \
        }                                                                      \
        if (DOUBLE_NEWLINE) {                                                  \
            printf("\n");                                                      \
        }                                                                      \
        _Pragma("GCC diagnostic pop");                                         \
    } while (0)

#define PERF_TIMERS_RESULT_PRINT_BYTES(loops, bytesPerLoop)                    \
    do {                                                                       \
        uint64_t cycles = _perf_stop_rdtsc - _perf_start_rdtsc;                \
        double cyclesPerByte = (double)(cycles) / ((loops) * (bytesPerLoop));  \
        printf("%0.4f cycles per byte\n", cyclesPerByte);                      \
    } while (0)

#define PERF_TIMERS_FINISH                                                     \
    uint64_t _perf_stop_rdtsc = _perf_rdtsc();                                 \
    uint64_t _perf_stop_time = _perf_ustime();

#define PERF_TIMERS_FINISH_PRINT_RESULTS(i, units)                             \
    PERF_TIMERS_FINISH                                                         \
    PERF_TIMERS_RESULT_PRINT(i, units)

#define PERF_TIMERS_THIS(code, i, units)                                       \
    do {                                                                       \
        PERF_TIMERS_SETUP(code)                                                \
        PERF_TIMERS_FINISH_PRINT_RESULTS(i, units)                             \
    } while (0)
