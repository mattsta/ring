#pragma once

/* This weird header lets us compare C11 atomics vs. builtin atomics vs.
 * commenting out atomic operations entirely to see if anything breaks under
 * load (depends on platform TSO support, obv). */

#define REAL_ATOMIC 1

#if 0
#define relax memory_order_relaxed
#define release memory_order_release
#define consume memory_order_consume
#define acquire memory_order_acquire
#define seq memory_order_seq_cst

#if REAL_ATOMIC
#define aload_relax(what) atomic_load_explicit(what, relax)
#define aload_acq(what) atomic_load_explicit(what, acquire)
#define aload_consume(what) atomic_load_explicit(what, consume)
#else
#define aload_relax(what) *what
#define aload_acq(what) *what
#define aload_consume(what) *what
#endif

#define acmpxg_release_relax_weak(a, b, c)                                     \
    atomic_compare_exchange_weak_explicit(a, b, c, release, relax)
#define acmpxg_release_relax_strong(a, b, c)                                   \
    atomic_compare_exchange_strong_explicit(a, b, c, release, relax)
#define acmpxg_seq_relax_strong(a, b, c)                                       \
    atomic_compare_exchange_strong_explicit(a, b, c, seq, relax)

#if REAL_ATOMIC
#define astore_release(what, huh) atomic_store_explicit(what, huh, release)
#define astore_seq(what, huh) atomic_store_explicit(what, huh, seq)
#define astore_relax(what, huh) atomic_store_explicit(what, huh, relax)
#else
#define astore_release(what, huh) *what = huh
#define astore_seq(what, huh) *what = huh
#define astore_relax(what, huh) *what = huh
#endif
#else /* Compiler built-ins */
#define RELAX __ATOMIC_RELAXED
#define RELEASE __ATOMIC_RELEASE
#define CONSUME __ATOMIC_CONSUME
#define ACQUIRE __ATOMIC_ACQUIRE
#define SEQ __ATOMIC_SEQ_CST

#if REAL_ATOMIC
#define aload_relax(what) __atomic_load_n(what, RELAX)
#define aload_acq(what) __atomic_load_n(what, ACQUIRE)
#define aload_consume(what) __atomic_load_n(what, CONSUME)
#else
#define aload_relax(what) *what
#define aload_acq(what) *what
#define aload_consume(what) *what
#endif

/* 'true' means use weak compare_exchange; 'false' means use strong. */
#define acmpxg_release_relax_weak(a, b, c)                                     \
    __atomic_compare_exchange_n(a, b, c, true, RELEASE, RELAX)
#define acmpxg_release_relax_strong(a, b, c)                                   \
    __atomic_compare_exchange_n(a, b, c, false, RELEASE, RELAX)
#define acmpxg_seq_relax_strong(a, b, c)                                       \
    __atomic_compare_exchange_n(a, b, c, false, SEQ, RELAX)

#if REAL_ATOMIC
#define astore_release(what, huh) __atomic_store_n(what, huh, RELEASE)
#define astore_seq(what, huh) __atomic_store_n(what, huh, SEQ)
#define astore_relax(what, huh) __atomic_store_n(what, huh, RELAX)
#else
#define astore_release(what, huh) *what = huh
#define astore_seq(what, huh) *what = huh
#define astore_relax(what, huh) *what = huh
#endif
#endif
