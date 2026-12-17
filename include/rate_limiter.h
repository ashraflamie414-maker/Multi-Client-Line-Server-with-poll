#ifndef RATE_LIMITER_H
#define RATE_LIMITER_H

/*
 * Module 3: Per-Client Token Bucket Rate Limiter
 *
 * Uses clock_gettime(CLOCK_MONOTONIC) so token refill calculations
 * are immune to wall-clock adjustments or NTP jumps.
 */
#define RL_BURST_CAPACITY 10.0
#define RL_REFILL_RATE    5.0

typedef struct {
    double tokens;
    double capacity;
    double refill_rate;
    double last_refill_sec;
} RateLimiter;

/* Return current monotonic timestamp in seconds. */
double monotonic_now_sec(void);

/* Initialize bucket starting full at `capacity` tokens. */
void rl_init(RateLimiter *rl, double capacity, double refill_rate);

/* Refill elapsed tokens and consume 1.0 token if available. Returns 1 if allowed, 0 if throttled. */
int rl_allow(RateLimiter *rl);

#endif /* RATE_LIMITER_H */
