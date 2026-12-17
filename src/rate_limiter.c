#include "rate_limiter.h"

#include <time.h>

double monotonic_now_sec(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0.0;
    }
    return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}

void rl_init(RateLimiter *rl, double capacity, double refill_rate) {
    if (!rl) {
        return;
    }
    rl->tokens = capacity;
    rl->capacity = capacity;
    rl->refill_rate = refill_rate;
    rl->last_refill_sec = monotonic_now_sec();
}

int rl_allow(RateLimiter *rl) {
    if (!rl) {
        return 0;
    }

    double now = monotonic_now_sec();
    double elapsed = now - rl->last_refill_sec;
    if (elapsed > 0.0) {
        rl->tokens += elapsed * rl->refill_rate;
        if (rl->tokens > rl->capacity) {
            rl->tokens = rl->capacity;
        }
        rl->last_refill_sec = now;
    }

    if (rl->tokens >= 1.0) {
        rl->tokens -= 1.0;
        return 1;
    }
    return 0;
}
