package main

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrRateLimitExceeded = errors.New("rate limit exceeded")
	ErrTimeout           = errors.New("operation timeout")
)

type RateLimiter struct {
	tokens     chan struct{}
	timeout    time.Duration
	mu         sync.RWMutex
	closed     bool
	ctx        context.Context
	cancel     context.CancelFunc
	stats      *Stats
}

type Stats struct {
	Allowed  int64
	Rejected int64
	Timeouts int64
	mu       sync.RWMutex
}

func NewRateLimiter(maxWorkers int, timeout time.Duration) *RateLimiter {
	ctx, cancel := context.WithCancel(context.Background())

	tokens := make(chan struct{}, maxWorkers)
	for i := 0; i < maxWorkers; i++ {
		tokens <- struct{}{}
	}

	return &RateLimiter{
		tokens:  tokens,
		timeout: timeout,
		ctx:     ctx,
		cancel:  cancel,
		stats:   &Stats{},
	}
}

func (r *RateLimiter) Acquire() error {
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return errors.New("limiter closed")
	}
	r.mu.RUnlock()

	select {
	case <-r.tokens:
		r.stats.mu.Lock()
		r.stats.Allowed++
		r.stats.mu.Unlock()
		return nil
	case <-time.After(r.timeout):
		r.stats.mu.Lock()
		r.stats.Timeouts++
		r.stats.mu.Unlock()
		return ErrTimeout
	case <-r.ctx.Done():
		return errors.New("limiter closed")
	}
}

func (r *RateLimiter) Release() {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if r.closed {
		return
	}

	select {
	case r.tokens <- struct{}{}:
	default:
	}
}

func (r *RateLimiter) TryAcquire() bool {
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return false
	}
	r.mu.RUnlock()

	select {
	case <-r.tokens:
		r.stats.mu.Lock()
		r.stats.Allowed++
		r.stats.mu.Unlock()
		return true
	default:
		r.stats.mu.Lock()
		r.stats.Rejected++
		r.stats.mu.Unlock()
		return false
	}
}

func (r *RateLimiter) Available() int {
	return len(r.tokens)
}

func (r *RateLimiter) GetStats() Stats {
	r.stats.mu.RLock()
	defer r.stats.mu.RUnlock()

	return Stats{
		Allowed:  r.stats.Allowed,
		Rejected: r.stats.Rejected,
		Timeouts: r.stats.Timeouts,
	}
}

func (r *RateLimiter) ResetStats() {
	r.stats.mu.Lock()
	defer r.stats.mu.Unlock()

	r.stats.Allowed = 0
	r.stats.Rejected = 0
	r.stats.Timeouts = 0
}

func (r *RateLimiter) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return nil
	}

	r.closed = true
	r.cancel()
	close(r.tokens)

	return nil
}

type TokenBucket struct {
	capacity   int64
	tokens     int64
	refillRate int64
	lastRefill time.Time
	mu         sync.Mutex
}

func NewTokenBucket(capacity, refillRate int64) *TokenBucket {
	return &TokenBucket{
		capacity:   capacity,
		tokens:     capacity,
		refillRate: refillRate,
		lastRefill: time.Now(),
	}
}

func (tb *TokenBucket) Allow() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill()

	if tb.tokens > 0 {
		tb.tokens--
		return true
	}

	return false
}

func (tb *TokenBucket) refill() {
	now := time.Now()
	elapsed := now.Sub(tb.lastRefill)
	tokensToAdd := int64(elapsed.Seconds()) * tb.refillRate

	if tokensToAdd > 0 {
		tb.tokens += tokensToAdd
		if tb.tokens > tb.capacity {
			tb.tokens = tb.capacity
		}
		tb.lastRefill = now
	}
}

func (tb *TokenBucket) Available() int64 {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill()
	return tb.tokens
}
