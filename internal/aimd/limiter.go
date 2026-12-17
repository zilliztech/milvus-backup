package aimd

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/atomic"
)

const maxAttempts = 20

// Limiter paces requests with a goroutine-free leaky bucket and adjusts its
// rate via Additive Increase Multiplicative Decrease.
type Limiter struct {
	minRPS      float64
	maxRPS      float64
	curRPS      atomic.Float64
	isRateLimit func(error) bool

	gate   chan struct{} // capacity 1: serializes head-of-line wait and guards last
	recalc chan struct{} // capacity 1: wakes head-of-line waiter when curRPS increases
	last   time.Time
}

func NewLimiter(minRPS, maxRPS, initRPS float64, isRateLimit func(error) bool) *Limiter {
	a := &Limiter{
		minRPS:      minRPS,
		maxRPS:      maxRPS,
		isRateLimit: isRateLimit,
		gate:        make(chan struct{}, 1),
		recalc:      make(chan struct{}, 1),
	}
	a.curRPS.Store(initRPS)
	a.gate <- struct{}{}

	return a
}

// Do paces fn, updates the AIMD rate, and retries on rate-limit errors.
// Non-rate-limit errors return immediately without changing curRPS.
func (a *Limiter) Do(ctx context.Context, fn func() error) error {
	var lastErr error
	for range maxAttempts {
		if err := a.wait(ctx); err != nil {
			if lastErr != nil {
				return errors.Join(lastErr, err)
			}
			return err
		}

		err := fn()
		if err == nil {
			a.success()
			return nil
		}
		if a.isRateLimit == nil || !a.isRateLimit(err) {
			return err
		}

		a.failure()
		lastErr = err
	}

	return fmt.Errorf("aimd_limiter: exhausted %d attempts: %w", maxAttempts, lastErr)
}

func (a *Limiter) wait(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("aimd_limiter: context canceled: %w", err)
	}

	select {
	case <-a.gate:
	case <-ctx.Done():
		return fmt.Errorf("aimd_limiter: context canceled: %w", ctx.Err())
	}
	defer func() { a.gate <- struct{}{} }()

	if !a.last.IsZero() {
		for {
			every := time.Duration(float64(time.Second) / a.curRPS.Load())
			wait := time.Until(a.last.Add(every))
			if wait <= 0 {
				break
			}

			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-a.recalc:
				timer.Stop()
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("aimd_limiter: context canceled: %w", ctx.Err())
			}
		}
	}

	a.last = time.Now()
	return nil
}

func (a *Limiter) success() {
	for {
		oldRPS := a.curRPS.Load()
		if oldRPS >= a.maxRPS {
			return
		}

		newRPS := oldRPS + 1
		if oldRPS < 1 {
			newRPS = oldRPS + 0.1
		}

		if a.curRPS.CompareAndSwap(oldRPS, newRPS) {
			select {
			case a.recalc <- struct{}{}:
			default:
			}
			return
		}
	}
}

func (a *Limiter) failure() {
	for {
		oldRPS := a.curRPS.Load()
		newRPS := oldRPS / 2
		if newRPS <= a.minRPS {
			newRPS = a.minRPS
		}

		if newRPS == oldRPS || a.curRPS.CompareAndSwap(oldRPS, newRPS) {
			return
		}
	}
}

func (a *Limiter) CurRPS() float64 { return a.curRPS.Load() }
