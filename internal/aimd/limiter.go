package aimd

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/atomic"
)

const defaultMaxAttempts = 20

// Option configures a Limiter.
type Option func(*Limiter)

// WithMaxAttempts sets the maximum number of attempts Do makes when fn keeps
// failing with a rate-limit error. Values <= 0 are ignored.
func WithMaxAttempts(attempts int) Option {
	return func(a *Limiter) {
		if attempts > 0 {
			a.maxAttempts = attempts
		}
	}
}

// Limiter is an implementation of Additive Increase Multiplicative Decrease algorithm.
// It uses a goroutine-free leaky bucket to pace requests, so callers do not need to close it.
type Limiter struct {
	minRPS      float64
	maxRPS      float64
	curRPS      atomic.Float64
	maxAttempts int
	isRateLimit func(error) bool

	// gate (capacity 1) serializes the head-of-line waiter and guards last.
	// Queued callers block on gate without pre-calculating sleep durations so
	// they always observe the latest curRPS when their turn arrives.
	gate chan struct{}
	// recalc (capacity 1) wakes the head-of-line waiter early when success
	// raises curRPS during a long wait.
	recalc chan struct{}
	last   time.Time
}

func NewLimiter(minRPS, maxRPS, initRPS float64, isRateLimit func(error) bool, opts ...Option) *Limiter {
	a := &Limiter{
		minRPS:      minRPS,
		maxRPS:      maxRPS,
		maxAttempts: defaultMaxAttempts,
		isRateLimit: isRateLimit,
		gate:        make(chan struct{}, 1),
		recalc:      make(chan struct{}, 1),
	}
	for _, opt := range opts {
		opt(a)
	}
	a.curRPS.Store(initRPS)
	a.gate <- struct{}{}

	return a
}

// Do paces fn through the leaky bucket, adjusts the rate via AIMD, and retries
// automatically when fn fails with an error matching isRateLimit. Non-rate-limit
// errors return immediately without altering the current RPS.
func (a *Limiter) Do(ctx context.Context, fn func() error) error {
	var lastErr error
	for range a.maxAttempts {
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

	return fmt.Errorf("aimd_limiter: exhausted %d attempts: %w", a.maxAttempts, lastErr)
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
