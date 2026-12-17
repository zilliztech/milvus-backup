package aimd

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

var (
	errRateLimit = errors.New("rate limit exceeded")
	errBusiness  = errors.New("collection not found")
)

func isTestRateLimit(err error) bool {
	return errors.Is(err, errRateLimit)
}

func noop() error { return nil }

func TestAIMDLimiter_Success(t *testing.T) {
	t.Run("IncreaseRPS", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(1, 10, 5, isTestRateLimit)

			require.NoError(t, limiter.Do(t.Context(), noop))
			assert.Equal(t, 6.0, limiter.CurRPS())
		})
	})

	t.Run("SubOneStep", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(0.01, 10, 0.5, isTestRateLimit)

			require.NoError(t, limiter.Do(t.Context(), noop))
			assert.InDelta(t, 0.6, limiter.CurRPS(), 1e-9)
		})
	})

	t.Run("MaxRPS", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(1, 10, 5, isTestRateLimit)

			for range 10 {
				require.NoError(t, limiter.Do(t.Context(), noop))
			}
			assert.Equal(t, 10.0, limiter.CurRPS())
		})
	})
}

func TestAIMDLimiter_FailureAndRetry(t *testing.T) {
	t.Run("RetriesRateLimitWithHalvedRPSUntilSuccess", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(1, 20, 10, isTestRateLimit)
			start := time.Now()
			attempts := 0

			err := limiter.Do(t.Context(), func() error {
				attempts++
				if attempts <= 2 {
					return errRateLimit
				}
				return nil
			})
			require.NoError(t, err)
			assert.Equal(t, 3, attempts)
			// 10 -> 5 (wait 200ms) -> 2.5 (wait 400ms) -> success (+1 = 3.5).
			assert.Equal(t, 3.5, limiter.CurRPS())
			assert.Equal(t, 600*time.Millisecond, time.Since(start))
		})
	})

	t.Run("MinRPSAndExhaustedAttempts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(1, 10, 5, isTestRateLimit, WithMaxAttempts(6))
			attempts := 0

			err := limiter.Do(t.Context(), func() error {
				attempts++
				return errRateLimit
			})
			require.ErrorIs(t, err, errRateLimit)
			assert.Equal(t, 6, attempts)
			assert.Equal(t, 1.0, limiter.CurRPS())
		})
	})

	t.Run("NonRateLimitErrorFailsFastWithoutChangingRPS", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(1, 10, 5, isTestRateLimit)
			attempts := 0

			err := limiter.Do(t.Context(), func() error {
				attempts++
				return errBusiness
			})
			require.ErrorIs(t, err, errBusiness)
			assert.Equal(t, 1, attempts)
			assert.Equal(t, 5.0, limiter.CurRPS())
		})
	})

	t.Run("NilPredicateFailsFastWithoutPanic", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(1, 10, 5, nil)
			attempts := 0

			err := limiter.Do(t.Context(), func() error {
				attempts++
				return errRateLimit
			})
			require.ErrorIs(t, err, errRateLimit)
			assert.Equal(t, 1, attempts)
			assert.Equal(t, 5.0, limiter.CurRPS())
		})
	})

	t.Run("ConcurrentFailuresAllLand", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(0.5, 100, 64, isTestRateLimit, WithMaxAttempts(1))

			// Let 6 workers pass wait() first, then release them together so
			// all 6 invoke failure() concurrently and exercise the CAS loop.
			const failures = 6
			var arrived sync.WaitGroup
			arrived.Add(failures)
			release := make(chan struct{})
			var done sync.WaitGroup
			for range failures {
				done.Go(func() {
					_ = limiter.Do(t.Context(), func() error {
						arrived.Done()
						<-release
						return errRateLimit
					})
				})
			}
			arrived.Wait()
			close(release)
			done.Wait()

			assert.Equal(t, 1.0, limiter.CurRPS())
		})
	})
}

func TestAIMDLimiter_PacingAndDynamicAdjustment(t *testing.T) {
	t.Run("ContextCancelledBeforeFirstAttempt", func(t *testing.T) {
		limiter := NewLimiter(1, 10, 5, isTestRateLimit)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		calls := 0
		err := limiter.Do(ctx, func() error {
			calls++
			return nil
		})
		assert.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, 0, calls)
	})

	t.Run("ContextCancelledDuringRetryPreservesLastRateLimitError", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(1, 10, 1, isTestRateLimit)
			ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer cancel()

			err := limiter.Do(ctx, func() error {
				return errRateLimit
			})
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.ErrorIs(t, err, errRateLimit)
		})
	})

	t.Run("LeakyBucketPacingWithoutBurstAccumulation", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// Cap maxRPS at 5 so curRPS stays at 5 (200ms interval) across calls.
			limiter := NewLimiter(1, 5, 5, isTestRateLimit)
			start := time.Now()

			require.NoError(t, limiter.Do(t.Context(), noop))
			assert.Equal(t, time.Duration(0), time.Since(start))

			require.NoError(t, limiter.Do(t.Context(), noop))
			assert.Equal(t, 200*time.Millisecond, time.Since(start))

			// Long idle does not accumulate burst tokens: one call passes
			// immediately, and the next still waits 200ms.
			time.Sleep(5 * time.Second)
			afterIdle := time.Now()
			require.NoError(t, limiter.Do(t.Context(), noop))
			assert.Equal(t, time.Duration(0), time.Since(afterIdle))
			require.NoError(t, limiter.Do(t.Context(), noop))
			assert.Equal(t, 200*time.Millisecond, time.Since(afterIdle))
		})
	})

	t.Run("InFlightSuccessWakesLongSleepEarly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(0.01, 50, 0.01, isTestRateLimit) // 100s initial interval
			start := time.Now()

			inFlight := make(chan struct{})
			finishFirst := make(chan struct{})
			firstDone := make(chan error, 1)
			go func() {
				firstDone <- limiter.Do(t.Context(), func() error {
					close(inFlight)
					<-finishFirst
					return nil
				})
			}()
			<-inFlight

			// Second caller enters wait() while curRPS is still 0.01 (100s).
			secondDone := make(chan error, 1)
			go func() {
				secondDone <- limiter.Do(t.Context(), noop)
			}()
			synctest.Wait()

			// At 200ms the first RPC finishes and raises curRPS from 0.01 to 0.11
			// (~9.09s interval), waking the 100s timer early.
			time.Sleep(200 * time.Millisecond)
			close(finishFirst)
			require.NoError(t, <-firstDone)

			newRPS := limiter.CurRPS()
			expectedSecondAt := time.Duration(float64(time.Second) / newRPS)
			require.NoError(t, <-secondDone)
			assert.Equal(t, expectedSecondAt, time.Since(start))
		})
	})

	t.Run("InFlightFailureExtendsSleepingWaiter", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(1, 50, 10, isTestRateLimit, WithMaxAttempts(1)) // 100ms initial interval
			start := time.Now()

			inFlight := make(chan struct{})
			failFirst := make(chan struct{})
			firstDone := make(chan error, 1)
			go func() {
				firstDone <- limiter.Do(t.Context(), func() error {
					close(inFlight)
					<-failFirst
					return errRateLimit
				})
			}()
			<-inFlight

			secondDone := make(chan error, 1)
			go func() {
				secondDone <- limiter.Do(t.Context(), noop)
			}()
			synctest.Wait()

			// At 20ms the first RPC hits rate limit, halving curRPS to 5 (200ms).
			time.Sleep(20 * time.Millisecond)
			close(failFirst)
			require.ErrorIs(t, <-firstDone, errRateLimit)

			require.NoError(t, <-secondDone)
			assert.Equal(t, 200*time.Millisecond, time.Since(start))
		})
	})

	t.Run("CanceledHeadOfLineHandsRemainingWaitToNextCaller", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			limiter := NewLimiter(1, 1, 1, isTestRateLimit) // fixed 1s interval
			start := time.Now()

			require.NoError(t, limiter.Do(t.Context(), noop))

			ctxA, cancelA := context.WithCancel(t.Context())
			errA := make(chan error, 1)
			go func() {
				errA <- limiter.Do(ctxA, noop)
			}()
			synctest.Wait()

			errB := make(chan error, 1)
			go func() {
				errB <- limiter.Do(t.Context(), noop)
			}()
			synctest.Wait()

			time.Sleep(300 * time.Millisecond)
			cancelA()
			require.ErrorIs(t, <-errA, context.Canceled)
			assert.Equal(t, 300*time.Millisecond, time.Since(start))

			require.NoError(t, <-errB)
			assert.Equal(t, time.Second, time.Since(start))
		})
	})
}
