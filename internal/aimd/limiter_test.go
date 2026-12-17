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

func isTestRateLimit(err error) bool { return errors.Is(err, errRateLimit) }
func noop() error                    { return nil }

func TestAIMDLimiter_RPS(t *testing.T) {
	t.Run("AdditiveIncreaseAndCap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sub := NewLimiter(0.01, 10, 0.5, isTestRateLimit)
			require.NoError(t, sub.Do(t.Context(), noop))
			assert.InDelta(t, 0.6, sub.CurRPS(), 1e-9)

			lim := NewLimiter(1, 7, 5, isTestRateLimit)
			require.NoError(t, lim.Do(t.Context(), noop))
			assert.Equal(t, 6.0, lim.CurRPS())
			for range 5 {
				require.NoError(t, lim.Do(t.Context(), noop))
			}
			assert.Equal(t, 7.0, lim.CurRPS())
		})
	})

	t.Run("MultiplicativeDecreaseRetryAndFloor", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			lim := NewLimiter(1, 20, 10, isTestRateLimit)
			start := time.Now()
			attempts := 0
			err := lim.Do(t.Context(), func() error {
				attempts++
				if attempts <= 2 {
					return errRateLimit
				}
				return nil
			})
			require.NoError(t, err)
			assert.Equal(t, 3, attempts)
			assert.Equal(t, 3.5, lim.CurRPS()) // 10 -> 5 (200ms) -> 2.5 (400ms) -> +1 = 3.5
			assert.Equal(t, 600*time.Millisecond, time.Since(start))

			exhausted := 0
			err = lim.Do(t.Context(), func() error {
				exhausted++
				return errRateLimit
			})
			require.ErrorIs(t, err, errRateLimit)
			assert.Equal(t, maxAttempts, exhausted)
			assert.Equal(t, 1.0, lim.CurRPS())
		})
	})

	t.Run("NonRateLimitErrorFailsFastWithoutChangingRPS", func(t *testing.T) {
		lim := NewLimiter(1, 10, 5, isTestRateLimit)
		attempts := 0
		err := lim.Do(t.Context(), func() error {
			attempts++
			return errBusiness
		})
		require.ErrorIs(t, err, errBusiness)
		assert.Equal(t, 1, attempts)
		assert.Equal(t, 5.0, lim.CurRPS())
	})

	t.Run("ConcurrentFailuresAllLand", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			lim := NewLimiter(0.5, 100, 64, isTestRateLimit)
			ctx, cancel := context.WithCancel(t.Context())

			const workers = 6
			var arrived, done sync.WaitGroup
			arrived.Add(workers)
			release := make(chan struct{})
			for range workers {
				done.Go(func() {
					_ = lim.Do(ctx, func() error {
						arrived.Done()
						<-release
						return errRateLimit
					})
				})
			}
			arrived.Wait()
			cancel() // stop each worker after its first failure()
			close(release)
			done.Wait()

			assert.Equal(t, 1.0, lim.CurRPS())
		})
	})
}

func TestAIMDLimiter_Pacing(t *testing.T) {
	t.Run("ContextCancellation", func(t *testing.T) {
		lim := NewLimiter(1, 10, 5, isTestRateLimit)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		calls := 0
		assert.ErrorIs(t, lim.Do(ctx, func() error { calls++; return nil }), context.Canceled)
		assert.Zero(t, calls)

		synctest.Test(t, func(t *testing.T) {
			lim := NewLimiter(1, 10, 1, isTestRateLimit)
			tctx, tcancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer tcancel()
			err := lim.Do(tctx, func() error { return errRateLimit })
			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.ErrorIs(t, err, errRateLimit)
		})
	})

	t.Run("LeakyBucketWithoutBurst", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			lim := NewLimiter(1, 5, 5, isTestRateLimit) // fixed 200ms interval
			start := time.Now()
			require.NoError(t, lim.Do(t.Context(), noop))
			assert.Zero(t, time.Since(start))
			require.NoError(t, lim.Do(t.Context(), noop))
			assert.Equal(t, 200*time.Millisecond, time.Since(start))

			time.Sleep(5 * time.Second)
			afterIdle := time.Now()
			require.NoError(t, lim.Do(t.Context(), noop))
			assert.Zero(t, time.Since(afterIdle))
			require.NoError(t, lim.Do(t.Context(), noop))
			assert.Equal(t, 200*time.Millisecond, time.Since(afterIdle))
		})
	})

	t.Run("InFlightSuccessWakesLongSleepEarly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			lim := NewLimiter(0.01, 50, 0.01, isTestRateLimit) // 100s initial interval
			start := time.Now()

			inFlight, finishFirst := make(chan struct{}), make(chan struct{})
			firstDone, secondDone := make(chan error, 1), make(chan error, 1)
			go func() {
				firstDone <- lim.Do(t.Context(), func() error {
					close(inFlight)
					<-finishFirst
					return nil
				})
			}()
			<-inFlight
			go func() { secondDone <- lim.Do(t.Context(), noop) }()
			synctest.Wait()

			time.Sleep(200 * time.Millisecond)
			close(finishFirst)
			require.NoError(t, <-firstDone)

			want := time.Duration(float64(time.Second) / lim.CurRPS())
			require.NoError(t, <-secondDone)
			assert.Equal(t, want, time.Since(start))
		})
	})

	t.Run("InFlightFailureExtendsSleep", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			lim := NewLimiter(1, 50, 10, isTestRateLimit) // 100ms initial interval
			start := time.Now()

			ctx1, cancel1 := context.WithCancel(t.Context())
			inFlight, failFirst := make(chan struct{}), make(chan struct{})
			firstDone, secondDone := make(chan error, 1), make(chan error, 1)
			go func() {
				firstDone <- lim.Do(ctx1, func() error {
					close(inFlight)
					<-failFirst
					cancel1()
					return errRateLimit
				})
			}()
			<-inFlight
			go func() { secondDone <- lim.Do(t.Context(), noop) }()
			synctest.Wait()

			time.Sleep(20 * time.Millisecond)
			close(failFirst)
			require.ErrorIs(t, <-firstDone, errRateLimit)

			require.NoError(t, <-secondDone)
			assert.Equal(t, 200*time.Millisecond, time.Since(start))
		})
	})

	t.Run("CanceledHeadHandsRemainingWaitToNextCaller", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			lim := NewLimiter(1, 1, 1, isTestRateLimit)
			start := time.Now()
			require.NoError(t, lim.Do(t.Context(), noop))

			ctxA, cancelA := context.WithCancel(t.Context())
			errA, errB := make(chan error, 1), make(chan error, 1)
			go func() { errA <- lim.Do(ctxA, noop) }()
			synctest.Wait()
			go func() { errB <- lim.Do(t.Context(), noop) }()
			synctest.Wait()

			time.Sleep(300 * time.Millisecond)
			cancelA()
			require.ErrorIs(t, <-errA, context.Canceled)
			require.NoError(t, <-errB)
			assert.Equal(t, time.Second, time.Since(start))
		})
	})
}
