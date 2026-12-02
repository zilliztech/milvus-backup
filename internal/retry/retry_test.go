// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License.

package retry

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestOptions(t *testing.T) {
	t.Run("SleepWithinDefaultMax", func(t *testing.T) {
		c := newDefaultConfig()
		Sleep(100 * time.Millisecond)(c)
		assert.Equal(t, 100*time.Millisecond, c.sleep)
		assert.Equal(t, 3*time.Second, c.maxSleepTime)
	})

	t.Run("SleepRaisesMaxSleepTime", func(t *testing.T) {
		c := newDefaultConfig()
		Sleep(2 * time.Second)(c)
		assert.Equal(t, 2*time.Second, c.sleep)
		assert.Equal(t, 4*time.Second, c.maxSleepTime)
	})

	t.Run("MaxSleepTimeLargerThanDoubleSleep", func(t *testing.T) {
		c := newDefaultConfig()
		MaxSleepTime(600 * time.Millisecond)(c)
		assert.Equal(t, 600*time.Millisecond, c.maxSleepTime)
	})

	t.Run("MaxSleepTimeClampedToDoubleSleep", func(t *testing.T) {
		c := newDefaultConfig()
		MaxSleepTime(100 * time.Millisecond)(c)
		assert.Equal(t, 400*time.Millisecond, c.maxSleepTime)
	})
}

func TestDo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := 0
		testFn := func() error {
			if n < 3 {
				n++
				return errors.New("some error")
			}
			return nil
		}

		err := Do(context.Background(), testFn)
		assert.NoError(t, err)
		assert.Equal(t, 3, n)
	})
}

func TestUnrecoverable(t *testing.T) {
	sentinel := errors.New("some error")
	attempts := 0

	err := Do(context.Background(), func() error {
		attempts++
		return Unrecoverable(fmt.Errorf("wrapped: %w", sentinel))
	}, Attempts(3))

	// Do stops immediately and returns the unrecoverable wrapper as-is;
	// errors.Is must still reach the sentinel inside it, or callers cannot match on what failed.
	assert.Equal(t, 1, attempts)
	assert.ErrorIs(t, err, sentinel)
	assert.True(t, IsUnRecoverable(err))
}

func TestExponentialBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		attempts := 0
		testFn := func() error {
			attempts++
			return errors.New("always fail")
		}

		err := Do(context.Background(), testFn) // default 10 attempts
		assert.Error(t, err)
		assert.Equal(t, 10, attempts)
		// 200ms + 400ms + 800ms + 1600ms + 6*3s = 21s
		assert.Equal(t, 21*time.Second, time.Since(start))
	})
}

func TestContextCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		attempts := 0
		testFn := func() error {
			attempts++
			if attempts == 2 {
				cancel()
			}
			return errors.New("some error")
		}

		err := Do(ctx, testFn)
		assert.Error(t, err)
		assert.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, 2, attempts)
	})
}
