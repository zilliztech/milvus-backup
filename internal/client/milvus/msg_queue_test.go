package milvus

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newMsg(tt uint64) *commonpb.ImmutableMessage {
	return &commonpb.ImmutableMessage{
		Properties: map[string]string{
			_messageKeyTT: message.EncodeUint64(tt),
		},
	}
}

func msgTT(t *testing.T, m *commonpb.ImmutableMessage) uint64 {
	t.Helper()
	tt, err := GetTT(m)
	require.NoError(t, err)
	return tt
}

type readNextResult struct {
	msg *commonpb.ImmutableMessage
	err error
}

func TestMemMsgQueue_EnqueueReadNext(t *testing.T) {
	q := newMemMsgQueue()
	ctx := context.Background()

	require.NoError(t, q.Enqueue(ctx, newMsg(1), newMsg(2), newMsg(3)))

	for i := uint64(1); i <= 3; i++ {
		m, err := q.ReadNext(ctx)
		require.NoError(t, err)
		assert.Equal(t, i, msgTT(t, m))
	}
}

func TestMemMsgQueue_ReadNextBlocksUntilEnqueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newMemMsgQueue()

		got := make(chan readNextResult, 1)
		go func() {
			m, err := q.ReadNext(context.Background())
			got <- readNextResult{msg: m, err: err}
		}()

		// ReadNext must be durably blocked on the cond — nothing in got yet.
		synctest.Wait()
		select {
		case <-got:
			require.FailNow(t, "ReadNext returned before Enqueue")
		default:
		}

		require.NoError(t, q.Enqueue(context.Background(), newMsg(42)))
		synctest.Wait()
		res := <-got
		require.NoError(t, res.err)
		assert.Equal(t, uint64(42), msgTT(t, res.msg))
	})
}

func TestMemMsgQueue_ReadNextCancelsOnCtx(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newMemMsgQueue()
		ctx, cancel := context.WithCancel(context.Background())

		done := make(chan error, 1)
		go func() {
			_, err := q.ReadNext(ctx)
			done <- err
		}()

		synctest.Wait()
		cancel()
		synctest.Wait()
		assert.ErrorIs(t, <-done, context.Canceled)
	})
}

func TestMemMsgQueue_ConfirmDropsPrefixAndAdjustsReadIdx(t *testing.T) {
	q := newMemMsgQueue()
	ctx := context.Background()

	require.NoError(t, q.Enqueue(ctx, newMsg(1), newMsg(2), newMsg(3), newMsg(4)))
	// Read two messages so readIdx = 2.
	_, err := q.ReadNext(ctx)
	require.NoError(t, err)
	_, err = q.ReadNext(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, q.readIdx)

	// Confirm tt=3 — drops the first 3 messages; readIdx clamps to 0.
	dropped := q.Confirm(3)
	assert.Equal(t, 3, dropped)
	assert.Len(t, q.buf, 1)
	assert.Equal(t, 0, q.readIdx)

	// The remaining message is tt=4.
	m, err := q.ReadNext(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(4), msgTT(t, m))
}

func TestMemMsgQueue_ConfirmNoopOnUnknownTT(t *testing.T) {
	q := newMemMsgQueue()
	ctx := context.Background()

	require.NoError(t, q.Enqueue(ctx, newMsg(10), newMsg(20)))
	assert.Equal(t, 0, q.Confirm(5)) // lower than any buffered tt
	assert.Len(t, q.buf, 2)
}

func TestMemMsgQueue_SeekToHeadReplays(t *testing.T) {
	q := newMemMsgQueue()
	ctx := context.Background()

	require.NoError(t, q.Enqueue(ctx, newMsg(1), newMsg(2)))
	_, err := q.ReadNext(ctx)
	require.NoError(t, err)
	_, err = q.ReadNext(ctx)
	require.NoError(t, err)
	// Both consumed, none confirmed → still in buf.
	assert.Equal(t, 2, q.readIdx)

	q.SeekToHead()
	assert.Equal(t, 0, q.readIdx)

	// Replay both.
	m, err := q.ReadNext(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), msgTT(t, m))
	m, err = q.ReadNext(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), msgTT(t, m))
}

func TestMemMsgQueue_SeekToHeadWakesWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newMemMsgQueue()
		ctx := context.Background()

		require.NoError(t, q.Enqueue(ctx, newMsg(1)))
		_, err := q.ReadNext(ctx) // readIdx = 1, nothing pending
		require.NoError(t, err)

		got := make(chan readNextResult, 1)
		go func() {
			m, err := q.ReadNext(ctx)
			got <- readNextResult{msg: m, err: err}
		}()

		synctest.Wait()
		q.SeekToHead()
		synctest.Wait()
		res := <-got
		require.NoError(t, res.err)
		assert.Equal(t, uint64(1), msgTT(t, res.msg))
	})
}

func TestMemMsgQueue_Head(t *testing.T) {
	q := newMemMsgQueue()
	ctx := context.Background()

	_, _, ok := q.Head()
	assert.False(t, ok)

	require.NoError(t, q.Enqueue(ctx, newMsg(1), newMsg(2), newMsg(3)))
	head, n, ok := q.Head()
	require.True(t, ok)
	assert.Equal(t, 3, n)
	assert.Equal(t, uint64(1), msgTT(t, head))

	// Confirming a prefix advances the head. The read cursor is irrelevant.
	_, err := q.ReadNext(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, q.Confirm(1))
	head, n, ok = q.Head()
	require.True(t, ok)
	assert.Equal(t, 2, n)
	assert.Equal(t, uint64(2), msgTT(t, head))

	before, beforeN, beforeOK := q.Head()
	q.SeekToHead()
	head, n, ok = q.Head()
	assert.Equal(t, beforeOK, ok)
	assert.Equal(t, beforeN, n)
	assert.Equal(t, msgTT(t, before), msgTT(t, head))
}

func TestMemMsgQueue_WaitEmpty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newMemMsgQueue()
		ctx := context.Background()

		// Empty queue — WaitEmpty returns immediately.
		require.NoError(t, q.WaitEmpty(ctx))

		require.NoError(t, q.Enqueue(ctx, newMsg(1), newMsg(2)))

		done := make(chan error, 1)
		go func() { done <- q.WaitEmpty(ctx) }()

		synctest.Wait()
		select {
		case <-done:
			require.FailNow(t, "WaitEmpty returned before queue drained")
		default:
		}

		assert.Equal(t, 2, q.Confirm(2))
		synctest.Wait()
		assert.NoError(t, <-done)
	})
}

func TestMemMsgQueue_WaitEmptyCancelsOnCtx(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newMemMsgQueue()
		require.NoError(t, q.Enqueue(context.Background(), newMsg(1)))

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- q.WaitEmpty(ctx) }()

		synctest.Wait()
		cancel()
		synctest.Wait()
		assert.ErrorIs(t, <-done, context.Canceled)
	})
}

// TestMemMsgQueue_ReplayCycle simulates the reconnect flow: enqueue, consume,
// partial confirm, SeekToHead, re-consume the remainder, final confirm.
func TestMemMsgQueue_ReplayCycle(t *testing.T) {
	q := newMemMsgQueue()
	ctx := context.Background()

	require.NoError(t, q.Enqueue(ctx, newMsg(1), newMsg(2), newMsg(3)))

	// Sender ships all three.
	for range 3 {
		_, err := q.ReadNext(ctx)
		require.NoError(t, err)
	}

	// Broker confirms only up to tt=1.
	assert.Equal(t, 1, q.Confirm(1))
	assert.Len(t, q.buf, 2)

	// Stream breaks; outer loop calls SeekToHead and replays from tt=2.
	q.SeekToHead()
	m, err := q.ReadNext(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), msgTT(t, m))
	m, err = q.ReadNext(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), msgTT(t, m))

	// Final confirm drains.
	assert.Equal(t, 2, q.Confirm(3))
	assert.NoError(t, q.WaitEmpty(ctx))
}

// TestMemMsgQueue_ConcurrentProducerConsumer stresses the queue with a
// producer and a consumer running in parallel, then confirms everything.
func TestMemMsgQueue_ConcurrentProducerConsumer(t *testing.T) {
	q := newMemMsgQueue()
	ctx := t.Context()

	const n = 500
	got := make([]*commonpb.ImmutableMessage, 0, n)

	var wg sync.WaitGroup
	wg.Go(func() {
		for i := uint64(1); i <= n; i++ {
			assert.NoError(t, q.Enqueue(ctx, newMsg(i)))
		}
	})

	wg.Go(func() {
		for range n {
			m, err := q.ReadNext(ctx)
			assert.NoError(t, err)
			got = append(got, m)
		}
	})

	wg.Wait()
	require.Len(t, got, n)
	for i, m := range got {
		assert.Equal(t, uint64(i+1), msgTT(t, m), fmt.Sprintf("unexpected tt at seq %d", i+1))
	}
	assert.Equal(t, n, q.Confirm(n))
	assert.NoError(t, q.WaitEmpty(ctx))
}
