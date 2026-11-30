package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jetstack/version-checker/pkg/api"
)

type fakeHandler struct {
	calls atomic.Int32
	fn    func(context.Context, string, *api.Options) (interface{}, error)
}

func (h *fakeHandler) Fetch(ctx context.Context, index string, opts *api.Options) (interface{}, error) {
	h.calls.Add(1)
	return h.fn(ctx, index, opts)
}

func newTestCache(t *testing.T, timeout time.Duration, handler Handler) *Cache {
	t.Helper()
	return New(logrus.NewEntry(logrus.New()), timeout, handler)
}

// waitForWaiters blocks until the in-flight lookup for key has the given
// number of waiters (or the timeout expires), returning the observed count.
func waitForWaiters(c *Cache, key string, want int) int {
	deadline := time.Now().Add(2 * time.Second)
	for {
		c.group.mu.Lock()
		call := c.group.calls[key]
		var got int
		if call != nil {
			got = call.waiters
		}
		c.group.mu.Unlock()

		if got == want || time.Now().After(deadline) {
			return got
		}
		time.Sleep(time.Millisecond)
	}
}

func TestGetDeduplicatesConcurrentMisses(t *testing.T) {
	t.Parallel()

	var (
		once    sync.Once
		started = make(chan struct{})
	)
	handler := &fakeHandler{}
	handler.fn = func(ctx context.Context, _ string, _ *api.Options) (interface{}, error) {
		once.Do(func() { close(started) })
		<-ctx.Done()
		return nil, ctx.Err()
	}

	c := newTestCache(t, time.Minute, handler)
	release := make(chan struct{})
	handler.fn = func(ctx context.Context, _ string, _ *api.Options) (interface{}, error) {
		once.Do(func() { close(started) })
		select {
		case <-release:
			return "value", nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	const callers = 8
	results := make([]interface{}, callers)
	errs := make([]error, callers)

	var wg sync.WaitGroup
	begin := make(chan struct{})
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-begin
			results[i], errs[i] = c.Get(context.Background(), "image:tag", "image:tag", nil)
		}(i)
	}

	close(begin)

	// Wait for the leader to start fetching, then for every other caller to
	// join the same in-flight lookup.
	<-started
	if got := waitForWaiters(c, "image:tag", callers); got != callers {
		t.Fatalf("expected %d waiters on the shared lookup, got %d", callers, got)
	}

	close(release)
	wg.Wait()

	assert.EqualValues(t, 1, handler.calls.Load(), "concurrent cold misses must fetch tags only once")
	for i := 0; i < callers; i++ {
		require.NoError(t, errs[i])
		assert.Equal(t, "value", results[i])
	}

	// The lookup resource must be reclaimed once all callers are done.
	c.group.mu.Lock()
	_, stillPresent := c.group.calls["image:tag"]
	c.group.mu.Unlock()
	assert.False(t, stillPresent, "dedupe entry should be removed after the lookup completes")
}

func TestGetCancelledWaiterDoesNotAffectOthers(t *testing.T) {
	t.Parallel()

	var (
		once    sync.Once
		started = make(chan struct{})
	)
	release := make(chan struct{})
	handler := &fakeHandler{fn: func(ctx context.Context, _ string, _ *api.Options) (interface{}, error) {
		once.Do(func() { close(started) })
		select {
		case <-release:
			return "value", nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}

	c := newTestCache(t, time.Minute, handler)

	ctxCancelled, cancelFirst := context.WithCancel(context.Background())
	type result struct {
		val interface{}
		err error
	}
	first := make(chan result, 1)
	second := make(chan result, 1)

	go func() {
		val, err := c.Get(ctxCancelled, "image:tag", "image:tag", nil)
		first <- result{val, err}
	}()

	<-started
	go func() {
		val, err := c.Get(context.Background(), "image:tag", "image:tag", nil)
		second <- result{val, err}
	}()

	// Once the second caller has joined, cancelling the first must leave the
	// member of the wait group untouched.
	if got := waitForWaiters(c, "image:tag", 2); got != 2 {
		t.Fatalf("expected 2 waiters, got %d", got)
	}
	cancelFirst()

	got := <-first
	require.ErrorIs(t, got.err, context.Canceled)
	assert.Nil(t, got.val)

	close(release)

	got = <-second
	require.NoError(t, got.err)
	assert.Equal(t, "value", got.val)

	assert.EqualValues(t, 1, handler.calls.Load(), "the surviving waiter must reuse the in-flight fetch")
}

func TestGetCancellingAllWaitersCancelsLookup(t *testing.T) {
	t.Parallel()

	handler := &fakeHandler{fn: func(ctx context.Context, _ string, _ *api.Options) (interface{}, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	c := newTestCache(t, time.Minute, handler)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := c.Get(ctx, "image:tag", "image:tag", nil)
		done <- err
	}()

	if got := waitForWaiters(c, "image:tag", 1); got != 1 {
		t.Fatalf("expected 1 waiter, got %d", got)
	}
	cancel()

	require.ErrorIs(t, <-done, context.Canceled)

	// The abandoned lookup must be forgotten so a later caller performs a
	// fresh fetch.
	handler.fn = func(context.Context, string, *api.Options) (interface{}, error) {
		return "recovered", nil
	}
	val, err := c.Get(context.Background(), "image:tag", "image:tag", nil)
	require.NoError(t, err)
	assert.Equal(t, "recovered", val)
	assert.EqualValues(t, 2, handler.calls.Load())
}

func TestGetDoesNotCacheErrors(t *testing.T) {
	t.Parallel()

	handler := &fakeHandler{fn: func(_ context.Context, _ string, _ *api.Options) (interface{}, error) {
		return nil, errors.New("registry unavailable")
	}}
	c := newTestCache(t, time.Minute, handler)

	_, err := c.Get(context.Background(), "image:tag", "image:tag", nil)
	require.Error(t, err)

	handler.fn = func(context.Context, string, *api.Options) (interface{}, error) {
		return "value", nil
	}

	val, err := c.Get(context.Background(), "image:tag", "image:tag", nil)
	require.NoError(t, err)
	assert.Equal(t, "value", val)

	assert.EqualValues(t, 2, handler.calls.Load(), "a failed lookup must not be served from the cache")
}
