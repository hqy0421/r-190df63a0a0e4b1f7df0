package cache

import (
	"context"
	"sync"
)

// dedupeGroup collapses concurrent lookups for the same key into a single
// execution. It is used to guarantee that a cold cache miss for an image only
// triggers one actual tag retrieval, no matter how many callers are waiting.
//
// Each caller waits on its own context, so cancelling a single request only
// removes that waiter. The shared lookup keeps running while at least one
// waiter remains, and is cancelled once the last waiter has gone. Entries are
// removed from the group as soon as the lookup finishes (or is abandoned), so
// the group does not retain lookup resources after all callers are done.
type dedupeGroup struct {
	mu    sync.Mutex
	calls map[string]*dedupeCall
}

type dedupeCall struct {
	done chan struct{}

	// val and err are written by the lookup goroutine before done is closed,
	// so they are safe to read after <-done without holding the lock.
	val interface{}
	err error

	// waiters is protected by dedupeGroup.mu.
	waiters int
	cancel  context.CancelFunc
}

func newDedupeGroup() *dedupeGroup {
	return &dedupeGroup{calls: make(map[string]*dedupeCall)}
}

// do runs fn once for all concurrent callers using the same key. If fn has
// already been started for key, callers join that execution instead of
// starting another one.
//
// fn receives a context detached from the caller that happened to start the
// lookup, so a cancellation from that one caller cannot abort the lookup for
// the others. The context is cancelled when the final waiter leaves.
func (g *dedupeGroup) do(
	ctx context.Context,
	key string,
	fn func(context.Context) (interface{}, error),
) (interface{}, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	g.mu.Lock()

	call, exists := g.calls[key]
	if !exists {
		sharedCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		call = &dedupeCall{
			done:    make(chan struct{}),
			waiters: 1,
			cancel:  cancel,
		}
		g.calls[key] = call
		g.mu.Unlock()

		// Execute the shared lookup in its own goroutine so that the caller
		// that happened to start it can still stop waiting (and be replaced
		// by another waiter) without affecting the lookup.
		go func() {
			val, err := fn(sharedCtx)

			g.mu.Lock()
			call.val, call.err = val, err
			if g.calls[key] == call {
				delete(g.calls, key)
			}
			close(call.done)
			g.mu.Unlock()

			cancel()
		}()
	} else {
		call.waiters++
		g.mu.Unlock()
	}

	// Prefer an already-completed lookup over reporting cancellation when both
	// become ready at the same time; the caller's request is finished either
	// way, and returning the result is strictly more useful.
	select {
	case <-call.done:
		return call.val, call.err
	default:
	}

	select {
	case <-call.done:
		return call.val, call.err
	case <-ctx.Done():
		g.mu.Lock()
		call.waiters--
		if call.waiters <= 0 {
			call.cancel()
			// Stop new callers from joining an execution that is already
			// being abandoned. The lookup goroutine still cleans up its own
			// entry when it finishes, checking identity first.
			if g.calls[key] == call {
				delete(g.calls, key)
			}
		}
		g.mu.Unlock()

		return nil, ctx.Err()
	}
}
