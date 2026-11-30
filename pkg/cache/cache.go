package cache

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/jetstack/version-checker/pkg/api"
	"github.com/patrickmn/go-cache"
)

// Cache is a generic cache store - that supports a handler
type Cache struct {
	log     *logrus.Entry
	handler Handler

	store *cache.Cache
	group *dedupeGroup
}

// Handler is an interface for implementations of the cache fetch.
type Handler interface {
	// Fetch should fetch an item by the given index and options
	Fetch(ctx context.Context, index string, opts *api.Options) (interface{}, error)
}

// New returns a new generic Cache.
func New(log *logrus.Entry, timeout time.Duration, handler Handler) *Cache {
	c := &Cache{
		log:     log.WithField("cache", "handler"),
		handler: handler,
		store:   cache.New(timeout, timeout*2),
		group:   newDedupeGroup(),
	}
	// Set our Cleanup hook
	c.store.OnEvicted(c.cleanup)
	return c
}

func (c *Cache) cleanup(key string, obj interface{}) {
	c.log.Debugf("removing item from cache: %q", key)
}

func (c *Cache) Shutdown() {
	c.store.Flush()
}

// Get returns the cache item from the store given the index. Will populate
// the cache if the index does not currently exist.
//
// Concurrent misses for the same index are collapsed into a single Fetch, so
// a cold lookup only performs the underlying work once. A Fetch error is never
// committed, leaving the index empty so a later call can try again. Waiting
// callers are independent: cancellation only removes the caller that asked to
// stop, while the shared lookup continues for the remaining waiters.
func (c *Cache) Get(ctx context.Context, index string, fetchIndex string, opts *api.Options) (item interface{}, err error) {
	item, found := c.store.Get(index)
	if found {
		c.log.Debugf("found: %q", index)
		return item, nil
	}

	item, err = c.group.do(ctx, index, func(fetchCtx context.Context) (interface{}, error) {
		// Another lookup may have committed the item between the check above
		// and registering with the group.
		if item, found := c.store.Get(index); found {
			return item, nil
		}

		// Fetch a new item to commit
		item, err := c.handler.Fetch(fetchCtx, fetchIndex, opts)
		if err != nil {
			return nil, err
		}

		// Commit to the cache only on success.
		c.log.Debugf("committing item: %q", index)
		c.store.Set(index, item, cache.DefaultExpiration)

		return item, nil
	})
	if err != nil {
		return nil, err
	}

	c.log.Debugf("found: %q", index)

	return item, nil
}

func (c *Cache) Update(index string, item interface{}) {
	c.store.SetDefault(index, item)
}
func (c *Cache) Delete(index string) {
	c.store.Delete(index)
}
