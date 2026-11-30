package search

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
	"github.com/jetstack/version-checker/pkg/version"
)

// countingClient is a client.ClientHandler whose tag retrieval can be gated
// and whose call count is observable.
type countingClient struct {
	calls atomic.Int32

	mu       sync.Mutex
	started  chan struct{}
	release  chan struct{}
	tags     []api.ImageTag
	err      error
	startOne sync.Once
}

func newCountingClient(tags []api.ImageTag) *countingClient {
	return &countingClient{
		started: make(chan struct{}),
		release: make(chan struct{}),
		tags:    tags,
	}
}

func (c *countingClient) Tags(ctx context.Context, _ string) ([]api.ImageTag, error) {
	c.calls.Add(1)
	c.startOne.Do(func() { close(c.started) })

	if c.release != nil {
		select {
		case <-c.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tags, c.err
}

func (c *countingClient) setOutcome(tags []api.ImageTag, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.tags, c.err = tags, err
}

func (c *countingClient) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-c.started:
	case <-time.After(2 * time.Second):
		t.Fatal("tag retrieval did not start")
	}
}

func newTestSearch(client *countingClient) *Search {
	log := logrus.NewEntry(logrus.New())
	return New(log, time.Minute, version.New(log, client, time.Minute))
}

var testTags = []api.ImageTag{
	{Tag: "v1.1.0", Timestamp: time.Unix(100, 0)},
	{Tag: "v2.0.0", Timestamp: time.Unix(200, 0)},
}

func TestLatestImageDeduplicatesConcurrentColdLookups(t *testing.T) {
	t.Parallel()

	client := newCountingClient(testTags)
	s := newTestSearch(client)
	opts := &api.Options{}

	const callers = 6
	type result struct {
		tag *api.ImageTag
		err error
	}
	results := make([]result, callers)

	var wg sync.WaitGroup
	begin := make(chan struct{})
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-begin
			tag, err := s.LatestImage(context.Background(), "docker.io/example/image", opts)
			results[i] = result{tag, err}
		}(i)
	}

	close(begin)
	client.waitStarted(t)

	// Give the other callers a chance to join the in-flight lookup before it
	// is allowed to complete.
	time.Sleep(50 * time.Millisecond)
	close(client.release)
	wg.Wait()

	assert.EqualValues(t, 1, client.calls.Load(), "the tag list should be retrieved once for concurrent cold lookups")
	for i := 0; i < callers; i++ {
		require.NoError(t, results[i].err)
		require.NotNil(t, results[i].tag)
		assert.Equal(t, "v2.0.0", results[i].tag.Tag)
	}
}

func TestLatestImageDifferentOptionsGetDistinctResultsFromOneFetch(t *testing.T) {
	t.Parallel()

	client := newCountingClient(testTags)
	s := newTestSearch(client)

	majorOne := int64(1)
	majorTwo := int64(2)
	optsOne := &api.Options{PinMajor: &majorOne}
	optsTwo := &api.Options{PinMajor: &majorTwo}

	var (
		wg       sync.WaitGroup
		tagOne   *api.ImageTag
		tagTwo   *api.ImageTag
		errOne   error
		errTwo   error
		startBar = make(chan struct{})
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-startBar
		tagOne, errOne = s.LatestImage(context.Background(), "docker.io/example/image", optsOne)
	}()
	go func() {
		defer wg.Done()
		<-startBar
		tagTwo, errTwo = s.LatestImage(context.Background(), "docker.io/example/image", optsTwo)
	}()

	close(startBar)
	client.waitStarted(t)
	time.Sleep(50 * time.Millisecond)
	close(client.release)
	wg.Wait()

	require.NoError(t, errOne)
	require.NoError(t, errTwo)
	require.NotNil(t, tagOne)
	require.NotNil(t, tagTwo)
	assert.Equal(t, "v1.1.0", tagOne.Tag, "pinned major 1 must keep its own effective result")
	assert.Equal(t, "v2.0.0", tagTwo.Tag, "pinned major 2 must keep its own effective result")

	assert.EqualValues(t, 1, client.calls.Load(), "different options for the same image still share the tag retrieval")
}

func TestLatestImageResultsAreIsolatedBetweenCallers(t *testing.T) {
	t.Parallel()

	client := newCountingClient(testTags)
	client.release = nil
	s := newTestSearch(client)
	opts := &api.Options{}

	first, err := s.LatestImage(context.Background(), "docker.io/example/image", opts)
	require.NoError(t, err)
	require.NotNil(t, first)

	// Comparisons may annotate the tag (e.g. append the current SHA) on
	// equal versions. That mutation must not leak into another caller's
	// result, nor back into the shared cached entry.
	first.Tag = "v2.0.0@deadbeef"

	second, err := s.LatestImage(context.Background(), "docker.io/example/image", opts)
	require.NoError(t, err)
	require.NotNil(t, second)
	assert.Equal(t, "v2.0.0", second.Tag)

	assert.EqualValues(t, 1, client.calls.Load(), "the cached lookup should be reused")
}

func TestLatestImageFailedLookupIsRetried(t *testing.T) {
	t.Parallel()

	client := newCountingClient(testTags)
	client.release = nil
	s := newTestSearch(client)

	client.setOutcome(nil, errors.New("registry unavailable"))
	_, err := s.LatestImage(context.Background(), "docker.io/example/image", &api.Options{})
	require.Error(t, err)

	client.setOutcome(testTags, nil)
	tag, err := s.LatestImage(context.Background(), "docker.io/example/image", &api.Options{})
	require.NoError(t, err)
	require.NotNil(t, tag)
	assert.Equal(t, "v2.0.0", tag.Tag)

	assert.EqualValues(t, 2, client.calls.Load(), "a failed lookup must not be treated as an up-to-date result")
}

func TestLatestImageCancellingOneCallerDoesNotAffectOthers(t *testing.T) {
	t.Parallel()

	client := newCountingClient(testTags)
	s := newTestSearch(client)
	opts := &api.Options{}

	ctxCancelled, cancelFirst := context.WithCancel(context.Background())
	firstErr := make(chan error, 1)
	go func() {
		_, err := s.LatestImage(ctxCancelled, "docker.io/example/image", opts)
		firstErr <- err
	}()

	client.waitStarted(t)

	secondTag := make(chan *api.ImageTag, 1)
	secondErr := make(chan error, 1)
	go func() {
		tag, err := s.LatestImage(context.Background(), "docker.io/example/image", opts)
		secondTag <- tag
		secondErr <- err
	}()

	// Give the second caller time to join the shared lookup, then cancel the
	// first. The shared fetch must survive because a waiter remains.
	time.Sleep(50 * time.Millisecond)
	cancelFirst()

	require.ErrorIs(t, <-firstErr, context.Canceled)

	close(client.release)

	require.NoError(t, <-secondErr)
	tag := <-secondTag
	require.NotNil(t, tag)
	assert.Equal(t, "v2.0.0", tag.Tag)

	assert.EqualValues(t, 1, client.calls.Load(), "the remaining caller must not trigger another tag retrieval")
}

func TestCalculateHashIndexDistinguishesOptions(t *testing.T) {
	t.Parallel()

	majorOne := int64(1)
	majorTwo := int64(2)

	one, err := calculateHashIndex("docker.io/example/image", &api.Options{PinMajor: &majorOne})
	require.NoError(t, err)
	two, err := calculateHashIndex("docker.io/example/image", &api.Options{PinMajor: &majorTwo})
	require.NoError(t, err)

	assert.NotEqual(t, one, two, "different effective options must not share a search cache index")

	same, err := calculateHashIndex("docker.io/example/image", &api.Options{PinMajor: &majorOne})
	require.NoError(t, err)
	assert.Equal(t, one, same, "identical image and options must share a search cache index")
}
