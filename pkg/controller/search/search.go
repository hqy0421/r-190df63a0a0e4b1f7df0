package search

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/jetstack/version-checker/pkg/api"
	"github.com/jetstack/version-checker/pkg/cache"
	"github.com/jetstack/version-checker/pkg/version"
)

// Searcher is the interface for Search to facilitate testing.
type Searcher interface {
	LatestImage(context.Context, string, *api.Options) (*api.ImageTag, error)
	ResolveSHAToTag(ctx context.Context, imageURL string, imageSHA string) (string, error)
	CurrentImage(ctx context.Context, imageURL, imageSHA, imageTag string) (*api.ImageTag, error)
}

// Ensure The search Struct implements a cacheHandler
var _ cache.Handler = (*Search)(nil)

// Search is the implementation for the searching and caching of image URLs.
type Search struct {
	log *logrus.Entry

	versionGetter *version.Version
	searchCache   *cache.Cache
}

// New creates a new Search for querying searches over image tags.
func New(log *logrus.Entry, cacheTimeout time.Duration, versionGetter *version.Version) *Search {
	s := &Search{
		log:           log.WithField("module", "search"),
		versionGetter: versionGetter,
	}

	s.searchCache = cache.New(s.log, cacheTimeout, s)

	return s
}

func (s *Search) Fetch(ctx context.Context, imageURL string, opts *api.Options) (any, error) {
	latestImage, err := s.versionGetter.LatestTagFromImage(ctx, imageURL, opts)
	if err != nil {
		return nil, err
	}

	return latestImage, nil
}

// LatestImage will get the latestImage image given an image URL and
// options. If not found in the cache, or is too old, then will do a fresh
// lookup and commit to the cache.
func (s *Search) LatestImage(ctx context.Context, imageURL string, opts *api.Options) (*api.ImageTag, error) {
	hashIndex, err := calculateHashIndex(imageURL, opts)
	if err != nil {
		return nil, err
	}

	lastestImage, err := s.searchCache.Get(ctx, hashIndex, imageURL, opts)
	if err != nil {
		return nil, err
	}

	// The cached tag is shared by every caller with the same image and
	// options, so hand each caller its own copy. Comparisons annotate the tag
	// (e.g. with an updated SHA) and must not leak into other results.
	return lastestImage.(*api.ImageTag).Clone(), nil
}

func (s *Search) ResolveSHAToTag(ctx context.Context, imageURL string, imageSHA string) (string, error) {
	tag, err := s.versionGetter.ResolveSHAToTag(ctx, imageURL, imageSHA)
	if err != nil {
		return "", fmt.Errorf("failed to resolve sha to tag: %w", err)
	}

	return tag, err
}

func (s *Search) CurrentImage(ctx context.Context, imageURL, imageSHA, imageTag string) (*api.ImageTag, error) {
	return s.versionGetter.CurrentImage(ctx, imageURL, imageSHA, imageTag)
}

// calculateHashIndex returns a hash index given an imageURL and options.
// The digest covers both the image URL and the marshalled options, so that
// different effective comparison configurations never share a cache entry.
func calculateHashIndex(imageURL string, opts *api.Options) (string, error) {
	optsJSON, err := json.Marshal(opts)
	if err != nil {
		return "", fmt.Errorf("failed to marshal options: %s", err)
	}

	hash := sha256.New()
	if _, err := hash.Write(append(optsJSON, []byte(imageURL)...)); err != nil {
		return "", fmt.Errorf("failed to calculate search hash: %s", err)
	}

	return hex.EncodeToString(hash.Sum(nil)), nil
}
