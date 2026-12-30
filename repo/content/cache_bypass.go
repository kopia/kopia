package content

import "context"

type cacheBypassKey struct{}

// WithCacheBypass returns a context that makes content reads bypass the
// local content cache and fetch data directly from repository storage.
//
// Verification must use it: a cached copy can be intact while the
// repository copy is damaged, so reading through the cache would report
// a clean result for a corrupted repository.
func WithCacheBypass(ctx context.Context) context.Context {
	return context.WithValue(ctx, cacheBypassKey{}, true)
}

// CacheBypassed reports whether ctx was created with WithCacheBypass.
func CacheBypassed(ctx context.Context) bool {
	v, _ := ctx.Value(cacheBypassKey{}).(bool)

	return v
}
