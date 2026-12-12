//go:build darwin || (linux && amd64)

package framework

import (
	"context"
	"fmt"
	mathrand "math/rand/v2"
	"sync/atomic"
)

type clientKeyT struct{}

var (
	clientKey   clientKeyT
	clientCount atomic.Uint32
)

// Client is a unique client for use in multiclient robustness tests.
type Client struct {
	ID string
}

func newClient() *Client {
	return &Client{
		ID: fmt.Sprintf("%02d-%08x", clientCount.Add(1), mathrand.Uint32()),
	}
}

// NewClientContext returns a copy of ctx with a new client.
func NewClientContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, clientKey, newClient())
}

// NewClientContexts returns copies of ctx with n new clients.
func NewClientContexts(ctx context.Context, n int) []context.Context {
	ctxs := make([]context.Context, n)
	for i := range ctxs {
		ctxs[i] = NewClientContext(ctx) //nolint:fatcontext
	}

	return ctxs
}

// UnwrapContext returns a client from the given context.
func UnwrapContext(ctx context.Context) *Client {
	c, _ := ctx.Value(clientKey).(*Client)
	return c
}
