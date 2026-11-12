// Copyright 2025 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package cloudtestutils

import (
	"context"
	"io"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/cockroachdb/cockroach/pkg/cloud"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
)

// BrownoutOption configures BrownoutMiddleware.
type BrownoutOption func(*brownoutRoundTripper)

// BrownoutStallBodies makes about half of the requests during the brownout
// reach the server instead of failing. The body of each one that is a ranged
// read (206 Partial Content) delivers a random prefix of under 1KiB and then
// blocks until the request's context is done, like a connection that stays
// open but stops delivering data. A read that isn't reopened after a stall
// hangs. Other responses, such as lists, are never stalled.
func BrownoutStallBodies() BrownoutOption {
	return func(b *brownoutRoundTripper) { b.stallBodies = true }
}

// BrownoutMiddleware creates an HTTP middleware that injects 500 errors during
// a specific time window relative to when the middleware was created.
func BrownoutMiddleware(
	startAfter, endAfter time.Duration, opts ...BrownoutOption,
) cloud.HttpMiddleware {
	now := timeutil.Now()
	return func(next http.RoundTripper) http.RoundTripper {
		b := &brownoutRoundTripper{
			next:      next,
			startTime: now.Add(startAfter),
			endTime:   now.Add(endAfter),
		}
		for _, opt := range opts {
			opt(b)
		}
		return b
	}
}

type brownoutRoundTripper struct {
	next        http.RoundTripper
	startTime   time.Time
	endTime     time.Time
	stallBodies bool
}

func (b *brownoutRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	now := timeutil.Now()
	if now.After(b.startTime) && now.Before(b.endTime) {
		if b.stallBodies && rand.IntN(2) == 0 {
			resp, err := b.next.RoundTrip(req)
			if err == nil && resp.StatusCode == http.StatusPartialContent {
				resp.Body = &stallingBody{
					ctx: req.Context(), body: resp.Body, remaining: rand.IntN(1 << 10),
				}
			}
			return resp, err
		}
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Status:     "500 Injected Server Error",
			Header:     make(http.Header),
			Body:       http.NoBody,
			Request:    req,
		}, nil
	}

	return b.next.RoundTrip(req)
}

// stallingBody delivers remaining bytes of body and then blocks each Read
// until ctx is done.
type stallingBody struct {
	ctx       context.Context
	body      io.ReadCloser
	remaining int
}

func (b *stallingBody) Read(p []byte) (int, error) {
	if b.remaining <= 0 {
		<-b.ctx.Done()
		return 0, b.ctx.Err()
	}
	if len(p) > b.remaining {
		p = p[:b.remaining]
	}
	n, err := b.body.Read(p)
	b.remaining -= n
	return n, err
}

func (b *stallingBody) Close() error {
	return b.body.Close()
}
