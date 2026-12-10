// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package mediatr_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/xorcare/mediatr"
)

type benchEvent struct {
	ID int
}

// passThrough is the cheapest meaningful middleware: it forwards the context
// and does nothing else, so the benchmark measures the pipeline mechanics,
// not the middleware body.
func passThrough(ctx context.Context, _ any, next mediatr.Next) error {
	return next(ctx)
}

func BenchmarkPublish(b *testing.B) {
	for _, count := range []int{0, 1, 3, 10} {
		b.Run(fmt.Sprintf("middlewares=%d", count), func(b *testing.B) {
			// Given — one subscriber and the pass-through middleware stack
			// of the requested size.
			opts := make([]mediatr.Option, 0, count+1)
			opts = append(opts, mediatr.WithNotificationFunc(
				func(_ context.Context, e benchEvent) error {
					if e.ID != 0 {
						b.Fatal("unexpected event")
					}

					return nil
				}))

			for range count {
				opts = append(opts, mediatr.WithMiddleware(passThrough))
			}

			mtr, err := mediatr.New(opts...)
			if err != nil {
				b.Fatal(err)
			}

			// When — one notification per Publish call, the hot delivery
			// path the wrapping cost lands on.
			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				if err := mediatr.Publish(context.Background(), mtr, benchEvent{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkPublish_multipleHandlers(b *testing.B) {
	// Given — three subscribers of the same notification and one middleware
	// between them: the per-handler wrapping multiplies here.
	opts := []mediatr.Option{mediatr.WithMiddleware(passThrough)}

	for range 3 {
		opts = append(opts, mediatr.WithNotificationFunc(
			func(_ context.Context, e benchEvent) error {
				if e.ID != 0 {
					b.Fatal("unexpected event")
				}

				return nil
			}))
	}

	mtr, err := mediatr.New(opts...)
	if err != nil {
		b.Fatal(err)
	}

	// When
	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		if err := mediatr.Publish(context.Background(), mtr, benchEvent{}); err != nil {
			b.Fatal(err)
		}
	}
}
