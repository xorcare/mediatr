// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package medprometheus

import (
	"context"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/xorcare/mediatr"
)

func TestWith(t *testing.T) {
	t.Run("counts and times the successful request dispatch", func(t *testing.T) {
		// Given — a registry and a successful request handler.
		reg := prometheus.NewRegistry()

		mtr, err := mediatr.New(
			With(reg),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 42, nil
				}),
		)
		mustNoError(t, err)

		// When — one request dispatch.
		_, err = mediatr.Send[pingRequest, int](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)

		// Then — the ok sample of both request metrics carries one
		// observation with the request_type label.
		labels := map[string]string{"request_type": "medprometheus.pingRequest", "status": "ok"}
		mustEqual(t, float64(1), counterValue(t, reg, "mediatr_requests_total", labels))
		mustEqual(t, float64(1), counterValue(t, reg, "mediatr_request_duration_seconds", labels))
	})

	t.Run("counts and times the Publish call", func(t *testing.T) {
		// Given — one subscriber.
		reg := prometheus.NewRegistry()

		mtr, err := mediatr.New(
			With(reg),
			mediatr.WithNotificationFunc(
				func(_ context.Context, _ orderPlaced) error {
					return nil
				}),
		)
		mustNoError(t, err)

		// When — one Publish call.
		err = mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 1})
		mustNoError(t, err)

		// Then — the publication families carry one ok observation each,
		// with the status label and without the type label.
		labels := map[string]string{"status": "ok"}
		mustEqual(t, float64(1), counterValue(t, reg, "mediatr_publications_total", labels))
		mustEqual(t, float64(1), counterValue(t, reg, "mediatr_publish_duration_seconds", labels))
	})

	t.Run("marks the failed dispatch as error", func(t *testing.T) {
		// Given — a request handler always failing.
		reg := prometheus.NewRegistry()
		errBoom := errors.New("boom")

		mtr, err := mediatr.New(
			With(reg),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 0, errBoom
				}),
		)
		mustNoError(t, err)

		// When — the dispatch through the failing handler.
		_, err = mediatr.Send[pingRequest, int](context.Background(), mtr, pingRequest{})
		mustErrorIs(t, err, errBoom)

		// Then — the error sample is incremented; the ok sample is absent.
		labels := map[string]string{"request_type": "medprometheus.pingRequest", "status": "error"}
		mustEqual(t, float64(1), counterValue(t, reg, "mediatr_requests_total", labels))

		okLabels := map[string]string{"request_type": "medprometheus.pingRequest", "status": "ok"}
		mustEqual(t, float64(-1), counterValue(t, reg, "mediatr_requests_total", okLabels))
	})

	t.Run("marks the canceled dispatch as canceled", func(t *testing.T) {
		// Given — a request handler returning the context cancellation.
		reg := prometheus.NewRegistry()

		mtr, err := mediatr.New(
			With(reg),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 0, context.Canceled
				}),
		)
		mustNoError(t, err)

		// When — the dispatch through the canceled handler.
		_, err = mediatr.Send[pingRequest, int](context.Background(), mtr, pingRequest{})
		mustErrorIs(t, err, context.Canceled)

		// Then — the cancellation is its own status sample.
		labels := map[string]string{
			"request_type": "medprometheus.pingRequest",
			"status":       "canceled",
		}
		mustEqual(t, float64(1), counterValue(t, reg, "mediatr_requests_total", labels))
	})

	t.Run("marks the deadline exceeded as timeout", func(t *testing.T) {
		// Given — a request handler returning the deadline error.
		reg := prometheus.NewRegistry()

		mtr, err := mediatr.New(
			With(reg),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 0, context.DeadlineExceeded
				}),
		)
		mustNoError(t, err)

		// When — the dispatch through the timed out handler.
		_, err = mediatr.Send[pingRequest, int](context.Background(), mtr, pingRequest{})
		mustErrorIs(t, err, context.DeadlineExceeded)

		// Then — the deadline gets its own status sample, separate from the
		// error and from the cancellation.
		labels := map[string]string{
			"request_type": "medprometheus.pingRequest",
			"status":       "timeout",
		}
		mustEqual(t, float64(1), counterValue(t, reg, "mediatr_requests_total", labels))

		errorLabels := map[string]string{
			"request_type": "medprometheus.pingRequest",
			"status":       "error",
		}
		mustEqual(t, float64(-1), counterValue(t, reg, "mediatr_requests_total", errorLabels))
	})

	t.Run("counts and times every delivery", func(t *testing.T) {
		// Given — two subscribers of one notification type.
		reg := prometheus.NewRegistry()

		calls := 0

		mtr, err := mediatr.New(
			With(reg),
			mediatr.WithNotificationFunc(
				func(_ context.Context, e orderPlaced) error {
					calls++

					mustEqual(t, 1, e.OrderID)

					return nil
				}),
			mediatr.WithNotificationFunc(
				func(_ context.Context, _ orderPlaced) error {
					calls++

					return nil
				}),
		)
		mustNoError(t, err)

		// When — one publication with one notification.
		err = mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 1})
		mustNoError(t, err)

		// Then — both ok samples carry two observations, one per subscriber.
		mustEqual(t, 2, calls)

		labels := map[string]string{
			"notification_type": "medprometheus.orderPlaced",
			"status":            "ok",
		}
		mustEqual(t, float64(2), counterValue(t, reg, "mediatr_notifications_total", labels))
		mustEqual(
			t,
			float64(2),
			counterValue(t, reg, "mediatr_notification_duration_seconds", labels),
		)
	})

	t.Run("overrides the histogram buckets", func(t *testing.T) {
		// Given — the bucket option with two custom bounds.
		reg := prometheus.NewRegistry()

		mtr, err := mediatr.New(
			With(reg, WithBuckets([]float64{0.5, 1})),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 42, nil
				}),
		)
		mustNoError(t, err)

		// When — one request dispatch.
		_, err = mediatr.Send[pingRequest, int](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)

		// Then — the duration histogram carries the custom bucket bounds.
		families, gatherErr := reg.Gather()
		mustNoError(t, gatherErr)

		var found bool

		for _, family := range families {
			if family.GetName() != "mediatr_request_duration_seconds" {
				continue
			}

			buckets := family.GetMetric()[0].GetHistogram().GetBucket()
			mustEqual(t, 2, len(buckets))
			mustEqual(t, 0.5, buckets[0].GetUpperBound())
			mustEqual(t, 1.0, buckets[1].GetUpperBound())

			found = true
		}

		mustEqual(t, true, found)
	})

	t.Run("fails the assembly on a nil registerer", func(t *testing.T) {
		// Given — no registerer at all.

		// When — the wiring through the nil registerer.
		_, err := mediatr.New(
			With(nil),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 42, nil
				}),
		)

		// Then — the failure surfaces from New as the option error, nothing
		// panics.
		mustError(t, err)
		mustContains(t, err.Error(), "medprometheus: nil registerer")
	})

	t.Run("fails the assembly on empty buckets", func(t *testing.T) {
		// Given — a registerer and an empty bucket slice.
		reg := prometheus.NewRegistry()

		// When — the wiring through the empty buckets.
		_, err := mediatr.New(
			With(reg, WithBuckets(nil)),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 42, nil
				}),
		)

		// Then — the failure surfaces from New as the option error.
		mustError(t, err)
		mustContains(t, err.Error(), "medprometheus: empty buckets")
	})

	t.Run("fails the assembly on the duplicate registration", func(t *testing.T) {
		// Given — one registry wired twice.
		reg := prometheus.NewRegistry()

		first, err := mediatr.New(
			With(reg),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 42, nil
				}),
		)
		mustNoError(t, err)

		// When — the second With call on the same registry.
		_, err = mediatr.New(
			With(reg),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 42, nil
				}),
		)

		// Then — the duplicate collector fails the second assembly, the
		// first mediator stays usable.
		mustError(t, err)
		mustContains(t, err.Error(), "medprometheus: register")

		_, err = mediatr.Send[pingRequest, int](context.Background(), first, pingRequest{})
		mustNoError(t, err)
	})
}

type pingRequest struct{}

type orderPlaced struct {
	OrderID int
}
