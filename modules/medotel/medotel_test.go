// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package medotel

import (
	"context"
	"errors"
	"testing"

	"github.com/xorcare/mediatr"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

func TestWith(t *testing.T) {
	t.Run("spans the request dispatch with the type name", func(t *testing.T) {
		// Given: a request handler capturing the span context of its call.
		tracer, rec := recorder()

		var spanID trace.SpanID

		mtr, err := mediatr.New(
			With(tracer),
			mediatr.WithRequestFunc(
				func(ctx context.Context, _ pingRequest) (int, error) {
					spanID = trace.SpanContextFromContext(ctx).SpanID()

					return 42, nil
				}),
		)
		mustNoError(t, err)

		// When: one request dispatch through the decorator.
		_, err = mediatr.Send[pingRequest, int](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)

		// Then: one span named after the request type, carrying the
		// request_type attribute and the unset status, with the span context
		// propagated into the handler.
		spans := rec.Ended()
		mustEqual(t, 1, len(spans))

		span := spans[0]
		mustEqual(t, "medotel.pingRequest", span.Name())
		mustEqual(t, "medotel.pingRequest", attrValue(span.Attributes(), attrRequestType))
		mustEqual(t, codes.Unset, span.Status().Code)
		mustEqual(t, span.SpanContext().SpanID(), spanID)
	})

	t.Run("records the handler error and marks the span as Error", func(t *testing.T) {
		// Given: a request handler always failing.
		tracer, rec := recorder()
		errBoom := errors.New("boom")

		mtr, err := mediatr.New(
			With(tracer),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 0, errBoom
				}),
		)
		mustNoError(t, err)

		// When: the dispatch through the failing handler.
		_, err = mediatr.Send[pingRequest, int](context.Background(), mtr, pingRequest{})
		mustErrorIs(t, err, errBoom)

		// Then: the span carries the exception event and the Error status.
		spans := rec.Ended()
		mustEqual(t, 1, len(spans))
		mustEqual(t, "exception", spans[0].Events()[0].Name)
		mustEqual(t, codes.Error, spans[0].Status().Code)
	})

	t.Run("spans every delivery under the publish span", func(t *testing.T) {
		// Given: two subscribers of one notification type.
		tracer, rec := recorder()

		calls := 0

		mtr, err := mediatr.New(
			With(tracer),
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

		// When: one publication with one notification.
		err = mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 1})
		mustNoError(t, err)

		// Then: three spans - the publish span as the parent, one delivery
		// span per subscriber; every span named after the notification type
		// and carrying the notification_type attribute.
		mustEqual(t, 2, calls)

		spans := rec.Ended()
		mustEqual(t, 3, len(spans))

		publish := spans[2]
		mustEqual(t, "medotel.orderPlaced", publish.Name())
		mustEqual(t, "1", attrValue(publish.Attributes(), attrNotificationCount))

		for _, span := range spans[:2] {
			mustEqual(t, "medotel.orderPlaced", span.Name())
			mustEqual(t, publish.SpanContext().SpanID(), span.Parent().SpanID())
		}
	})

	t.Run("records the publish error on the publish span", func(t *testing.T) {
		// Given: a subscriber always failing.
		tracer, rec := recorder()
		errBoom := errors.New("boom")

		mtr, err := mediatr.New(
			With(tracer),
			mediatr.WithNotificationFunc(
				func(_ context.Context, _ orderPlaced) error {
					return errBoom
				}),
		)
		mustNoError(t, err)

		// When: the publication through the failing subscriber.
		err = mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 1})
		mustErrorIs(t, err, errBoom)

		// Then: the publish span carries the exception event and the Error
		// status, the same as the delivery span.
		spans := rec.Ended()
		mustEqual(t, 2, len(spans))
		mustEqual(t, "exception", spans[0].Events()[0].Name)
		mustEqual(t, codes.Error, spans[0].Status().Code)
		mustEqual(t, codes.Error, spans[1].Status().Code)
	})

	t.Run("counts the notifications of the empty publication", func(t *testing.T) {
		// Given: no notification handler at all.
		tracer, rec := recorder()

		mtr, err := mediatr.New(With(tracer))
		mustNoError(t, err)

		// When: a Publish call with no notifications.
		err = mediatr.Publish[orderPlaced](context.Background(), mtr)
		mustNoError(t, err)

		// Then: one publish span with the nil type name and the zero count.
		spans := rec.Ended()
		mustEqual(t, 1, len(spans))
		mustEqual(t, "<nil>", spans[0].Name())
		mustEqual(t, "0", attrValue(spans[0].Attributes(), attrNotificationCount))
	})

	t.Run("fails the assembly on a nil tracer", func(t *testing.T) {
		// Given: no tracer at all.

		// When: the wiring through the nil tracer.
		_, err := mediatr.New(
			With(nil),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 42, nil
				}),
		)

		// Then: the failure surfaces from New as the option error.
		mustError(t, err)
		mustContains(t, err.Error(), "medotel: nil tracer")
	})
}

type pingRequest struct{}

type orderPlaced struct {
	OrderID int
}
