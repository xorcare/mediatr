// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

package medotel

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/xorcare/mediatr"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

type pingRequest struct{}

type orderPlaced struct {
	OrderID int
}

// mustNoError fails the test if err is not nil.
func mustNoError(t *testing.T, err error) {
	t.Helper()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// mustEqual fails the test if want != got.
func mustEqual[T comparable](t *testing.T, want, got T) {
	t.Helper()

	if want != got {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

// mustPanics fails the test if the call does not panic.
func mustPanics(t *testing.T, fn func()) {
	t.Helper()

	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic, got none")
		}
	}()

	fn()
}

// attrValue returns the string value of the attribute with the key, or ""
// when missing.
func attrValue(attrs []attribute.KeyValue, key string) string {
	for _, kv := range attrs {
		if kv.Key == attribute.Key(key) {
			return kv.Value.Emit()
		}
	}

	return ""
}

// recorder returns a tracer whose finished spans land in the recorder.
func recorder() (trace.Tracer, *tracetest.SpanRecorder) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))

	return tp.Tracer("medotel_test"), rec
}

func TestWith(t *testing.T) {
	t.Run("spans the request dispatch with the type name", func(t *testing.T) {
		// Given — a request handler capturing the span context of its call.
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

		// When — one request dispatch through the decorator.
		_, err = mediatr.Send[pingRequest, int](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)

		// Then — one span named after the request type, carrying the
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
		// Given — a request handler always failing.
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

		// When — the dispatch through the failing handler.
		_, err = mediatr.Send[pingRequest, int](context.Background(), mtr, pingRequest{})
		mustErrorIs(t, err, errBoom)

		// Then — the span carries the exception event and the Error status.
		spans := rec.Ended()
		mustEqual(t, 1, len(spans))
		mustEqual(t, "exception", spans[0].Events()[0].Name)
		mustEqual(t, codes.Error, spans[0].Status().Code)
	})

	t.Run("spans every delivery", func(t *testing.T) {
		// Given — two subscribers of one notification type.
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

		// When — one publication with one notification.
		err = mediatr.Publish(context.Background(), mtr, orderPlaced{OrderID: 1})
		mustNoError(t, err)

		// Then — one span per subscriber, named after the notification type
		// and carrying the notification_type attribute.
		mustEqual(t, 2, calls)

		spans := rec.Ended()
		mustEqual(t, 2, len(spans))
		mustEqual(t, "medotel.orderPlaced", spans[0].Name())
		mustEqual(t, "medotel.orderPlaced", attrValue(spans[0].Attributes(), attrNotificationType))
		mustEqual(t, "medotel.orderPlaced", spans[1].Name())
	})

	t.Run("names the spans with the custom namer", func(t *testing.T) {
		// Given — the span namer producing short names.
		tracer, rec := recorder()

		mtr, err := mediatr.New(
			With(tracer, WithSpanNamer(func(t reflect.Type) string {
				return "request:" + t.Name()
			})),
			mediatr.WithRequestFunc(
				func(_ context.Context, _ pingRequest) (int, error) {
					return 42, nil
				}),
		)
		mustNoError(t, err)

		// When — one request dispatch.
		_, err = mediatr.Send[pingRequest, int](context.Background(), mtr, pingRequest{})
		mustNoError(t, err)

		// Then — the span name comes from the namer.
		spans := rec.Ended()
		mustEqual(t, 1, len(spans))
		mustEqual(t, "request:pingRequest", spans[0].Name())
	})

	t.Run("panics on a nil tracer", func(t *testing.T) {
		// Given — no tracer at all.

		// When / Then — the wiring is a programmer error.
		mustPanics(t, func() {
			With(nil)
		})
	})

	t.Run("panics on a nil span namer", func(t *testing.T) {
		// Given — a tracer and a nil namer.
		tracer, _ := recorder()

		// When / Then — the wiring is a programmer error.
		mustPanics(t, func() {
			With(tracer, WithSpanNamer(nil))
		})
	})
}

// mustErrorIs fails the test if err does not wrap target.
func mustErrorIs(t *testing.T, err, target error) {
	t.Helper()

	if !errors.Is(err, target) {
		t.Fatalf("expected %v, got %v", target, err)
	}
}
