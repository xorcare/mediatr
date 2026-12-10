// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

// Package medotel provides OpenTelemetry tracing for the mediatr pipelines:
// With registers a send decorator spanning every request dispatch, a publish
// decorator spanning every Publish call, and a middleware spanning every
// subscriber delivery.
//
// The span name is the message type (reflect.Type.String). Every span carries
// the request_type or the notification_type attribute — the shared
// observability vocabulary of the modules — and the publish span carries the
// notification_count attribute with the number of the notifications in the
// call. A handler error is recorded on the span as an exception event and
// marks the span status as Error. The span context travels into the handler
// through the context, so downstream work joins the same trace.
package medotel

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/xorcare/mediatr"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	attrRequestType       = "request_type"
	attrNotificationType  = "notification_type"
	attrNotificationCount = "notification_count"
)

// spanNameOf names the span for the message: the message type, "<nil>" for
// a nil message.
func spanNameOf(message any) string {
	if message == nil {
		return "<nil>"
	}

	return reflect.TypeOf(message).String()
}

// With registers the tracing wrappers as one option: the send decorator
// spanning every request dispatch, the publish decorator spanning every
// Publish call, and the middleware spanning every subscriber delivery. A nil
// tracer fails the option — the error surfaces from New like every other
// option error, nothing panics.
//
//	mtr, err := mediatr.New(
//	    medotel.With(tracer),
//	    ...,
//	)
func With(tracer trace.Tracer) mediatr.Option {
	if tracer == nil {
		return mediatr.WithError(errors.New("medotel: nil tracer"))
	}

	return mediatr.WithOptions(
		mediatr.WithSendDecorator(sendDecorator(tracer)),
		mediatr.WithPublishDecorator(publishDecorator(tracer)),
		mediatr.WithMiddleware(deliveryMiddleware(tracer)),
	)
}

// sendDecorator returns a send decorator spanning the whole request dispatch:
// the context check, the handler lookup, and the handler call share one span.
func sendDecorator(tracer trace.Tracer) func(mediatr.Sender) mediatr.Sender {
	return func(next mediatr.Sender) mediatr.Sender {
		return senderFunc(func(ctx context.Context, request any) (any, error) {
			ctx, span := tracer.Start(ctx, spanNameOf(request),
				trace.WithAttributes(
					attribute.String(attrRequestType, fmt.Sprintf("%T", request)),
				))
			defer span.End()

			result, err := next.Send(ctx, request)

			finish(span, err)

			return result, err
		})
	}
}

// publishDecorator returns a publish decorator spanning the whole Publish
// call: the parent span for the delivery spans inside. The name comes from
// the first notification; the notification_count attribute carries the
// number of the notifications in the call — a call without notifications
// spans as "<nil>" with the zero count.
func publishDecorator(tracer trace.Tracer) func(mediatr.Publisher) mediatr.Publisher {
	return func(next mediatr.Publisher) mediatr.Publisher {
		return publisherFunc(func(ctx context.Context, notifications ...any) error {
			spanTitle := "<nil>"
			if len(notifications) > 0 {
				spanTitle = spanNameOf(notifications[0])
			}

			ctx, span := tracer.Start(ctx, spanTitle,
				trace.WithAttributes(
					attribute.Int(attrNotificationCount, len(notifications))))
			defer span.End()

			err := next.Publish(ctx, notifications...)

			finish(span, err)

			return err
		})
	}
}

// deliveryMiddleware returns a middleware spanning each subscriber delivery:
// one span per handler call, whatever the number of the notifications inside
// the publication.
func deliveryMiddleware(tracer trace.Tracer) mediatr.Middleware {
	return func(ctx context.Context, notification any, next mediatr.Next) error {
		ctx, span := tracer.Start(ctx, spanNameOf(notification),
			trace.WithAttributes(
				attribute.String(attrNotificationType, fmt.Sprintf("%T", notification)),
			))
		defer span.End()

		err := next(ctx)

		finish(span, err)

		return err
	}
}

// senderFunc adapts a function to the mediatr.Sender interface.
type senderFunc func(ctx context.Context, request any) (any, error)

func (f senderFunc) Send(ctx context.Context, request any) (any, error) {
	return f(ctx, request)
}

// publisherFunc adapts a function to the mediatr.Publisher interface.
type publisherFunc func(ctx context.Context, notifications ...any) error

func (f publisherFunc) Publish(ctx context.Context, notifications ...any) error {
	return f(ctx, notifications...)
}

// finish records the error on the span and marks the status as Error; a nil
// error leaves the span status unset — the OpenTelemetry convention for
// successful spans.
func finish(span trace.Span, err error) {
	if err == nil {
		return
	}

	span.RecordError(err)
	span.SetStatus(codes.Error, "")
}
