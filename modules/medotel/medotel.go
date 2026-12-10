// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

// Package medotel provides OpenTelemetry tracing for the mediatr pipelines:
// With registers a send decorator spanning every request dispatch and a
// middleware spanning every subscriber delivery.
//
// The span name is the message type (reflect.Type.String), overridable with
// WithSpanNamer. Every span carries the request_type or the notification_type
// attribute — the shared observability vocabulary of the modules. A handler
// error is recorded on the span as an exception event and marks the span
// status as Error. The span context travels into the handler through the
// context, so downstream work joins the same trace.
package medotel

import (
	"context"
	"fmt"
	"reflect"

	"github.com/xorcare/mediatr"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	attrRequestType      = "request_type"
	attrNotificationType = "notification_type"
)

// SpanNamer names a span for the message type. The nil type maps to "<nil>":
// a request can arrive as nil before the handler assertion.
type SpanNamer func(reflect.Type) string

// Option configures the medotel module. The interface is closed — external
// packages cannot implement it; the module composes everything into the one
// With option instead.
type Option interface {
	apply(*options) error
}

type optionFunc func(*options) error

func (f optionFunc) apply(o *options) error { return f(o) }

type options struct {
	spanNamer SpanNamer
}

// WithSpanNamer overrides the span naming: the module calls the namer with the
// reflect.Type of every message instead of the default Type.String. A nil
// namer is a programmer error and panics at the call site.
func WithSpanNamer(namer SpanNamer) Option {
	if namer == nil {
		panic("medotel: nil span namer")
	}

	return optionFunc(func(o *options) error {
		o.spanNamer = namer

		return nil
	})
}

// With registers the tracing wrappers as one option: the send decorator
// spanning every request dispatch and the middleware spanning every subscriber
// delivery. A nil tracer is a programmer error and panics at the call site.
//
//	mtr, err := mediatr.New(
//	    medotel.With(tracer),
//	    ...,
//	)
func With(tracer trace.Tracer, opts ...Option) mediatr.Option {
	if tracer == nil {
		panic("medotel: nil tracer")
	}

	var o options

	for _, opt := range opts {
		if err := opt.apply(&o); err != nil {
			panic(fmt.Sprintf("medotel: option error: %v", err))
		}
	}

	spanName := o.spanNamer
	if spanName == nil {
		spanName = func(t reflect.Type) string {
			if t == nil {
				return "<nil>"
			}

			return t.String()
		}
	}

	return mediatr.WithOptions(
		mediatr.WithSendDecorator(sendDecorator(tracer, spanName)),
		mediatr.WithMiddleware(deliveryMiddleware(tracer, spanName)),
	)
}

// sendDecorator returns a send decorator spanning the whole request dispatch:
// the context check, the handler lookup, and the handler call share one span.
func sendDecorator(
	tracer trace.Tracer,
	spanName SpanNamer,
) func(mediatr.Sender) mediatr.Sender {
	return func(next mediatr.Sender) mediatr.Sender {
		return senderFunc(func(ctx context.Context, request any) (any, error) {
			ctx, span := tracer.Start(ctx, spanName(reflect.TypeOf(request)),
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

// deliveryMiddleware returns a middleware spanning each subscriber delivery:
// one span per handler call, whatever the number of the notifications inside
// the publication.
func deliveryMiddleware(
	tracer trace.Tracer,
	spanName SpanNamer,
) mediatr.Middleware {
	return func(ctx context.Context, notification any, next mediatr.Next) error {
		ctx, span := tracer.Start(ctx, spanName(reflect.TypeOf(notification)),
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
