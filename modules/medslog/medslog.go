// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

// Package medslog provides slog logging for the mediatr pipelines: With
// registers a send decorator logging every request dispatch, a publish
// decorator logging every publication, and a middleware logging every
// subscriber delivery.
//
// The request dispatch is logged at Info: the start and the completion of each
// Send call. The publication and the subscriber deliveries are logged at
// Debug: the start and the completion of each Publish call and of each
// handler call inside it. An error does not get a level of its own: it is
// added to the completion context as the err field.
package medslog

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/xorcare/mediatr"
)

const (
	msgRequestStarted  = "mediatr: request started"
	msgRequestFinished = "mediatr: request completed"

	msgPublishStarted  = "mediatr: publication started"
	msgPublishFinished = "mediatr: publication completed"

	msgDeliveryStarted  = "mediatr: notification handling started"
	msgDeliveryFinished = "mediatr: notification handling completed"

	attrRequestType      = "request_type"
	attrNotificationType = "notification_type"
	attrDuration         = "duration"
	attrErr              = "err"
)

// With registers all medslog wrappers as one option: the send decorator, the
// publish decorator, and the notification middleware. A nil logger fails the
// assembly: the option is paired with the error through
// mediatr.WithOrError, so the failure surfaces from New together with every
// other option error.
//
//	mtr, err := mediatr.New(
//	    medslog.With(logger),
//	    ...,
//	)
func With(logger *slog.Logger) mediatr.Option {
	if logger == nil {
		return mediatr.WithError(fmt.Errorf("medslog: nil logger"))
	}

	return mediatr.WithOptions(
		mediatr.WithSendDecorator(sendDecorator(logger)),
		mediatr.WithPublishDecorator(publishDecorator(logger)),
		mediatr.WithMiddleware(deliveryMiddleware(logger)),
	)
}

// sendDecorator returns a send decorator logging every request dispatch at
// Info: the start and the completion. The decorator wraps the whole
// invocation — the context check, the handler lookup, the handler call — so
// a failed lookup is logged as a failed request too. An error lands in the
// completion context as the err field.
func sendDecorator(logger *slog.Logger) func(mediatr.Sender) mediatr.Sender {
	return func(next mediatr.Sender) mediatr.Sender {
		return senderFunc(func(ctx context.Context, request any) (any, error) {
			started := time.Now()
			requestType := fmt.Sprintf("%T", request)

			logger.LogAttrs(ctx, slog.LevelInfo, msgRequestStarted,
				slog.String(attrRequestType, requestType))

			result, err := next.Send(ctx, request)

			attrs := []slog.Attr{
				slog.String(attrRequestType, requestType),
				slog.Duration(attrDuration, time.Since(started)),
			}
			if err != nil {
				attrs = append(attrs, slog.Any(attrErr, err))
			}

			logger.LogAttrs(ctx, slog.LevelInfo, msgRequestFinished, attrs...)

			return result, err
		})
	}
}

// publishDecorator returns a publish decorator logging every publication at
// Debug: the start and the completion of the whole Publish call — one pair
// of events per call, whatever the notifications and the subscribers inside.
// An error lands in the completion context as the err field.
func publishDecorator(logger *slog.Logger) func(mediatr.Publisher) mediatr.Publisher {
	return func(next mediatr.Publisher) mediatr.Publisher {
		return publisherFunc(func(ctx context.Context, notifications ...any) error {
			started := time.Now()

			logger.LogAttrs(ctx, slog.LevelDebug, msgPublishStarted)

			err := next.Publish(ctx, notifications...)

			attrs := []slog.Attr{slog.Duration(attrDuration, time.Since(started))}
			if err != nil {
				attrs = append(attrs, slog.Any(attrErr, err))
			}

			logger.LogAttrs(ctx, slog.LevelDebug, msgPublishFinished, attrs...)

			return err
		})
	}
}

// deliveryMiddleware returns a middleware logging every subscriber delivery
// at Debug: the start and the completion of each handler call. The
// notification is immutable: the middleware uses it only as context. An
// error lands in the completion context as the err field.
func deliveryMiddleware(logger *slog.Logger) mediatr.Middleware {
	return func(ctx context.Context, notification any, next mediatr.Next) error {
		started := time.Now()
		notificationType := fmt.Sprintf("%T", notification)

		logger.LogAttrs(ctx, slog.LevelDebug, msgDeliveryStarted,
			slog.String(attrNotificationType, notificationType))

		err := next(ctx)

		attrs := []slog.Attr{
			slog.String(attrNotificationType, notificationType),
			slog.Duration(attrDuration, time.Since(started)),
		}
		if err != nil {
			attrs = append(attrs, slog.Any(attrErr, err))
		}

		logger.LogAttrs(ctx, slog.LevelDebug, msgDeliveryFinished, attrs...)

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
