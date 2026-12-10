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
// The completion of each Send call is logged at Info. Everything else is
// logged at Debug: the start of the request dispatch, and the start and the
// completion of each Publish call and of each handler call inside it. An
// error does not get a level of its own: it is added to the completion
// context as the err field.
//
// Every attribute of the module lives inside the mediatr group — the group is
// attached to the logger once in With, and the fields cannot collide with the
// ones the application logs around them.
package medslog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/xorcare/mediatr"
)

const (
	groupName = "mediatr"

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
// The group is attached to the logger here, in one place: every attribute of
// the module lives inside the mediatr group and cannot collide with the
// fields the application logs around them.
//
// The wrapper installation is sampled from the logger's levels once, here:
// a wrapper that cannot log anything is not installed at all. The send
// decorator serves two levels, so it stays installed for a Debug-only logger
// and checks the levels around its individual calls.
//
//	mtr, err := mediatr.New(
//	    medslog.With(logger),
//	    ...,
//	)
func With(logger *slog.Logger) mediatr.Option {
	if logger == nil {
		return mediatr.WithError(errors.New("medslog: nil logger"))
	}

	logger = logger.WithGroup(groupName)

	debug := logger.Enabled(context.Background(), slog.LevelDebug)
	info := logger.Enabled(context.Background(), slog.LevelInfo)

	var opts []mediatr.Option

	// The publish decorator and the delivery middleware are pure Debug:
	// when the level is off, neither is worth a wrapper.
	if debug {
		opts = append(opts,
			mediatr.WithPublishDecorator(publishDecorator(logger)),
			mediatr.WithMiddleware(deliveryMiddleware(logger)),
		)
	}

	// The send decorator logs its completion at Info, so it is worth
	// wrapping whenever either of its two levels is enabled.
	if debug || info {
		opts = append(opts, mediatr.WithSendDecorator(sendDecorator(logger)))
	}

	return mediatr.WithOptions(opts...)
}

// sendDecorator returns a send decorator logging every request dispatch:
// the start at Debug and the completion at Info. Each logging call checks
// the logger's level, so an installed decorator with a dynamic level skips
// the attribute construction for the disabled events. The decorator wraps
// the whole invocation — the context check, the handler lookup, the handler
// call — so a failed lookup is logged as a failed request too. An error
// lands in the completion context as the err field.
func sendDecorator(logger *slog.Logger) func(mediatr.Sender) mediatr.Sender {
	return func(next mediatr.Sender) mediatr.Sender {
		return senderFunc(func(ctx context.Context, request any) (any, error) {
			started := time.Now()
			requestType := fmt.Sprintf("%T", request)

			if logger.Enabled(ctx, slog.LevelDebug) {
				logger.LogAttrs(ctx, slog.LevelDebug, msgRequestStarted,
					slog.String(attrRequestType, requestType))
			}

			result, err := next.Send(ctx, request)

			if logger.Enabled(ctx, slog.LevelInfo) {
				attrs := []slog.Attr{
					slog.String(attrRequestType, requestType),
					slog.Duration(attrDuration, time.Since(started)),
				}
				if err != nil {
					attrs = append(attrs, slog.Any(attrErr, err))
				}

				logger.LogAttrs(ctx, slog.LevelInfo, msgRequestFinished, attrs...)
			}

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
