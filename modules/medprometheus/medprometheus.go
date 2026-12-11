// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

// Package medprometheus provides Prometheus metrics for the mediatr
// pipelines: With registers a send decorator counting and timing every
// request dispatch, a publish decorator counting and timing every Publish
// call, and a middleware counting and timing every subscriber delivery.
//
// The module exposes six metric families — mediatr_requests_total and
// mediatr_request_duration_seconds for the request path,
// mediatr_publications_total and mediatr_publish_duration_seconds for the
// publication calls, mediatr_notifications_total and
// mediatr_notification_duration_seconds for the delivery path. Requests and
// notifications are separate metric families; the request_type or
// the notification_type label carries the message type, the status label
// distinguishes ok, error, canceled, and timeout deliveries. The publication
// families carry only the status label: one Publish call may hold the
// notifications of several types.
//
// Nothing panics: every wiring mistake — a nil registerer, empty buckets, a
// duplicate registration on the same registry — surfaces from New as an
// option error, the same funnel as every other option.
package medprometheus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/xorcare/mediatr"
)

const (
	attrRequestType      = "request_type"
	attrNotificationType = "notification_type"
	attrStatus           = "status"
)

const (
	statusOK       = "ok"
	statusError    = "error"
	statusCanceled = "canceled"
	statusTimeout  = "timeout"
)

// Option configures the medprometheus module. The interface is closed —
// external packages cannot implement it; the module composes everything into
// the one With option instead.
type Option interface {
	apply(*options) error
}

type optionFunc func(*options) error

func (f optionFunc) apply(o *options) error { return f(o) }

type options struct {
	buckets []float64
}

// WithBuckets overrides the histogram buckets for the duration histograms.
// A nil or empty slice fails the option application — the error surfaces from
// New like every other option error; the default is prometheus.DefBuckets.
func WithBuckets(buckets []float64) Option {
	return optionFunc(func(o *options) error {
		if len(buckets) == 0 {
			return errors.New("medprometheus: empty buckets")
		}

		o.buckets = buckets

		return nil
	})
}

// With registers the metrics wrappers as one option: the send decorator
// counting and timing every request dispatch, the publish decorator counting
// and timing every Publish call, and the middleware counting and timing every
// subscriber delivery. A nil registerer fails the option; a duplicate
// registration on the same registry fails the option too — both surface from
// New, nothing panics.
//
//	mtr, err := mediatr.New(
//	    medprometheus.With(registerer),
//	    ...,
//	)
func With(registerer prometheus.Registerer, opts ...Option) mediatr.Option {
	if registerer == nil {
		return mediatr.WithError(errors.New("medprometheus: nil registerer"))
	}

	var o options

	for _, opt := range opts {
		if err := opt.apply(&o); err != nil {
			return mediatr.WithError(err)
		}
	}

	buckets := o.buckets
	if buckets == nil {
		buckets = prometheus.DefBuckets
	}

	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mediatr_requests_total",
		Help: "Total number of request dispatches.",
	}, []string{attrRequestType, attrStatus})
	requestDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "mediatr_request_duration_seconds",
		Help:    "Duration of request dispatches in seconds.",
		Buckets: buckets,
	}, []string{attrRequestType, attrStatus})
	publications := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mediatr_publications_total",
		Help: "Total number of Publish calls.",
	}, []string{attrStatus})
	publishDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "mediatr_publish_duration_seconds",
		Help:    "Duration of Publish calls in seconds.",
		Buckets: buckets,
	}, []string{attrStatus})
	notifications := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mediatr_notifications_total",
		Help: "Total number of subscriber deliveries.",
	}, []string{attrNotificationType, attrStatus})
	notificationDuration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "mediatr_notification_duration_seconds",
		Help:    "Duration of subscriber deliveries in seconds.",
		Buckets: buckets,
	}, []string{attrNotificationType, attrStatus})

	// The registration is explicit: the registerer error — the duplicate
	// collector of a second With call on the same registry — fails the
	// option instead of panicking.
	for _, collector := range []prometheus.Collector{
		requests, requestDuration,
		publications, publishDuration,
		notifications, notificationDuration,
	} {
		if err := registerer.Register(collector); err != nil {
			return mediatr.WithError(fmt.Errorf("medprometheus: register: %w", err))
		}
	}

	return mediatr.WithOptions(
		mediatr.WithSendDecorator(sendDecorator(requests, requestDuration)),
		mediatr.WithPublishDecorator(publishDecorator(publications, publishDuration)),
		mediatr.WithMiddleware(deliveryMiddleware(notifications, notificationDuration)),
	)
}

// sendDecorator returns a send decorator counting and timing the whole request
// dispatch with the request_type and the status labels.
func sendDecorator(
	total *prometheus.CounterVec,
	duration *prometheus.HistogramVec,
) func(mediatr.Sender) mediatr.Sender {
	return func(next mediatr.Sender) mediatr.Sender {
		return senderFunc(func(ctx context.Context, request any) (any, error) {
			started := time.Now()
			requestType := fmt.Sprintf("%T", request)

			result, err := next.Send(ctx, request)

			status := statusOf(err)
			total.WithLabelValues(requestType, status).Inc()
			duration.WithLabelValues(requestType, status).Observe(time.Since(started).Seconds())

			return result, err
		})
	}
}

// publishDecorator returns a publish decorator counting and timing the whole
// Publish call with the status label: one call may hold the notifications of
// several types, so there is no type label here.
func publishDecorator(
	total *prometheus.CounterVec,
	duration *prometheus.HistogramVec,
) func(mediatr.Publisher) mediatr.Publisher {
	return func(next mediatr.Publisher) mediatr.Publisher {
		return publisherFunc(func(ctx context.Context, notifications ...any) error {
			started := time.Now()

			err := next.Publish(ctx, notifications...)

			status := statusOf(err)
			total.WithLabelValues(status).Inc()
			duration.WithLabelValues(status).Observe(time.Since(started).Seconds())

			return err
		})
	}
}

// deliveryMiddleware returns a middleware counting and timing each subscriber
// delivery with the notification_type and the status labels.
func deliveryMiddleware(
	total *prometheus.CounterVec,
	duration *prometheus.HistogramVec,
) mediatr.Middleware {
	return func(ctx context.Context, notification any, next mediatr.Next) error {
		started := time.Now()
		notificationType := fmt.Sprintf("%T", notification)

		err := next(ctx)

		status := statusOf(err)
		total.WithLabelValues(notificationType, status).Inc()
		duration.WithLabelValues(notificationType, status).Observe(time.Since(started).Seconds())

		return err
	}
}

// statusOf classifies a handler result: canceled for a context
// cancellation, timeout for a deadline exceeded, error for every other
// failure, ok otherwise.
func statusOf(err error) string {
	if err == nil {
		return statusOK
	}

	if errors.Is(err, context.Canceled) {
		return statusCanceled
	}

	if errors.Is(err, context.DeadlineExceeded) {
		return statusTimeout
	}

	return statusError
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
