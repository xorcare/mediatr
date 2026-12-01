// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

// Package mediatr is an in-process typed message bus built on generics: requests,
// notifications, interceptor and middleware pipelines. context.Context is passed as is
// to every handler, interceptor, and middleware.
//
// The library is inspired by
//   - https://github.com/LuckyPennySoftware/MediatR
//   - https://github.com/adzeitor/mediatr
//
// Features:
//   - typed requests with a single handler — Send;
//   - notifications with multiple handlers — Publish;
//   - a pipeline of request interceptors for cross-cutting concerns such as logging,
//     validation, tracing, and transactions — WithInterceptor; an interceptor may
//     modify the request or replace it with a copy;
//   - a pipeline of notification middleware around every subscriber — WithMiddleware;
//     a notification is immutable and middleware uses it only as context;
//   - wrappers around an existing mediator — WithDecorator; the first registered
//     wrapper is the outermost one;
//   - WithOptions groups options into one — the assembly point for modules
//     (medrecover.With and similar register all their wrappers with a single call);
//   - context.Context is passed as is to every handler, interceptor, and middleware.
//
// Streaming requests are not supported.
//
// There is no global state: the handler registry lives inside a Mediator value
// (an interface, see New). The mediator is immutable after construction — all
// registrations happen through New options, so concurrent use requires no locks.
//
// # Limitations of the Go type system
//
// Methods in Go cannot declare their own type parameters, so the type-erased
// interface methods (Send, Publish) are complemented by package-level functions
// with type parameters — type-safe wrappers with no reflection on the caller side.
// Type inference is not possible: given a concrete request type, the compiler cannot
// infer TResponse (that would require marker methods on the message types, coupling
// them to this package), so the request and response types are stated explicitly
// in Send:
//
//	mtr, err := mediatr.New(
//	    mediatr.WithRequestHandler[CreateOrderCommand, int](handler),
//	)
//	id, err := mediatr.Send[CreateOrderCommand, int](ctx, mtr, cmd)
//
// For handler options, type inference works fully:
//
//	mtr, err := mediatr.New(
//	    mediatr.WithRequestFunc(
//	        func(ctx context.Context, cmd CreateOrderCommand) (int, error) { ... }),
//	)
//
// # Semantics
//
//   - one request type — exactly one handler; a duplicate registration (two options
//     with the same request type) yields ErrDuplicateHandler in New (this also guards
//     against conflicting response types);
//   - one notification type — any number of handlers; they run sequentially in
//     option order; the error strategy is fail-fast: the first failing handler stops
//     the publishing, its error is returned immediately;
//   - request interceptors (WithInterceptor) run in option order: the first registered
//     one is the outermost; handler takes the request explicitly, so an interceptor
//     may modify it or pass a copy — the type must match the registered TRequest;
//     a handler that is not called is a short circuit;
//   - notification middleware (WithMiddleware) wraps every handler call: the first
//     registered one is the outermost; a notification is immutable — middleware uses
//     it only as context; middleware that skips next skips the handler, and its error
//     follows the publish error strategy;
//   - decorators (WithDecorator) are applied to the assembled mediator after all
//     registrations: the first registered one is the outermost; a wrapper returning
//     nil panics;
//   - publishing a notification or event with no registered handlers is a no-op:
//     a notification does not have to have subscribers. A request without a handler,
//     unlike a notification, yields ErrHandlerNotFound.
package mediatr

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
)

// Errors returned by the public API of the package. Check with errors.Is.
var (
	// ErrHandlerNotFound is returned when no handler is registered for a request type.
	// Notifications without handlers are a no-op and never return this error.
	ErrHandlerNotFound = errors.New("mediatr: handler not registered")

	// ErrDuplicateHandler is returned when a handler is registered twice for the same
	// request type.
	ErrDuplicateHandler = errors.New("mediatr: handler already registered")

	// ErrNilHandler is returned when a nil handler is registered.
	ErrNilHandler = errors.New("mediatr: nil handler")

	// ErrNilInterceptor is returned when a nil interceptor is registered.
	ErrNilInterceptor = errors.New("mediatr: nil interceptor")

	// ErrNilMiddleware is returned when a nil notification middleware is registered.
	ErrNilMiddleware = errors.New("mediatr: nil middleware")

	// ErrNilDecorator is returned when a nil mediator decorator is registered.
	ErrNilDecorator = errors.New("mediatr: nil decorator")

	// ErrNilMediator is returned when the Mediator (interface) is nil.
	ErrNilMediator = errors.New("mediatr: nil mediator")
)

type (
	// RequestHandler processes a request of type TRequest and returns TResponse.
	//
	// The handler always returns exactly two values — the result and an error. When there
	// is no meaningful result (the request only changes state), any is recommended as
	// TResponse with a nil return:
	//
	//	func (h *Handler) Handle(ctx context.Context, cmd Cmd) (any, error) {
	//	    ...
	//	    return nil, err
	//	}
	//
	// Dispatch: mediatr.Send[Cmd, any](ctx, mtr, cmd); a nil result reaches the caller
	// as the zero value of TResponse.
	RequestHandler[TRequest, TResponse any] interface {
		Handle(ctx context.Context, request TRequest) (TResponse, error)
	}

	// RequestHandlerFunc adapts a function to RequestHandler (similar to http.HandlerFunc).
	RequestHandlerFunc[TRequest, TResponse any] func(
		ctx context.Context,
		request TRequest,
	) (TResponse, error)

	// NotificationHandler processes a notification of type TNotification.
	NotificationHandler[TNotification any] interface {
		Handle(ctx context.Context, notification TNotification) error
	}

	// NotificationHandlerFunc adapts a function to NotificationHandler.
	NotificationHandlerFunc[TNotification any] func(
		ctx context.Context,
		notification TNotification,
	) error

	// Handler invokes the rest of the pipeline (remaining interceptors and the handler)
	// with the given request and returns the handler response as any. An interceptor
	// may modify the request or replace it with a copy — the handler receives whatever
	// is passed to handler; the request type must match the registered one, otherwise
	// a conversion error is returned. Handler may be left uncalled (a short circuit),
	// in which case the handler does not run.
	Handler func(ctx context.Context, request any) (any, error)

	// Interceptor is a request pipeline interceptor around the handler: a function
	// taking the request and the invocation of the rest of the pipeline. The request
	// arrives type-erased (any): the concrete type is discovered with a type switch —
	// Go cannot uniformly store values with different type parameters.
	Interceptor func(ctx context.Context, request any, handler Handler) (any, error)

	// Next invokes the notification handler; the result is only an error.
	// The notification is not passed to next: it is immutable, and middleware uses it
	// only as context.
	Next func(ctx context.Context) error

	// Middleware is cross-cutting functionality of the notification pipeline wrapped
	// around each handler call. The notification arrives as any: the concrete type
	// is discovered with a type switch. The notification must not be modified: all
	// subscribers receive the same value; middleware uses it only as context — to make
	// a decision by type or to enrich ctx.
	Middleware func(ctx context.Context, notification any, next Next) error
)

func (f RequestHandlerFunc[TRequest, TResponse]) Handle(
	ctx context.Context,
	request TRequest,
) (TResponse, error) {
	return f(ctx, request)
}

func (f NotificationHandlerFunc[TNotification]) Handle(
	ctx context.Context,
	notification TNotification,
) error {
	return f(ctx, notification)
}

// Mediator is a mediator: request dispatch and notification publishing. It is created
// through New, which returns this interface; the implementation is unexported. It is
// immutable after construction, so concurrent use is safe without locks.
//
// The interface methods operate on type-erased values (after generic type erasure).
// The type-safe wrappers over them are package-level functions: Send and Publish;
// handlers, interceptors, and middleware are registered through New options
// (WithRequestHandler, WithNotificationHandler, WithInterceptor, WithMiddleware, etc.).
type Mediator interface {
	// Send dispatches a request to the single handler of its type, passing it through
	// the interceptor pipeline. The request arrives type-erased (any); the type-safe
	// wrapper is Send.
	Send(ctx context.Context, request any) (any, error)

	// Publish publishes notifications to all registered handlers of their types, passing
	// each call through the notification middleware pipeline. This is the type-erased
	// form; the type-safe wrapper is Publish. Events whose types are known only at
	// runtime are published through the method directly:
	// mtr.Publish(ctx, order.PullEvents()...).
	Publish(ctx context.Context, notifications ...any) error
}

// Handler signatures after type erasure: this is how handlers of different types
// are stored in one map.
type (
	erasedRequestHandler      = func(ctx context.Context, request any) (any, error)
	erasedNotificationHandler = func(ctx context.Context, notification any) error
)

// mediator is the Mediator implementation. It is created through New and never
// modified afterwards.
type mediator struct {
	requestHandlers      map[reflect.Type]erasedRequestHandler
	notificationHandlers map[reflect.Type][]erasedNotificationHandler
	interceptors         []Interceptor
	middlewares          []Middleware
}

// New builds a Mediator with the handlers, interceptors, and middleware given as options.
// An option error — a nil handler, nil interceptor, nil middleware — stops application
// and is returned here; a duplicate request type registration yields ErrDuplicateHandler.
// All of this happens before the first message is sent.
func New(opts ...Option) (Mediator, error) {
	var o options

	for _, opt := range opts {
		if err := opt.apply(&o); err != nil {
			return nil, err
		}
	}

	med := &mediator{
		requestHandlers: make(
			map[reflect.Type]erasedRequestHandler,
			len(o.requests),
		),
		notificationHandlers: make(
			map[reflect.Type][]erasedNotificationHandler,
			len(o.notifications),
		),
		interceptors: o.interceptors,
		middlewares:  o.middlewares,
	}

	for _, reg := range o.requests {
		if _, dup := med.requestHandlers[reg.key]; dup {
			return nil, reg.site.at(fmt.Errorf("%w: %s", ErrDuplicateHandler, reg.key))
		}

		med.requestHandlers[reg.key] = reg.handler
	}

	for _, reg := range o.notifications {
		med.notificationHandlers[reg.key] = append(med.notificationHandlers[reg.key], reg.handler)
	}

	// Decorators are applied to the assembled mediator; the first registered one is
	// the outermost, so we wrap from the end. A wrapper returning nil is a programmer
	// error.
	var wrapped Mediator = med

	for _, v := range slices.Backward(o.decorators) {
		wrapped = v(wrapped)

		if wrapped == nil {
			return nil, errors.New("mediatr: decorator returned nil Mediator")
		}
	}

	return wrapped, nil
}

// Send is the implementation of the Mediator method of the same name.
func (med *mediator) Send(ctx context.Context, request any) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("mediatr: send %T: %w", request, err)
	}

	handler, ok := med.requestHandlers[reflect.TypeOf(request)]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrHandlerNotFound, reflect.TypeOf(request))
	}

	return buildPipeline(handler, med.interceptors)(ctx, request)
}

// Publish is the implementation of the Mediator method of the same name.
func (med *mediator) Publish(ctx context.Context, notifications ...any) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("mediatr: publish: %w", err)
	}

	for _, notification := range notifications {
		if notification == nil {
			continue
		}

		handlers, ok := med.notificationHandlers[reflect.TypeOf(notification)]
		if !ok {
			// A notification does not have to have subscribers: publishing without
			// handlers is a no-op.
			continue
		}

		// The fail-fast strategy: the first failing handler stops the publishing.
		for _, handler := range handlers {
			if err := deliverNotification(handler, notification, med.middlewares)(ctx); err != nil {
				return err
			}
		}
	}

	return nil
}

// Send dispatches a request to the single registered handler, passing it through
// the interceptor pipeline; an interceptor may modify the request or replace it with
// a copy (the type must match the registered one).
//
//	id, err := mediatr.Send[CreateOrderCommand, int](ctx, mtr, cmd)
func Send[TRequest, TResponse any](
	ctx context.Context,
	mtr Mediator,
	request TRequest,
) (TResponse, error) {
	var zero TResponse
	if mtr == nil {
		return zero, ErrNilMediator
	}

	result, err := mtr.Send(ctx, request)
	if err != nil {
		return zero, err
	}

	// A nil result (the recommendation for result-less requests, TResponse=any) becomes
	// the zero value of TResponse.
	var response TResponse

	if result != nil {
		typed, ok := result.(TResponse)
		if !ok {
			// Reachable through a caller mistake: the (TRequest, TResponse) pair is fixed
			// by the registration option, but the caller states TResponse in Send
			// independently — a mismatch is caught here. ErrDuplicateHandler in New also
			// guards against conflicting response types between handlers, but not against
			// a mistake on the sender side.
			return zero, fmt.Errorf(
				"mediatr: handler for %T returned %T, want %T",
				request,
				result,
				zero,
			)
		}

		response = typed
	}

	return response, nil
}

// Publish publishes one or more notifications of a single type to all registered
// handlers. Handlers of each notification run sequentially in registration order,
// notifications run in the order given; an empty call is a no-op. A notification
// without handlers is a no-op too: a notification does not have to have subscribers.
// The error strategy is fail-fast: the first failing handler stops the publishing, its
// error is returned immediately, and the remaining notifications are not delivered.
//
//	err := mediatr.Publish(ctx, mtr, event)
//	err := mediatr.Publish(ctx, mtr, first, second)
func Publish[TNotification any](
	ctx context.Context,
	mtr Mediator,
	notification ...TNotification,
) error {
	if mtr == nil {
		return ErrNilMediator
	}

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("mediatr: publish: %w", err)
	}

	events := make([]any, len(notification))

	for i, n := range notification {
		events[i] = n
	}

	return mtr.Publish(ctx, events...)
}

// Option configures the mediator at construction (functional options): handlers,
// interceptors, middleware, and strategies. The order of options defines the order of
// interceptors, middleware, and notification handlers. An option error stops application
// of the remaining options and is returned from New with the place the option was
// created — the file and line of the With* call.
type Option interface {
	apply(*options) error
}

type optionFunc func(*options) error

func (f optionFunc) apply(o *options) error { return f(o) }

// WithOptions groups options into one: they are applied in the order given, and the
// first error stops application. It is intended for modules that collect all their
// wrappers into a single option — for example, medrecover.With registers the request
// interceptor, notification middleware, and a mediator wrapper with one call.
//
//	mtr, err := mediatr.New(
//	    medrecover.With(),
//	    ...,
//	)
func WithOptions(opts ...Option) Option {
	return optionFunc(func(o *options) error {
		for _, opt := range opts {
			if err := opt.apply(o); err != nil {
				return err
			}
		}

		return nil
	})
}

// callSite is the option name and the place it was created (the file and line of the
// With* call). It is added to application errors so the developer sees which call
// is problematic without manual searching.
type callSite struct {
	name string
	file string
	line int
}

// newCallSite records the name and the place of the option constructor call:
// skip=2 — the helper itself, the With* constructor, the calling code.
func newCallSite(name string) callSite {
	_, file, line, _ := runtime.Caller(2)

	return callSite{name: name, file: file, line: line}
}

// at enriches the error with the option name and the place it was created.
func (c callSite) at(err error) error {
	return fmt.Errorf("%w (option %s created at %s:%d)", err, c.name, c.file, c.line)
}

// Registrations accumulated by options; New assembles the mediator maps from them.
type (
	requestRegistration struct {
		key     reflect.Type
		handler erasedRequestHandler
		site    callSite
	}

	notificationRegistration struct {
		key     reflect.Type
		handler erasedNotificationHandler
	}
)

// options is the mediator configuration accumulated by options before New is called.
type options struct {
	requests      []requestRegistration
	notifications []notificationRegistration
	interceptors  []Interceptor
	middlewares   []Middleware
	decorators    []func(Mediator) Mediator
}

// WithRequestHandler registers a request handler.
//
//	mediatr.New(mediatr.WithRequestHandler[CreateOrderCommand, int](handler))
func WithRequestHandler[TRequest, TResponse any](
	handler RequestHandler[TRequest, TResponse],
) Option {
	created := newCallSite("WithRequestHandler")

	return optionFunc(func(o *options) error {
		if handler == nil {
			return created.at(ErrNilHandler)
		}

		o.requests = append(o.requests, requestRegistration{
			key:     reflect.TypeFor[TRequest](),
			handler: wrapRequestHandler[TRequest, TResponse](handler),
			site:    created,
		})

		return nil
	})
}

// WithRequestFunc registers a handler function; both type parameters are inferred
// from the signature.
//
//	mediatr.New(mediatr.WithRequestFunc(
//	    func(ctx context.Context, cmd CreateOrderCommand) (int, error) { ... }))
func WithRequestFunc[TRequest, TResponse any](
	fn func(ctx context.Context, request TRequest) (TResponse, error),
) Option {
	created := newCallSite("WithRequestFunc")

	return optionFunc(func(o *options) error {
		if fn == nil {
			return created.at(ErrNilHandler)
		}

		o.requests = append(o.requests, requestRegistration{
			key: reflect.TypeFor[TRequest](),
			handler: wrapRequestHandler[TRequest, TResponse](
				RequestHandlerFunc[TRequest, TResponse](fn),
			),
			site: created,
		})

		return nil
	})
}

// WithNotificationHandler registers a notification handler. Any number of handlers
// can be registered for one notification type, including several identical ones
// (duplicates are not checked — the notification will be delivered to each).
func WithNotificationHandler[TNotification any](
	handler NotificationHandler[TNotification],
) Option {
	created := newCallSite("WithNotificationHandler")

	return optionFunc(func(o *options) error {
		if handler == nil {
			return created.at(ErrNilHandler)
		}

		o.notifications = append(o.notifications, notificationRegistration{
			key:     reflect.TypeFor[TNotification](),
			handler: wrapNotificationHandler[TNotification](handler),
		})

		return nil
	})
}

// WithNotificationFunc registers a notification handler function; the type parameter
// is inferred from the function signature.
func WithNotificationFunc[TNotification any](
	fn func(ctx context.Context, notification TNotification) error,
) Option {
	created := newCallSite("WithNotificationFunc")

	return optionFunc(func(o *options) error {
		if fn == nil {
			return created.at(ErrNilHandler)
		}

		o.notifications = append(o.notifications, notificationRegistration{
			key: reflect.TypeFor[TNotification](),
			handler: wrapNotificationHandler[TNotification](
				NotificationHandlerFunc[TNotification](fn),
			),
		})

		return nil
	})
}

// WithInterceptor adds an interceptor to the request pipeline: interceptors wrap every
// handler call, the first registered one is the outermost, and each next one is nested
// inside the previous ones. The pipeline is shared by all request types; it does not
// affect Publish — notifications are wrapped by their own pipeline, see WithMiddleware.
//
// For two interceptors A (registered first) and B, a Send call unwinds as follows:
//
//	Send -> A -> B -> handler -> return to B -> return to A -> Send response
//
// The interceptor may skip handler (a short circuit): then the handler and the nested
// interceptors do not run, and the returned value becomes the Send response. handler
// takes the request explicitly — the interceptor may modify it or pass a copy;
// the request type must match the registered TRequest.
func WithInterceptor(interceptor Interceptor) Option {
	created := newCallSite("WithInterceptor")

	return optionFunc(func(o *options) error {
		if interceptor == nil {
			return created.at(ErrNilInterceptor)
		}

		o.interceptors = append(o.interceptors, interceptor)

		return nil
	})
}

// WithMiddleware adds middleware to the Publish notification pipeline. As in the request
// pipeline, the first registered middleware is the outermost, each next one is nested
// inside the previous ones; the pipeline wraps the call of every notification handler
// (N subscribers — middleware runs N times).
//
// The notification is immutable: middleware uses it only as context — to discover
// the type with a type switch or to enrich ctx. Middleware may skip next: then
// the handler is skipped and the remaining subscribers run. A middleware error follows
// the publish error strategy: fail-fast — the first failing middleware stops the
// publishing.
//
// For two middleware A (registered first) and B, a handler call unwinds as follows:
//
//	Publish -> A -> B -> handler -> return to B -> return to A
func WithMiddleware(middleware Middleware) Option {
	created := newCallSite("WithMiddleware")

	return optionFunc(func(o *options) error {
		if middleware == nil {
			return created.at(ErrNilMiddleware)
		}

		o.middlewares = append(o.middlewares, middleware)

		return nil
	})
}

// WithDecorator wraps an assembled mediator: after building the registries and
// pipelines, New passes the value through all wrappers. The first registered one is
// the outermost, as with interceptors and middleware. A wrapper returning nil fails
// New with an error — that is a programmer error. decorate == nil is rejected with
// ErrNilDecorator.
//
//	mtr, err := mediatr.New(
//	    mediatr.WithDecorator(func(next mediatr.Mediator) mediatr.Mediator {
//	        ... // for example, mediator-level logging, metrics, or tracing
//	    }),
//	    ...,
//	)
func WithDecorator(decorate func(Mediator) Mediator) Option {
	created := newCallSite("WithDecorator")

	return optionFunc(func(o *options) error {
		if decorate == nil {
			return created.at(ErrNilDecorator)
		}

		o.decorators = append(o.decorators, decorate)

		return nil
	})
}

func wrapRequestHandler[TRequest, TResponse any](
	handler RequestHandler[TRequest, TResponse],
) erasedRequestHandler {
	return func(ctx context.Context, request any) (any, error) {
		req, ok := request.(TRequest)
		if !ok {
			// Reachable when an interceptor passes a request of a different type to handler:
			// the map key is reflect.TypeFor[TRequest], and Send puts the original request
			// of exactly that type into the pipeline.
			var zero TRequest

			return nil, fmt.Errorf("mediatr: unexpected request type %T, want %T", request, zero)
		}

		return handler.Handle(ctx, req)
	}
}

func wrapNotificationHandler[TNotification any](
	handler NotificationHandler[TNotification],
) erasedNotificationHandler {
	return func(ctx context.Context, notification any) error {
		n, ok := notification.(TNotification)
		if !ok {
			var zero TNotification

			return fmt.Errorf(
				"mediatr: unexpected notification type %T, want %T",
				notification,
				zero,
			)
		}

		return handler.Handle(ctx, n)
	}
}

// deliverNotification assembles the notification handler call wrapped by the middleware
// pipeline. Without middleware — a direct call with no extra overhead.
func deliverNotification(
	handler erasedNotificationHandler,
	notification any,
	middlewares []Middleware,
) func(ctx context.Context) error {
	// The core: the handler call; the caller ctx is passed as is.
	pipeline := func(ctx context.Context) error {
		return handler(ctx, notification)
	}

	if len(middlewares) == 0 {
		return pipeline
	}

	// Wrapping from the end: the first registered middleware becomes the outermost.
	for _, middleware := range slices.Backward(middlewares) {
		next := pipeline
		pipeline = func(ctx context.Context) error {
			return middleware(ctx, notification, next)
		}
	}

	return pipeline
}

// buildPipeline assembles the interceptor pipeline around the handler: the request
// travels through the explicit handler parameter, so an interceptor may modify it
// or replace it with a copy. Without interceptors the handler is called directly.
func buildPipeline(handler erasedRequestHandler, interceptors []Interceptor) Handler {
	pipeline := Handler(handler)

	for _, interceptor := range slices.Backward(interceptors) {
		next := pipeline
		pipeline = func(ctx context.Context, request any) (any, error) {
			return interceptor(ctx, request, next)
		}
	}

	return pipeline
}
