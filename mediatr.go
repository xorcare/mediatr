// Copyright (c) 2026 Vasiliy Vasilyuk
//
// Use of this source code is governed by an MIT-style
// license that can be found in the LICENSE file.
//

// Package mediatr is an in-process typed message bus built on generics: requests,
// notifications, middleware and decorator pipelines. context.Context is passed as is
// to every handler, decorator, and middleware.
//
// The library is inspired by
//   - https://github.com/LuckyPennySoftware/MediatR
//   - https://github.com/adzeitor/mediatr
//
// Features:
//   - typed requests with a single handler — Send;
//   - notifications with multiple handlers — Publish;
//   - a pipeline of notification middleware around every subscriber — WithMiddleware;
//     a notification is immutable and middleware uses it only as context;
//   - wrappers around the assembled dispatch — WithSendDecorator and
//     WithPublishDecorator; the first registered one is the outermost;
//   - WithOptions groups options into one — the assembly point for modules
//     (medrecover.With and similar register all their wrappers with a single call);
//   - context.Context is passed as is to every handler, decorator, and middleware.
//
// Streaming requests are not supported.
//
// There is no global state: the handler registry lives inside a Mediator value
// (an interface, see New and Proxy). The mediator is immutable after its assembly —
// the registrations happen through New options or Proxy.Assemble, so concurrent
// dispatch requires no locks.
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
//     with the same request type) makes New fail (this also guards
//     against conflicting response types);
//   - one notification type — any number of handlers; they run sequentially in
//     option order; the error strategy is fail-fast: the first failing handler stops
//     the publishing, its error is returned immediately;
//   - notification middleware (WithMiddleware) wraps every handler call: the first
//     registered one is the outermost; a notification is immutable — middleware uses
//     it only as context; middleware that skips next skips the handler, and its error
//     follows the publish error strategy;
//   - decorators (WithSendDecorator, WithPublishDecorator) are applied to the
//     assembled dispatch and publication after all registrations: the first
//     registered one is the outermost; a wrapper returning nil fails the assembly;
//   - publishing a notification or event with no registered handlers is a no-op:
//     a notification does not have to have subscribers. A request without a handler,
//     unlike a notification, fails with an error.
package mediatr

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
)

// The sentinels are unexported on purpose: the library does not commit to a
// public errors.Is surface yet. The in-package tests assert through the
// identifiers; the callers observe the error values.
var (
	// errHandlerNotFound is returned when no handler is registered for a request
	// type. Notifications without handlers are a no-op and never return this error.
	errHandlerNotFound = errors.New("mediatr: handler not registered")

	// errDuplicateHandler is returned when a handler is registered twice for the
	// same request type.
	errDuplicateHandler = errors.New("mediatr: handler already registered")

	// errNilHandler is returned when a nil handler is registered.
	errNilHandler = errors.New("mediatr: nil handler")

	// errNilMiddleware is returned when a nil notification middleware is registered.
	errNilMiddleware = errors.New("mediatr: nil middleware")

	// errNilDecorator is returned when a nil send or publish decorator is
	// registered.
	errNilDecorator = errors.New("mediatr: nil decorator")

	// errNilMediator is returned when the Mediator (interface) is nil.
	errNilMediator = errors.New("mediatr: nil mediator")

	// errAssemblyFailed is returned when a proxy whose single assembly failed is
	// dispatched: the wait of every dispatch settles with it, wrapping the
	// assembly error.
	errAssemblyFailed = errors.New("mediatr: the proxy assembly failed")

	// errAlreadyAssembled is returned when a proxy that has been assembled already
	// is assembled again.
	errAlreadyAssembled = errors.New("mediatr: mediator is already assembled")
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

// Sender is the capability of dispatching a request to the single handler
// registered for its type; a missing handler fails the dispatch. The dispatch
// passes through the send decorators
// assembled around the whole invocation. Handlers are registered through New or
// Proxy.Assemble options (WithRequestHandler, WithRequestFunc).
//
// The dispatch operates on type-erased values; the type-safe form is the
// package-level Send function, which takes any Sender — a component that only
// sends requests may depend on this capability alone instead of the whole
// Mediator.
type Sender interface {
	// Send dispatches the request to its single handler; the send decorators wrap
	// the whole invocation. The request arrives type-erased. The type-safe form is
	// the package-level Send function.
	Send(ctx context.Context, request any) (any, error)
}

// Publisher is the capability of publishing a notification to every handler
// registered for its type. Each subscriber call passes through the middleware
// pipeline assembled around it. Handlers and middleware are registered through
// New or Proxy.Assemble options (WithNotificationHandler,
// WithNotificationFunc, WithMiddleware).
//
// The publishing operates on type-erased values; the type-safe form is the
// package-level Publish function, which takes any Publisher — a component that
// only publishes events may depend on this capability alone instead of the
// whole Mediator.
type Publisher interface {
	// Publish publishes the notifications to all their subscribers through the
	// middleware pipelines. The notifications arrive type-erased; events whose
	// types are known only at runtime are published through this method
	// directly, e.g. mtr.Publish(ctx, order.PullEvents()...). The type-safe
	// form is the package-level Publish function.
	Publish(ctx context.Context, notifications ...any) error
}

// Mediator is a Sender and a Publisher over one assembly: a single value that
// both dispatches requests and publishes notifications. It is created through
// New or Proxy.Assemble — the assembled implementation is unexported, and the
// Proxy forwards to it. After its assembly the mediator never changes, so
// concurrent use is safe without locks. Prefer the narrow Sender or Publisher
// in components that use one direction alone.
type Mediator interface {
	Sender
	Publisher
}

// Handler signatures after type erasure: this is how handlers of different types
// are stored in one map.
type (
	erasedRequestHandler      = func(ctx context.Context, request any) (any, error)
	erasedNotificationHandler = func(ctx context.Context, notification any) error
)

// mediator is the Mediator implementation. It is created through New or
// Proxy.Assemble and never modified after its assembly.
type mediator struct {
	requestHandlers      map[reflect.Type]erasedRequestHandler
	notificationHandlers map[reflect.Type][]erasedNotificationHandler
}

// New builds a Mediator with the handlers, middleware, and decorators given as options.
// An option error — a nil handler, nil middleware, nil decorator — stops application
// and is returned here; a duplicate request type registration fails the assembly.
// All of this happens before the first message is sent.
func New(opts ...Option) (Mediator, error) {
	return (&mediator{}).assemble(opts)
}

// assemble applies the options to the mediator: it fills the handler maps, installs
// the pipelines, and wraps the send and publish decorators around the corresponding
// directions. It is the single assembly path shared by New and Proxy.Assemble.
func (mtr *mediator) assemble(opts []Option) (Mediator, error) {
	var o options

	for _, opt := range opts {
		if err := opt.apply(&o); err != nil {
			return nil, err
		}
	}

	mtr.requestHandlers = make(
		map[reflect.Type]erasedRequestHandler,
		len(o.requests),
	)
	mtr.notificationHandlers = make(
		map[reflect.Type][]erasedNotificationHandler,
		len(o.notifications),
	)

	firstSites := make(map[reflect.Type]callSite, len(o.requests))

	for _, reg := range o.requests {
		if first, dup := firstSites[reg.key]; dup {
			return nil, fmt.Errorf(
				"%w: %s (first: %s created at %s:%d, duplicate: %s created at %s:%d)",
				errDuplicateHandler,
				reg.key,
				first.name, first.file, first.line,
				reg.site.name, reg.site.file, reg.site.line,
			)
		}

		firstSites[reg.key] = reg.site
		mtr.requestHandlers[reg.key] = reg.handler
	}

	for _, reg := range o.notifications {
		mtr.notificationHandlers[reg.key] = append(
			mtr.notificationHandlers[reg.key],
			wrapMiddlewarePipeline(reg.handler, o.middlewares),
		)
	}

	// Decorators wrap the assembled directions; the first registered one is the
	// outermost, so we wrap from the end. A wrapper returning nil is a programmer
	// error.
	var send Sender = mtr

	for _, v := range slices.Backward(o.sendDecorators) {
		send = v(send)

		if send == nil {
			return nil, errors.New("mediatr: send decorator returned nil Sender")
		}
	}

	var publish Publisher = mtr

	for _, v := range slices.Backward(o.publishDecorators) {
		publish = v(publish)

		if publish == nil {
			return nil, errors.New("mediatr: publish decorator returned nil Publisher")
		}
	}

	if len(o.sendDecorators) == 0 && len(o.publishDecorators) == 0 {
		return mtr, nil
	}

	return decoratedMediator{send: send, publish: publish}, nil
}

// decoratedMediator combines the independently decorated directions into one
// Mediator: Send goes through the sender chain, Publish through the publisher one.
type decoratedMediator struct {
	send    Sender
	publish Publisher
}

func (d decoratedMediator) Send(ctx context.Context, request any) (any, error) {
	return d.send.Send(ctx, request)
}

func (d decoratedMediator) Publish(ctx context.Context, notifications ...any) error {
	return d.publish.Publish(ctx, notifications...)
}

// Proxy is a placeholder for a mediator assembled later. From the very beginning it
// is a Mediator — the constructors of repositories, handlers, and services capture it
// in place of the future instance — and every dispatch forwards to the current
// assembly. This is the virtual proxy: the "real" object materializes at Assemble.
//
// The design resolves the wiring cycle "mediator → handler → repository → mediator":
// the repository takes mediatr.Mediator — the interface of this library — and receives
// a working implementation (the proxy) from the first line, with no setter and no
// context value involved.
//
// Assemble is single-shot: exactly one invocation runs the assembly, and every other
// invocation — concurrent or later — fails with the already-assembled error, carrying
// the place
// of its own call. A failed invocation counts as the one attempt: the proxy stays
// // unassembled, and a retry requires a new proxy. Send and publish decorators wrap
// the assembled directions, and the proxy forwards to them as well: no dispatch
// path skips the decorators, not even the dispatches of the holders that captured
// the proxy before the assembly. Until the assembly lands, the dispatch waits for it —
// Send and Publish alike — and ctx cancellation unblocks the wait; a failed
// assembly settles every wait with the assembly-failure error wrapping the cause.
// A Proxy is created with NewProxy only: the zero value is not a working proxy.
type Proxy struct {
	once    sync.Once
	inner   atomic.Pointer[dispatchTarget] // nil until the first Assemble
	ready   chan struct{}                  // closed after a successful Assemble
	fail    chan struct{}                  // closed after a failed Assemble
	failErr error                          // the assembly failure; set before close(fail)
}

// dispatchTarget is the current dispatch target of a Proxy: the assembled mediator
// the proxy forwards to. A nil pointer means the proxy has not been assembled yet.
type dispatchTarget struct {
	mediator Mediator
}

// NewProxy creates a proxy: a Mediator that stays unassembled — its dispatch
// waits for the first Assemble — until Assemble is called on it. The constructors
// of the application components capture the proxy before the handlers exist.
// The zero value of Proxy is not a working proxy: create proxies with NewProxy.
//
//	prx := mediatr.NewProxy()
//	repo := NewRepository(prx)
//	mtr, err := prx.Assemble(mediatr.WithRequestFunc(NewOrderHandler(repo).Handle))
func NewProxy() *Proxy {
	return &Proxy{
		ready: make(chan struct{}),
		fail:  make(chan struct{}),
	}
}

// Assemble applies the options — the same ones New takes — to a new core, wraps
// the send and publish decorators around it, and publishes the result to the proxy.
// It returns the direct handle to the assembled mediator; the proxy stays valid and
// forwards to it, so the returned value may be discarded. Assemble is a single-shot
// assembly-phase call: exactly one invocation runs the assembly — concurrent or
// later invocations fail with the already-assembled error carrying the place of
// their own
// call — and a failed invocation consumes the attempt, so a retry requires a new
// proxy.
func (prx *Proxy) Assemble(opts ...Option) (Mediator, error) {
	if prx == nil {
		return nil, errNilMediator
	}

	created := newCallSite("Assemble")

	var (
		wrapped Mediator
		err     = errAlreadyAssembled
	)

	prx.once.Do(func() {
		mtr := &mediator{}

		wrapped, err = mtr.assemble(opts)
		if err == nil {
			prx.inner.Store(&dispatchTarget{mediator: wrapped})
			close(prx.ready)
		} else {
			prx.failErr = err
			close(prx.fail)
		}
	})

	if err != nil {
		return nil, created.at(err)
	}

	return wrapped, nil
}

// Send is the implementation of the Mediator method of the same name: the dispatch
// waits for the assembly and then forwards to it. A typed-nil proxy reports
// the nil mediator error; a cancelled context unblocks the wait with its error.
func (prx *Proxy) Send(ctx context.Context, request any) (any, error) {
	if prx == nil {
		return nil, errNilMediator
	}

	target, err := prx.await(ctx)
	if err != nil {
		return nil, fmt.Errorf("mediatr: send %T: %w", request, err)
	}

	return target.mediator.Send(ctx, request)
}

// Publish is the implementation of the Mediator method of the same name: the dispatch
// waits for the assembly and then forwards to it. A typed-nil proxy reports
// the nil mediator error; a cancelled context unblocks the wait with its error.
func (prx *Proxy) Publish(ctx context.Context, notifications ...any) error {
	if prx == nil {
		return errNilMediator
	}

	target, err := prx.await(ctx)
	if err != nil {
		return fmt.Errorf("mediatr: publish: %w", err)
	}

	return target.mediator.Publish(ctx, notifications...)
}

// await blocks until the single Assemble settles the proxy and returns its
// dispatch target. A successful assembly closes the ready channel, a failed one
// closes fail — after that the fast path is a plain atomic load. A cancelled
// context unblocks the wait.
func (prx *Proxy) await(ctx context.Context) (*dispatchTarget, error) {
	if cur := prx.inner.Load(); cur != nil {
		return cur, nil
	}

	select {
	case <-prx.ready:
		return prx.inner.Load(), nil
	case <-prx.fail:
		return nil, fmt.Errorf("%w: %w", errAssemblyFailed, prx.failErr)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Send is the implementation of the Mediator method of the same name.
func (mtr *mediator) Send(ctx context.Context, request any) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("mediatr: send %T: %w", request, err)
	}

	handler, ok := mtr.requestHandlers[reflect.TypeOf(request)]
	if !ok {
		return nil, fmt.Errorf("%w: %s", errHandlerNotFound, reflect.TypeOf(request))
	}

	return handler(ctx, request)
}

// Publish is the implementation of the Mediator method of the same name.
func (mtr *mediator) Publish(ctx context.Context, notifications ...any) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("mediatr: publish: %w", err)
	}

	for _, notification := range notifications {
		if notification == nil {
			continue
		}

		handlers, ok := mtr.notificationHandlers[reflect.TypeOf(notification)]
		if !ok {
			// A notification does not have to have subscribers: publishing without
			// handlers is a no-op.
			continue
		}

		// The fail-fast strategy: the first failing handler stops the publishing.
		for _, handler := range handlers {
			if err := handler(ctx, notification); err != nil {
				return err
			}
		}
	}

	return nil
}

// Send dispatches a request to the single registered handler; the send decorators,
// if any, wrap the whole invocation.
//
//	id, err := mediatr.Send[CreateOrderCommand, int](ctx, mtr, cmd)
func Send[TRequest, TResponse any](
	ctx context.Context,
	sender Sender,
	request TRequest,
) (TResponse, error) {
	var zero TResponse
	if sender == nil {
		return zero, errNilMediator
	}

	result, err := sender.Send(ctx, request)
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
			// independently — a mismatch is caught here. The duplicate registration
			// guard in New also protects against conflicting response types between
			// handlers, but not against a mistake on the sender side.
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
	publisher Publisher,
	notification ...TNotification,
) error {
	if publisher == nil {
		return errNilMediator
	}

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("mediatr: publish: %w", err)
	}

	events := make([]any, len(notification))

	for i, n := range notification {
		events[i] = n
	}

	return publisher.Publish(ctx, events...)
}

// Option configures the mediator at construction (functional options): handlers,
// middleware, and decorators. The order of options defines the order of middleware,
// decorators, and notification handlers. An option error stops application
// of the remaining options and is returned from New with the place the option was
// created — the file and line of the With* call.
type Option interface {
	apply(*options) error
}

type optionFunc func(*options) error

func (f optionFunc) apply(o *options) error { return f(o) }

// WithOptions groups options into one: they are applied in the order given, and the
// first error stops application. It is intended for modules that collect all their
// wrappers into a single option — for example, medrecover.With registers the
// notification middleware and both decorators with one call.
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

// WithError returns an option that fails the assembly with err, carrying the
// place the option was created at; a nil err makes it a no-op. It is the
// building block for module constructors whose arguments turn out invalid
// before any real option exists.
func WithError(err error) Option {
	created := newCallSite("WithError")

	return optionFunc(func(*options) error {
		if err != nil {
			return created.at(err)
		}

		return nil
	})
}

// withOrErrorValue is the closed set of values WithOrError adapts: a
// notification middleware (the named type or a function literal), the two
// decorator functions, and a group of options. A single option passes as a
// one-element slice. Go forbids method-bearing interfaces as union terms, so
// Option itself cannot join the set — the slice form carries it.
type withOrErrorValue interface {
	Middleware | func(context.Context, any, Next) error |
		func(Sender) Sender | func(Publisher) Publisher | []Option
}

// WithOrError pairs a value with an error: a non-nil error turns it into an
// option failing the assembly with err carrying the place WithOrError was
// called at; otherwise the value becomes the option itself — an option group
// in order, a middleware through WithMiddleware, a decorator function through
// its option. The value kinds are constrained at compile time, so an
// unsupported value does not compile. The two arguments pass through from the
// module constructors, so a fallible constructor call stays a single
// expression:
//
//	logger, err := newLogger()
//	mtr, err := mediatr.New(
//	    mediatr.WithOrError(medslog.With(logger), err),
//		// for handlers, use the following options:
//		mediatr.WithRequestHandlerOrError(NewCreateOrderHandler()),
//		mediatr.WithRequestFuncOrError(NewCreateOrderHandlerFunc()),
//		mediatr.WithNotificationHandlerOrError(NewOrderPlacedHandler()),
//	    mediatr.WithNotificationFuncOrError(NewOrderPlacedHandlerFunc()),
//	    ...,
//	)
func WithOrError[T withOrErrorValue](value T, err error) Option {
	created := newCallSite("WithOrError")

	if err != nil {
		return optionFunc(func(*options) error {
			return created.at(err)
		})
	}

	switch v := any(value).(type) {
	case []Option:
		if len(v) == 1 {
			return v[0]
		}

		return WithOptions(v...)
	case Middleware:
		return WithMiddleware(v)
	case func(context.Context, any, Next) error:
		return WithMiddleware(v)
	case func(Sender) Sender:
		return WithSendDecorator(v)
	case func(Publisher) Publisher:
		return WithPublishDecorator(v)
	}

	panic("mediatr: WithOrError: unreachable")
}

// WithRequestHandlerOrError pairs a request handler with an error: a non-nil
// error turns it into an option failing the assembly with the error carrying
// the place the option was created at; otherwise the handler registers as
// WithRequestHandler would register it. The handler kinds are generic
// instantiations WithOrError cannot name in its constraint — this companion
// carries them with the type parameters intact. Both the interface and the
// Func form pass: RequestHandlerFunc implements RequestHandler.
//
//	mtr, err := mediatr.New(
//	    mediatr.WithRequestHandlerOrError(NewCreateOrderHandler()),
//	    ...,
//	)
func WithRequestHandlerOrError[TRequest, TResponse any](
	handler RequestHandler[TRequest, TResponse],
	err error,
) Option {
	created := newCallSite("WithRequestHandlerOrError")

	if err != nil {
		return optionFunc(func(*options) error {
			return created.at(err)
		})
	}

	return WithRequestHandler[TRequest, TResponse](handler)
}

// WithRequestFuncOrError pairs a request handler function with an error: a
// non-nil error turns it into an option failing the assembly with the error
// carrying the place the option was created at; otherwise the function
// registers as WithRequestFunc would register it. Both type parameters are
// inferred from the signature, as in WithRequestFunc.
//
//	mtr, err := mediatr.New(
//	    mediatr.WithRequestFuncOrError(NewCreateOrderHandlerFunc()),
//	    ...,
//	)
func WithRequestFuncOrError[TRequest, TResponse any](
	fn func(ctx context.Context, request TRequest) (TResponse, error),
	err error,
) Option {
	created := newCallSite("WithRequestFuncOrError")

	if err != nil {
		return optionFunc(func(*options) error {
			return created.at(err)
		})
	}

	return WithRequestFunc[TRequest, TResponse](fn)
}

// WithNotificationHandlerOrError pairs a notification handler with an error:
// a non-nil error turns it into an option failing the assembly with the error
// carrying the place the option was created at; otherwise the handler
// registers as WithNotificationHandler would register it. Both the interface
// and the Func form pass: NotificationHandlerFunc implements
// NotificationHandler.
//
//	mtr, err := mediatr.New(
//	    mediatr.WithNotificationHandlerOrError(NewOrderPlacedHandler()),
//	    ...,
//	)
func WithNotificationHandlerOrError[TNotification any](
	handler NotificationHandler[TNotification],
	err error,
) Option {
	created := newCallSite("WithNotificationHandlerOrError")

	if err != nil {
		return optionFunc(func(*options) error {
			return created.at(err)
		})
	}

	return WithNotificationHandler[TNotification](handler)
}

// WithNotificationFuncOrError pairs a notification handler function with an
// error: a non-nil error turns it into an option failing the assembly with the
// error carrying the place the option was created at; otherwise the function
// registers as WithNotificationFunc would register it. The type parameter is
// inferred from the signature, as in WithNotificationFunc.
//
//	mtr, err := mediatr.New(
//	    mediatr.WithNotificationFuncOrError(NewOrderPlacedHandlerFunc()),
//	    ...,
//	)
func WithNotificationFuncOrError[TNotification any](
	fn func(ctx context.Context, notification TNotification) error,
	err error,
) Option {
	created := newCallSite("WithNotificationFuncOrError")

	if err != nil {
		return optionFunc(func(*options) error {
			return created.at(err)
		})
	}

	return WithNotificationFunc[TNotification](fn)
}

// callSite is the name of a call and the place it was made (the file and the line).
// It is added to application errors so the developer sees which call is problematic
// without manual searching.
type callSite struct {
	name string
	file string
	line int
}

// newCallSite records the name and the place of the call: skip=2 skips the helper
// itself and the constructor, leaving the calling code.
func newCallSite(name string) callSite {
	_, file, line, _ := runtime.Caller(2)

	return callSite{name: name, file: file, line: line}
}

// at enriches the error with the call name and the place it was made.
func (c callSite) at(err error) error {
	return fmt.Errorf("%w (%s created at %s:%d)", err, c.name, c.file, c.line)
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
	requests          []requestRegistration
	notifications     []notificationRegistration
	middlewares       []Middleware
	sendDecorators    []func(Sender) Sender
	publishDecorators []func(Publisher) Publisher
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
			return created.at(errNilHandler)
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
			return created.at(errNilHandler)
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
			return created.at(errNilHandler)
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
			return created.at(errNilHandler)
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
			return created.at(errNilMiddleware)
		}

		o.middlewares = append(o.middlewares, middleware)

		return nil
	})
}

// WithSendDecorator wraps the assembled request dispatch: after building the
// registries, New passes the Sender through all the wrappers. The first registered
// one is the outermost. The wrapper sees the whole Send invocation — the context
// check, the handler lookup, the handler call — and is the single cross-cutting
// layer of the request path. A wrapper returning nil fails New with an error —
// that is a programmer error. A nil decorate is rejected with an error.
//
//	mtr, err := mediatr.New(
//	    mediatr.WithSendDecorator(func(next mediatr.Sender) mediatr.Sender {
//	        ... // for example, request-level logging, metrics, or tracing
//	    }),
//	    ...,
//	)
func WithSendDecorator(decorate func(Sender) Sender) Option {
	created := newCallSite("WithSendDecorator")

	return optionFunc(func(o *options) error {
		if decorate == nil {
			return created.at(errNilDecorator)
		}

		o.sendDecorators = append(o.sendDecorators, decorate)

		return nil
	})
}

// WithPublishDecorator wraps the assembled publication: after building the
// registries and the middleware pipelines, New passes the Publisher through all the
// wrappers. The first registered one is the outermost, as with middleware. The
// wrapper sees the whole Publish invocation — one call with all the notifications,
// the delivery loop, the pipelines — unlike a middleware, which wraps every
// subscriber call separately. A wrapper returning nil fails New with an error —
// that is a programmer error. A nil decorate is rejected with an error.
//
//	mtr, err := mediatr.New(
//	    mediatr.WithPublishDecorator(func(next mediatr.Publisher) mediatr.Publisher {
//	        ... // for example, delivery-level logging, batching, or fan-out control
//	    }),
//	    ...,
//	)
func WithPublishDecorator(decorate func(Publisher) Publisher) Option {
	created := newCallSite("WithPublishDecorator")

	return optionFunc(func(o *options) error {
		if decorate == nil {
			return created.at(errNilDecorator)
		}

		o.publishDecorators = append(o.publishDecorators, decorate)

		return nil
	})
}

func wrapRequestHandler[TRequest, TResponse any](
	handler RequestHandler[TRequest, TResponse],
) erasedRequestHandler {
	// The lookup key is reflect.TypeFor[TRequest], so the request always arrives
	// of exactly that type: the assertion is an internal invariant, a violation
	// panics loudly instead of hiding behind an unreachable error path.
	return func(ctx context.Context, request any) (any, error) {
		return handler.Handle(ctx, request.(TRequest))
	}
}

func wrapNotificationHandler[TNotification any](
	handler NotificationHandler[TNotification],
) erasedNotificationHandler {
	// The lookup key is reflect.TypeFor[TNotification]: the same invariant as in
	// wrapRequestHandler, a violation panics loudly.
	return func(ctx context.Context, notification any) error {
		return handler.Handle(ctx, notification.(TNotification))
	}
}

// wrapMiddlewarePipeline wraps the notification handler in the middleware
// pipeline once, at the assembly time: the per-handler wrapping does not
// repeat on every delivery. Without middleware the handler passes as is.
// The first registered middleware stays the outermost; a delivery allocates
// only the per-call next function each middleware frame requires.
func wrapMiddlewarePipeline(
	handler erasedNotificationHandler,
	middlewares []Middleware,
) erasedNotificationHandler {
	if len(middlewares) == 0 {
		return handler
	}

	// Wrapping from the end: the first registered middleware becomes the outermost.
	for _, middleware := range slices.Backward(middlewares) {
		inner := handler
		current := middleware
		handler = func(ctx context.Context, notification any) error {
			return current(ctx, notification, func(ctx context.Context) error {
				return inner(ctx, notification)
			})
		}
	}

	return handler
}
