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
//   - wrappers around the assembled dispatch — WithSendDecorator and
//     WithPublishDecorator; the first registered one is the outermost;
//   - WithOptions groups options into one — the assembly point for modules
//     (medrecover.With and similar register all their wrappers with a single call);
//   - context.Context is passed as is to every handler, interceptor, and middleware.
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
//   - decorators (WithSendDecorator, WithPublishDecorator) are applied to the
//     assembled dispatch and publication after all registrations: the first
//     registered one is the outermost; a wrapper returning nil fails the assembly;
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
	"sync"
	"sync/atomic"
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

	// ErrNilDecorator is returned when a nil send or publish decorator is registered.
	ErrNilDecorator = errors.New("mediatr: nil decorator")

	// ErrNilMediator is returned when the Mediator (interface) is nil.
	ErrNilMediator = errors.New("mediatr: nil mediator")

	// ErrAssemblyFailed is returned when a proxy whose single assembly failed is
	// dispatched: the wait of every dispatch settles with it, wrapping the
	// assembly error.
	ErrAssemblyFailed = errors.New("mediatr: the proxy assembly failed")

	// ErrAlreadyAssembled is returned when a proxy that has been assembled already
	// is assembled again.
	ErrAlreadyAssembled = errors.New("mediatr: mediator is already assembled")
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

// Sender is the capability of dispatching a request to the single handler
// registered for its type. The request passes through the interceptor pipeline
// assembled around the handler call. Handlers and interceptors are registered
// through New or Proxy.Assemble options (WithRequestHandler, WithRequestFunc,
// WithInterceptor).
//
// The dispatch operates on type-erased values; the type-safe form is the
// package-level Send function, which takes any Sender — a component that only
// sends requests may depend on this capability alone instead of the whole
// Mediator.
type Sender interface {
	// Send dispatches the request to its single handler through the interceptor
	// pipeline. The request arrives type-erased; an interceptor may modify it or
	// replace it with a copy of the same type. The type-safe form is the
	// package-level Send function.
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
	interceptors         []Interceptor
	middlewares          []Middleware
}

// New builds a Mediator with the handlers, interceptors, and middleware given as options.
// An option error — a nil handler, nil interceptor, nil middleware — stops application
// and is returned here; a duplicate request type registration yields ErrDuplicateHandler.
// All of this happens before the first message is sent.
func New(opts ...Option) (Mediator, error) {
	return (&mediator{}).assemble(opts)
}

// assemble applies the options to the mediator: it fills the handler maps, installs
// the pipelines, and wraps the send and publish decorators around the corresponding
// directions. It is the single assembly path shared by New and Proxy.Assemble.
func (med *mediator) assemble(opts []Option) (Mediator, error) {
	var o options

	for _, opt := range opts {
		if err := opt.apply(&o); err != nil {
			return nil, err
		}
	}

	med.requestHandlers = make(
		map[reflect.Type]erasedRequestHandler,
		len(o.requests),
	)
	med.notificationHandlers = make(
		map[reflect.Type][]erasedNotificationHandler,
		len(o.notifications),
	)
	med.interceptors = o.interceptors
	med.middlewares = o.middlewares

	for _, reg := range o.requests {
		if _, dup := med.requestHandlers[reg.key]; dup {
			return nil, reg.site.at(fmt.Errorf("%w: %s", ErrDuplicateHandler, reg.key))
		}

		med.requestHandlers[reg.key] = reg.handler
	}

	for _, reg := range o.notifications {
		med.notificationHandlers[reg.key] = append(med.notificationHandlers[reg.key], reg.handler)
	}

	// Decorators wrap the assembled directions; the first registered one is the
	// outermost, so we wrap from the end. A wrapper returning nil is a programmer
	// error.
	var send Sender = med

	for _, v := range slices.Backward(o.sendDecorators) {
		send = v(send)

		if send == nil {
			return nil, errors.New("mediatr: send decorator returned nil Sender")
		}
	}

	var publish Publisher = med

	for _, v := range slices.Backward(o.publishDecorators) {
		publish = v(publish)

		if publish == nil {
			return nil, errors.New("mediatr: publish decorator returned nil Publisher")
		}
	}

	if len(o.sendDecorators) == 0 && len(o.publishDecorators) == 0 {
		return med, nil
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
// invocation — concurrent or later — returns ErrAlreadyAssembled carrying the place
// of its own call. A failed invocation counts as the one attempt: the proxy stays
// // unassembled, and a retry requires a new proxy. Send and publish decorators wrap
// the assembled directions, and the proxy forwards to them as well: no dispatch
// path skips the decorators, not even the dispatches of the holders that captured
// the proxy before the assembly. Until the assembly lands, the dispatch waits for it —
// Send and Publish alike — and ctx cancellation unblocks the wait; a failed
// assembly settles every wait with the assembly error wrapped in
// ErrAssemblyFailed. A Proxy is created with NewProxy only: the zero value is not
// a working proxy.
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
// later invocations return ErrAlreadyAssembled carrying the place of their own
// call — and a failed invocation consumes the attempt, so a retry requires a new
// proxy.
func (p *Proxy) Assemble(opts ...Option) (Mediator, error) {
	if p == nil {
		return nil, ErrNilMediator
	}

	created := newCallSite("Assemble")

	var (
		wrapped Mediator
		err     = ErrAlreadyAssembled
	)

	p.once.Do(func() {
		med := &mediator{}

		wrapped, err = med.assemble(opts)
		if err == nil {
			p.inner.Store(&dispatchTarget{mediator: wrapped})
			close(p.ready)
		} else {
			p.failErr = err
			close(p.fail)
		}
	})

	if err != nil {
		return nil, created.at(err)
	}

	return wrapped, nil
}

// Send is the implementation of the Mediator method of the same name: the dispatch
// waits for the assembly and then forwards to it. A typed-nil proxy reports
// ErrNilMediator; a cancelled context unblocks the wait with its error.
func (p *Proxy) Send(ctx context.Context, request any) (any, error) {
	if p == nil {
		return nil, ErrNilMediator
	}

	target, err := p.await(ctx)
	if err != nil {
		return nil, fmt.Errorf("mediatr: send %T: %w", request, err)
	}

	return target.mediator.Send(ctx, request)
}

// Publish is the implementation of the Mediator method of the same name: the dispatch
// waits for the assembly and then forwards to it. A typed-nil proxy reports
// ErrNilMediator; a cancelled context unblocks the wait with its error.
func (p *Proxy) Publish(ctx context.Context, notifications ...any) error {
	if p == nil {
		return ErrNilMediator
	}

	target, err := p.await(ctx)
	if err != nil {
		return fmt.Errorf("mediatr: publish: %w", err)
	}

	return target.mediator.Publish(ctx, notifications...)
}

// await blocks until the single Assemble settles the proxy and returns its
// dispatch target. A successful assembly closes the ready channel, a failed one
// closes fail — after that the fast path is a plain atomic load. A cancelled
// context unblocks the wait.
func (p *Proxy) await(ctx context.Context) (*dispatchTarget, error) {
	if cur := p.inner.Load(); cur != nil {
		return cur, nil
	}

	select {
	case <-p.ready:
		return p.inner.Load(), nil
	case <-p.fail:
		return nil, fmt.Errorf("%w: %w", ErrAssemblyFailed, p.failErr)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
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
	sender Sender,
	request TRequest,
) (TResponse, error) {
	var zero TResponse
	if sender == nil {
		return zero, ErrNilMediator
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
	publisher Publisher,
	notification ...TNotification,
) error {
	if publisher == nil {
		return ErrNilMediator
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
// interceptor, the notification middleware, and both decorators with one call.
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
	interceptors      []Interceptor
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

// WithSendDecorator wraps the assembled request dispatch: after building the
// registries and the interceptor pipeline, New passes the Sender through all the
// wrappers. The first registered one is the outermost, as with interceptors. The
// wrapper sees the whole Send invocation — the context check, the handler lookup,
// the pipeline — unlike an interceptor, which wraps the single handler call inside.
// A wrapper returning nil fails New with an error — that is a programmer error.
// decorate == nil is rejected with ErrNilDecorator.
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
			return created.at(ErrNilDecorator)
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
// that is a programmer error. decorate == nil is rejected with ErrNilDecorator.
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
			return created.at(ErrNilDecorator)
		}

		o.publishDecorators = append(o.publishDecorators, decorate)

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
