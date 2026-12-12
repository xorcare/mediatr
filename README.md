# mediatr

An in-process typed message bus: a request is delivered to exactly one handler, an event
— to all subscribers, and cross-cutting functionality (logging, metrics, timeouts) is
taken over by decorators wrapping the dispatch and middleware wrapping every subscriber.
The library is inspired by [MediatR](https://github.com/LuckyPennySoftware/MediatR) (.NET),
[mediatr](https://github.com/adzeitor/mediatr) (Go), and gRPC interceptors.

```go
mtr, err := mediatr.New(
	mediatr.WithRequestFunc(
		func(ctx context.Context, cmd CreateOrder) (int, error) {
			return repo.Create(ctx, cmd.Product, cmd.Quantity)
		}))

id, err := mediatr.Send[CreateOrder, int](ctx, mtr, CreateOrder{Product: "mug", Quantity: 3})
```

## API stability

> The module is under active development: while the version starts with `v0`, backward
> compatibility is not guaranteed — breaking changes may land without a major release.

## Key properties

- **Messages are plain structs.** No marker interfaces, no dependency on the package:
  the types live in your code.
- **Loose coupling.** The sender knows only the message type; who processes it and how
  is decided by the code assembling the mediator.
- **Cross-cutting logic outside handlers.** Logging, metrics, and timeouts live in
  send decorators and notification middleware, not inside every handler. The first
  registered one is the outermost; a decorator sees the whole dispatch — from the
  context check to the handler call — and may replace the request with a copy.
- **No global state.** The handler registry lives inside a `Mediator` value and does not
  change after construction, so concurrent use requires no locks.
- **Replaceability.** The two-method interface (`Send`, `Publish`) is easy to implement
  yourself; for tests there is a ready-made `Noop()` stub that silently discards
  messages.
- **Predictable dispatch.** The handler is erased into an untyped function once at
  construction in `New`; the hot path is a handler lookup by request type, two type
  assertions (request and response), and not a single reflective call. Errors are
  returned as values: sentinel errors checked with `errors.Is`.
- **`context.Context` everywhere** — passed as is to handlers, decorators, and
  middleware.

## Installation

Go 1.23 or newer is required.

```sh
go get github.com/xorcare/mediatr@latest
```

```go
import "github.com/xorcare/mediatr"
```

## Quick start

Three steps: describe the request, assemble the mediator with `New` options, send it.

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/xorcare/mediatr"
)

// CreateOrder is a request: a plain struct with no dependency on the package.
type CreateOrder struct {
	Product  string
	Quantity int
}

func main() {
	mtr, err := mediatr.New(mediatr.WithRequestFunc(
		func(_ context.Context, cmd CreateOrder) (int, error) {
			return 42, nil // a real implementation would write to storage
		}))
	if err != nil {
		log.Fatal(err)
	}

	id, err := mediatr.Send[CreateOrder, int](
		context.Background(), mtr, CreateOrder{Product: "mug", Quantity: 3},
	)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("order id:", id) // order id: 42
}
```

`WithRequestFunc` infers both type parameters from the function signature. In `Send` the
types are stated explicitly: the compiler cannot infer the response type from the request
type (see the package doc comment for details). Construction errors — a nil handler, a
nil middleware, a nil decorator, a duplicate request type registration — are returned
from `New`, before the first dispatched message.

Every companion module plugs into the same assembly as one option — recovery, structured
logging, metrics, and tracing side by side:

```go
mtr, err := mediatr.New(
    mediatr.WithRequestFunc(handleCreateOrder),
    mediatr.WithNotificationFunc(onOrderPlaced),

    medrecover.With(),              // panics become *PanicError values
    medslog.With(logger),           // slog: start and completion for every dispatch and delivery
    medprometheus.With(registerer), // Prometheus: rate, errors, and duration per path
    medotel.With(tracer),           // OpenTelemetry: one span per dispatch, call, and delivery
)
```

Install them as any other Go module:

```sh
go get github.com/xorcare/mediatr/modules/medrecover@latest \
       github.com/xorcare/mediatr/modules/medslog@latest \
       github.com/xorcare/mediatr/modules/medprometheus@latest \
       github.com/xorcare/mediatr/modules/medotel@latest
```

## Handler with dependencies

A handler struct is constructed with dependencies (by a DI container or plain assembly
code) and registered with explicit type parameters:

```go
type CreateOrderHandler struct{ repo Repo }

func (h CreateOrderHandler) Handle(ctx context.Context, cmd CreateOrder) (int, error) {
	return h.repo.Create(ctx, cmd.Product, cmd.Quantity)
}

mtr, err := mediatr.New(
	mediatr.WithRequestHandler[CreateOrder, int](CreateOrderHandler{repo: repo}),
)
```

## Notification middleware

Notifications have their own `WithMiddleware` pipeline: it wraps the call of every
subscriber (N subscribers — the middleware runs N times), including events published
directly through the `Publish` method. A notification is immutable: middleware uses it
only as context — to discover the type with a type switch or to enrich `ctx`.

```go
mediatr.WithMiddleware(
	func(ctx context.Context, n any, next mediatr.Next) error {
		start := time.Now()

		err := next(ctx)
		slog.Info("notification handled",
			"type", fmt.Sprintf("%T", n),
			"took", time.Since(start),
			"err", err)

		return err
	})
```

## Notifications

One event — as many subscribers as needed (including several of the same type); they run
sequentially in option order. The sender knows nothing about the subscribers.

```go
type OrderPlaced struct{ OrderID int }

mtr, err := mediatr.New(
	mediatr.WithNotificationFunc(func(_ context.Context, e OrderPlaced) error {
		return sendEmail(ctx, e.OrderID)
	}),
	mediatr.WithNotificationFunc(func(_ context.Context, e OrderPlaced) error {
		return audit(ctx, e)
	}),

)

// fail-fast by default: the first error stops the delivery
err = mediatr.Publish(ctx, mtr, OrderPlaced{OrderID: 7})

// several notifications of one type are delivered sequentially
err = mediatr.Publish(ctx, mtr, OrderPlaced{OrderID: 7}, OrderPlaced{OrderID: 8})
```

## Events with types known only at runtime

Events collected during an operation and returned as an `[]any` list are published
through the `Publish` method directly — it takes `...any`, and dispatch goes by the
dynamic type:

```go
if err := mtr.Publish(ctx, order.PullEvents()...); err != nil {
	return fmt.Errorf("publish events: %w", err)
}
```

Publishing without subscribers is a no-op: a notification does not have to have handlers.
A request, unlike a notification, must have one — `Send` without it fails.

## Requests without a result

`RequestHandler` always returns a (result, error) pair. When there is no meaningful
result (the request only changes state), use `any` with a nil return:

```go
func (h *StatusUpdateHandler) Handle(ctx context.Context, cmd StatusUpdate) (any, error) {
	// ...
	return nil, nil
}

mtr, err := mediatr.New(
	mediatr.WithRequestFunc(h.Handle), // type inference: [StatusUpdate, any]
)

_, err = mediatr.Send[StatusUpdate, any](ctx, mtr, cmd)
```

A nil handler result reaches the caller as the zero value of `TResponse`.

## Wiring cycle and the Proxy

A repository that publishes events holds the mediator, while the mediator collects the
handlers that use the repository — the wiring cycle "mediator → handler → repository →
mediator". The proxy breaks it at the wiring level: the repository takes
`mediatr.Mediator`, and the proxy is a working implementation from the first line;
`Assemble` materializes the real mediator behind that very handle.

```go
medProxy := mediatr.NewProxy()

repo := NewRepository(medProxy)

mtr, err := medProxy.Assemble(
	mediatr.WithRequestFunc(NewOrderHandler(repo).Handle),
	mediatr.WithNotificationFunc(OnOrderSaved),
	mediatr.WithSendDecorator(RecoverSend),
	mediatr.WithPublishDecorator(RecoverPublish),
)
```

`Assemble` takes the same options as `New`. Send and publish decorators wrap the
assembled dispatch and publication, and the proxy forwards to them — no dispatch
path skips the decorators, even from the holders that captured the proxy before
the assembly.

Until the assembly lands, the dispatch waits for it — `Send` and `Publish` block
until the single `Assemble` settles — so keep the assembly off the dispatching
goroutines: a publish from the same goroutine that should have assembled the
proxy deadlocks. A cancelled context unblocks the wait; a failed assembly
settles it for good with the assembly-failure error wrapping the cause.
`Assemble` is single-shot: exactly one call runs the assembly — concurrent or later
calls are rejected with the already-assembled error — and a failed call consumes the
attempt, so a retry requires a new proxy.

## Semantics and guarantees

- **One request type — exactly one handler.** Two options with the same request type
  fail `New` or `Proxy.Assemble` (this also guards against a response type conflict).
- **One notification type — any number of handlers**, including several of the same
  type; they run sequentially in option order. `Publish` takes several notifications
  (the generic wrapper — a single type, the method — arbitrary ones). The error strategy
  is **fail-fast** and applies across them too: the first failing handler stops the
  publishing, its error is returned immediately, and the remaining handlers do not run.
- **Publishing without handlers is a no-op**: a notification does not have to have
  subscribers. `Send` without a handler, unlike `Publish`, fails.
- **Decorator and middleware order**: the first registered one is the outermost;
  requests and notifications have independent wrappers (`WithSendDecorator` /
  `WithPublishDecorator` / `WithMiddleware`).
- **Request replacement**: a send decorator may modify the request or pass a copy to
  `next` — a foreign type finds no handler, and `Send` fails.
- **Short circuit**: an uncalled `next` cancels the handler (requests) or skips one
  subscriber (notifications) without stopping the delivery to the others.
- **Notification immutability**: notification middleware uses them only as context; a
  middleware error follows the publish error strategy — fail-fast.
- **Context cancellation**: `Send`/`Publish` with an already canceled `ctx` never reach
  the handler; the caller's `ctx` is passed as is to handlers, decorators, and
  middleware.
- **Concurrency**: the mediator is immutable after its assembly — registrations happen
  through `New` options or `Proxy.Assemble`; `Mediator` is safe to use from multiple
  goroutines without locks.

## When mediatr is not needed

- Messages must travel between processes, you need delivery guarantees and a broker —
  that is the level of Kafka, RabbitMQ, or NATS, not an in-process dispatcher.
- There is one handler and no cross-cutting functionality — a direct call is simpler and
  clearer.
- You need to register handlers at runtime, after the mediator is assembled — that does
  not exist here: immutability keeps reasoning about concurrency simple.

## Documentation

- API reference —
  [pkg.go.dev/github.com/xorcare/mediatr](https://pkg.go.dev/github.com/xorcare/mediatr).
- Runnable examples (godoc Examples) — [`example_test.go`](example_test.go).

## About the name

The name references the MediatR family of libraries; the letter "o" is omitted following
the original — and not only the original. A package named `mediator` would clash with a
`mediator` variable — a natural name for a `Mediator` value: after such a declaration the
compiler would see a method of the variable in `mediator.Send`, not the package function.
`mediatr` removes the clash without taking the name away from the variable:

```go
mediator, err := mediatr.New() // the package name and the variable name do not collide
```

## License

MIT — the full text is in [LICENSE](LICENSE).
