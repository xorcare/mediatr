# medprometheus

Prometheus metrics for the [mediatr](https://github.com/xorcare/mediatr) pipelines: the
rate, the errors, and the duration of what the bus does, labeled by the message type and
the delivery status. Requests, publications, and deliveries are separate metric families
— no umbrella label.

## Install

```sh
go get github.com/xorcare/mediatr/modules/medprometheus@latest
```

## Quick start

```go
mtr, err := mediatr.New(
    mediatr.WithRequestFunc(handleCreateOrder),
    mediatr.WithNotificationFunc(onOrderPlaced),

    medprometheus.With(registerer), // rate, errors, and duration per path
)
if err != nil {
    return err
}
```

`medprometheus.With(registerer)` creates and registers the collectors — register the
module once per registry; a duplicate collector fails the assembly from `mediatr.New`,
nothing panics. `medprometheus.WithBuckets(...)` overrides the duration histogram bounds;
the default is `prometheus.DefBuckets`. A nil registerer or empty buckets also fail the
assembly.
