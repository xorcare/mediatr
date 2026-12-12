# medotel

OpenTelemetry tracing for the [mediatr](https://github.com/xorcare/mediatr) pipelines:
one span per Send, per Publish call, and per subscriber delivery, joined into one trace
with the downstream work the handlers call. Errors become exception events with the
Error status.

## Install

```sh
go get github.com/xorcare/mediatr/modules/medotel@latest
```

## Quick start

```go
mtr, err := mediatr.New(
    mediatr.WithRequestFunc(handleCreateOrder),
    mediatr.WithNotificationFunc(onOrderPlaced),

    medotel.With(tracer), // one span per Send call, Publish call, and delivery
)
if err != nil {
    return err
}
```

`medotel.With(tracer)` registers all three wrappers in one option. Nothing panics: a nil
tracer fails the option, and the error surfaces from `mediatr.New` like every other
option error.
