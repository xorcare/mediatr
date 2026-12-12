# medrecover

Recovery for the [mediatr](https://github.com/xorcare/mediatr) pipelines: keeps a panic
inside the bus from taking down the caller goroutine. A recovered panic turns into an
error carrying the original value and the stack — the pipelines keep running, and the
caller sees the failure like any other. Panics are not divided into right and wrong ones:
every value becomes a `*PanicError`.

## Install

```sh
go get github.com/xorcare/mediatr/modules/medrecover@latest
```

## Quick start

```go
mtr, err := mediatr.New(
    mediatr.WithRequestFunc(handleCreateOrder),
    mediatr.WithNotificationFunc(onOrderPlaced),

    medrecover.With(), // panics become *PanicError values
)
if err != nil {
    return err
}
```

`medrecover.With()` registers all three protection layers in one option: a send decorator
for request handlers, a middleware for notification subscribers, and a whole-mediator
wrapper for everything outside both pipelines. The module has no options and never panics
in its own wiring.
