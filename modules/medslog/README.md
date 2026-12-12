# medslog

slog logging for the [mediatr](https://github.com/xorcare/mediatr) pipelines: logs what the
bus does — the start and the completion of every Send, Publish, and subscriber delivery —
through the logger the application provides. Attributes live in the `mediatr` group, so
they cannot collide with the fields the application logs around them.

## Install

```sh
go get github.com/xorcare/mediatr/modules/medslog@latest
```

## Quick start

```go
mtr, err := mediatr.New(
    mediatr.WithRequestFunc(handleCreateOrder),
    mediatr.WithNotificationFunc(onOrderPlaced),
    
    medslog.With(logger), // start and completion for every Send and delivery
)
if err != nil {
    return err
}
```

`medslog.With(logger)` attaches the `mediatr` group to the logger once. A nil logger fails the
assembly: the error surfaces from `mediatr.New` like every other option error, nothing panics.
