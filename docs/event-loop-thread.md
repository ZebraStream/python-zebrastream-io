# Sharing one event-loop thread

## Overview

Each synchronous stream does its asyncio work on an event-loop thread: a
background thread running one asyncio event loop. By default each synchronous
stream runs on its own private event-loop thread, which stops when the stream
closes. For many streams, `zebrastream.io.file` exports `EventLoopThread`, and
`open()`, `open_cached()`, `Reader` and `Writer` accept an explicit
`event_loop=` keyword to share one loop thread between streams. The class is
exported from `zebrastream.io.file` only, not from the top-level
`zebrastream.io` package.

## Sharing a loop

```python
import zebrastream.io.file as zsfile

with zsfile.EventLoopThread() as loop:
    with zsfile.open("wb", stream_path="/a", access_token=token, event_loop=loop) as out:
        with zsfile.open("rb", stream_path="/b", access_token=token, event_loop=loop) as src:
            out.write(src.read())
```

`EventLoopThread` starts its thread lazily on the first stream lease, so it is
safe to construct at import time or as a client attribute. Without a `with`
statement, keep the loop on an owner that lives as long as the streams
(streams hold a strong reference to their loop; the loop holds only weak
references to its streams):

```python
import zebrastream.io.file as zsfile

# Module-global pattern
LOOP = zsfile.EventLoopThread()  # no thread starts here


def open_stream(**options):
    return zsfile.open("rb", event_loop=LOOP, **options)


# Client-attribute pattern
class Client:
    def __init__(self, **options):
        self._options = options
        self._loop = zsfile.EventLoopThread()

    def open(self, mode, stream_path):
        return zsfile.open(mode, stream_path=stream_path, event_loop=self._loop, **self._options)

    def close(self):
        self._loop.close()
```

## Closing

`EventLoopThread.close()` is idempotent and final. Closing a loop that still
has open streams logs a `WARNING` and aborts them (the peer sees an incomplete
transfer, not EOF); those stream objects report `closed == True` and later use
raises `ValueError` ("I/O operation on closed file"). Using a closed
`EventLoopThread` for a new stream raises
`RuntimeError("event loop thread is closed")`.

A stream's `close()` releases only its own lease and never stops a shared loop;
calling a stream method from the loop thread, or closing a loop from its own
loop thread, raises a clear `RuntimeError`. Closing a stream cancels that
stream's in-flight calls and waits for them to finish without a timeout, so a
call that ignores cancellation delays that stream's `close()` until it returns.

`EventLoopThread.close(timeout=10.0)` bounds the whole loop shutdown (aborting
open streams, stopping the loop and joining the thread): on expiry it logs a
`WARNING` (`event loop thread did not stop within ... s; abandoning it`),
returns without raising, leaves the loop closed and abandons the daemon thread;
`timeout=None` waits without a bound, and a concurrent second `close()` waiting
for the first also respects its own timeout. A stream `close()` racing a loop
shutdown raises `OSError` (`close failed: event loop thread closed`) instead of
silently succeeding. Without a `with` statement and a live owner, a loop thread
that nobody references is stopped by its destructor.

## Interpreter exit

At interpreter exit every running `EventLoopThread` is closed, aborting open
streams and cancelling parked tasks. A still-open stream is aborted and logs a
`WARNING` naming the event-loop thread, even when the stream uses the default
private loop: `Closing event loop thread with N open stream(s); aborting them`.
Interpreter exit also waits for non-daemon threads, so a non-daemon thread
blocked in `read()` keeps the process alive until the stream is closed or
interrupted.

## Fork

Because the thread starts lazily, a module-global `EventLoopThread` can be
created before `os.fork()`. In the child process, pre-fork streams are marked
closed and send nothing (their connections belong to the parent); the child
copy of the loop starts a fresh thread on its first new stream unless it was
explicitly closed before the fork, and the parent's streams and loop are
unaffected.

## Limits

All streams on one `EventLoopThread` share a single event loop, so their loop
work runs serially on that thread (including CPU-heavy work such as age
decryption). This is the documented limit: spread CPU-heavy streams over
several `EventLoopThread` objects; there is no automatic pool.
