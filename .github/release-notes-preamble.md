[GitHub Milestone](https://github.com/pika/pika/milestone/29?closed=1)

## Upgrading to 1.6.0

`pika.data` has six marker types, `ShortShortInt`, `ShortShortUInt`, `ShortInt`, `ShortUInt`, `LongUInt` and `Float`, that send one field-table value with a narrow integer or float tag (#1830, #1898). Plain values are encoded and received fields decoded as in 1.5.2. Some older Java, .NET, Go and pika releases close the connection on a narrow tag or misread its value, so check the consumers against the [compatibility table](https://pika.github.io/pika/latest/modules/data/#consumer-compatibility) before sending a marker.

`UnencodableLongError` now derives from the new `UnencodableIntegerError`. These errors name an `int` subclass by its type in their text, and `UnencodableFloatError`'s text changed, so update any log filter that matches them.

A heartbeat callable that raises, or returns an invalid value, while the connection is tuned now ends the connection attempt with its own exception, which reaches `on_open_error_callback` or is raised by `BlockingConnection`. In 1.5.2 it arrived as a `StreamLostError` with that exception as its `__cause__`, or as `ProbableAccessDeniedError` when it was an `OSError`, so `except AMQPConnectionError` no longer catches it (#1917, #1925).

`ConnectionParameters` now stores `retry_delay` and `blocked_connection_timeout` as a `float`, and `heartbeat` as an `int`, so a numpy scalar no longer disables heartbeats (#1908). `retry_delay` now refuses a negative value, `blocked_connection_timeout` refuses a `bool`, and all four timeouts raise `ValueError` for an integer too large for a float, when the parameter is set rather than later on the IOLoop (#1907).

A NaN `timeout` on `pika.Connection` and its channels' blocking methods, or a NaN `inactivity_timeout` on `BlockingChannel.consume`, now raises `ValueError` before anything is sent; `close` and `abort` read it as no time at all. A `timeout` above `threading.TIMEOUT_MAX`, such as infinity, now waits without a limit instead of raising `OverflowError` (#1907).

Under TLS 1.3, a broker that refuses the client certificate now ends the connection attempt with `StreamLostError`, carrying the `ssl.SSLError` alert as its `__cause__`. In 1.5.2 it was reported as `IncompatibleProtocolError` (#1917).

A `str` containing a lone surrogate, as a field-table key or value, now raises the new `UnencodableStringError`, an `AMQPError`, instead of `UnicodeEncodeError`, so update any handler that catches `UnicodeEncodeError` around a publish or `client_properties` (#1940).

A blocking call on a `pika.Connection` channel that raises `TimeoutError` now also closes that channel at once, so open a new channel instead of retrying on the old one. Calls still queued behind the timed-out one are dropped, and the broker requeues the channel's unacknowledged messages, including one a timed-out `basic_get` fetched. See [When a blocking call times out](https://pika.github.io/pika/latest/modules/adapters/thread_safe/#when-a-blocking-call-times-out) (#1942, #1960).

On `pika.Connection`, a blocking call such as `queue_declare` made on a connection's IOLoop thread, from `add_callback_threadsafe`, `on_publish` or `on_close_callback`, now raises `RuntimeError` when it would wait for that thread: a call on the same open connection, or on another connection whose IOLoop is waiting for this one. In 1.5.2 it raised `TimeoutError` once its timeout expired, or hung with `timeout=None`. `close()` and `abort()` in that position start the close and return without waiting for it (#1882).

The same notes are in the changelog, which also carries the full version history: https://pika.github.io/pika/latest/changelog/
