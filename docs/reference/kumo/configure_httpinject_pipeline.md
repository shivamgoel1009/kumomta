# kumo.configure_httpinject_pipeline

```lua
kumo.configure_httpinject_pipeline(PARAMS)
```

{{since('dev')}}

Configures how the HTTP injection API processes the recipients of a single
injection request.

By default, the recipients of a request are processed one at a time by the
task serving that request: each message is generated, passed to the
[http_message_generated](../events/http_message_generated.md) event,
spooled and queued before the next recipient is started.  The throughput of a
single request is therefore bounded by the per-recipient latency, even when the
system has spare CPU capacity.

Setting `max_parallel_per_request` greater than `1` allows additional workers
to process the recipients of a request concurrently.  The task serving the
request always processes recipients itself, exactly as it does by default.
Additional workers are only started when **both** of these are true at the
time the decision is made:

* at least one thread of the `httpinject` thread pool (see
  [kumo.set_httpinject_threads](set_httpinject_threads.md)) is idle, and
* a permit is immediately available from the process-wide pool of
  `max_extra_workers` additional workers.

Neither condition is waited for; if either is not met, the request continues
serially. Additional workers are tasks scheduled on the `httpinject` thread
pool, so enabling this does not create any additional threads.

It is recommended that you configure this in the `pre_init` event:

```lua
kumo.on('pre_init', function()
  kumo.configure_httpinject_pipeline {
    max_parallel_per_request = 8,
  }
end)
```

Each call replaces the entire configuration; fields that you omit revert to
their default values.

*PARAMS* is a lua table that may have the following keys:

## max_parallel_per_request

The maximum number of workers, including the task serving the request, that
may process the recipients of a single request concurrently.  Must be at least
`1`.  The default is `1`, which processes recipients serially.

## max_extra_workers

The maximum number of additional workers, summed across all in-flight
requests.  The default is the number of threads in the `httpinject` thread
pool.

## batch_save_max_messages

The maximum number of messages that a worker saves to spool together.  Must be
at least `1`.  The default is `1`, which saves each message individually.

When greater than `1`, each worker accumulates the messages that it has
generated, then saves them to the spool together, using a single write per
spool for spools that support it (the `RocksDB` spool writes them as one
atomic write batch; other spool kinds save them one at a time).  Only once a
message has been saved is it logged as received and inserted into its queue,
and only once every recipient has been processed does the request respond.
The durability of each accepted message is therefore unchanged.  Messages
that are generated with `deferred_spool: true` are never batched.

A worker saves its accumulated messages when it has
`batch_save_max_messages` of them, when their total size reaches
`batch_save_max_bytes`, when it runs out of recipients, or when the
`batch_save_max_pending_bytes` budget has no room for another message.

Each message of a batch receives its own outcome.  If the spool is not
accepting writes or the write times out, every message of the batch fails in
the same way that it would have if it had been saved individually.  If the
batch fails for any other reason, its messages are saved again individually so
that the failure only affects the messages that cause it.

## batch_save_max_bytes

The maximum total size, in bytes, of the message data that a worker saves
together.  A message that is larger than this is saved on its own.  The
default is `1048576` (1 MiB).

Since rocksdb already groups concurrent writes into write groups of up to
1 MiB, larger values are needed to reduce the number of writes for large
messages; evaluate them under representative load.

## batch_save_max_pending_bytes

The maximum total size, in bytes, of the message data that all workers may
hold while waiting to save it together.  When there is no room for a message,
the worker saves the messages that it has already accumulated, and if there is
still no room, saves the message individually.  The default is `67108864`
(64 MiB).

## Behavior and considerations

* The response is unchanged: `success_count`, `fail_count`,
  `failed_recipients` and `errors` report each recipient's outcome in the same
  order as the request's `recipients` list.
* Each worker uses its own lua context, so
  [http_message_generated](../events/http_message_generated.md) may be running
  for several recipients of the same request at the same time.  Each recipient's
  message is still spooled before it is logged and queued, so the durability of
  each message is unchanged.
* The `Reception` log records of a request are written in recipient order by
  each worker, but may be interleaved across the workers of the request, as
  they already are across concurrent requests.
* The idle-thread check only considers the `httpinject` thread pool; it does
  **not** measure host CPU utilization.  On a host whose CPUs are saturated by
  other work, such as delivery or DKIM signing in other thread pools,
  `httpinject` threads may be idle and additional workers will be started.
  The total work performed per message is unchanged, but it will compete for
  CPU with that other work.  If your hosts routinely run close to CPU
  saturation, evaluate this setting under representative load, and consider a
  smaller `max_extra_workers`.
* Additional workers do not change the
  [recipient rate limit](set_httpinject_recipient_rate_limit.md) or the
  [concurrency limit](set_httpinject_concurrency_limit.md), which continue to
  apply per request.
* Requests using `deferred_generation: true` are processed by the same
  pipeline when their queued generation request is later expanded.

The following metrics can be used to observe the pipeline:

* [httpinject_extra_workers_in_flight](../metrics/kumod/httpinject_extra_workers_in_flight.md)
* [httpinject_extra_workers_started_total](../metrics/kumod/httpinject_extra_workers_started_total.md)
* [httpinject_extra_workers_denied_total](../metrics/kumod/httpinject_extra_workers_denied_total.md)
* [message_save_batch_size](../metrics/kumod/message_save_batch_size.md)
* [httpinject_batch_save_budget_exhausted_total](../metrics/kumod/httpinject_batch_save_budget_exhausted_total.md)
* [rocks_spool_store_batch_fallback_total](../metrics/kumod/rocks_spool_store_batch_fallback_total.md)
