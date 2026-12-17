# Running on Cloud Run

[`examples/cloud-run`](../examples/cloud-run) is a service ready for Google Cloud Run,
with a Dockerfile that builds a static binary into an image of about 2.5 MB. Most of what
follows applies to other container platforms too.

```sh
# from the repository root
docker build --platform linux/amd64 -f examples/cloud-run/Dockerfile -t REGION-docker.pkg.dev/PROJECT/REPO/zax-app .
docker push REGION-docker.pkg.dev/PROJECT/REPO/zax-app
gcloud run deploy zax-app --image=REGION-docker.pkg.dev/PROJECT/REPO/zax-app --region=REGION --use-http2
```

In a project of your own, with zax in your `build.zig.zon` (`zig fetch --save`), copy the
Dockerfile and `.dockerignore` into your project's directory and build from there
(`docker build -t my-service .`); the image runs the one executable your project installs.
In this repository the context must be the root, as above: built from
`examples/cloud-run`, the example cannot reach zax, and the build says so.

## What a service needs

- **Listen on all addresses, on `PORT`.** Cloud Run sets `PORT` (8080 unless you change
  it) and reaches the container from outside it, so `.loopback` would not work:

  ```zig
  const port = try std.fmt.parseInt(u16, init.environ_map.get("PORT") orelse "8080", 10);
  try app.serve(init.io, .{ .ip4 = .unspecified(port) });
  ```

- **Stop on SIGTERM.** When Cloud Run stops an instance (scaling down, a new revision), it
  sends SIGTERM and kills the instance 10 seconds later. zax installs no signal handler of its
  own; call `requestShutdown` from one, as the example's `stopOnSignals` does. The serve
  function then stops accepting and closes connections that wait for a request. It answers
  the requests that run or are still coming in, and complete requests pipelined behind them,
  the last one of each connection with `connection: close`; it finishes responses that are
  on their way, and returns. HTTP/2 connections get a GOAWAY and end once their streams have.
  A request that takes longer than the 10 seconds, or a large response to a slow client, is cut
  off when the instance is killed.
  The evented backend closes WebSocket sessions and streams of unknown length (such as SSE)
  when the shutdown starts; on the threaded backend they hold it up until they end, so end
  those yourself when the shutdown starts.

- **Avoid paths that end in `z`**, such as `/healthz`: Cloud Run answers those itself with a
  404, and they never reach the container. Use `/health`.

## HTTP/2

Cloud Run speaks HTTP/2 to clients that support it in any case. Between its front end and the
container it uses HTTP/1.1, unless you deploy with `--use-http2` ("end-to-end HTTP/2"):
then it sends unencrypted HTTP/2 with prior knowledge, which zax accepts with
`.http2 = true` ([http2.md](http2.md)). Without `.http2`, zax answers such a connection with an
HTTP/1.1 error, so every request fails.

End-to-end HTTP/2 lifts Cloud Run's 32 MiB limit on request bodies, and lets the front end
send many requests over a few connections. zax's own limits still apply (`max_body_size`,
`read_buffer_size`, `http2_max_concurrent_requests`), and so do its rules for the threaded and
evented backends ([below](#which-backend)). HTTP/1.1 is as good for most services.

## Forwarded headers

Only Cloud Run's front end reaches the container, and it sets `X-Forwarded-For` and
`X-Forwarded-Proto`, so `.trust_forwarded = true` is safe here. `zax.Forwarded` then gives
the client's address and `https`.

## Which backend

Both work. Cloud Run's front end spreads its connections over the evented workers, on the
first-generation (gVisor) and the second-generation execution environment alike: in a test
with 4 CPUs and 1000 requests over HTTP/1.1, every worker served between 10% and 15% of them.

- **Threaded** (`serve`) is the default and the safe choice: a handler may block (a database
  call, an outgoing request) without holding up others.
- **Evented** (`serveEvented`) needs fewer threads and less memory per connection, but a
  handler that blocks holds up every connection of its worker
  ([evented-backend.md](evented-backend.md)).

**Set `.workers` to the number of CPUs you deploy with** (`--cpu`; `ZAX_WORKERS` in the example).
zax counts the CPUs it may run on, and in Cloud Run that is the host's count: with `--cpu=4` it
started 8 or 9 workers.

## Concurrency

Cloud Run sends an instance at most `--concurrency` requests at once (80 by default). With
HTTP/1.1 every request in flight is a connection of its own, and on the threaded backend a
thread. Keep `max_in_flight` (0, no limit, by default) above `--concurrency`, or
leave it at 0: the front end keeps connections open between requests, and idle connections
count towards that limit too. With `--use-http2`, `http2_max_concurrent_requests` (32) limits
the requests of one connection; the front end opens more connections when it needs them.

## Checked on Cloud Run

zax 0.29.4, us-central1, December 2026, `--cpu=4`, the image above:

| | HTTP/1.1 | `--use-http2` |
|---|---|---|
| threaded, gen1 | works | works |
| evented, gen1 | works, 8 workers all used | works, 8 workers all used |
| evented, gen2 | works, 9 workers all used | works, 7 workers used |

Each of the 17 instances the test started printed its `stopped` line when Cloud Run
replaced it, so each ended on its own within the 10 seconds.
