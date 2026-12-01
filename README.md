# streamcache: in-memory caching stream reader

[![Go Reference](https://pkg.go.dev/badge/github.com/neilotoole/streamcache.svg)](https://pkg.go.dev/github.com/neilotoole/streamcache)
[![License](https://img.shields.io/badge/License-MIT-blue.svg)](https://github.com/neilotoole/streamcache/blob/master/LICENSE)
![Workflow](https://github.com/neilotoole/streamcache/actions/workflows/go.yml/badge.svg)
[![codecov](https://codecov.io/gh/neilotoole/streamcache/graph/badge.svg)](https://codecov.io/gh/neilotoole/streamcache)
[![Benchmarks](https://img.shields.io/badge/benchmarks-trend-blue)](https://neilotoole.github.io/streamcache/dev/bench/)


Package [`streamcache`](https://pkg.go.dev/github.com/neilotoole/streamcache)
implements a Go in-memory byte cache mechanism that allows multiple callers to
read some or all of the contents of a source `io.Reader`, while only reading
from the source reader once. When only the final reader remains, the cache is
discarded and the final reader reads directly from the source. This is particularly
useful for scenarios where multiple readers may wish to sample the start of a
stream, but only one reader will read the entire stream.

Let's say we have a program [`typedetect`](./examples/typedetect),
and we're reading from `stdin`. For example:

```shell
$ cat myfile.ext | typedetect  
```

In this scenario, `typedetect` wants to detect
and print the type of data in the file/pipe, and then print the contents.
That detection sampling could be done in a separate goroutine per sampler type.
The input file could be, let's say, a JSON file, or an XML file.

The obvious approach is to inspect the first few tokens of the
input, and check if the tokens are either valid JSON or valid XML.
After that process, let's say we want to dump out a preview of the file contents.

Package `streamcache` provides a facility to create a `Stream` from an
underlying `io.Reader` (`os.Stdin` in this scenario), and spawn multiple
readers, each of which can operate independently, in their own
goroutines if desired. The underlying source (again, `os.Stdin` in this
scenario) will only once be read from, but its data is available to
multiple readers, because that data is cached in memory.

That is, until there's only one final reader left, (after invoking
`Stream.Seal`), at which point the cache is discarded, and
the final `Reader` reads directly from the underlying source.

## Usage

> [!NOTE]
> Requires Go 1.26+.

Add to your `go.mod` via `go get`:

```shell
go get github.com/neilotoole/streamcache
```

Here's a simple [example](./examples/in-out-err) that copies the contents
of `stdin` to `stdout` and `stderr`, and prints the number of bytes read.

```go
package main

import (
    "context"
    "errors"
    "fmt"
    "io"
    "os"

    "github.com/neilotoole/streamcache"
)

// Write stdin to both stdout and stderr.
// Some error handling omitted for brevity.
func main() {
    ctx := context.Background()
    stream := streamcache.New(os.Stdin)

    r1 := stream.NewReader(ctx)
    go func() {
        defer r1.Close()
        io.Copy(os.Stdout, r1)
    }()

    r2 := stream.NewReader(ctx)
    go func() {
        defer r2.Close()
        io.Copy(os.Stderr, r2)
    }()
    
    stream.Seal()   // Indicate that there'll be no more readers...
    <-stream.Done() // Receives when all readers are closed.

    if err := stream.Err(); err != nil && !errors.Is(err, io.EOF) {
        fmt.Fprintln(os.Stderr, "error:", err)
        os.Exit(1)
    }

    fmt.Fprintf(os.Stdout, "Read %d bytes from stdin\n", stream.Size())
}
```

Executing the above program:

```shell
$ go install github.com/neilotoole/streamcache/examples/in-out-err
$ echo "hello world" | in-out-err
hello world
hello world
Read 12 bytes from stdin
```

## Limiting cache size

By default, a `Stream` caches in memory every byte read from the source until
the stream is sealed down to its final reader. For an unbounded source, use the
`MaxCacheSize` option to cap how much the stream will buffer:

```go
ctx := context.Background()
stream := streamcache.New(os.Stdin, streamcache.MaxCacheSize(1_000_000))

r := stream.NewReader(ctx)
defer r.Close()
if _, err := io.Copy(os.Stdout, r); err != nil {
    if errors.Is(err, streamcache.ErrCacheLimit) {
        // The source exceeded the 1 MB cache limit.
    }
}
```

If the source yields more than the configured limit, `Reader.Read` returns
`streamcache.ErrCacheLimit` and the stream enters a terminal error state
(`Stream.Err` returns `streamcache.ErrCacheLimit`). If the read that crosses the
limit also returns a genuine (non-`io.EOF`) error from the source, that source
error is reported instead. The limit does not apply to the final reader once the
stream is sealed, since that reader reads directly from the source and does not
use the cache.

## Examples

- [`in-out-err`](./examples/in-out-err): copy `stdin` to both `stdout` and `stderr`.
- [`typedetect`](./examples/typedetect): detect the type of input data, and print the head and tail
  of the contents.
  ![streamcache_typedetect.png](examples/typedetect/streamcache_typedetect.png)
- [`multicase`](./examples/multicase): transform each line of input to upper, lower, and title case.
  ![streamcache_multicase.png](examples/multicase/streamcache_multicase.png)

## Benchmarks

To run the benchmarks and summarize them:

```shell
go test -bench . -benchmem -run='^$' -count=10 | benchstat -
```

`BenchmarkSlowSource` reads from a source that hands over its data in chunks
over an unbuffered channel, so a read that needs the next chunk waits for it.
Readers contend for the source lock and catch up from the cache while another
reader waits on the source. It measures end-to-end throughput under that
contention, not the fairness of the lock.
`BenchmarkSlowSource_CancelableContext` is the same benchmark with readers
whose context can be canceled. Comparing the two shows what a cancelable
context costs from end to end. That cost has two parts, which the comparison
doesn't separate: a reader waiting its turn for the source waits in a way
that cancellation can end, and every `Read` first checks the context.

The benchmarks with more than one reader read into buffers that are
allocated once, before the timed loop, so the memory they report is the
`Stream`'s and not that of the code reading from it. The buffers are 32 KB,
except in `BenchmarkMixedReadSizes`, where half are 64 bytes. They don't use
`io.ReadAll`: its own buffers would be most of the memory reported, and how
much it allocates can vary from run to run with the timing of the readers.

`BenchmarkReaders_RunParallel` shares one `Stream` among all its iterations,
and fills its cache before the timed loop. So each iteration is a new reader
reading a full cache, and none reads the source.

The results charted before
[#31](https://github.com/neilotoole/streamcache/pull/31) came from
benchmarks that did read with `io.ReadAll`. The benchmark names didn't
change, so the charts of those benchmarks show a step down at that commit,
in time and in memory. The step is the change to the benchmarks, not to the
library.

CI runs the benchmarks on every push to `master` and charts them at
[neilotoole.github.io/streamcache/dev/bench](https://neilotoole.github.io/streamcache/dev/bench/).
Those numbers come from shared runners, so read them as a trend, not as
absolute performance. Pull requests are benchmarked base against head on a
single runner, with the difference reported by `benchstat`.

One benchmark needs particular care. `BenchmarkNewReaderClose/open-1000`
spends its time in a short loop, searching the `Stream`'s list of readers,
and on some CPUs the speed of that loop depends on where the compiler
happens to place it in memory. On an AMD EPYC 9V74, the same code measured
about 360 ns or about 625 ns depending only on that. An unrelated change to
the package can move the loop, so a large difference in this one benchmark,
in either direction, isn't by itself evidence that anything got slower or
faster.

## Related work

- [`djherbis/fscache`](https://github.com/djherbis/fscache)
- [`sq`](https://github.com/neilotoole/sq) uses `streamcache` to stream stdin / HTTP response bodies,
  allowing `sq` to begin processing data on the fly.
  ![sq streamcache](https://github.com/neilotoole/sq/blob/master/site/static/images/repo/sq_inspect_remote_s3.png)
- [`fifomu`](https://github.com/neilotoole/fifomu) is a FIFO mutex, used by `streamcache`, which in turn is used by [`sq`](https://github.com/neilotoole/sq).

## Changelog

### Unreleased

#### Added

- `ErrSourcePanic`, the error a `Stream` records, and its readers then
  receive, when the source's `Read` panics. `Stream.Err`, `Stream.Total` and
  `Stream.Filled` treat it like any other terminal error.

#### Changed

- Upgraded [`fifomu`](https://github.com/neilotoole/fifomu) from v0.2.0 to
  [v0.3.0](https://github.com/neilotoole/fifomu/releases/tag/v0.3.0). The
  source-read lock was already FIFO for readers waiting in its queue; v0.3.0
  fixes a reader's place in line as soon as it asks for the lock, rather than
  when it joins the queue, so another reader can no longer get ahead of it in
  that brief window. The API is unchanged.
- `Reader.Close` now waits for a `Read` of the same `Reader` that is in
  progress on another goroutine. This is the fix for
  [#24](https://github.com/neilotoole/streamcache/issues/24), below, and it
  changes one case that used to work: closing the last `Reader` of a sealed
  `Stream` during its `Read` no longer closes the source while that `Read` is
  still running. Previously that could interrupt the `Read`, for sources
  that allow it. If shutdown depends on interrupting a blocked `Read`, close
  the source directly, via `Stream.Source`, when the source supports being
  closed during a `Read` and doing so unblocks it.
  For the same reason, `Close` must not be called from inside the source's
  `Read` method: it would wait (deadlock) for the `Read` that called it.
  Before, that call returned.
- A `Read` that is waiting for another `Reader`'s read of the source to
  finish now returns when its context is canceled. Previously it noticed
  the cancellation only once it got its turn.
- Each `Read` and `Close` now takes an uncontended lock, about 12 ns on an
  Apple M1 Max. That is noticeable only with very small reads: a benchmark
  that reads 64 bytes at a time measured about 10% slower locally. CI runs
  of it varied, from no measurable change to 23% slower.

#### Fixed

- Calling `Reader.Close` while a `Read` of the same `Reader` was in progress
  on another goroutine could crash the program (`close of closed channel`),
  or make a different `Reader` silently lose data. `Close` now waits for that
  `Read` to return, and then closes the `Reader` as usual. Because it waits,
  `Close` blocks for as long as the `Read` does; see the `Reader.Close` and
  `Stream.Source` docs for how to avoid or end the wait.
  ([#24](https://github.com/neilotoole/streamcache/issues/24))
- When the last `Reader` of a sealed `Stream` was closed, the `Stream` held
  its lock while it called the source's `Close`. So `Stream.Size`,
  `Stream.Err` and `Stream.Sealed` waited for as long as that `Close` took,
  and a source whose `Close` called any of them deadlocked. The source's
  `Close` is now called without the lock held.
  ([#26](https://github.com/neilotoole/streamcache/issues/26))
- If the source's `Read` panicked, every other `Reader` of the `Stream` that
  then needed the source waited forever. The panic still reaches the caller
  of the `Read` that was reading the source, but the `Stream` now fails with
  the new `ErrSourcePanic`: readers get the bytes cached before the panic,
  then that error, and the source is not read again.
- A closed `Reader` could stay referenced from the spare capacity of the
  `Stream`'s internal list of readers, so it couldn't be garbage collected
  until the `Stream` was. Removing a reader now clears that slot.

### v0.4.0 - 2026-05-25

#### Added

- `MaxCacheSize` functional option for `New`, capping the number of bytes
  buffered in the in-memory cache, plus the `ErrCacheLimit` sentinel returned
  (and a terminal stream state) when the source exceeds the limit. See
  [Limiting cache size](#limiting-cache-size).
  ([#8](https://github.com/neilotoole/streamcache/pull/8), closes
  [#5](https://github.com/neilotoole/streamcache/issues/5))
