package streamcache_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/neilotoole/streamcache"
)

// The benchmarks are sized to run in CI, where their results are tracked
// over time by benchmark name. Keep the suite's time and memory modest, and
// bear in mind that adding, removing or renaming a case starts a new series.
//
// The benchmarks with more than one Reader read into fixed-size buffers that
// they allocate once, before the timed loop (see newReadBufs and readInto),
// so that the memory they report is the Stream's, and not the memory of the
// code that reads from it. For the same reason, they check what they read
// with checkSize, which allocates nothing. They don't use io.ReadAll: its own buffers would
// be most of the memory that those benchmarks report, hiding the Stream's; and
// how much it allocates can depend on timing. It allocates its next buffer
// as soon as the current one is nearly full, so when the data happens to end
// there, as it does at size786KB, it allocates a large buffer that it then
// has no use for, unless the Read that returns the last bytes also returns
// io.EOF. A Reader gets io.EOF with its last bytes only if the Stream already
// knows that the source has ended, which depends on how far that Reader is
// behind the others. See https://github.com/neilotoole/streamcache/issues/28.

// readBufSize is the size of the buffer that each Reader reads into, in the
// benchmarks with more than one Reader. It is the size that io.Copy uses.
const readBufSize = 32 * 1024

// BenchmarkDevelop is used during development as a standard benchmark
// for A/B testing.
//
//	$ go test -count=10 -bench BenchmarkDevelop > old.bench.txt
//	$ go test -count=10 -bench BenchmarkDevelop > new.bench.txt
//	$ benchstat old.bench.txt new.bench.txt
//
// The above is a useful way to compare the performance of different
// implementations.
func BenchmarkDevelop(b *testing.B) {
	const numReaders = 1389

	initBlobs()
	wantBlob := blobs[size100KB]
	ctx := context.Background()
	bufs := newReadBufs(numReaders)

	b.ReportAllocs()

	for b.Loop() {
		stream := streamcache.New(bytes.NewReader(wantBlob))
		rdrs := newReaders(ctx, stream, numReaders)
		stream.Seal()
		readAllConcurrently(b, rdrs, bufs, len(wantBlob))
		requireTake(b, stream.Done())
	}
}

// BenchmarkReaders_RunParallel has Readers read a Stream whose cache is
// already full, each Reader reading all of it and then closing. One Stream
// serves every iteration, so the benchmark fills its cache before the timer
// starts. Otherwise the one fill, and the buffers that the workers read into,
// would be divided among however many iterations the run happens to make, and
// the memory reported would change with that number. Each iteration is thus a
// new Reader reading from the cache, and no iteration reads the source.
//
// See also BenchmarkReaders_Goroutines, where each iteration has its own
// Stream, and so includes filling the cache.
func BenchmarkReaders_RunParallel(b *testing.B) {
	initBlobs()

	for _, blobSize := range []int{size786KB} {
		wantBlob := blobs[blobSize]

		b.Run("blob-"+humanSize(blobSize), func(b *testing.B) {
			for _, sealed := range []bool{true, false} {
				b.Run(cond(sealed, "sealed", "unsealed"), func(b *testing.B) {
					ctx := context.Background()
					stream := streamcache.New(bytes.NewReader(wantBlob))

					// RunParallel starts GOMAXPROCS workers. Each takes
					// one of these buffers.
					bufs := newReadBufs(runtime.GOMAXPROCS(0))
					workerCount := &atomic.Int64{}

					// Fill the cache.
					warmRdr := stream.NewReader(ctx)
					n, err := readInto(warmRdr, bufs[0])
					require.NoError(b, err)
					require.Equal(b, len(wantBlob), n)
					require.NoError(b, warmRdr.Close())

					rdrCount := &atomic.Int64{}
					b.ReportAllocs()
					b.ResetTimer()

					b.RunParallel(func(pb *testing.PB) {
						buf := bufs[workerCount.Add(1)-1]
						for pb.Next() {
							rdr := stream.NewReader(ctx)
							if sealed && rdrCount.Add(1) == int64(b.N) {
								stream.Seal()
							}

							n, err := readInto(rdr, buf)
							assert.NoError(b, err)
							checkSize(b, len(wantBlob), n)
							assert.NoError(b, rdr.Close())
						}
					})
				})
			}
		})
	}
}

func BenchmarkReaders_Goroutines(b *testing.B) {
	initBlobs()

	for _, blobSize := range []int{size12KB, size786KB} {
		wantBlob := blobs[blobSize]

		b.Run("blob-"+humanSize(blobSize), func(b *testing.B) {
			for _, numReaders := range []int{7, 93} {
				b.Run("rdrs-"+strconv.Itoa(numReaders), func(b *testing.B) {
					for _, sealed := range []bool{true, false} {
						b.Run(cond(sealed, "sealed", "unsealed"), func(b *testing.B) {
							ctx := context.Background()
							bufs := newReadBufs(numReaders)
							b.ReportAllocs()

							for b.Loop() {
								stream := streamcache.New(bytes.NewReader(wantBlob))
								rdrs := newReaders(ctx, stream, numReaders)
								if sealed {
									stream.Seal()
								}
								readAllConcurrently(b, rdrs, bufs, len(wantBlob))
							}
						})
					}
				})
			}
		})
	}
}

// BenchmarkVsStdlib compares streamcache, using a single Reader,
// to stdlib's bytes.Reader.
func BenchmarkVsStdlib(b *testing.B) {
	initBlobs()

	for _, blobSize := range []int{size9B, size786KB, size6MB} {
		wantBlob := blobs[blobSize]

		b.Run("blob-"+humanSize(blobSize), func(b *testing.B) {
			b.Run("stdlib-bytes-reader", func(b *testing.B) {
				newRdrFn := func() io.ReadCloser {
					return io.NopCloser(bytes.NewReader(wantBlob))
				}

				b.ReportAllocs()
				for b.Loop() {
					readAll(b, newRdrFn, len(wantBlob))
				}
			})

			b.Run("streamcache-sealed", func(b *testing.B) {
				newRdrFn := func() io.ReadCloser {
					stream := streamcache.New(io.NopCloser(bytes.NewReader(wantBlob)))
					r := stream.NewReader(context.Background())
					stream.Seal()
					return r
				}

				b.ReportAllocs()
				for b.Loop() {
					readAll(b, newRdrFn, len(wantBlob))
				}
			})

			b.Run("streamcache-unsealed", func(b *testing.B) {
				newRdrFn := func() io.ReadCloser {
					stream := streamcache.New(io.NopCloser(bytes.NewReader(wantBlob)))
					r := stream.NewReader(context.Background())
					return r
				}

				b.ReportAllocs()
				for b.Loop() {
					readAll(b, newRdrFn, len(wantBlob))
				}
			})
		})
	}
}

// BenchmarkSlowSource has readers share a source whose data arrives in
// chunks over an unbuffered channel, like a network connection or a pipe: a
// Read that needs the next chunk blocks until the producer hands it over.
// While the reader holding the src lock is blocked in src.Read, the other
// readers catch up from the cache or queue for the lock. The other
// benchmarks' bytes.Reader sources never block. It measures end-to-end
// throughput under that contention, not lock fairness: the producer sends
// each chunk as soon as it can, so handing the src lock from one reader to
// the next is a large part of the work.
//
// The readers' context can't be canceled, so a reader that queues for the
// src lock waits with a plain Lock. See BenchmarkSlowSource_CancelableContext
// for the other way of waiting.
func BenchmarkSlowSource(b *testing.B) {
	benchmarkSlowSource(b, false)
}

// BenchmarkSlowSource_CancelableContext is BenchmarkSlowSource with readers
// whose context can be canceled, as the contexts that callers pass usually
// can. Compare the two benchmarks to see what a cancelable context costs
// from end to end. That cost has two parts, which the comparison doesn't
// separate: a reader that queues for the src lock waits in a way that
// cancellation can end, which costs more than waiting with a plain Lock;
// and every Read first checks whether the context is done, which costs a
// little more for a context that can be.
func BenchmarkSlowSource_CancelableContext(b *testing.B) {
	benchmarkSlowSource(b, true)
}

// benchmarkSlowSource is the body of the BenchmarkSlowSource benchmarks. If
// cancelable is true, the readers' context is one that can be canceled.
func benchmarkSlowSource(b *testing.B, cancelable bool) {
	b.Helper()
	const chunkSize = 4096

	initBlobs()
	wantBlob := blobs[size786KB]

	ctx := context.Background()
	if cancelable {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
	}

	for _, numReaders := range []int{2, 16, 128} {
		b.Run("rdrs-"+strconv.Itoa(numReaders), func(b *testing.B) {
			bufs := newReadBufs(numReaders)
			b.ReportAllocs()

			for b.Loop() {
				stream := streamcache.New(newChanSource(wantBlob, chunkSize))
				rdrs := newReaders(ctx, stream, numReaders)
				stream.Seal()
				readAllConcurrently(b, rdrs, bufs, len(wantBlob))
			}
		})
	}
}

// BenchmarkMixedReadSizes has readers consume the same Stream at different
// speeds: half read 64 bytes at a time, and half 32KB at a time. The fast
// readers drive the reads from src, and the slow ones mostly read from the
// cache behind them.
func BenchmarkMixedReadSizes(b *testing.B) {
	const (
		numReaders = 16
		slowBuf    = 64
		fastBuf    = 32 * 1024
	)

	initBlobs()
	wantBlob := blobs[size786KB]
	ctx := context.Background()
	bufs := make([][]byte, numReaders)
	for i := range bufs {
		bufs[i] = make([]byte, cond(i%2 == 0, slowBuf, fastBuf))
	}
	b.ReportAllocs()

	for b.Loop() {
		stream := streamcache.New(bytes.NewReader(wantBlob))
		rdrs := newReaders(ctx, stream, numReaders)
		stream.Seal()
		readAllConcurrently(b, rdrs, bufs, len(wantBlob))
	}
}

// BenchmarkNewReaderClose measures adding a Reader to a Stream and closing
// it without reading, with no other Readers open, and with 1000 open.
func BenchmarkNewReaderClose(b *testing.B) {
	for _, numOpen := range []int{0, 1000} {
		b.Run("open-"+strconv.Itoa(numOpen), func(b *testing.B) {
			ctx := context.Background()
			stream := streamcache.New(bytes.NewReader(nil))
			_ = newReaders(ctx, stream, numOpen)
			b.ReportAllocs()

			for b.Loop() {
				r := stream.NewReader(ctx)
				if err := r.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkMaxCacheSize compares reading a Stream with and without a cache
// size limit that is never reached, to show the cost of enforcing it.
func BenchmarkMaxCacheSize(b *testing.B) {
	const numReaders = 7

	initBlobs()
	wantBlob := blobs[size786KB]

	for _, limited := range []bool{false, true} {
		b.Run(cond(limited, "limited", "unlimited"), func(b *testing.B) {
			var opts []streamcache.Option
			if limited {
				opts = append(opts, streamcache.MaxCacheSize(2*len(wantBlob)))
			}

			ctx := context.Background()
			bufs := newReadBufs(numReaders)
			b.ReportAllocs()

			for b.Loop() {
				// Unsealed, so that every reader reads via the cache.
				stream := streamcache.New(bytes.NewReader(wantBlob), opts...)
				rdrs := newReaders(ctx, stream, numReaders)
				readAllConcurrently(b, rdrs, bufs, len(wantBlob))
			}
		})
	}
}

func readAll(b *testing.B, newRdrFn func() io.ReadCloser, wantSize int) {
	b.Helper()
	rc := newRdrFn()
	p, err := io.ReadAll(rc)
	require.NoError(b, err)
	require.Equal(b, wantSize, len(p))
	require.NoError(b, rc.Close())
}

// newReaders returns n new Readers of stream.
func newReaders(ctx context.Context, stream *streamcache.Stream, n int) []*streamcache.Reader {
	rdrs := make([]*streamcache.Reader, n)
	for i := range rdrs {
		rdrs[i] = stream.NewReader(ctx)
	}
	return rdrs
}

// newReadBufs returns n buffers of readBufSize bytes, one for each of n
// Readers to read into. A benchmark allocates them once, before its timed
// loop, so that they aren't part of the memory it reports.
func newReadBufs(n int) [][]byte {
	bufs := make([][]byte, n)
	for i := range bufs {
		bufs[i] = make([]byte, readBufSize)
	}
	return bufs
}

// readAllConcurrently reads each of rdrs to EOF in its own goroutine,
// checking that each gets wantSize bytes, and then closes it. The Reader
// rdrs[i] reads into bufs[i]. It returns when all of rdrs are done.
func readAllConcurrently(b *testing.B, rdrs []*streamcache.Reader, bufs [][]byte, wantSize int) {
	b.Helper()
	wg := &sync.WaitGroup{}
	for i, r := range rdrs {
		wg.Go(func() {
			defer func() { assert.NoError(b, r.Close()) }()
			n, err := readInto(r, bufs[i])
			assert.NoError(b, err)
			checkSize(b, wantSize, n)
		})
	}
	wg.Wait()
}

// checkSize reports an error if got isn't want. The benchmarks use it in
// their timed loops in place of assert.Equal, which allocates for each of
// its two arguments on every call, and so would add to the memory reported.
func checkSize(b *testing.B, want, got int) {
	b.Helper()
	if got != want {
		b.Errorf("read %d bytes, want %d", got, want)
	}
}

// readInto reads r to EOF, a buffer-full at a time, into buf, and returns
// the number of bytes read. It allocates nothing.
func readInto(r io.Reader, buf []byte) (int, error) {
	var total int
	for {
		n, err := r.Read(buf)
		total += n
		if errors.Is(err, io.EOF) {
			return total, nil
		}
		if err != nil {
			return total, err
		}
	}
}

// chanSource is an io.Reader whose data arrives from a producer goroutine,
// one chunk at a time over an unbuffered channel, so each Read that needs a
// new chunk blocks until the producer hands it over. It stands in for a
// source such as a network connection, where Read blocks.
type chanSource struct {
	ch  <-chan []byte
	buf []byte // unread remainder of the current chunk
}

// newChanSource returns a chanSource that yields data in chunks of
// chunkSize bytes, and then io.EOF.
func newChanSource(data []byte, chunkSize int) *chanSource {
	ch := make(chan []byte)
	go func() {
		defer close(ch)
		for len(data) > 0 {
			n := min(chunkSize, len(data))
			ch <- data[:n]
			data = data[n:]
		}
	}()
	return &chanSource{ch: ch}
}

// Read implements io.Reader.
func (c *chanSource) Read(p []byte) (int, error) {
	if len(c.buf) == 0 {
		chunk, ok := <-c.ch
		if !ok {
			return 0, io.EOF
		}
		c.buf = chunk
	}
	n := copy(p, c.buf)
	c.buf = c.buf[n:]
	return n, nil
}

// humanSize produces a human-friendly byte size, e.g. 1.2MB.
func humanSize(i int) string {
	sizes := []string{"B", "KB", "MB", "GB", "TB", "PB", "EB"}
	base := float64(1000)
	if i < 10 {
		return fmt.Sprintf("%dB", i)
	}
	e := math.Floor(math.Log(float64(i)) / math.Log(base))
	suffix := sizes[int(e)]
	val := math.Floor(float64(i)/math.Pow(base, e)*10+0.5) / 10
	f := "%.0f%s"
	if val < 10 {
		f = "%.1f%s"
	}

	return fmt.Sprintf(f, val, suffix)
}

// cond returns a if cond is true, else b.
func cond[T any](cond bool, a, b T) T {
	if cond {
		return a
	}
	return b
}

const (
	size9B    = 9
	size12KB  = 12289
	size100KB = 98304
	size786KB = 786432
	size6MB   = 6291456
)

// blobSizes is the sizes of the blobs that initBlobs generates.
var blobSizes = []int{
	size9B,
	size12KB,
	size100KB,
	size786KB,
	size6MB,
}

// blobs is a map of blob sizes to the blob data. The blob data
// is random bytes of the given size, generated once via initBlobs.
var (
	blobs     = make(map[int][]byte, len(blobSizes))
	blobsOnce sync.Once
)

func initBlobs() {
	blobsOnce.Do(func() {
		var err error
		for _, size := range blobSizes {
			if blobs[size], err = io.ReadAll(newLimitRandReader(int64(size))); err != nil {
				panic(err)
			}
		}
	})
}
