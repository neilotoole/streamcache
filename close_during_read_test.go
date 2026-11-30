package streamcache_test

// File close_during_read_test.go tests calling Reader.Close while a Read of
// the same Reader is in progress. Close waits for that Read. See
// https://github.com/neilotoole/streamcache/issues/24.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/neilotoole/streamcache"
)

const (
	// waitTimeout is how long waitFor waits for something that should happen.
	// It is generous, because it only elapses when a test fails.
	waitTimeout = 10 * time.Second

	// blockedWait is how long requireBlocked waits before concluding that an
	// operation is blocked. It elapses on every passing run, so it is short.
	blockedWait = 100 * time.Millisecond

	// gatedData is the data that a gatedSource serves, and gatedChunk is the
	// size of the buffer that goRead reads into: the tests read it as two
	// chunks, "AAAA" and "BBBB".
	gatedData  = "AAAABBBB"
	gatedChunk = 4
)

// gatedSource is an io.ReadCloser that serves gatedData, but whose Read first
// reports that it has started (on entered), and then waits to be released:
// by a value sent on release, or by open. It records misuse that the Stream
// must never commit: Read calls that overlap, a Close that overlaps a Read,
// and a Read after Close.
type gatedSource struct {
	r          io.Reader
	closeErr   error
	entered    chan struct{}
	release    chan struct{}
	problems   []string
	reading    int
	readCount  int
	closeCount int
	openOnce   sync.Once
	mu         sync.Mutex
}

func newGatedSource(tb testing.TB) *gatedSource {
	tb.Helper()
	g := &gatedSource{
		r:       strings.NewReader(gatedData),
		entered: make(chan struct{}, 64),
		release: make(chan struct{}),
	}
	// Whatever happens in the test, don't leave goroutines blocked in Read.
	tb.Cleanup(g.open)
	return g
}

// open releases every Read, current and future.
func (g *gatedSource) open() {
	g.openOnce.Do(func() { close(g.release) })
}

func (g *gatedSource) Read(p []byte) (n int, err error) {
	g.mu.Lock()
	if g.closeCount > 0 {
		g.problems = append(g.problems, "Read called after Close")
	}
	g.readCount++
	g.reading++
	if g.reading > 1 {
		g.problems = append(g.problems, fmt.Sprintf("%d Read calls in progress at once", g.reading))
	}
	g.mu.Unlock()

	g.entered <- struct{}{}
	<-g.release

	g.mu.Lock()
	defer g.mu.Unlock()
	g.reading--
	return g.r.Read(p)
}

func (g *gatedSource) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.reading > 0 {
		g.problems = append(g.problems, "Close called while a Read was in progress")
	}
	g.closeCount++
	return g.closeErr
}

// requireNoMisuse fails the test if the Stream misused the source.
func (g *gatedSource) requireNoMisuse(tb testing.TB) {
	tb.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	require.Empty(tb, g.problems, "the Stream misused its source")
}

func (g *gatedSource) closes() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closeCount
}

// reads returns the number of calls made to Read.
func (g *gatedSource) reads() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.readCount
}

// readResult is the outcome of one Reader.Read call.
type readResult struct {
	err  error
	data string
}

// goRead calls r.Read on a new goroutine, with a buffer of gatedChunk bytes,
// and returns a channel that receives the result.
func goRead(r io.Reader) <-chan readResult {
	ch := make(chan readResult, 1)
	go func() {
		buf := make([]byte, gatedChunk)
		n, err := r.Read(buf)
		ch <- readResult{data: string(buf[:n]), err: err}
	}()
	return ch
}

// goClose calls c.Close on a new goroutine, and returns a channel that
// receives its result.
func goClose(c io.Closer) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- c.Close() }()
	return ch
}

// waitFor returns the next value from ch, failing the test if none arrives.
func waitFor[T any](tb testing.TB, ch <-chan T, what string) T {
	tb.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitTimeout):
		require.FailNow(tb, "timed out waiting for "+what)
		panic("unreachable")
	}
}

// requireBlocked fails the test if a value arrives on ch within blockedWait.
func requireBlocked[T any](tb testing.TB, ch <-chan T, what string) {
	tb.Helper()
	select {
	case <-ch:
		require.FailNow(tb, what+" should be blocked, but it completed")
	case <-time.After(blockedWait):
	}
}

// queueSignalContext is a context.Context that reports when a Reader.Read
// that uses it is about to wait for the Stream's source lock. It can do so
// because Read consults its context's Done method at two points before that
// wait: once when Read starts, and once more just before it waits. So the
// second call to Done is the signal, which closes queued.
//
// A queueSignalContext is good for one Read. If Read ever consults its
// context at different points, tests that wait on queued time out, instead
// of passing without having tested the wait.
type queueSignalContext struct {
	context.Context
	queued chan struct{}
	calls  atomic.Int32
}

func newQueueSignalContext(parent context.Context) *queueSignalContext {
	return &queueSignalContext{Context: parent, queued: make(chan struct{})}
}

func (c *queueSignalContext) Done() <-chan struct{} {
	if c.calls.Add(1) == 2 {
		close(c.queued)
	}
	return c.Context.Done()
}

// TestClose_DuringRead_OtherReaderGetsAllData is the regression test for
// issue #24. Readers A and B share a sealed Stream. A is blocked inside the
// source's Read when another goroutine closes A. B must still receive every
// byte, and the source must never see two Read calls at once.
func TestClose_DuringRead_OtherReaderGetsAllData(t *testing.T) {
	t.Parallel()

	src := newGatedSource(t)
	s := streamcache.New(src)
	a := s.NewReader(context.Background())
	b := s.NewReader(context.Background())
	s.Seal()

	aRead := goRead(a)
	waitFor(t, src.entered, "A's Read to reach the source")

	aClosed := goClose(a)

	type readAllResult struct {
		err  error
		data []byte
	}
	bDone := make(chan readAllResult, 1)
	go func() {
		data, err := io.ReadAll(b)
		bDone <- readAllResult{data: data, err: err}
	}()

	// While A's Read is in progress, B must not reach the source.
	requireBlocked(t, src.entered, "a second source Read")

	src.open()

	got := waitFor(t, bDone, "B to read everything")
	require.NoError(t, got.err)
	assert.Equal(t, gatedData, string(got.data), "B didn't receive the whole source")

	gotA := waitFor(t, aRead, "A's Read to return")
	require.NoError(t, gotA.err)
	assert.Equal(t, "AAAA", gotA.data)
	require.NoError(t, waitFor(t, aClosed, "A's Close to return"))

	require.NoError(t, b.Close())
	src.requireNoMisuse(t)
	assert.Equal(t, 1, src.closes())
}

// TestClose_DuringRead_Waits verifies that Close doesn't return while a Read
// of the same Reader is in progress, and that it returns once that Read does.
func TestClose_DuringRead_Waits(t *testing.T) {
	t.Parallel()

	src := newGatedSource(t)
	s := streamcache.New(src)
	a := s.NewReader(context.Background())
	b := s.NewReader(context.Background())
	t.Cleanup(func() { assert.NoError(t, b.Close()) })

	aRead := goRead(a)
	waitFor(t, src.entered, "A's Read to reach the source")

	aClosed := goClose(a)
	requireBlocked(t, aClosed, "Close during a Read of the same Reader")

	src.open()

	require.NoError(t, waitFor(t, aClosed, "A's Close to return"))
	gotA := waitFor(t, aRead, "A's Read to return")
	require.NoError(t, gotA.err)
	assert.Equal(t, "AAAA", gotA.data, "a Read in progress when Close is called should complete normally")

	_, err := a.Read(make([]byte, 4))
	require.ErrorIs(t, err, streamcache.ErrAlreadyClosed)
	src.requireNoMisuse(t)
}

// TestClose_DuringRead_LastReader verifies that when the last Reader of a
// sealed Stream is closed during its own Read, Close behaves as it always
// does once that Read has returned: it closes the source, which is never
// closed while it is being read, returns the source's close error, and by
// the time it returns, Done is closed.
func TestClose_DuringRead_LastReader(t *testing.T) {
	t.Parallel()

	errSrcClose := errors.New("source close failed")
	src := newGatedSource(t)
	src.closeErr = errSrcClose
	s := streamcache.New(src)
	a := s.NewReader(context.Background())
	s.Seal()

	aRead := goRead(a)
	waitFor(t, src.entered, "A's Read to reach the source")

	aClosed := goClose(a)
	requireBlocked(t, aClosed, "Close during a Read of the same Reader")
	requireNoTake(t, s.Done())
	assert.Zero(t, src.closes(), "the source was closed while it was being read")

	src.open()

	require.ErrorIs(t, waitFor(t, aClosed, "A's Close to return"), errSrcClose)
	requireTake(t, s.Done(), "Done should be closed by the time Close returns")

	gotA := waitFor(t, aRead, "A's Read to return")
	require.NoError(t, gotA.err)
	assert.Equal(t, "AAAA", gotA.data)
	src.requireNoMisuse(t)
	assert.Equal(t, 1, src.closes())
}

// TestClose_DuringRead_QueuedForSource verifies that Close also waits for a
// Read that hasn't reached the source: B's Read is queued behind A's, which
// is blocked in the source. B's Close returns once B's Read does.
func TestClose_DuringRead_QueuedForSource(t *testing.T) {
	t.Parallel()

	src := newGatedSource(t)
	s := streamcache.New(src)
	a := s.NewReader(context.Background())
	ctxB := newQueueSignalContext(context.Background())
	b := s.NewReader(ctxB)
	t.Cleanup(func() {
		// Open the gate first: if the test failed early, A's Read is still
		// blocked in the source, and Close would wait for it.
		src.open()
		assert.NoError(t, a.Close())
	})

	aRead := goRead(a)
	waitFor(t, src.entered, "A's Read to reach the source")

	// B's Read can't get the source, which A holds, and the cache is empty.
	bRead := goRead(b)
	waitFor(t, ctxB.queued, "B's Read to queue for the source")

	bClosed := goClose(b)
	requireBlocked(t, bClosed, "Close during a Read of the same Reader")

	// Release A's Read only. It adds its bytes to the cache, which B's Read
	// then returns, without B reading the source.
	src.release <- struct{}{}

	gotA := waitFor(t, aRead, "A's Read to return")
	require.NoError(t, gotA.err)
	assert.Equal(t, "AAAA", gotA.data)

	gotB := waitFor(t, bRead, "B's Read to return")
	require.NoError(t, gotB.err)
	assert.Equal(t, "AAAA", gotB.data)
	require.NoError(t, waitFor(t, bClosed, "B's Close to return"))

	assert.Equal(t, 1, src.reads(), "B shouldn't have read the source")
	src.requireNoMisuse(t)
}

// TestRead_QueuedForSource_ContextCanceled verifies that a Read that is
// waiting for another Reader's read of the source returns when its context
// is canceled, which in turn lets its Reader be closed.
func TestRead_QueuedForSource_ContextCanceled(t *testing.T) {
	t.Parallel()

	src := newGatedSource(t)
	s := streamcache.New(src)
	a := s.NewReader(context.Background())
	cancelCtxB, cancelB := context.WithCancelCause(context.Background())
	ctxB := newQueueSignalContext(cancelCtxB)
	b := s.NewReader(ctxB)
	t.Cleanup(func() {
		src.open()
		assert.NoError(t, a.Close())
	})

	aRead := goRead(a)
	waitFor(t, src.entered, "A's Read to reach the source")

	// B's Read can't get the source, which A holds, and the cache is empty.
	// Wait until it is past its first check of the context, and is about to
	// wait for the source: that wait is what this test is about. Then give
	// it time to actually be waiting, so that the cancellation has to wake
	// it. (If it isn't waiting yet, the wait fails at once: either way, it
	// is the wait that returns the error.)
	bRead := goRead(b)
	waitFor(t, ctxB.queued, "B's Read to queue for the source")
	requireBlocked(t, bRead, "B's Read, which is queued behind A's")

	errCanceled := errors.New("b is no longer needed")
	cancelB(errCanceled)

	gotB := waitFor(t, bRead, "B's Read to return after its context was canceled")
	require.ErrorIs(t, gotB.err, errCanceled)
	assert.Empty(t, gotB.data)
	require.NoError(t, waitFor(t, goClose(b), "B's Close to return"))

	// A is unaffected: it is still the only Read that has reached the source.
	assert.Equal(t, 1, src.reads())
	src.open()
	gotA := waitFor(t, aRead, "A's Read to return")
	require.NoError(t, gotA.err)
	assert.Equal(t, "AAAA", gotA.data)
	src.requireNoMisuse(t)
}

// lateCancelContext is a context.Context that isn't canceled the first time
// that it is consulted, and is canceled every time after that. It stands in
// for a context that is canceled at a precise moment during a Read.
type lateCancelContext struct {
	context.Context
	consulted atomic.Bool
}

func (c *lateCancelContext) canceled() bool {
	return !c.consulted.CompareAndSwap(false, true)
}

func (c *lateCancelContext) Done() <-chan struct{} {
	if !c.canceled() {
		return c.Context.Done()
	}
	done := make(chan struct{})
	close(done)
	return done
}

func (c *lateCancelContext) Err() error {
	return context.Canceled
}

// TestRead_ContextCanceledBeforeSourceRead verifies that Read doesn't start
// reading from the source if its context is canceled after Read has begun:
// here, between Read's first check of the context, and the check it makes
// once it holds the source lock. It returns the context's error, and gives
// up the source lock, so another Reader can read.
func TestRead_ContextCanceledBeforeSourceRead(t *testing.T) {
	t.Parallel()

	src := newGatedSource(t)
	src.open()
	s := streamcache.New(src)
	a := s.NewReader(&lateCancelContext{Context: context.Background()})
	b := s.NewReader(context.Background())

	gotA := waitFor(t, goRead(a), "A's Read to return")
	require.ErrorIs(t, gotA.err, context.Canceled)
	assert.Empty(t, gotA.data)
	assert.Zero(t, src.reads(), "A shouldn't have read the source")

	gotB := waitFor(t, goRead(b), "B's Read to return")
	require.NoError(t, gotB.err)
	assert.Equal(t, "AAAA", gotB.data)

	require.NoError(t, a.Close())
	require.NoError(t, b.Close())
	src.requireNoMisuse(t)
}

// enteredSource is an io.ReadCloser that reports, on entered, each time its
// Read is called, before delegating to the wrapped ReadCloser.
type enteredSource struct {
	io.ReadCloser
	entered chan struct{}
}

func (e *enteredSource) Read(p []byte) (n int, err error) {
	e.entered <- struct{}{}
	return e.ReadCloser.Read(p)
}

// TestClose_DuringRead_SourceClosedDirectly verifies the way to stop a Read
// that is stuck in the source: close the source directly, via Stream.Source.
// With a source that supports it (here, an io.Pipe), the stuck Read returns,
// and so does the Close that was waiting for it.
func TestClose_DuringRead_SourceClosedDirectly(t *testing.T) {
	t.Parallel()

	pr, pw := io.Pipe()
	t.Cleanup(func() { assert.NoError(t, pw.Close()) })
	src := &enteredSource{ReadCloser: pr, entered: make(chan struct{}, 8)}
	s := streamcache.New(src)
	a := s.NewReader(context.Background())
	s.Seal()

	// Nothing is ever written to the pipe, so this Read blocks in the source.
	aRead := goRead(a)
	waitFor(t, src.entered, "A's Read to reach the source")

	aClosed := goClose(a)
	requireBlocked(t, aClosed, "Close during a Read of the same Reader")

	closer, ok := s.Source().(io.Closer)
	require.True(t, ok)
	require.NoError(t, closer.Close())

	gotA := waitFor(t, aRead, "A's Read to return")
	require.ErrorIs(t, gotA.err, io.ErrClosedPipe)
	require.NoError(t, waitFor(t, aClosed, "A's Close to return"))
	requireTake(t, s.Done())
}

// panicSource is an io.Reader whose Read panics.
type panicSource struct{}

func (panicSource) Read([]byte) (int, error) {
	panic("source read panic")
}

// TestClose_AfterSourceReadPanics verifies that a Reader can still be closed
// after its source's Read panicked.
func TestClose_AfterSourceReadPanics(t *testing.T) {
	t.Parallel()

	s := streamcache.New(panicSource{})
	a := s.NewReader(context.Background())

	require.PanicsWithValue(t, "source read panic", func() {
		_, _ = a.Read(make([]byte, 4))
	})

	require.NoError(t, waitFor(t, goClose(a), "Close to return"))
}

// panicOnNthSource is an io.Reader whose nth call to Read panics. Its other
// calls read from r.
type panicOnNthSource struct {
	r     io.Reader
	nth   int32
	calls atomic.Int32
}

func (p *panicOnNthSource) Read(b []byte) (int, error) {
	if p.calls.Add(1) == p.nth {
		panic("source read panic")
	}
	return p.r.Read(b)
}

// requireSourcePanicState verifies that s is in the terminal state that a
// panic in its source's Read puts it in, having read wantSize bytes from the
// source in wantCalls calls to its Read.
func requireSourcePanicState(t *testing.T, s *streamcache.Stream, src *panicOnNthSource,
	wantSize, wantCalls int,
) {
	t.Helper()
	require.ErrorIs(t, s.Err(), streamcache.ErrSourcePanic)
	requireTake(t, s.Filled(), "Filled should be closed after the source's Read panics")
	size, err := s.Total(context.Background())
	require.ErrorIs(t, err, streamcache.ErrSourcePanic)
	assert.Equal(t, wantSize, size)
	assert.Equal(t, wantCalls, int(src.calls.Load()), "the source must not be read again after it panics")
}

// TestRead_SourcePanics_StreamFails verifies that when the source's Read
// panics during one Reader's Read, the Stream enters a terminal error state,
// and doesn't read from the source again: the Stream can't know what the
// source did before it panicked, so reading on could silently skip bytes.
// Another Reader gets the bytes cached before the panic, and then
// ErrSourcePanic. It doesn't wait forever for the source, and it can be
// closed.
func TestRead_SourcePanics_StreamFails(t *testing.T) {
	t.Parallel()

	src := &panicOnNthSource{r: strings.NewReader(gatedData), nth: 2}
	s := streamcache.New(src)
	a := s.NewReader(context.Background())
	b := s.NewReader(context.Background())

	// A's first Read caches "AAAA". Its second panics in the source.
	gotA := waitFor(t, goRead(a), "A's first Read to return")
	require.NoError(t, gotA.err)
	require.Equal(t, "AAAA", gotA.data)
	require.PanicsWithValue(t, "source read panic", func() {
		_, _ = a.Read(make([]byte, gatedChunk))
	})

	requireSourcePanicState(t, s, src, gatedChunk, 2)

	// B gets what was cached, along with the error.
	gotB := waitFor(t, goRead(b), "B's Read to return")
	require.ErrorIs(t, gotB.err, streamcache.ErrSourcePanic)
	assert.Equal(t, "AAAA", gotB.data)

	// A's later Reads get the error too.
	gotA = waitFor(t, goRead(a), "A's Read after the panic to return")
	require.ErrorIs(t, gotA.err, streamcache.ErrSourcePanic)
	assert.Empty(t, gotA.data)

	require.NoError(t, waitFor(t, goClose(b), "B's Close to return"))
	require.NoError(t, waitFor(t, goClose(a), "A's Close to return"))
	requireSourcePanicState(t, s, src, gatedChunk, 2)
}

// gatedPanicSource is an io.Reader whose Read reports that it has started (on
// entered), waits to be released, and then panics.
type gatedPanicSource struct {
	entered chan struct{}
	release chan struct{}
}

func (g *gatedPanicSource) Read([]byte) (int, error) {
	g.entered <- struct{}{}
	<-g.release
	panic("source read panic")
}

// TestRead_SourcePanics_QueuedReaderIsReleased verifies that when the
// source's Read panics, a Reader that was already waiting for the source is
// released: its Read returns ErrSourcePanic, and it can be closed. That
// depends on the Stream giving up its lock on the source as the panic passes
// through.
func TestRead_SourcePanics_QueuedReaderIsReleased(t *testing.T) {
	t.Parallel()

	src := &gatedPanicSource{entered: make(chan struct{}, 1), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(src.release) }) }
	t.Cleanup(release)

	s := streamcache.New(src)
	a := s.NewReader(context.Background())
	ctxB := newQueueSignalContext(context.Background())
	b := s.NewReader(ctxB)

	// A's Read blocks in the source, and will panic when released. It runs
	// on its own goroutine, which reports the value it panicked with.
	aPanicked := make(chan any, 1)
	go func() {
		defer func() { aPanicked <- recover() }()
		_, _ = a.Read(make([]byte, gatedChunk))
	}()
	waitFor(t, src.entered, "A's Read to reach the source")

	// B's Read queues for the source, which A holds. Once it has, it has
	// seen that the cache can't satisfy it, so only getting the source lock
	// lets it return.
	bRead := goRead(b)
	waitFor(t, ctxB.queued, "B's Read to queue for the source")
	requireBlocked(t, bRead, "B's Read, which is queued behind A's")

	release()

	require.Equal(t, "source read panic", waitFor(t, aPanicked, "A's Read to panic"))

	gotB := waitFor(t, bRead, "B's Read to return after the source panicked")
	require.ErrorIs(t, gotB.err, streamcache.ErrSourcePanic)
	assert.Empty(t, gotB.data)
	require.ErrorIs(t, s.Err(), streamcache.ErrSourcePanic)

	require.NoError(t, waitFor(t, goClose(b), "B's Close to return"))
	require.NoError(t, waitFor(t, goClose(a), "A's Close to return"))
}

// TestRead_SourcePanics_FinalReader verifies that the Stream also enters its
// terminal error state when the source's Read panics while the final Reader
// of a sealed Stream is reading directly from the source: on its first
// direct read, and on a later one.
func TestRead_SourcePanics_FinalReader(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name     string
		nth      int32
		wantSize int
	}{
		{name: "first_direct_read", nth: 1, wantSize: 0},
		{name: "later_direct_read", nth: 2, wantSize: gatedChunk},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			src := &panicOnNthSource{r: strings.NewReader(gatedData), nth: tc.nth}
			s := streamcache.New(src)
			a := s.NewReader(context.Background())
			s.Seal()

			for range tc.nth - 1 {
				gotA := waitFor(t, goRead(a), "A's Read to return")
				require.NoError(t, gotA.err)
				require.Equal(t, "AAAA", gotA.data)
			}
			require.PanicsWithValue(t, "source read panic", func() {
				_, _ = a.Read(make([]byte, gatedChunk))
			})

			requireSourcePanicState(t, s, src, tc.wantSize, int(tc.nth))

			gotA := waitFor(t, goRead(a), "A's Read after the panic to return")
			require.ErrorIs(t, gotA.err, streamcache.ErrSourcePanic)
			assert.Empty(t, gotA.data)

			require.NoError(t, waitFor(t, goClose(a), "A's Close to return"))
			requireTake(t, s.Done())
			requireSourcePanicState(t, s, src, tc.wantSize, int(tc.nth))
		})
	}
}

// closeFuncSource is an io.ReadCloser whose Close invokes closeFn.
type closeFuncSource struct {
	io.Reader
	closeFn func() error
}

func (c *closeFuncSource) Close() error {
	return c.closeFn()
}

// TestClose_SourceCloseReadsFromReader verifies that an ordinary Close, with
// no Read in progress, completes even if the source's Close method reads from
// the Reader that is being closed. That Read finds the Reader closed.
func TestClose_SourceCloseReadsFromReader(t *testing.T) {
	t.Parallel()

	var a *streamcache.Reader
	var errFromRead error
	src := &closeFuncSource{Reader: bytes.NewReader([]byte(gatedData))}
	src.closeFn = func() error {
		_, errFromRead = a.Read(make([]byte, 4))
		return nil
	}

	s := streamcache.New(src)
	a = s.NewReader(context.Background())
	s.Seal()

	require.NoError(t, waitFor(t, goClose(a), "Close to return"))
	require.ErrorIs(t, errFromRead, streamcache.ErrAlreadyClosed)
	requireTake(t, s.Done())
}

// TestClose_Concurrent verifies that when Close is called on the same Reader
// from several goroutines at once, the source is closed once, and every call
// returns the same result.
func TestClose_Concurrent(t *testing.T) {
	t.Parallel()

	errSrcClose := errors.New("source close failed")
	src := newGatedSource(t)
	src.closeErr = errSrcClose
	s := streamcache.New(src)
	a := s.NewReader(context.Background())
	s.Seal()

	const numClosers = 20
	results := make([]<-chan error, numClosers)
	for i := range results {
		results[i] = goClose(a)
	}
	for i := range results {
		require.ErrorIs(t, waitFor(t, results[i], "Close to return"), errSrcClose)
	}

	assert.Equal(t, 1, src.closes())
	requireTake(t, s.Done())
}
