package streamcache_test

// File close_source_test.go tests how the Stream calls its source's Close
// method: without holding the Stream's own lock. See
// https://github.com/neilotoole/streamcache/issues/26.

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/neilotoole/streamcache"
)

// TestClose_SourceCloseCallsStream verifies that the source's Close method
// can call methods of the Stream that is closing it. The Stream must not be
// holding its lock when it calls the source's Close, or those calls would
// wait for it forever.
func TestClose_SourceCloseCallsStream(t *testing.T) {
	t.Parallel()

	var (
		s         *streamcache.Stream
		gotSize   int
		gotErr    error
		gotSealed bool
	)
	src := &closeFuncSource{Reader: strings.NewReader(gatedData)}
	src.closeFn = func() error {
		gotSize = s.Size()
		gotErr = s.Err()
		gotSealed = s.Sealed()
		s.Seal() // a no-op, but it takes the Stream's lock
		return nil
	}

	s = streamcache.New(src)
	a := s.NewReader(context.Background())
	s.Seal()
	got, err := io.ReadAll(a)
	require.NoError(t, err)
	require.Equal(t, gatedData, string(got))

	require.NoError(t, waitFor(t, goClose(a), "Close to return"))

	assert.Equal(t, len(gatedData), gotSize)
	require.ErrorIs(t, gotErr, io.EOF)
	assert.True(t, gotSealed)
	requireTake(t, s.Done())
}

// TestClose_StreamUsableDuringSourceClose verifies that other goroutines can
// call the Stream's methods while the source's Close is in progress, however
// long it takes; and that Done isn't closed until the source's Close has
// returned.
func TestClose_StreamUsableDuringSourceClose(t *testing.T) {
	t.Parallel()

	errSrcClose := errors.New("source close failed")
	closing := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })

	src := &closeFuncSource{Reader: strings.NewReader(gatedData)}
	src.closeFn = func() error {
		close(closing)
		<-release
		return errSrcClose
	}

	s := streamcache.New(src)
	a := s.NewReader(context.Background())
	s.Seal()
	got, err := io.ReadAll(a)
	require.NoError(t, err)
	require.Equal(t, gatedData, string(got))

	aClosed := goClose(a)
	waitFor(t, closing, "the source's Close to start")

	// The source's Close is now blocked. The Stream's methods still answer.
	type state struct {
		err    error
		size   int
		sealed bool
	}
	stateCh := make(chan state, 1)
	go func() { stateCh <- state{size: s.Size(), err: s.Err(), sealed: s.Sealed()} }()
	gotState := waitFor(t, stateCh, "the Stream's methods to return during the source's Close")
	assert.Equal(t, len(gatedData), gotState.size)
	require.ErrorIs(t, gotState.err, io.EOF)
	assert.True(t, gotState.sealed)

	// The Stream isn't done until its source is closed.
	requireNoTake(t, s.Done())
	requireBlocked(t, aClosed, "Reader.Close, while the source's Close is in progress")

	releaseOnce.Do(func() { close(release) })

	require.ErrorIs(t, waitFor(t, aClosed, "Close to return"), errSrcClose)
	requireTake(t, s.Done())
}

// TestClose_SourceClosePanics_DoneIsClosed verifies that the Stream is done,
// and its lock isn't left held, even if the source's Close panics.
func TestClose_SourceClosePanics_DoneIsClosed(t *testing.T) {
	t.Parallel()

	s := streamcache.New(panicCloser{Reader: strings.NewReader(gatedData)})
	a := s.NewReader(context.Background())
	s.Seal()

	require.PanicsWithValue(t, "close boom", func() { _ = a.Close() })

	requireTake(t, s.Done(), "Done should be closed although the source's Close panicked")

	sizeCh := make(chan int, 1)
	go func() { sizeCh <- s.Size() }()
	assert.Zero(t, waitFor(t, sizeCh, "Size to return after the source's Close panicked"))
}
