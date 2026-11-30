// Package streamcache implements an in-memory cache mechanism that allows
// multiple callers to read some or all of the contents of a source reader,
// while only reading from the source reader once; when there's only one final
// reader remaining, the cache is discarded and the final reader reads directly
// from the source.
//
// Let's say we're reading from stdin. For example:
//
//	$ cat myfile.ext | myprogram
//
// In this scenario, myprogram wants to detect the type of data in the
// file/pipe, and then print it out. That sampling could be done in a separate
// goroutine per sampler type. The input file could be, let's say, a CSV file,
// or a JSON file.
//
// The obvious approach is to inspect the first few lines of the input, and
// check if the input is either valid CSV, or valid JSON. After that process,
// let's say we want to dump out the entire contents of the input.
//
// Package streamcache provides a facility to create a caching Stream from an
// underlying io.Reader (os.Stdin in this scenario), and spawn multiple readers,
// each of which can operate independently, in their own goroutines if desired.
// The underlying source (again, os.Stdin in this scenario) will only be read
// from once, but its data is available to multiple readers, because that data
// is cached in memory.
//
// That is, until after Stream.Seal is invoked: when there's only one final
// reader left, the cache is discarded, and the final reader reads directly from
// the underlying source.
//
// The entrypoint to this package is streamcache.New, which returns a new Stream
// instance, from which readers can be created via Stream.NewReader.
package streamcache

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"

	"github.com/neilotoole/fifomu"
)

// ErrAlreadyClosed is returned by Reader.Read if the reader is
// already closed.
var ErrAlreadyClosed = errors.New("reader is already closed")

// ErrCacheLimit is returned by Reader.Read when the Stream terminates because
// the cache size limit configured via MaxCacheSize was exceeded. If the read
// that crosses the limit also returns a non-EOF error from the source, that
// source error is reported instead. See MaxCacheSize.
var ErrCacheLimit = errors.New("cache size limit exceeded")

// ErrSourcePanic is the error that a Stream records when its source's Read
// method panics. The panic itself is not recovered: it continues up the stack
// of the Reader.Read that was reading from the source. But the Stream can no
// longer know what the source has or hasn't delivered, so it enters a
// terminal error state (see Stream.Err), and never reads from the source
// again. Readers can still read the bytes that were cached before the panic;
// after that, Reader.Read returns ErrSourcePanic.
var ErrSourcePanic = errors.New("source reader panicked")

// Stream mediates access to the bytes of an underlying source io.Reader.
// Multiple callers can invoke Stream.NewReader to obtain a Reader, each of
// which can read the full or partial contents of the source reader. Note that
// the source is only read from once, and the returned bytes are cached in
// memory. After Stream.Seal is invoked and readers are closed, the final reader
// discards the cache and reads directly from the source for the remaining
// bytes.
type Stream struct {
	// src is the underlying reader from which bytes are read.
	src io.Reader

	// readErr is the error that put the Stream into its terminal state: the
	// first (and only) error returned by src's Read method, or ErrCacheLimit,
	// or ErrSourcePanic. Once readErr has been set to a non-nil value, src is
	// never read from again.
	readErr error

	// rdrsDoneCh is closed after the Stream is sealed and the last reader is
	// closed. See Stream.Done.
	rdrsDoneCh chan struct{}

	// srcDoneCh is closed when readErr is set: when the underlying source
	// reader returns an error, including io.EOF, or panics, or when the cache
	// size limit is exceeded. See Stream.Filled.
	srcDoneCh chan struct{}

	// rdrs is the set of unclosed Reader instances created by Stream.NewReader,
	// in creation order. When a Reader is closed, it is removed from this
	// slice by removeElement, which preserves the order of the others.
	rdrs []*Reader

	// cache holds the accumulated bytes read from src. It is nilled when the
	// final reader switches to readSrcDirect.
	cache []byte

	// srcMu guards concurrent access to reading from src. Note that it is not
	// an instance of sync.Mutex, but instead fifomu.Mutex, which grants the
	// lock in the order that callers arrive. This is important in
	// Stream.readMain because, as implemented, a reader could otherwise get
	// the src lock on repeated calls, starving the other readers, which is a
	// big problem if that greedy reader blocks on reading from src.
	//
	// readMain first tries srcMu.TryLock, and only falls back to a blocking
	// wait for the lock (see lockSrc) when that fails. fifomu's TryLock
	// fails while other callers are waiting for the lock, so this fast path
	// doesn't jump the queue. Since fifomu v0.3.0, a caller's place in line
	// is also fixed as soon as it calls Lock, rather than when it joins the
	// wait queue, which closes a brief window in which another caller could
	// get ahead of it. Most likely our use of locks could be improved to
	// avoid relying on FIFO order at all, but that's where we're at today.
	srcMu fifomu.Mutex

	// size is the count of bytes read from src.
	size int

	// maxCacheSize is the maximum number of bytes that cache may hold. If the
	// source yields more bytes than this, readMain returns ErrCacheLimit and
	// the Stream enters a terminal error state. A value <= 0 means no limit. It
	// is set once by New and never mutated thereafter, so it is safe to read
	// without holding a lock. See MaxCacheSize.
	maxCacheSize int

	// cMu guards concurrent access to Stream's fields and methods.
	cMu sync.RWMutex

	// sealed is set to true when Seal is called. When sealed is true,
	// no more calls to NewReader are allowed.
	sealed bool

	// Consider our two mutexes cMu and srcMu above. There are effectively three
	// locks that can be acquired.
	//
	//  - cMu's read lock
	//  - cMu's write lock
	//  - srcMu's lock
	//
	// These three locks are referred to in the comments as the read, write, and
	// src locks.
}

// Option is a configuration option for New.
type Option interface {
	apply(s *Stream)
}

// optionFunc adapts a function to the Option interface.
type optionFunc func(s *Stream)

func (f optionFunc) apply(s *Stream) { f(s) }

// MaxCacheSize returns an Option for New that caps the number of bytes that the
// Stream will buffer in its in-memory cache. If the source contains more than n
// bytes, the Reader.Read that grows the cache beyond n returns ErrCacheLimit
// (unless that read also returns a non-EOF source error, which is reported
// instead), and the Stream thereafter is in a terminal error state (see
// Stream.Err).
//
// A value of n <= 0 (the default) means no limit.
//
// The limit applies only while the cache is in use: once the Stream is sealed
// (see Stream.Seal) and only the final Reader remains, that Reader reads
// directly from the source, bypassing the cache, and is not subject to the
// limit. If the limit was already exceeded before sealing, however, the Stream
// is already in its terminal error state, and sealing does not lift it.
//
// Because detecting that the source has more than n bytes requires reading past
// n, the cache may exceed n by up to one source read: the read that grows the
// cache beyond n returns ErrCacheLimit together with the bytes it read, and the
// Stream enters a terminal error state (see Stream.Err). If that same read also
// returns a non-EOF error from the source, the source error is reported instead,
// as it is more diagnostic. A source of exactly n bytes completes normally with
// io.EOF. The guarantee is that the cache will not grow unboundedly, not that it
// never exceeds n.
func MaxCacheSize(n int) Option {
	return optionFunc(func(s *Stream) {
		s.maxCacheSize = n
	})
}

// New returns a new Stream that wraps src, configured by any provided opts. Use
// Stream.NewReader to read from src.
//
// See MaxCacheSize for an option that bounds the Stream's memory use.
func New(src io.Reader, opts ...Option) *Stream {
	c := &Stream{
		src:        src,
		cache:      make([]byte, 0),
		rdrsDoneCh: make(chan struct{}),
		srcDoneCh:  make(chan struct{}),
	}

	for _, opt := range opts {
		if opt != nil {
			opt.apply(c)
		}
	}

	return c
}

// NewReader returns a new Reader from Stream. If ctx is non-nil, it is checked
// for cancellation at the start of Reader.Read (and possibly at other
// checkpoints).
//
// It is the caller's responsibility to close the returned Reader.
//
// NewReader panics if s is already sealed via Stream.Seal (but note that you
// can first test via Stream.Sealed).
//
// See: Reader.Read, Reader.Close.
func (s *Stream) NewReader(ctx context.Context) *Reader {
	s.cMu.Lock()         // write lock
	defer s.cMu.Unlock() // write unlock

	if s.sealed {
		panic("streamcache: Stream.NewReader invoked on sealed Stream")
	}

	r := &Reader{
		ctx:    ctx,
		s:      s,
		readFn: s.readMain,
	}
	s.rdrs = append(s.rdrs, r)
	return r
}

// Source returns the Stream's underlying source io.Reader.
//
// This can be useful if you need to force close the source
// for some reason, e.g.
//
//	stream.Source().(io.Closer).Close()
//
// In particular, it is the way to stop a Reader.Read that is blocked in the
// source, and thus to release a Reader.Close that is waiting for that Read.
// That only works if the source's Close unblocks its own Read, as closing a
// network connection or an io.Pipe does. Closing a blocking os.File, such as
// os.Stdin fed by a pipe, does not. The source must also tolerate Close being
// called while its Read is in progress, and Close being called more than
// once, possibly by two goroutines at the same time: the Stream still closes
// the source when its last Reader is closed, and closing the source directly
// can lead to exactly that, before the direct call has returned.
//
// The Stream's behavior is undefined if the caller reads from
// the source directly.
func (s *Stream) Source() io.Reader {
	return s.src
}

// readFunc is the type of the Reader.readFn field.
type readFunc func(r *Reader, p []byte, offset int) (n int, err error)

var (
	_ readFunc = (*Stream)(nil).readMain
	_ readFunc = (*Stream)(nil).readSrcDirect
)

// readSrcDirect reads directly from Stream.src. The src's size is incremented
// as bytes are read from src, and Stream.readErr is set if src returns an
// error.
func (s *Stream) readSrcDirect(r *Reader, p []byte, _ int) (n int, err error) {
	n, err = s.readSrc(r, p, false)

	// Get the write lock before updating s's fields.
	s.cMu.Lock()         // write lock
	defer s.cMu.Unlock() // write unlock
	s.size += n
	s.readErr = err
	if err != nil {
		// We received an error from src, so it's done.
		close(s.srcDoneCh)
	}

	return n, err
}

// readMain reads from Stream.cache and/or Stream.src. If Stream is sealed
// and r is the final Reader, this method may switch r's Reader.readFn
// to Stream.readSrcDirect, such that the remaining reads occur
// directly against src, bypassing Stream.cache entirely.
//
// Test coverage note: three branches below only run when another reader
// changes the Stream at a particular moment during this read, so tests
// can't make them happen on every run:
//
//   - the "goto TOP" retry, when cMu.TryRLock fails after a failed
//     srcMu.TryLock, because a writer holds or is waiting for cMu: a reader
//     updating the cache, or a call to NewReader, Seal or Close;
//   - returning fresh cache data after srcMu.TryLock fails;
//   - returning fresh cache data after waiting for the src lock.
//
// The first two depend on another reader acting between calls that never
// block, so no test can line them up. The concurrent tests, run with -race,
// exercise all three, but not on every run, so reported coverage varies by a
// few percent between runs. That is expected; see codecov.yml.
func (s *Stream) readMain(r *Reader, p []byte, offset int) (n int, err error) {
TOP:
	s.cMu.RLock() // read lock

	if s.sealed && len(s.rdrs) == 1 {
		// The stream is sealed, and this is the final reader.
		// We can release the read lock (because this is the only possible
		// reader), and delegate to readFinal.
		s.cMu.RUnlock() // read unlock
		return s.readFinal(r, p, offset)
	}

	if s.isSatisfiedFromCache(p, offset) {
		// There's some data in the cache that can be returned.
		// Even if the amount of data is not enough to fill p,
		// we return what we can, and let the caller decide
		// whether to read more.
		n, err = s.fillFromCache(p, offset)
		s.cMu.RUnlock() // read unlock
		return n, err
	}

	// We don't have enough in the cache to satisfy the read.
	// We're going to need to read from src.

	// First we give up the read lock.
	s.cMu.RUnlock() // read unlock

	// And try to get the src lock.
	if !s.srcMu.TryLock() { // try src lock
		// We couldn't get the src lock. Another reader has the src lock,
		// and could be blocked on io. But, in the time since we released
		// the read lock above, it's possible that more data was added to
		// the cache. If that's the case we return that fresh cache data
		// so that r can catch up to the current cache state while some other
		// reader holds src lock.

		if !s.cMu.TryRLock() { // try read lock
			// We couldn't get the read lock, because a writer holds or
			// is waiting for cMu: another reader updating the cache after
			// reading from src, or a call to NewReader, Seal or Close.
			// Rather than wait here, go back to the top, which takes the
			// read lock with a blocking RLock.
			goto TOP
		}

		// We've got the read lock, let's see if there's any fresh bytes
		// in the cache that can be returned.
		if s.isSatisfiedFromCache(p, offset) {
			// Yup, there are bytes available in the cache. Return them.
			n, err = s.fillFromCache(p, offset)
			s.cMu.RUnlock() // read unlock
			return n, err
		}

		// There's nothing in the cache for r to consume.
		// So, we really need to get more data from src.

		// First we give up the read lock.
		s.cMu.RUnlock() // read unlock

		// And now we acquire the src lock so that we can read from src.
		// This can be a long wait, if the reader that holds the lock is
		// blocked on io. So, if r has a context, give up when it is
		// canceled: r is then no longer waiting on another reader's io,
		// which matters to Reader.Close, because it waits for this Read.
		if err = s.lockSrc(r.ctx); err != nil { // src lock
			return 0, err
		}
	}

	// If we've gotten this far, we have the src lock, but not the
	// read or write lock. We're here because there was nothing new in
	// the cache for r the last time we checked. However, it's possible
	// that another reader has since updated the cache, so we check again,
	// and also check if a read error has occurred.

	// We don't need the read lock to check the cache here. The fields this
	// reads (size, cache and readErr) are only written by readMain while it
	// holds both the src lock, which we now hold, and the write lock; or by
	// readFinal and readSrcDirect, which only run for the final Reader of a
	// sealed Stream, when no other Reader can be in readMain. That relies on
	// a Reader not being removed from s.rdrs while its own Read is in
	// progress, which Reader.mu guarantees: Reader.Close waits for that Read
	// before it closes the Reader. The other write-lock holders (NewReader,
	// Seal, close) don't touch those fields.
	if s.isSatisfiedFromCache(p, offset) {
		// There's some new stuff in the cache. Return it.
		n, err = s.fillFromCache(p, offset)
		s.srcMu.Unlock() // src unlock
		return n, err
	}

	// We're almost ready to read from src. Because src read is potentially
	// a blocking operation, we first check context cancellation. We may have
	// got the src lock via TryLock, which doesn't consult the context; and
	// lockSrc can return with the lock just as the context is canceled.
	if r.ctx != nil {
		select {
		case <-r.ctx.Done():
			s.srcMu.Unlock() // src unlock
			return 0, context.Cause(r.ctx)
		default:
		}
	}

	// OK, this time, we're REALLY going to read from src.
	n, err = s.readSrc(r, p, true)
	if n == 0 && err == nil {
		// For this special case, there's no need to update the cache,
		// so we can just return now.
		s.srcMu.Unlock() // src unlock
		return 0, nil
	}

	// Now we need to update the cache, so we need to get the write lock.
	s.cMu.Lock() // write lock
	if n > 0 {
		s.size += n
		s.cache = append(s.cache, p[:n]...)
	}

	// Enforce the cache size limit, if one is set. If this read grew the cache
	// beyond the limit, the Stream is terminally over-limit: we report
	// ErrCacheLimit (along with the bytes just read) instead of src's error, so
	// that the terminal state is established the moment the cache crosses the
	// limit, rather than on a subsequent read. The check is strictly
	// greater-than, so a source of exactly maxCacheSize bytes does not trip it.
	// Because the limit is enforced here, on every append, the cache can exceed
	// maxCacheSize by at most one source read before the Stream is terminated.
	//
	// A genuine source error returned by this same read takes precedence: it is
	// more diagnostic than ErrCacheLimit, so we only override err when src
	// returned no error or io.EOF (io.EOF being normal completion, not a
	// failure, is superseded by ErrCacheLimit).
	if s.maxCacheSize > 0 && s.size > s.maxCacheSize && (err == nil || errors.Is(err, io.EOF)) {
		err = ErrCacheLimit
	}
	s.readErr = err

	if err != nil {
		// Either src returned an error, or we hit the cache limit. Either way,
		// src is never read from again, so the Stream is done.
		close(s.srcDoneCh)
	}

	// We're done updating the cache, so we can release the write and src
	// locks, and return.
	s.cMu.Unlock()   // write unlock
	s.srcMu.Unlock() // src unlock
	return n, err
}

// lockSrc acquires the src lock, blocking until it is available. If ctx is
// canceled while lockSrc is waiting, it gives up and returns the context's
// cause (per context.Cause): the caller does not then hold the src lock.
func (s *Stream) lockSrc(ctx context.Context) error {
	if ctx == nil || ctx.Done() == nil {
		// There's no context, or it can never be canceled.
		s.srcMu.Lock()
		return nil
	}

	return s.srcMu.LockContext(ctx)
}

// readSrc reads from src on behalf of r. Every read of src goes through it.
// If srcLocked is true, the caller holds the src lock.
//
// If src's Read panics, readSrc doesn't recover the panic, which continues up
// the stack. But before it does, readSrc puts the Stream into its terminal
// state, with ErrSourcePanic: the Stream can't know what src did before it
// panicked, so reading from src again could silently skip bytes. And, if
// srcLocked is true, readSrc releases the src lock: otherwise the lock would
// be held forever, and every other reader that needs src would wait forever
// in readMain.
func (s *Stream) readSrc(r *Reader, p []byte, srcLocked bool) (n int, err error) {
	panicking := true
	defer func() {
		if !panicking {
			return
		}

		// The panic is passing through Reader.Read, which therefore
		// doesn't get to record the error for r, so we do it here.
		r.readErr = ErrSourcePanic

		s.cMu.Lock() // write lock
		s.readErr = ErrSourcePanic
		close(s.srcDoneCh)
		s.cMu.Unlock() // write unlock

		if srcLocked {
			s.srcMu.Unlock() // src unlock
		}
	}()

	n, err = s.src.Read(p)
	panicking = false
	return n, err
}

// isSatisfiedFromCache returns true if the read can be satisfied from
// the cache due to the cache's size or because a read from source
// would encounter the non-nil s.readErr.
func (s *Stream) isSatisfiedFromCache(p []byte, offset int) bool {
	return s.size > offset || (s.readErr != nil && offset+len(p) >= s.size)
}

// fillFromCache copies bytes from Stream.cache to p, starting at offset,
// returning the number of bytes copied. If readErr is non-nil and we've
// reached the end of the cache, readErr is returned.
func (s *Stream) fillFromCache(p []byte, offset int) (n int, err error) {
	n = copy(p, s.cache[offset:])
	if s.readErr != nil && n+offset >= s.size {
		err = s.readErr
	}
	return n, err
}

// readFinal is invoked by Stream.readMain when the Stream is sealed
// and r is the final Reader. There are four possibilities for this read:
//
//  1. This read is entirely satisfied by the cache, with some
//     unread bytes still left in the cache. The next read
//     will still need to use the cache.
//  2. This read exactly matches the end of the cache, with no
//     unread bytes left in the cache. The subsequent read will be
//     directly against src and cache can be nilled.
//  3. The read offset aligns exactly with src's offset, thus this
//     read can be satisfied directly from src, as will all future
//     reads. We no longer need the cache.
//  4. The read is an overlap of the cache and src, so we need to
//     combine bytes from both. The subsequent read will be direct
//     from src and thus cache can be nilled.
func (s *Stream) readFinal(r *Reader, p []byte, offset int) (n int, err error) {
	if s.readErr != nil && offset+len(p) >= s.size {
		return s.fillFromCache(p, offset)
	}

	end := offset + len(p)
	switch {
	// Every case below is reachable (and covered by the TestReadFinal_* tests)
	// except offset > s.size, which is a defensive guard: a reader's offset
	// never exceeds the number of bytes read from src. The guard is covered
	// by TestReadFinal_OffsetBeyondSize_Panics, which calls readFinal
	// directly with an impossible offset.
	case end < s.size:
		// The read can be satisfied entirely from the cache.
		// Subsequent reads could also be satisfied by the
		// cache, so we can't nil out s.cache yet.
		return s.fillFromCache(p, offset)
	case end == s.size:
		n, err = s.fillFromCache(p, offset)
		// The read is satisfied completely by the cache with
		// no unread cache bytes. Thus, we can nil out s.cache,
		// because the next read will be directly from src, and
		// the cache will never be used again.
		s.cache = nil
		r.readFn = s.readSrcDirect
		return n, err
	case offset == s.size:
		// The read is entirely beyond what's cached, so we switch
		// to reading directly from src. We can nil out s.cache,
		// as it'll never be used again.
		s.cache = nil
		r.readFn = s.readSrcDirect

		// We don't need to get the src lock, because this is the final reader.
		n, err = s.readSrc(r, p, false)

		// Because we're updating s's fields, we need to get the write lock.
		s.cMu.Lock() // write lock
		s.size += n
		s.readErr = err
		if err != nil {
			// We received an error from src, so it's done.
			close(s.srcDoneCh)
		}
		s.cMu.Unlock() // write unlock
		return n, err
	case offset > s.size:
		// Should be impossible.
		panic("Offset is beyond end of cache")
	default:
		// This read is an overlap of cache and src.
	}

	// This read request is fully satisfied only by combining bytes from
	// the cache with new bytes from src. However, we're not going to do that.
	// We just return the cache bytes, and let the caller decide if they want
	// to read more.
	n, err = s.fillFromCache(p, offset)
	// Now that we've got what we need from the cache,
	// we can nil it out. It'll never be used again.
	s.cache = nil
	// Any subsequent reads will be direct from src.
	r.readFn = s.readSrcDirect
	return n, err
}

// Done returns a channel that is closed when the Stream is
// sealed and all remaining readers are closed.
//
//	s.Seal()
//	select {
//	case <-s.Done():
//	  fmt.Println("All readers are closed")
//	  if err := s.Err(); err != nil {
//	    fmt.Println("But an error occurred:", err)
//	  }
//	default:
//	  fmt.Println("The stream still is being read from")
//	}
//
// IMPORTANT: Don't wait on the Done channel without also calling Stream.Seal,
// as you may end up in deadlock. The returned channel will never be closed
// unless Stream.Seal is invoked.
//
// Note that Stream.Err returning a non-nil value does not of itself indicate
// that all readers are closed. There could be other readers still consuming
// earlier parts of the cache.
//
// Note also that it's possible that even after the returned channel is closed,
// Stream may not have closed its underlying source reader. For example, if
// a Stream is created and immediately sealed, the channel returned by Done is
// closed, although the underlying source reader was never closed. The source
// reader is closed only by closing the final Reader instance that was active
// after Seal is invoked.
//
// See also: Stream.Filled.
func (s *Stream) Done() <-chan struct{} {
	return s.rdrsDoneCh
}

// Filled returns a channel that is closed when the underlying source reader
// returns an error, including io.EOF, or when the cache size limit configured
// via MaxCacheSize is exceeded, or when the source reader's Read method
// panics (see ErrSourcePanic). In each case the source reader is never read
// from again. If none of those happens, this channel is never closed.
//
// See also: Stream.Done.
func (s *Stream) Filled() <-chan struct{} {
	return s.srcDoneCh
}

// Size returns the current count of bytes read from the source reader.
// This value increases as readers read from the Stream.
//
// See also: Stream.Total.
func (s *Stream) Size() int {
	s.cMu.RLock()         // read lock
	defer s.cMu.RUnlock() // read unlock
	return s.size
}

// Total blocks until the Stream reaches a terminal state — the source is fully
// read (io.EOF), the source returns a non-EOF error, the cache size limit
// (see MaxCacheSize) is exceeded, or the source's Read method panics (see
// ErrSourcePanic) — and returns the number of bytes read from the source so
// far, along with any terminal error other than io.EOF. When the cache size
// limit or a panic is what ended the stream, the returned size may be less
// than the source's full length. If ctx is cancelled, zero and the context's cause
// error (per context.Cause) are returned. If the source returned a non-EOF
// error, that error and the number of bytes read are returned.
//
// Note that Total only returns if the channel returned by Stream.Filled
// is closed, but Total can return even if Stream.Done is not closed.
// That is to say, Total returning does not necessarily mean that all readers
// are closed.
//
// See also: Stream.Size, Stream.Err, Stream.Filled, Stream.Done.
func (s *Stream) Total(ctx context.Context) (size int, err error) {
	if ctx == nil {
		ctx = context.Background()
	}

	select {
	case <-ctx.Done():
		return 0, context.Cause(ctx)
	case <-s.srcDoneCh:
		// We don't need to lock here, because if srcDoneCh is
		// closed, it means that s.size and s.readErr are final.
		size = s.size
		if s.readErr != nil && !errors.Is(s.readErr, io.EOF) {
			err = s.readErr
		}

		return size, err
	}
}

// Err returns the first error (if any) that put the Stream into its terminal
// state: an error returned by the underlying source reader (which may be
// io.EOF), or ErrCacheLimit if the cache size limit (see MaxCacheSize) was
// exceeded, or ErrSourcePanic if the source reader's Read method panicked.
// Once the Stream is terminal, the source is never read from again, and the
// channel returned by Stream.Filled is closed.
func (s *Stream) Err() error {
	s.cMu.RLock()         // read lock
	defer s.cMu.RUnlock() // read unlock
	return s.readErr
}

// Seal is called to indicate that no more calls to NewReader are permitted.
// If there are no unclosed readers when Seal is invoked, the Stream.Done
// channel is closed, and the Stream is considered finished. Subsequent
// invocations are no-op.
func (s *Stream) Seal() {
	s.cMu.Lock()         // write lock
	defer s.cMu.Unlock() // write unlock

	if s.sealed {
		return
	}

	s.sealed = true
	if len(s.rdrs) == 0 {
		close(s.rdrsDoneCh)
	}
}

// Sealed returns true if Seal has been invoked.
func (s *Stream) Sealed() bool {
	s.cMu.RLock()         // read lock
	defer s.cMu.RUnlock() // read unlock
	return s.sealed
}

// close is invoked by Reader.Close to close itself. If the Stream
// is sealed and r is the final unclosed reader, this method closes
// the src reader, if it implements io.Closer, and then closes the
// channel returned by Stream.Done.
func (s *Stream) close(r *Reader) error {
	s.cMu.Lock() // write lock
	s.rdrs = removeElement(s.rdrs, r)
	// r is the final reader if it was the last one registered with a sealed
	// Stream. That can only be so once: a sealed Stream gets no new readers,
	// and Reader.Close gets here at most once per reader.
	final := s.sealed && len(s.rdrs) == 0
	s.cMu.Unlock() // write unlock

	if !final {
		return nil
	}

	// The write lock is deliberately not held from here on. The source's Close
	// is the caller's code: it may take a long time, during which the Stream's
	// other methods shouldn't have to wait; and it may itself call those
	// methods, which would then wait forever for a lock held by its own
	// caller.
	//
	// Nothing else is using the source: every reader is closed, and
	// Reader.Close waits for a Read that is in progress before it gets here.

	// Done is closed once the source is, even if the source's Close panics.
	defer close(s.rdrsDoneCh)

	if rc, ok := s.src.(io.Closer); ok {
		return rc.Close()
	}

	return nil
}

var _ io.ReadCloser = (*Reader)(nil)

// Reader is returned by Stream.NewReader. It implements io.ReadCloser; the
// caller must close the Reader when finished with it.
type Reader struct {
	// ctx is the context provided to Stream.NewReader. If non-nil,
	// every invocation of Reader.Read checks ctx for cancellation
	// before proceeding (and possibly later at other checkpoints).
	// Note that Reader.Close ignores ctx.
	ctx context.Context

	// readErr is the error that ended this Reader's reading: an error
	// returned by Reader.Read (the source's error, or ErrCacheLimit), or
	// ErrSourcePanic if the source panicked during a Read of this Reader.
	// Its non-nil value is returned by subsequent calls to Read. That is
	// to say: the same non-nil read error is returned every time.
	readErr error

	// s is the Reader's parent Stream.
	s *Stream

	// readFn is the func that Reader.Read invokes to read bytes.
	// Initially it is set to Stream.readMain, but if this reader
	// becomes the last man standing, this field may be set
	// to Stream.readSrcDirect.
	readFn readFunc

	// closeErr is the result of the first call to Reader.Close, and is
	// returned by any subsequent calls to Close. It is written inside
	// closeOnce, which is what makes it safe for a later Close to read.
	closeErr error

	// offset is the offset into the stream from which the next
	// call to Read will read. It is incremented by each Read.
	offset int

	// closeOnce guards Reader's Close method.
	closeOnce sync.Once

	// mu is held by Read for the whole of each call. Close takes it, before
	// it marks the Reader closed, to wait for a Read that is in progress.
	// So a Reader is never closed, nor removed from Stream.rdrs, while it
	// is reading; Stream.readMain relies on that. mu also guards closed.
	mu sync.Mutex

	// closed is set by Reader.Close. It is guarded by mu.
	closed bool
}

// Read reads from the stream. If a non-nil context was provided to Stream.NewReader
// to create this Reader, that context is checked at the start of each call
// to Read (and possibly at other checkpoints): if the context has been
// canceled, Read will return the context's error via context.Cause. That
// includes a Read that is waiting for another Reader's read of the source to
// finish: it returns when the context is canceled. (If the cancellation
// coincides with that Read getting its turn, it may instead return bytes
// that have just been cached, with a nil error; it doesn't go on to read
// from the source.) Note however that a Read that is itself reading from the
// Stream source blocks for as long as the source does, whatever happens to
// the context.
//
// If a previous invocation of Read failed, the same error is returned. That
// is the error it returned, which may be the source's error or ErrCacheLimit;
// or ErrSourcePanic, if the source's Read panicked during it. If this reader
// has already been closed via Reader.Close, Read will return ErrAlreadyClosed.
// These are checked in that order, after the context. So a closed Reader
// whose context is canceled returns the context's error, and a closed Reader
// whose earlier Read failed returns that failure, not ErrAlreadyClosed.
//
// Otherwise Read reads from Stream, which may return bytes from Stream's cache
// or new bytes from the source, or a combination of both. Note in particular
// that Read preferentially returns available bytes from the cache rather than
// waiting to read from the source, even if that means the returned n < len(p).
// This is in line with the io.Reader convention:
//
//	If some data is available but not len(p) bytes, Read conventionally
//	returns what is available instead of waiting for more.
//
// Use io.ReadFull or io.ReadAtLeast if you want to ensure that p is filled.
//
// Read must not be called concurrently with another Read of the same Reader.
// Reader.Close may be called while a Read is in progress: Close waits for
// that Read to return.
func (r *Reader) Read(p []byte) (n int, err error) {
	// Hold mu until Read returns, so that Close waits for this Read. The
	// unlock is deferred so that mu is released even if the source's Read
	// panics; otherwise a later Close would block forever.
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.ctx != nil {
		select {
		case <-r.ctx.Done():
			return 0, context.Cause(r.ctx)
		default:
		}
	}

	if r.readErr != nil {
		return 0, r.readErr
	}

	if r.closed {
		return 0, ErrAlreadyClosed
	}

	n, err = r.readFn(r, p, r.offset)
	r.readErr = err
	r.offset += n

	return n, err
}

// Close closes this Reader. If the parent Stream is not sealed, this method
// ultimately returns nil. If the parent Stream is sealed and this is the last
// remaining reader, the Stream's source reader is closed, if it implements
// io.Closer. At that point, the channel returned by Stream.Done is closed.
//
// If you don't want the source to be closed, wrap it via io.NopCloser before
// passing it to streamcache.New.
//
// The Stream doesn't hold its own lock while the source's Close method runs.
// So Stream.Size, Stream.Err and Stream.Sealed don't wait for the source's
// Close, however long it takes, and the source's Close may itself call them.
// The source's Close can still block itself, though. In particular:
//
//   - It must not wait for the channel returned by Stream.Done, which isn't
//     closed until the source's Close has returned.
//   - It must not call Close on the Reader that is being closed: that call
//     would wait forever for the Close that is calling it.
//   - Stream.Total waits there as it does anywhere, until the Stream reaches
//     a terminal state. If the source wasn't read to its end, that never
//     happens, so Total returns only when its own context is canceled.
//
// The Close operation proceeds even if the non-nil context provided to
// Stream.NewReader is cancelled. That is to say, Reader.Close ignores context.
//
// Note that subsequent calls to Close are no-op and return the same result
// as the first call.
//
// Close may be called from another goroutine while a Read of this Reader is
// in progress. Close then waits for that Read: when Close returns, no Read of
// this Reader is running, and no later Read reads from the Stream: see
// Reader.Read for what it returns. The Read that was in progress completes
// normally, and Close then behaves as described above.
//
// Because it waits, Close blocks for as long as that Read does. Close does
// not interrupt the Read. What does end it depends on what the Read is doing:
//
//   - If the Read is waiting for another Reader's read of the source to
//     finish, canceling the context provided to Stream.NewReader ends it.
//     So, to close such a Reader promptly, cancel its context, then call
//     Close.
//   - If the Read is itself blocked in the Stream's source, only the source
//     can end it, and Close may wait indefinitely. Canceling the context
//     doesn't help. To stop the Read, close the source directly: see
//     Stream.Source.
//
// To avoid waiting at all, call Close on its own goroutine.
//
// Close must not be called from code that a Read of the same Stream is
// waiting on. In particular, the source's Read method must not close the
// Reader that is reading it, nor any other Reader of the Stream that has a
// Read in progress: that Close would wait for a Read that, directly or
// indirectly, is waiting for the source's Read to return.
func (r *Reader) Close() error {
	r.closeOnce.Do(func() {
		// Take mu to wait for a Read that is in progress, and mark the
		// Reader closed while holding it: from here on, no Read of this
		// Reader is running, and any later Read finds the Reader closed.
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()

		// mu must not be held while calling s.close, which may call the
		// source's Close. If that Close were to read from this Reader, the
		// Read would wait for mu, which this goroutine would still hold.
		//
		// If s.close panics (e.g. because the source's Close panics),
		// closeOnce still considers Close done, and closeErr stays nil.
		r.closeErr = r.s.close(r)
	})

	// Subsequent calls to Close return the same result as the first call,
	// which may be nil.
	return r.closeErr
}

// removeElement returns a with the first occurrence of v removed, preserving
// the order of the other elements. It modifies a in place, and clears the
// element vacated at the end of a, so that a's backing array doesn't keep
// the removed element (or a duplicate pointer) reachable.
func removeElement[T any](a []*T, v *T) []*T {
	if i := slices.Index(a, v); i >= 0 {
		return slices.Delete(a, i, i+1)
	}
	return a
}
