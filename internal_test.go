package streamcache

// internal_test.go contains functions that
// expose internal state for testing.

// ReaderOffset returns the current offset of the reader.
func ReaderOffset(r *Reader) int {
	return r.offset
}

// CacheInternal returns c's internal cache byte slice.
func CacheInternal(c *Stream) []byte {
	return c.cache
}

// ReaderReading reports whether a call to r.Read is in progress.
func ReaderReading(r *Reader) bool {
	if r.mu.TryLock() {
		r.mu.Unlock()
		return false
	}
	return true
}
