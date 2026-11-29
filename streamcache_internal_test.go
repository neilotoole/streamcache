package streamcache

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestReadFinal_OffsetBeyondSize_Panics covers readFinal's defensive guard
// against a read offset beyond the number of bytes read from src. A reader's
// offset only advances by bytes it was handed, all of which were first
// counted in Stream.size, so the guard is unreachable through the public
// API. The test calls readFinal directly with an impossible offset, to check
// that a future change that breaks that invariant fails loudly.
func TestReadFinal_OffsetBeyondSize_Panics(t *testing.T) {
	t.Parallel()

	s := New(strings.NewReader("abc"))
	r := s.NewReader(context.Background())
	s.Seal()
	require.Equal(t, 0, s.size)

	require.PanicsWithValue(t, "Offset is beyond end of cache", func() {
		_, _ = s.readFinal(r, make([]byte, 1), s.size+1)
	})
}

// TestRemoveElement covers removeElement, including the case where v isn't
// in the slice, which Stream never hits: it only removes Readers it holds.
func TestRemoveElement(t *testing.T) {
	t.Parallel()

	a, b, c := new(int), new(int), new(int)

	got := removeElement([]*int{a, b, c}, b)
	require.Equal(t, []*int{a, c}, got)

	got = removeElement([]*int{a, c}, b)
	require.Equal(t, []*int{a, c}, got, "v not present: slice unchanged")

	got = removeElement([]*int{}, a)
	require.Empty(t, got)
}
