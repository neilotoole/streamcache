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
// Elements are compared by identity: require.Equal would compare what the
// pointers point to, and so couldn't tell which element was removed.
func TestRemoveElement(t *testing.T) {
	t.Parallel()

	a, b, c := new(int), new(int), new(int)

	requireSameElements := func(t *testing.T, want, got []*int) {
		t.Helper()
		require.Len(t, got, len(want))
		for i := range want {
			require.Same(t, want[i], got[i], "element %d", i)
		}
	}

	backing := []*int{a, b, c}
	got := removeElement(backing, b)
	requireSameElements(t, []*int{a, c}, got)
	require.Nil(t, backing[2], "vacated element must be cleared, so it isn't kept reachable")

	got = removeElement([]*int{a, b, c}, a)
	requireSameElements(t, []*int{b, c}, got)

	got = removeElement([]*int{a, b, c}, c)
	requireSameElements(t, []*int{a, b}, got)

	got = removeElement([]*int{a, c}, b)
	requireSameElements(t, []*int{a, c}, got)

	got = removeElement([]*int{}, a)
	require.Empty(t, got)
}
