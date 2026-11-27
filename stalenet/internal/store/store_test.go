package store

import "testing"

func TestHistogramHandlesNegativeAndGrowth(t *testing.T) {
	h := Histogram{BucketMs: 100}
	// Negative deltas (clock races) must land in bucket 0, not panic.
	h.add(-503)
	h.add(0)
	h.add(99)
	if len(h.Counts) != 1 || h.Counts[0] != 3 {
		t.Fatalf("negative/zero/small values must all land in bucket 0, got %v", h.Counts)
	}
	// A large value grows the bucket slice.
	h.add(2500)
	if len(h.Counts) != 26 || h.Counts[25] != 1 {
		t.Fatalf("expected bucket 25 to hold the 2500ms sample, got len=%d last=%d", len(h.Counts), h.Counts[len(h.Counts)-1])
	}
}
