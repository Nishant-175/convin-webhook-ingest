package stats_test

import (
	"sync"
	"testing"

	"github.com/convin/webhook-ingest/internal/stats"
)

func TestCacheRecordAccumulates(t *testing.T) {
	c := stats.NewCache()

	c.Record("acc_1", 30)
	c.Record("acc_1", 12)
	c.Record("acc_2", 5)

	got := c.Get("acc_1")
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("acc_1: got %+v, want CallCount=2 TotalDurationSec=42", got)
	}

	other := c.Get("acc_2")
	if other.CallCount != 1 || other.TotalDurationSec != 5 {
		t.Fatalf("acc_2: got %+v, want CallCount=1 TotalDurationSec=5", other)
	}
}

func TestCacheGetUnknownAccountIsZero(t *testing.T) {
	c := stats.NewCache()
	if got := c.Get("nobody"); got.CallCount != 0 || got.TotalDurationSec != 0 {
		t.Fatalf("got %+v, want zero value", got)
	}
}

func TestCacheSeed(t *testing.T) {
	c := stats.NewCache()

	c.Seed("acc_1", 100, 5000)
	got := c.Get("acc_1")
	if got.CallCount != 100 || got.TotalDurationSec != 5000 {
		t.Fatalf("after Seed: got %+v, want CallCount=100 TotalDurationSec=5000", got)
	}

	// Record on top of a seeded value should accumulate.
	c.Record("acc_1", 10)
	got = c.Get("acc_1")
	if got.CallCount != 101 || got.TotalDurationSec != 5010 {
		t.Fatalf("after Record on seed: got %+v, want CallCount=101 TotalDurationSec=5010", got)
	}
}

func TestCacheRecordConcurrent(t *testing.T) {
	// This test is meaningful when run with `go test -race`.
	c := stats.NewCache()

	const goroutines = 50
	const iterations = 100

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				c.Record("acc_race", 1)
			}
		}()
	}
	wg.Wait()

	got := c.Get("acc_race")
	want := int64(goroutines * iterations)
	if got.CallCount != want {
		t.Fatalf("CallCount = %d, want %d", got.CallCount, want)
	}
	if got.TotalDurationSec != want {
		t.Fatalf("TotalDurationSec = %d, want %d", got.TotalDurationSec, want)
	}
}
