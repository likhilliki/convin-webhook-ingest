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

func TestCacheRecordIsSafeForConcurrentWriters(t *testing.T) {
	c := stats.NewCache()
	const writers = 100
	const recordsPerWriter = 100

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < recordsPerWriter; j++ {
				c.Record("acc_concurrent", 3)
			}
		}()
	}
	wg.Wait()

	got := c.Get("acc_concurrent")
	want := int64(writers * recordsPerWriter)
	if got.CallCount != want || got.TotalDurationSec != want*3 {
		t.Fatalf("got %+v, want CallCount=%d TotalDurationSec=%d", got, want, want*3)
	}
}

func TestCacheSetIfAbsentDoesNotOverwriteExistingValue(t *testing.T) {
	c := stats.NewCache()
	c.Record("acc_1", 10)
	c.SetIfAbsent("acc_1", stats.AccountStats{CallCount: 99, TotalDurationSec: 99})

	if got := c.Get("acc_1"); got.CallCount != 1 || got.TotalDurationSec != 10 {
		t.Fatalf("got %+v, want existing value", got)
	}
}
