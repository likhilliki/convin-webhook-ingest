// Package stats keeps a hot-path, in-memory view of per-account call totals.
//
// The durable copy of these numbers lives in Postgres; this cache exists so
// the stats endpoint does not hit the database on every read.
package stats

import "sync"

// AccountStats is a point-in-time view of one account's totals.
type AccountStats struct {
	CallCount        int64
	TotalDurationSec int64
}

// Cache holds per-account running totals.
type Cache struct {
	mu sync.RWMutex
	m  map[string]*AccountStats
}

// NewCache returns an empty cache.
func NewCache() *Cache {
	return &Cache{m: make(map[string]*AccountStats)}
}

// Get returns a snapshot of an account's totals. Unknown accounts read as zero.
func (c *Cache) Get(accountID string) AccountStats {
	value, _ := c.Lookup(accountID)
	return value
}

// Lookup returns an account snapshot and whether it is present in the cache.
func (c *Cache) Lookup(accountID string) (AccountStats, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	s, ok := c.m[accountID]
	if !ok {
		return AccountStats{}, false
	}
	return *s, true
}

// SetIfAbsent fills a cold cache without overwriting a concurrent update.
func (c *Cache) SetIfAbsent(accountID string, value AccountStats) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, ok := c.m[accountID]; ok {
		return
	}
	valueCopy := value
	c.m[accountID] = &valueCopy
}

// Load replaces the cache with durable aggregates during service startup.
func (c *Cache) Load(all map[string]AccountStats) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.m = make(map[string]*AccountStats, len(all))
	for accountID, value := range all {
		valueCopy := value
		c.m[accountID] = &valueCopy
	}
}

// Record folds one completed call into an account's running totals.
func (c *Cache) Record(accountID string, durationSec int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.m[accountID]
	if !ok {
		s = &AccountStats{}
		c.m[accountID] = s
	}
	s.CallCount++
	s.TotalDurationSec += int64(durationSec)
}
