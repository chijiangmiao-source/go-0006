package store

import (
	"fmt"
	"sync"
	"time"
)

type FixedClock struct {
	mu  sync.Mutex
	now time.Time
}

func NewFixedClock(now time.Time) *FixedClock {
	return &FixedClock{now: now.UTC()}
}

func (c *FixedClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *FixedClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type SequenceIDs struct {
	mu   sync.Mutex
	next map[string]int
}

func NewSequenceIDs() *SequenceIDs {
	return &SequenceIDs{next: map[string]int{}}
}

func (g *SequenceIDs) NewID(prefix string) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.next[prefix]++
	return fmt.Sprintf("%s-%06d", prefix, g.next[prefix])
}
