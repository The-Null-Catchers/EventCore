package groups

import (
	"errors"
	"sort"
	"time"

	"github.com/The-Null-Catchers/EventCore/internal/storage"
)

type PartitionMetrics struct {
	Partition      int        `json:"partition"`
	Committed      int64      `json:"committed"`
	Latest         int64      `json:"high_watermark"`
	Oldest         int64      `json:"oldest_offset"`
	Lag            int64      `json:"lag"`
	Unavailable    int64      `json:"unavailable"`
	InFlight       bool       `json:"in_flight"`
	LeaseExpiresAt *time.Time `json:"lease_expires_at,omitempty"`
}

func partitionMetrics(g *group, p int, offset int64, bounds storage.Bounds, now time.Time) PartitionMetrics {
	v := PartitionMetrics{Partition: p, Committed: offset, Latest: bounds.Next, Oldest: bounds.Oldest, Lag: bounds.Next - offset}
	if offset < bounds.Oldest {
		v.Unavailable = bounds.Oldest - offset
	}
	if pending, ok := g.pending[p]; ok && pending.expires.After(now) && g.members[pending.member].After(now) {
		v.InFlight = true
		v.LeaseExpiresAt = &pending.expires
	}
	return v
}

type Metrics struct {
	Topic, Group string
	Members      int
	Consumed     uint64
	Partitions   []PartitionMetrics
}

// Metrics excludes expired memberships and leases without changing generations
// or writing metadata as a side effect of an observability scrape.
func (c *Coordinator) Metrics(w string) ([]Metrics, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := []Metrics{}
	now := c.now()
	for _, g := range c.groups {
		if g.state.Workspace != w {
			continue
		}
		m := Metrics{Topic: g.state.Topic, Group: g.state.Name, Consumed: g.consumed, Partitions: []PartitionMetrics{}}
		for _, until := range g.members {
			if until.After(now) {
				m.Members++
			}
		}
		for p, offset := range g.state.Offsets {
			bounds, err := c.broker.Bounds(w, g.state.Topic, p)
			if err != nil {
				return nil, err
			}
			if offset < 0 || offset > bounds.Next {
				return nil, errors.New("group committed offset is outside log high watermark")
			}
			m.Partitions = append(m.Partitions, partitionMetrics(g, p, offset, bounds, now))
		}
		sort.Slice(m.Partitions, func(i, j int) bool { return m.Partitions[i].Partition < m.Partitions[j].Partition })
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic == out[j].Topic {
			return out[i].Group < out[j].Group
		}
		return out[i].Topic < out[j].Topic
	})
	return out, nil
}

// Names lists group identities without expiring memberships or writing metadata.
func (c *Coordinator) Names(workspace, topic, after string, limit int) ([]string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	names := []string{}
	for _, g := range c.groups {
		if g.state.Workspace == workspace && g.state.Topic == topic && g.state.Name > after {
			names = append(names, g.state.Name)
		}
	}
	sort.Strings(names)
	if len(names) > limit {
		return names[:limit], true
	}
	return names, false
}
