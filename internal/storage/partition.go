package storage

import "fmt"

type Partition struct {
	Layout       Layout
	Index, Count int
}

type groupSpan struct{ start, end, groups int }

// Assign contiguous ranges before pruning. Concatenating partitions in order
// preserves file and row order even when the predicate drops entire groups.
func (s *parquetSource) split(p Partition) error {
	if p.Count <= 0 || p.Index < 0 || p.Index >= p.Count || len(p.Layout.FileGroups) != len(s.paths) {
		return fmt.Errorf("scan: invalid partition %d/%d or changed file count", p.Index, p.Count)
	}
	n := p.Layout.Groups()
	boundary := func(i int) int { return i*(n/p.Count) + min(i, n%p.Count) }
	start, end := boundary(p.Index), boundary(p.Index+1)
	paths := s.paths
	s.paths = nil
	for i, count := range p.Layout.FileGroups {
		groups := int(count)
		if start < groups && end > 0 && groups > 0 && start < end {
			s.paths = append(s.paths, paths[i])
			s.spans = append(s.spans, groupSpan{max(0, start), min(groups, end), groups})
		}
		start -= groups
		end -= groups
	}
	if len(s.paths) == 0 {
		// An empty partition still needs an Arrow schema.
		s.paths = paths[:1]
		s.spans = []groupSpan{{groups: int(p.Layout.FileGroups[0])}}
	}
	return nil
}
