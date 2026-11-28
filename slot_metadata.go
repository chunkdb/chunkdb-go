package chunkdb

import "slices"

// SlotFilters reports persisted identity separately from current display names.
// Each area has lower coordinates followed by upper coordinates. Area is set
// when there is exactly one area. Areas contains all distinct areas in server order.
// Columns and ColumnIDs are both nil for all columns. A nil name retains the
// position of a dropped ID; IDs never change when a column is renamed.
type SlotFilters struct {
	Area             []int64
	Areas            [][]int64
	Columns          []*string
	ColumnIDs        []uint64
	NoBefore, Chunks bool
	Fields           map[string]Reply
}

func parseSlotFilters(r Reply) (*SlotFilters, error) {
	bad := func() (*SlotFilters, error) { return nil, protocolErrorf("SHOW SLOTS", "invalid persisted filters") }
	if r.Kind != ReplyMap {
		return bad()
	}
	filters := &SlotFilters{Fields: make(map[string]Reply, len(r.Map))}
	for _, pair := range r.Map {
		if pair.Key.Kind != ReplyBulk {
			return bad()
		}
		filters.Fields[string(pair.Key.Bulk)] = cloneReply(pair.Value)
	}
	area, exists := r.Lookup("area")
	if !exists {
		return bad()
	}
	if area.Kind != ReplyNull {
		filters.Area = parseSlotArea(area)
		if filters.Area == nil {
			return bad()
		}
	}
	areas, hasAreas := r.Lookup("areas")
	if !hasAreas {
		if filters.Area != nil {
			filters.Areas = [][]int64{slices.Clone(filters.Area)}
		}
	} else if areas.Kind == ReplyArray {
		if len(areas.Array) == 0 || len(areas.Array) > 64 {
			return bad()
		}
		filters.Areas = make([][]int64, 0, len(areas.Array))
		for _, item := range areas.Array {
			bounds := parseSlotArea(item)
			if bounds == nil {
				return bad()
			}
			if n := len(filters.Areas); n != 0 {
				previous := filters.Areas[n-1]
				if len(previous) != len(bounds) || slices.Compare(previous, bounds) >= 0 {
					return bad()
				}
			}
			filters.Areas = append(filters.Areas, bounds)
		}
		if (len(filters.Areas) == 1 && !slices.Equal(filters.Area, filters.Areas[0])) ||
			(len(filters.Areas) > 1 && filters.Area != nil) {
			return bad()
		}
	} else if areas.Kind != ReplyNull || filters.Area != nil {
		return bad()
	}
	names, hasNames := r.Lookup("columns")
	ids, hasIDs := r.Lookup("column_ids")
	if !hasNames || !hasIDs {
		return bad()
	}
	if names.Kind == ReplyNull || ids.Kind == ReplyNull {
		if names.Kind != ReplyNull || ids.Kind != ReplyNull {
			return bad()
		}
	} else {
		if names.Kind != ReplyArray || ids.Kind != ReplyArray || len(names.Array) == 0 || len(names.Array) != len(ids.Array) {
			return bad()
		}
		filters.Columns = make([]*string, len(names.Array))
		filters.ColumnIDs = make([]uint64, len(ids.Array))
		seen := map[uint64]bool{}
		for i, value := range names.Array {
			if value.Kind != ReplyNull {
				if value.Kind != ReplyBulk || !isName(string(value.Bulk)) {
					return bad()
				}
				name := string(value.Bulk)
				filters.Columns[i] = &name
			}
			n, ok := ids.Array[i].Uint64()
			if !ok || n == 0 || seen[n] {
				return bad()
			}
			seen[n] = true
			filters.ColumnIDs[i] = n
		}
	}
	for key, target := range map[string]*bool{"no_before": &filters.NoBefore, "chunks": &filters.Chunks} {
		value, exists := r.Lookup(key)
		if !exists || value.Kind != ReplyBoolean {
			return bad()
		}
		*target = value.Bool
	}
	return filters, nil
}

func parseSlotArea(r Reply) []int64 {
	if r.Kind != ReplyArray || (len(r.Array) != 4 && len(r.Array) != 6) {
		return nil
	}
	area := make([]int64, len(r.Array))
	for i, value := range r.Array {
		n, ok := value.Int64()
		if !ok {
			return nil
		}
		area[i] = n
	}
	dims := len(area) / 2
	for i := range dims {
		if area[i] > area[dims+i] {
			return nil
		}
	}
	return area
}
