package kv

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// Reference implementation sorts the entire live set before applying the
// bound. For prefixes that fit, this is the original map scan's exact result.
func fullScan(rows map[string]Entry, prefix string, limit int) []Entry {
	if limit <= 0 {
		limit = 1000
	}
	now := time.Now()
	var want []Entry
	for key, e := range rows {
		if strings.HasPrefix(key, prefix) && !e.Expired(now) {
			want = append(want, e)
		}
	}
	slices.SortFunc(want, func(a, b Entry) int { return strings.Compare(a.Key, b.Key) })
	return want[max(0, len(want)-limit):]
}

func TestScanDifferential(t *testing.T) {
	s := NewStore("local")
	model := make(map[string]Entry)
	rng := rand.New(rand.NewPCG(37, 81))
	prefixes := []string{"", "order:", "order:7:", "order:7;", "x\xff", "\xff", "\xff\xff", "\x00", "订单:"}
	check := func() {
		t.Helper()
		for _, prefix := range prefixes {
			for _, limit := range []int{1, 50, 0} {
				want := fullScan(model, prefix, limit)
				if got := s.Scan(prefix, limit); !slices.Equal(got, want) {
					t.Fatalf("scan %q limit %d disagrees with full sort (%d vs %d entries)", prefix, limit, len(got), len(want))
				}
			}
		}
	}
	for _, prefix := range prefixes {
		if prefix != "" {
			model[prefix] = s.CoordinatorWrite(prefix, "boundary", 0)
		}
	}
	check()
	for i := range 12_000 {
		key := fmt.Sprintf("%s%04d", prefixes[rng.IntN(len(prefixes))], rng.IntN(900))
		prev := model[key]
		if i%3 == 0 {
			v := s.CoordinatorWrite(key, "local", 0)
			if v.Version != prev.Version+1 {
				t.Fatalf("wrong next version for %q", key)
			}
			model[key] = v
		} else {
			e := Entry{Key: key, Version: int64(1 + rng.IntN(9)), Origin: "peer", Value: "replica"}
			if i%5 == 0 {
				e.ExpiresAt = 1
			}
			accept := e.Newer(prev)
			if s.Apply(e) != accept || s.Apply(e) {
				t.Fatalf("incorrect replication or duplicate handling for %q", key)
			}
			if accept {
				model[key] = e
			}
		}
		if i%1500 == 1499 {
			check()
			for k, e := range model {
				if e.ExpiresAt != 0 {
					delete(model, k)
				}
			}
			s.Sweep()
			check()
		}
	}
}

func TestScanBoundsAfterQuorumMerge(t *testing.T) {
	nodes := newCluster(t, ModeLeaderless, 3, 2, 3)
	for i, keys := range []string{"ad", "bd", "ce"} {
		for _, k := range keys {
			nodes[i].svc.store.Apply(Entry{Key: "order:" + string(k), Version: int64(i + 1), Origin: nodes[i].cfg.NodeID})
		}
	}
	got, err := nodes[0].svc.Scan(t.Context(), "order:", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Key != "order:d" || got[0].Version != 2 || got[1].Key != "order:e" {
		t.Fatalf("merged limit lost latest keys or version: %+v", got)
	}
}

func TestConcurrentScansAndWrites(t *testing.T) {
	s := NewStore("store")
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Go(func() {
			for i := range 1_000 {
				key := fmt.Sprintf("order:%d:%04d", worker, i)
				s.CoordinatorWrite(key, "placed", 0)
				s.Apply(Entry{Key: key, Version: 2, Value: "shipped"})
				if i%25 == 0 {
					s.Apply(Entry{Key: "old:" + key, Version: 1, ExpiresAt: 1})
					s.Sweep()
					rows := s.Scan("order:", 50)
					for j, e := range rows {
						if !strings.HasPrefix(e.Key, "order:") || (j > 0 && rows[j-1].Key >= e.Key) {
							t.Errorf("out-of-order, duplicate or unrelated key %s", e.Key)
							return
						}
					}
				}
			}
		})
	}
	wg.Wait()
	for worker := range 8 {
		rows := s.Scan(fmt.Sprintf("order:%d:", worker), 1000)
		if len(rows) != 1000 {
			t.Fatalf("worker %d has %d records", worker, len(rows))
		}
		for _, row := range rows {
			if row.Version != 2 || row.Value != "shipped" {
				t.Fatalf("lost replicated update: %+v", row)
			}
		}
	}
}
