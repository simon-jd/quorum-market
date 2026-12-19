//go:build darwin || linux

package order

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"runtime/pprof"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/simon-jd/quorum-market/internal/auth"
	"github.com/simon-jd/quorum-market/internal/busywait"
	"github.com/simon-jd/quorum-market/internal/kv"
	"github.com/simon-jd/quorum-market/internal/orders"
)

const (
	customers = 39_000
	workers   = 24
	warmup    = 240
	measured  = 6_000
)

type historyCluster struct {
	stores []*kv.Store
	db     *kv.Client
	url    string
	http   *http.Client
}

// Use the Compose core-db topology and delays. The listeners have to exist
// before we can assign peers. All coordinators use real replication clients.
func startHistoryCluster(b *testing.B) *historyCluster {
	c := &historyCluster{}
	var nodes [3]*httptest.Server
	for i := range nodes {
		nodes[i] = httptest.NewUnstartedServer(nil)
	}
	for i, node := range nodes {
		cfg := kv.Config{
			NodeID: fmt.Sprintf("node-%d", i), Mode: kv.ModeLeaderless,
			ReadQuorum: 2, WriteQuorum: 2, ReadRepair: true,
			ReadDelay: 2 * time.Millisecond, WriteDelay: 5 * time.Millisecond,
			RPCTimeout: 5 * time.Second,
		}
		for j, peer := range nodes {
			if j != i {
				cfg.Peers = append(cfg.Peers, "http://"+peer.Listener.Addr().String())
			}
		}
		if err := cfg.Validate(); err != nil {
			b.Fatal(err)
		}
		store := kv.NewStore(cfg.NodeID)
		c.stores = append(c.stores, store)
		svc := kv.NewService(cfg, store, kv.NewReplicator(cfg.RPCTimeout))
		node.Config.Handler = kv.NewServer(svc, kv.NewTxnManager(time.Minute), busywait.Config{}, false).Routes()
		node.Start()
		b.Cleanup(node.Close)
	}
	c.db = kv.NewClient("core-db", nodes[0].URL, 500*time.Millisecond, 5*time.Second)
	api := httptest.NewServer(NewServer(NewService(c.db, nil)).Routes())
	b.Cleanup(api.Close)
	c.url = api.URL + "/orders?limit=50"
	c.http = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: workers}}
	b.Cleanup(c.http.CloseIdleConnections)
	return c
}

func historyRecords(customer int) []Order {
	id := fmt.Sprintf("customer-%08d", customer)
	out := make([]Order, 4+customer%13)
	for j := range out {
		n := customer*16 + j
		placed := time.UnixMilli(1_730_000_000_000 + int64(j*86_400_000+customer)).UTC()
		record := Order{
			OrderID:    fmt.Sprintf("ord-%d-%012x", placed.UnixMilli(), n),
			CustomerID: id, CartID: fmt.Sprintf("cart-%d", n), Status: StatusPlaced,
			TotalPrice: float64(2500+n%25000) / 100, TotalWeight: float64(50+n%750) / 10,
			PlacedAt: placed, UpdatedAt: placed,
		}
		for k := 0; k < 2+n%4; k++ {
			record.Items = append(record.Items, orders.Item{
				ProductID: fmt.Sprintf("sku-%05d", (n*37+k)%50_000), Quantity: 1 + (n+k)%3,
			})
		}
		out[j] = record
	}
	return out
}

func encodeHistory(b *testing.B, v any) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		b.Fatal(err)
	}
	return data
}

type historyOp struct {
	customer string
	want     []byte
	write    kv.Entry
}

// Separate write keys let the oracle check every byte, regardless of scheduling.
// No read can be satisfied without an HTTP request to the order service.
func historyTrace(b *testing.B) []historyOp {
	rng := rand.New(rand.NewPCG(42, 17))
	trace := make([]historyOp, warmup+measured)
	for i := range trace {
		if i%10 == 0 {
			o := historyRecords(customers + i)[0]
			trace[i].write = kv.Entry{Key: Key(o.CustomerID, o.OrderID), Value: string(encodeHistory(b, o)), Version: 1, Origin: "node-0"}
			continue
		}
		rows := historyRecords(rng.IntN(customers))
		slices.Reverse(rows)
		trace[i].customer = rows[0].CustomerID
		trace[i].want = encodeHistory(b, map[string]any{"customerId": rows[0].CustomerID, "count": len(rows), "orders": rows})
	}
	return trace
}

func (c *historyCluster) execute(ctx context.Context, op historyOp) error {
	if op.write.Key != "" {
		version, err := c.db.Put(ctx, op.write.Key, op.write.Value)
		if err != nil {
			return err
		}
		if version != op.write.Version {
			return fmt.Errorf("put returned unexpected version %d", version)
		}
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return err
	}
	req.Header.Set(auth.CustomerIDHeader, op.customer)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK || !bytes.Equal(bytes.TrimSpace(raw), op.want) {
		return fmt.Errorf("history mismatch for %s, status %d", op.customer, resp.StatusCode)
	}
	return nil
}

func (c *historyCluster) replay(b *testing.B, ops []historyOp) ([]time.Duration, time.Duration) {
	times := make([]time.Duration, len(ops))
	begin := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(workers)
	for w := range workers {
		done.Go(func() {
			ready.Done()
			<-begin
			for i := w; i < len(ops); i += workers {
				start := time.Now()
				if err := c.execute(b.Context(), ops[i]); err != nil {
					b.Error(err)
					return
				}
				times[i] = time.Since(start)
			}
		})
	}
	ready.Wait()
	start := time.Now()
	close(begin)
	done.Wait()
	return times, time.Since(start)
}

func (c *historyCluster) drain(b *testing.B, ops []historyOp) int {
	missing := 0
	deadline := time.Now().Add(5 * time.Second)
	for _, op := range ops {
		if op.write.Key == "" {
			continue
		}
		copies := 0
		for _, store := range c.stores {
			for {
				got, ok := store.Get(op.write.Key)
				if ok && got != op.write {
					b.Fatalf("replica mismatch for key %s", op.write.Key)
				}
				if ok {
					copies++
					break
				}
				if time.Now().After(deadline) {
					missing++
					break
				}
				time.Sleep(time.Millisecond)
			}
		}
		if copies < 2 {
			b.Fatalf("write below quorum for key %s", op.write.Key)
		}
	}
	time.Sleep(250 * time.Millisecond)
	return missing
}

func historyCPU(b *testing.B) float64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		b.Fatal(err)
	}
	return float64(ru.Utime.Nano()+ru.Stime.Nano()) / 1e9
}

func percentiles(d []time.Duration) []float64 {
	slices.Sort(d)
	var result []float64
	for _, p := range []int{500, 950, 990, 999, 1000} {
		result = append(result, float64(d[(len(d)*p+999)/1000-1])/1e6)
	}
	return result
}

// BenchmarkOrderHistory executes one fixed closed-loop workload per iteration.
// The HISTORY line reports application metrics. Go's ns/op includes setup.
func BenchmarkOrderHistory(b *testing.B) {
	old := slog.Default()
	var logOutput io.Writer = io.Discard
	if os.Getenv("HISTORY_LOG") != "" {
		logOutput = os.Stderr
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(logOutput, nil)))
	b.Cleanup(func() { slog.SetDefault(old) })
	for b.Loop() {
		c := startHistoryCluster(b)
		for i := range customers {
			for _, o := range historyRecords(i) {
				entry := kv.Entry{Key: Key(o.CustomerID, o.OrderID), Value: string(encodeHistory(b, o)), Version: 1, Origin: "node-0"}
				for _, store := range c.stores {
					if !store.Apply(entry) {
						b.Fatalf("duplicate seed key %s", entry.Key)
					}
				}
			}
		}
		trace := historyTrace(b)
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		live := before.HeapAlloc
		c.replay(b, trace[:warmup])
		warmMissing := c.drain(b, trace[:warmup])
		path := os.Getenv("HISTORY_CPU")
		if path != "" {
			f, err := os.Create(path)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { f.Close() })
			if err := pprof.StartCPUProfile(f); err != nil {
				b.Fatal(err)
			}
		}
		runtime.ReadMemStats(&before)
		cpu := historyCPU(b)
		all, wall := c.replay(b, trace[warmup:])
		cpu = historyCPU(b) - cpu
		runtime.ReadMemStats(&after)
		if path != "" {
			pprof.StopCPUProfile()
		}
		missing := c.drain(b, trace[warmup:])
		if b.Failed() {
			b.FailNow()
		}
		var reads, writes []time.Duration
		for i, latency := range all {
			if trace[warmup+i].write.Key == "" {
				reads = append(reads, latency)
			} else {
				writes = append(writes, latency)
			}
		}
		fmt.Printf("\nHISTORY %s\n", encodeHistory(b, map[string]any{
			"read_ms": percentiles(reads), "write_ms": percentiles(writes), "mixed_ms": percentiles(all),
			"warmup_missing": warmMissing, "missing": missing,
			"reads": len(reads), "writes": len(writes), "seconds": wall.Seconds(), "ops_s": measured / wall.Seconds(),
			"cpu_s": cpu, "live_bytes": live, "alloc_bytes": after.TotalAlloc - before.TotalAlloc,
			"gc": after.NumGC - before.NumGC, "gc_pause_ns": after.PauseTotalNs - before.PauseTotalNs,
		}))
		if missing+warmMissing != 0 {
			b.Fatalf("replication did not converge for %d writes", missing+warmMissing)
		}
	}
}
