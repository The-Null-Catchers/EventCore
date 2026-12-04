package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/The-Null-Catchers/EventCore/internal/groups"
	"github.com/The-Null-Catchers/EventCore/internal/storage"
)

func summarize(samples []time.Duration) (float64, float64, float64) {
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	at := func(p float64) float64 {
		return float64(samples[int(math.Ceil(float64(len(samples))*p))-1]) / float64(time.Microsecond)
	}
	return at(0.50), at(0.95), at(0.99)
}

// TestPortfolioWorkload is opt-in. Failures abort the run instead of selecting
// only the successful operations for a performance claim.
func TestPortfolioWorkload(t *testing.T) {
	if os.Getenv("EVENTCORE_BENCHMARK") != "1" {
		t.Skip("set EVENTCORE_BENCHMARK=1 for the controlled synthetic workload")
	}
	broker, err := storage.Open(t.TempDir(), 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	const workspace = "demo"
	const source = "bench-orders"
	const archive = "bench-archive"
	for _, name := range []string{source, archive} {
		if err := broker.Create(storage.Topic{Workspace: workspace, Name: name, Partitions: 1}); err != nil {
			t.Fatal(err)
		}
	}
	coord, err := groups.New(broker, &testStore{}, time.Minute, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	const warmup, measured = 100, 1000
	payload := json.RawMessage("\"" + strings.Repeat("a", 1022) + "\"")
	for i := 0; i < warmup; i++ {
		if _, err := broker.Publish(workspace, source, storage.Input{Type: "order.test", Data: payload}); err != nil {
			t.Fatal(err)
		}
	}
	before, err := broker.Bounds(workspace, source, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := coord.Create(workspace, source, "slow", "latest"); err != nil {
		t.Fatal(err)
	}
	var samples []time.Duration
	start := time.Now()
	for i := 0; i < measured; i++ {
		began := time.Now()
		if _, err := broker.Publish(workspace, source, storage.Input{Type: "order.test", Data: payload}); err != nil {
			t.Fatal(err)
		}
		samples = append(samples, time.Since(began))
	}
	publish := time.Since(start)
	p50, p95, p99 := summarize(samples)
	after, err := broker.Bounds(workspace, source, 0)
	if err != nil {
		t.Fatal(err)
	}
	lagging, err := coord.Inspect(workspace, source, "slow")
	if err != nil || lagging.Lag[0] != measured {
		t.Fatal(lagging, err)
	}
	first, err := coord.Join(workspace, source, "slow", "bench")
	if err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	var consumed int
	samples = nil
	for consumed < measured {
		began := time.Now()
		batches, err := coord.Pull(workspace, source, "slow", "bench", first.Epoch, 100)
		if err != nil || len(batches) != 1 || len(batches[0].Events) == 0 {
			t.Fatal(len(batches), err)
		}
		delivery := batches[0]
		if consumed == 0 {
			second, err := coord.Pull(workspace, source, "slow", "bench", first.Epoch, 100)
			if err != nil || len(second) != 0 {
				t.Fatal("leased slow partition should be unavailable for another pull", err)
			}
		}
		if err := coord.Ack(workspace, source, "slow", "bench", first.Epoch, 0, delivery.Token, false); err != nil {
			t.Fatal(err)
		}
		consumed += len(delivery.Events)
		samples = append(samples, time.Since(began))
	}
	consume := time.Since(start)
	c50, c95, c99 := summarize(samples)
	drained, err := coord.Inspect(workspace, source, "slow")
	if err != nil || drained.Lag[0] != 0 {
		t.Fatal(drained, err)
	}
	handler := (&Server{Broker: broker, Groups: coord, Auth: testAuth{}}).Handler()
	start = time.Now()
	samples = nil
	for offset := warmup; offset < warmup+measured; offset += 100 {
		data := fmt.Sprintf("{\"partition\":0,\"offset\":%d,\"end_offset\":%d,\"target\":\"%s\",\"replay_id\":\"bench\",\"limit\":100,\"confirm\":true}", offset, warmup+measured, archive)
		began := time.Now()
		r := request(handler, http.MethodPost, "/v1/topics/"+source+"/replay", "admin", data)
		if r.Code != 200 {
			t.Fatal(r.Code, r.Body)
		}
		samples = append(samples, time.Since(began))
	}
	replay := time.Since(start)
	r50, r95, r99 := summarize(samples)
	copied, err := broker.Bounds(workspace, archive, 0)
	if err != nil || copied.Events != measured {
		t.Fatal(copied, err)
	}
	originalFloor := broker.MinFreeBytes
	broker.MinFreeBytes = math.MaxInt64
	_, rejected := broker.Publish(workspace, source, storage.Input{Type: "order.test", Data: payload})
	broker.MinFreeBytes = originalFloor
	if !errors.Is(rejected, storage.ErrUnavailable) {
		t.Fatal("configured reserve should reject publish", rejected)
	}
	final, err := broker.Bounds(workspace, source, 0)
	if err != nil || after != final {
		t.Fatal("pressure probe changed retained partition bounds", final, err)
	}
	t.Logf("topics=2 partitions_per_topic=1 concurrent_producers=1 warmup=%d measured=%d data_bytes=%d errors=0", warmup, measured, len(payload))
	t.Logf("publish_events_per_second=%.2f publish_us_p50=%.2f publish_us_p95=%.2f publish_us_p99=%.2f segment_growth_bytes=%d", float64(measured)/publish.Seconds(), p50, p95, p99, after.Bytes-before.Bytes)
	t.Logf("consume_events_per_second=%.2f pull_ack_batch_us_p50=%.2f pull_ack_batch_us_p95=%.2f pull_ack_batch_us_p99=%.2f lag_before=%d lag_after=%d lease_blocks_second_pull=true", float64(consumed)/consume.Seconds(), c50, c95, c99, lagging.Lag[0], drained.Lag[0])
	t.Logf("replay_events_per_second=%.2f replay_page_us_p50=%.2f replay_page_us_p95=%.2f replay_page_us_p99=%.2f pressure_rejections=1 offsets_unchanged=true", float64(copied.Events)/replay.Seconds(), r50, r95, r99)
}
