// Overlay for pkg/storage/ingest/reader_test.go.
package ingest

import (
	"encoding/json"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/grafana/mimir/pkg/util/testkafka"
)

func TestReplayBoundaryOracle(t *testing.T) {
	const topic = "test-topic"
	const p = int32(1)
	ctx := t.Context()
	cluster, addr := testkafka.CreateClusterWithoutCustomConsumerGroupsSupport(t, p+1, topic)
	cl := newKafkaProduceClient(t, addr, withWriteTimeout(3*time.Hour))
	tail := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	produceRecordWithTimestamp(ctx, t, cl, topic, p, []byte("tail"), tail)

	// Force every timestamp lookup to miss, leaving partition start/end intact.
	var mu sync.Mutex
	var lookups []int64
	cluster.ControlKey(int16(kmsg.ListOffsets), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		req := kreq.(*kmsg.ListOffsetsRequest)
		ts := req.Topics[0].Partitions[0].Timestamp
		if ts <= 0 {
			return nil, nil, false
		}
		mu.Lock()
		lookups = append(lookups, ts)
		mu.Unlock()
		res := req.ResponseKind().(*kmsg.ListOffsetsResponse)
		res.Default()
		res.Topics = []kmsg.ListOffsetsResponseTopic{{Topic: topic, Partitions: []kmsg.ListOffsetsResponseTopicPartition{{Partition: p, Offset: -1, Timestamp: -1}}}}
		return res, nil, true
	})

	type result struct {
		Start, Last int64
		Lookups     []int64
	}
	// Exact millisecond, clock +1 ns, replay period +1 ns.
	var results []result
	for _, c := range []struct{ delta, extra time.Duration }{{0, 0}, {1, 0}, {0, 1}} {
		replayNow = tail.Add(time.Hour + c.delta)
		r := createReader(t, addr, topic, p, newTestConsumer(1),
			withConsumeFromPositionAtStartup(consumeFromLastOffset),
			withFileBasedOffsetEnforcement(true),
			withReplayFromDurationWhenFileOffsetMissing(time.Hour+c.extra),
			withTargetAndMaxConsumerLagAtStartup(0, 0))
		start, last, err := r.getStartOffset(ctx)
		require.NoError(t, err)
		mu.Lock()
		results = append(results, result{start, last, lookups})
		lookups = nil
		mu.Unlock()
	}
	data, err := json.Marshal(struct {
		Tail    int64
		Results []result
	}{tail.UnixMilli(), results})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(os.Getenv("REPLAY_OUTPUT"), data, 0600))
}
