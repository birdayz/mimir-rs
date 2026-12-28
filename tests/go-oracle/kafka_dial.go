// SPDX-License-Identifier: AGPL-3.0-only
// Differential first-dial failure for pkg/storage/ingest/writer_client.go.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func init() {
	extraCommands["kafka-dial"] = kafkaDial
}

// Only override the cold load and one stale refresh. kfake handles the
// election result (node 0), all Produce requests and the actual log.
func dialCluster(refusedPort int32) (*kfake.Cluster, error) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "ingest"))
	if err != nil {
		return nil, err
	}
	addr, err := net.ResolveTCPAddr("tcp", c.ListenAddrs()[0])
	if err != nil {
		c.Close()
		return nil, err
	}
	id := c.TopicInfo("ingest").TopicID
	for range 2 {
		c.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
			resp := req.ResponseKind().(*kmsg.MetadataResponse)
			resp.ControllerID = 0
			resp.Brokers = []kmsg.MetadataResponseBroker{
				{NodeID: 0, Host: addr.IP.String(), Port: int32(addr.Port)},
				{NodeID: 1, Host: "127.0.0.1", Port: refusedPort},
			}
			resp.Topics = []kmsg.MetadataResponseTopic{{
				Topic: kmsg.StringPtr("ingest"), TopicID: id,
				Partitions: []kmsg.MetadataResponseTopicPartition{{Partition: 0, Leader: 1, Replicas: []int32{1, 0}, ISR: []int32{1, 0}}},
			}}
			return resp, nil, true
		})
	}
	return c, nil
}

func kafkaDial(input []byte) (any, error) {
	var port int32
	if err := json.Unmarshal(input, &port); err != nil {
		return nil, err
	}
	rustBroker, err := dialCluster(port)
	if err != nil {
		return nil, err
	}
	defer rustBroker.Close()
	goBroker, err := dialCluster(port)
	if err != nil {
		return nil, err
	}
	defer goBroker.Close()
	// The Rust writer runs concurrently, closing stdin after its last ack.
	fmt.Println(rustBroker.ListenAddrs()[0])
	cfg, err := loadKafkaConfig(fmt.Sprintf("address: %s\ntopic: ingest\nwrite_timeout: 45s\n", goBroker.ListenAddrs()[0]))
	if err != nil {
		return nil, err
	}
	client, err := ingest.NewKafkaWriterClient(cfg, 4, log.NewNopLogger(), prometheus.NewRegistry())
	if err != nil {
		return nil, err
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var acks [][2]int64
	for _, value := range []string{"during", "after"} {
		record := &kgo.Record{Topic: "ingest", Partition: 0, Value: []byte(value)}
		if err := client.ProduceSync(ctx, record).FirstErr(); err != nil {
			return nil, err
		}
		leader, _, err := client.PartitionLeader("ingest", 0)
		if err != nil {
			return nil, err
		}
		acks = append(acks, [2]int64{record.Offset, int64(leader)})
	}
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		return nil, err
	}
	for name, c := range map[string]*kfake.Cluster{"Go": goBroker, "Rust": rustBroker} {
		if info := c.PartitionInfo("ingest", 0); info.HighWatermark != 2 || info.Leader != 0 {
			return nil, fmt.Errorf("%s: unexpected partition state: %+v", name, info)
		}
	}
	return acks, nil
}
