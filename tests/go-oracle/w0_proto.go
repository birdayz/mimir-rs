// SPDX-License-Identifier: AGPL-3.0-only
// W0-T1 Wave 0 proto wire-parity oracle.
//
// Builds every newly added proto message from a deterministic JSON payload,
// marshals it with the Go generated code, unmarshals the same bytes and
// reports both byte streams plus a stable JSON view. The Rust differential
// test asserts byte-for-byte parity with mimir-proto.
package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/grafana/dskit/httpgrpc"
	alertmanagerpb "github.com/grafana/mimir/pkg/alertmanager/alertmanagerpb"
	alertspb "github.com/grafana/mimir/pkg/alertmanager/alertspb"
	blockbuilderschedulerpb "github.com/grafana/mimir/pkg/blockbuilder/schedulerpb"
	compactorschedulerpb "github.com/grafana/mimir/pkg/compactor/scheduler/compactorschedulerpb"
	distributorpb "github.com/grafana/mimir/pkg/distributor"
	querymiddleware "github.com/grafana/mimir/pkg/frontend/querymiddleware"
	frontendv2pb "github.com/grafana/mimir/pkg/frontend/v2/frontendv2pb"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/querierpb"
	stats "github.com/grafana/mimir/pkg/querier/stats"
	rulerpb "github.com/grafana/mimir/pkg/ruler"
	rulespb "github.com/grafana/mimir/pkg/ruler/rulespb"
	schedulerpb "github.com/grafana/mimir/pkg/scheduler/schedulerpb"
	indexheaderpb "github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb"
	storepb "github.com/grafana/mimir/pkg/storegateway/storepb"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	corepb "github.com/grafana/mimir/pkg/streamingpromql/planning/core"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	usagetrackerpb "github.com/grafana/mimir/pkg/usagetracker/usagetrackerpb"
	"github.com/prometheus/alertmanager/cluster/clusterpb"
	"google.golang.org/protobuf/encoding/protojson"
	protov2 "google.golang.org/protobuf/proto"
)

type w0ProtoField struct {
	String *string `json:"string"`
	Int    *int64  `json:"int"`
	Bool   *bool   `json:"bool"`
	Uint   *uint64 `json:"uint"`
}

type w0ProtoInput struct {
	Message  string                  `json:"message"`
	BytesB64 string                  `json:"bytes_b64"`
	Fields   map[string]w0ProtoField `json:"fields"`
	Labels   []LabelJSON             `json:"labels"`
	Strings  []string                `json:"strings"`
	Uints    []uint64                `json:"uints"`
	Nested   map[string]w0ProtoInput `json:"nested"`
}

type w0ProtoOutput struct {
	Message      string `json:"message"`
	MarshalB64   string `json:"marshal_b64"`
	UnmarshalB64 string `json:"unmarshal_b64"`
	JSON         any    `json:"unmarshal_json"`
}

func (f w0ProtoField) str() string {
	if f.String == nil {
		return ""
	}
	return *f.String
}

func (f w0ProtoField) int() int64 {
	if f.Int == nil {
		return 0
	}
	return *f.Int
}

func (f w0ProtoField) boolean() bool {
	return f.Bool != nil && *f.Bool
}

func (f w0ProtoField) uint() uint64 {
	if f.Uint == nil {
		return 0
	}
	return *f.Uint
}

func w0Labels(in w0ProtoInput) []mimirpb.LabelAdapter {
	out := make([]mimirpb.LabelAdapter, 0, len(in.Labels))
	for _, l := range in.Labels {
		out = append(out, mimirpb.LabelAdapter{Name: l.Name, Value: l.Value})
	}
	return out
}

func w0Strings(in w0ProtoInput) []string {
	if in.Strings == nil {
		return []string{}
	}
	return in.Strings
}

func w0Uints(in w0ProtoInput) []uint64 {
	if in.Uints == nil {
		return []uint64{}
	}
	return in.Uints
}

func w0Nested(in w0ProtoInput, key string) w0ProtoInput {
	if in.Nested == nil {
		return w0ProtoInput{}
	}
	return in.Nested[key]
}

func w0Field(in w0ProtoInput, key string) w0ProtoField {
	return in.Fields[key]
}

func w0Duration(in w0ProtoInput, key string) time.Duration {
	return time.Duration(w0Field(in, key).int())
}

func w0Time(in w0ProtoInput, key string) time.Time {
	if in.Fields[key].Int == nil {
		return time.Time{}
	}
	return time.Unix(0, w0Field(in, key).int()).UTC()
}

// w0OptTime builds a nullable gogoproto stdtime field: nil when the field is
// omitted, so omitted and Unix-epoch timestamps stay distinguishable.
func w0OptTime(in w0ProtoInput, key string) *time.Time {
	if in.Fields[key].Int == nil {
		return nil
	}
	t := time.Unix(0, w0Field(in, key).int()).UTC()
	return &t
}

func w0IsGoogleMessage(msg any) bool {
	switch msg.(type) {
	case *alertspb.AlertConfigDesc, *alertspb.TemplateDesc, *alertspb.FullStateDesc,
		*alertmanagerpb.UpdateStateResponse, *alertmanagerpb.ReadStateRequest,
		*alertmanagerpb.ReadStateResponse, *clusterpb.FullState,
		*clusterpb.MemberlistMessage:
		return true
	}
	return false
}

func w0Marshal(msg proto.Message) ([]byte, []byte, any, error) {
	if w0IsGoogleMessage(msg) {
		v2 := any(msg).(protov2.Message)
		marshal, err := protov2.Marshal(v2)
		if err != nil {
			return nil, nil, nil, err
		}
		fresh := v2.ProtoReflect().New().Interface()
		if err := protov2.Unmarshal(marshal, fresh); err != nil {
			return nil, nil, nil, err
		}
		unmarshal, err := protov2.Marshal(fresh)
		if err != nil {
			return nil, nil, nil, err
		}
		js, err := protojson.Marshal(fresh)
		if err != nil {
			return nil, nil, nil, err
		}
		var view any
		if err := json.Unmarshal(js, &view); err != nil {
			return nil, nil, nil, err
		}
		return marshal, unmarshal, view, nil
	}
	marshal, err := proto.Marshal(msg)
	if err != nil {
		return nil, nil, nil, err
	}
	if err := proto.Unmarshal(marshal, msg); err != nil {
		return nil, nil, nil, err
	}
	unmarshal, err := proto.Marshal(msg)
	if err != nil {
		return nil, nil, nil, err
	}
	js, err := json.Marshal(msg)
	if err != nil {
		return nil, nil, nil, err
	}
	var view any
	if err := json.Unmarshal(js, &view); err != nil {
		return nil, nil, nil, err
	}
	return marshal, unmarshal, view, nil
}

func newW0Message(name string) (proto.Message, error) {
	msg, err := buildW0Message(w0ProtoInput{Message: name})
	if err != nil {
		return nil, err
	}
	if w0IsGoogleMessage(msg) {
		protov2.Reset(any(msg).(protov2.Message))
	} else {
		msg.Reset()
	}
	return msg, nil
}

func cmdW0Proto(input []byte) (*w0ProtoOutput, error) {
	var in w0ProtoInput
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	var msg proto.Message
	var err error
	if in.BytesB64 != "" {
		raw, decodeErr := base64.StdEncoding.DecodeString(in.BytesB64)
		if decodeErr != nil {
			return nil, decodeErr
		}
		msg, err = newW0Message(in.Message)
		if err != nil {
			return nil, err
		}
		if w0IsGoogleMessage(msg) {
			err = protov2.Unmarshal(raw, any(msg).(protov2.Message))
		} else {
			err = proto.Unmarshal(raw, msg)
		}
		if err != nil {
			return nil, err
		}
	} else {
		msg, err = buildW0Message(in)
		if err != nil {
			return nil, err
		}
	}
	marshal, unmarshal, view, err := w0Marshal(msg)
	if err != nil {
		return nil, err
	}
	return &w0ProtoOutput{
		Message:      in.Message,
		MarshalB64:   base64.StdEncoding.EncodeToString(marshal),
		UnmarshalB64: base64.StdEncoding.EncodeToString(unmarshal),
		JSON:         view,
	}, nil
}

func buildW0Message(in w0ProtoInput) (proto.Message, error) {
	switch in.Message {
	// alertspb
	case "alertspb.AlertConfigDesc":
		tmpl := w0Nested(in, "template")
		return &alertspb.AlertConfigDesc{
			User:      w0Field(in, "user").str(),
			RawConfig: w0Field(in, "raw_config").str(),
			Templates: []*alertspb.TemplateDesc{
				{Filename: w0Field(in, "template_filename").str(), Body: w0Field(in, "template_body").str()},
				{Filename: w0Field(tmpl, "filename").str(), Body: w0Field(tmpl, "body").str()},
			},
		}, nil
	case "alertspb.FullStateDesc":
		return &alertspb.FullStateDesc{State: &clusterpb.FullState{
			Parts: []*clusterpb.Part{{Key: "k", Data: []byte("v")}},
		}}, nil

	// alertmanagerpb
	case "alertmanagerpb.UpdateStateResponse":
		return &alertmanagerpb.UpdateStateResponse{
			Status: alertmanagerpb.UpdateStateStatus(w0Field(in, "status").int()),
			Error:  w0Field(in, "error").str(),
		}, nil
	case "alertmanagerpb.ReadStateResponse":
		return &alertmanagerpb.ReadStateResponse{
			Status: alertmanagerpb.ReadStateStatus(w0Field(in, "status").int()),
			Error:  w0Field(in, "error").str(),
			State: &clusterpb.FullState{
				Parts: []*clusterpb.Part{{Key: "k", Data: []byte("v")}},
			},
		}, nil
	case "alertmanagerpb.clusterpb.FullState":
		return &clusterpb.FullState{Parts: []*clusterpb.Part{
			{Key: "k", Data: []byte("v")},
			{Key: "empty", Data: []byte{}},
		}}, nil
	case "alertmanagerpb.clusterpb.MemberlistMessage":
		return &clusterpb.MemberlistMessage{
			Version:  w0Field(in, "version").str(),
			Kind:     clusterpb.MemberlistMessage_Kind(w0Field(in, "kind").int()),
			FromAddr: w0Field(in, "from_addr").str(),
			Msg:      []byte("payload"),
		}, nil

	// blockbuilderschedulerpb
	case "blockbuilderschedulerpb.JobSpec":
		return &blockbuilderschedulerpb.JobSpec{
			Topic:       w0Field(in, "topic").str(),
			Partition:   int32(w0Field(in, "partition").int()),
			StartOffset: w0Field(in, "start_offset").int(),
			EndOffset:   w0Field(in, "end_offset").int(),
			// Keep a single map entry: Go map iteration order is random, so
			// multi-entry maps cannot be byte-compared deterministically.
			OffsetRanges: map[int32]blockbuilderschedulerpb.OffsetRange{
				3: {StartOffset: 500, EndOffset: 700},
			},
		}, nil
	case "blockbuilderschedulerpb.UpdateJobRequest":
		return &blockbuilderschedulerpb.UpdateJobRequest{
			Key:      &blockbuilderschedulerpb.JobKey{Id: "job/1", Epoch: 9},
			WorkerId: w0Field(in, "worker_id").str(),
			Spec: &blockbuilderschedulerpb.JobSpec{
				Topic: "topic", Partition: 2, StartOffset: 10, EndOffset: 20,
			},
			Complete: w0Field(in, "complete").boolean(),
		}, nil
	case "blockbuilderschedulerpb.AssignJobResponse":
		return &blockbuilderschedulerpb.AssignJobResponse{
			Key:  &blockbuilderschedulerpb.JobKey{Id: "job/2", Epoch: 10},
			Spec: &blockbuilderschedulerpb.JobSpec{Topic: "topic", Partition: 3},
		}, nil

	// compactorschedulerpb
	case "compactorschedulerpb.LeaseJobRequest":
		return &compactorschedulerpb.LeaseJobRequest{
			WorkerId: w0Field(in, "worker_id").str(),
			LaneRequests: []*compactorschedulerpb.LaneRequest{
				{JobType: compactorschedulerpb.JOB_TYPE_COMPACTION},
				{JobType: compactorschedulerpb.JOB_TYPE_PLANNING},
			},
		}, nil
	case "compactorschedulerpb.PlannedJobsRequest":
		return &compactorschedulerpb.PlannedJobsRequest{
			Key:    &compactorschedulerpb.JobKey{Id: "job/3", Epoch: 11},
			Tenant: w0Field(in, "tenant").str(),
			Jobs: []*compactorschedulerpb.PlannedCompactionJob{
				{Id: "b1", Job: &compactorschedulerpb.CompactionJob{
					BlockIds: [][]byte{{0x01, 0x02}, {0x03}}, Split: true, TotalBlocksBytes: 1234,
				}},
			},
		}, nil
	case "compactorschedulerpb.StoredCompactionJob":
		return &compactorschedulerpb.StoredCompactionJob{
			Info: &compactorschedulerpb.StoredJobInfo{
				CreationTime: 100,
				Status:       compactorschedulerpb.STORED_JOB_STATUS_LEASED,
				StatusTime:   200,
				NumLeases:    3,
				Epoch:        7,
			},
			Job: &compactorschedulerpb.CompactionJob{
				BlockIds: [][]byte{{0xaa}}, TotalBlocksBytes: 99,
			},
			Order: 5,
		}, nil

	// distributorpb
	case "distributorpb.ReplicaDesc":
		return &distributorpb.ReplicaDesc{
			Replica:        w0Field(in, "replica").str(),
			ReceivedAt:     w0Field(in, "received_at").int(),
			DeletedAt:      w0Field(in, "deleted_at").int(),
			ElectedAt:      w0Field(in, "elected_at").int(),
			ElectedChanges: w0Field(in, "elected_changes").int(),
		}, nil

	// frontendv2pb
	case "frontendv2pb.QueryResultRequest":
		return &frontendv2pb.QueryResultRequest{
			QueryID: w0Field(in, "query_id").uint(),
			HttpResponse: &httpgrpc.HTTPResponse{
				Code: 200,
				Headers: []*httpgrpc.Header{
					{Key: "X-Test", Values: []string{"a", "b"}},
				},
				Body: []byte("hello"),
			},
			Stats: &stats.SafeStats{Stats: stats.Stats{
				WallTime: 5 * time.Millisecond, FetchedSeriesCount: 9,
			}},
		}, nil
	case "frontendv2pb.QueryResultMetadata":
		return &frontendv2pb.QueryResultMetadata{
			Code:    int32(w0Field(in, "code").int()),
			Headers: []*httpgrpc.Header{{Key: "X-Foo", Values: []string{"bar"}}},
			Stats: &stats.SafeStats{Stats: stats.Stats{
				FetchedChunksCount: 4,
			}},
		}, nil
	case "frontendv2pb.QueryResultStreamRequest":
		return &frontendv2pb.QueryResultStreamRequest{
			QueryID: 42,
			Data: &frontendv2pb.QueryResultStreamRequest_EvaluateQueryResponse{
				EvaluateQueryResponse: &querierpb.EvaluateQueryResponse{
					Message: &querierpb.EvaluateQueryResponse_StringValue{
						StringValue: &querierpb.EvaluateQueryResponseStringValue{
							NodeIndex: 1, Value: "x",
						},
					},
				},
			},
		}, nil

	// indexheaderpb
	case "indexheaderpb.Sparse":
		return &indexheaderpb.Sparse{
			Symbols: &indexheaderpb.Symbols{
				Offsets: []int64{1, -2, 300}, SymbolsCount: 3,
			},
			PostingsOffsetTable: &indexheaderpb.PostingOffsetTable{
				Postings: map[string]*indexheaderpb.PostingValueOffsets{
					"__name__": {
						Offsets:       []*indexheaderpb.PostingOffset{{Value: "up", TableOff: 10}},
						LastValOffset: 99,
					},
				},
				PostingOffsetInMemorySampling: 32,
			},
		}, nil

	// querierpb
	case "querierpb.Annotations":
		return &querierpb.Annotations{
			Warnings: w0Strings(in),
			Infos:    []string{w0Field(in, "infos").str()},
		}, nil
	case "querierpb.SeriesMetadata":
		return &querierpb.SeriesMetadata{
			Labels:   w0Labels(in),
			DropName: w0Field(in, "drop_name").boolean(),
		}, nil
	case "querierpb.EvaluateQueryRequest":
		return &querierpb.EvaluateQueryRequest{
			Plan: planning.EncodedQueryPlan{
				TimeRange: types.EncodedQueryTimeRange{StartT: 1, EndT: 2, IntervalMilliseconds: 3},
				RootNode:  4,
			},
			Nodes: []querierpb.EvaluationNode{{
				NodeIndex: 7,
				TimeRange: types.EncodedQueryTimeRange{StartT: 10, EndT: 20},
			}},
			BatchSize:                w0Field(in, "batch_size").uint(),
			SeriesMetadataBatchSize:  w0Field(in, "series_metadata_batch_size").uint(),
			EnablePerNodeAnnotations: w0Field(in, "enable_per_node_annotations").boolean(),
		}, nil
	case "querierpb.EvaluateQueryResponse":
		return &querierpb.EvaluateQueryResponse{
			Message: &querierpb.EvaluateQueryResponse_InstantVectorSeriesData{
				InstantVectorSeriesData: &querierpb.EvaluateQueryResponseInstantVectorSeriesData{
					NodeIndex: 1,
					Series: []querierpb.InstantVectorSeriesData{{
						Floats: []mimirpb.FloatSample{{TimestampMs: 5, Value: 1.25}},
					}},
				},
			},
		}, nil
	case "querierpb.EvaluateQueryResponseEvaluationCompleted":
		return &querierpb.EvaluateQueryResponseEvaluationCompleted{
			Annotations: querierpb.Annotations{Warnings: []string{"w"}},
			Stats: stats.Stats{
				WallTime:           1234,
				FetchedSeriesCount: 2,
				SeenSelectorCardinalities: []stats.SelectorCardinality{{
					Matchers:    []stats.LabelMatcher{{Type: 0, Name: "job", Value: "x"}},
					MinT:        1,
					MaxT:        2,
					SeriesCount: 3,
				}},
			},
			PerNodeStats: map[int64]types.EncodedOperatorEvaluationStats{
				1: {AllSeries: types.EncodedSubsetStats{SamplesProcessedPerStep: []int64{1, 2}}},
			},
			PerNodeAnnotations: map[int64]querierpb.Annotations{
				1: {Infos: []string{"i"}},
			},
		}, nil

	// querymiddleware
	case "querymiddleware.PrometheusResponse":
		return &querymiddleware.PrometheusResponse{
			Status: "success",
			Data: &querymiddleware.PrometheusData{
				ResultType: "matrix",
				Result: []querymiddleware.SampleStream{{
					Labels:  w0Labels(in),
					Samples: []mimirpb.FloatSample{{TimestampMs: 1, Value: 2}},
				}},
			},
			Warnings: []string{"w"},
			Infos:    []string{"i"},
			NodeCost: []querymiddleware.NodeQueryCost{{NodeId: 1, SamplesRead: 2}},
		}, nil
	case "querymiddleware.CachedHTTPResponse":
		return &querymiddleware.CachedHTTPResponse{
			CacheKey:   w0Field(in, "cache_key").str(),
			StatusCode: int32(w0Field(in, "status_code").int()),
			Headers: []*querymiddleware.CachedHTTPHeader{
				{Name: "a", Value: "1"}, {Name: "a", Value: "2"},
			},
			Body: []byte("body"),
		}, nil
	case "querymiddleware.Extent":
		return &querymiddleware.Extent{
			Start:            w0Field(in, "start").int(),
			End:              w0Field(in, "end").int(),
			TraceId:          w0Field(in, "trace_id").str(),
			QueryTimestampMs: w0Field(in, "query_timestamp_ms").int(),
		}, nil
	case "querymiddleware.QueryStatistics":
		return &querymiddleware.QueryStatistics{
			EstimatedSeriesCount: w0Field(in, "estimated_series_count").uint(),
			UserID:               w0Field(in, "user_id").str(),
		}, nil

	// rulerpb
	case "rulerpb.RulesRequest":
		return &rulerpb.RulesRequest{
			Filter:        rulerpb.RulesRequest_RuleType(w0Field(in, "filter").int()),
			RuleName:      w0Strings(in),
			RuleGroup:     []string{w0Field(in, "rule_group").str()},
			File:          []string{"f"},
			ExcludeAlerts: w0Field(in, "exclude_alerts").boolean(),
			MaxGroups:     int32(w0Field(in, "max_groups").int()),
			NextToken:     w0Field(in, "next_token").str(),
		}, nil
	case "rulerpb.GroupStateDesc":
		return &rulerpb.GroupStateDesc{
			Group: &rulespb.RuleGroupDesc{Name: "g", Namespace: "ns"},
			ActiveRules: []*rulerpb.RuleStateDesc{{
				Rule:                &rulespb.RuleDesc{Record: "r", Expr: "up"},
				State:               "inactive",
				EvaluationTimestamp: time.Unix(0, 0).UTC(),
			}},
			EvaluationTimestamp: w0Time(in, "evaluation_timestamp"),
			EvaluationDuration:  w0Duration(in, "evaluation_duration"),
		}, nil
	case "rulerpb.AlertStateDesc":
		return &rulerpb.AlertStateDesc{
			State:           "firing",
			Labels:          w0Labels(in),
			Annotations:     []mimirpb.LabelAdapter{{Name: "a", Value: "b"}},
			Value:           float64(w0Field(in, "value").int()),
			ActiveAt:        w0Time(in, "active_at"),
			FiredAt:         w0Time(in, "fired_at"),
			ResolvedAt:      w0Time(in, "resolved_at"),
			LastSentAt:      w0Time(in, "last_sent_at"),
			ValidUntil:      w0Time(in, "valid_until"),
			KeepFiringSince: w0Time(in, "keep_firing_since"),
		}, nil

	// rulespb
	case "rulespb.RuleGroupDesc":
		return &rulespb.RuleGroupDesc{
			Name:      w0Field(in, "name").str(),
			Namespace: w0Field(in, "namespace").str(),
			Interval:  w0Duration(in, "interval"),
			Rules: []*rulespb.RuleDesc{{
				Expr: "up", Record: "job:up:sum", For: 5 * time.Minute,
				KeepFiringFor: 2 * time.Minute,
				Labels:        []mimirpb.LabelAdapter{{Name: "l", Value: "v"}},
				Annotations:   []mimirpb.LabelAdapter{{Name: "a", Value: "b"}},
			}},
			User:                          w0Field(in, "user").str(),
			SourceTenants:                 w0Strings(in),
			EvaluationDelay:               w0Duration(in, "evaluation_delay"),
			QueryOffset:                   w0Duration(in, "query_offset"),
			AlignEvaluationTimeOnInterval: w0Field(in, "align").boolean(),
			Labels:                        w0Labels(in),
			Limit:                         int32(w0Field(in, "limit").int()),
		}, nil

	// schedulerpb
	case "schedulerpb.SchedulerToQuerier":
		return &schedulerpb.SchedulerToQuerier{
			QueryID:         w0Field(in, "query_id").uint(),
			FrontendAddress: w0Field(in, "frontend_address").str(),
			UserID:          w0Field(in, "user_id").str(),
			StatsEnabled:    w0Field(in, "stats_enabled").boolean(),
			QueueTimeNanos:  w0Field(in, "queue_time_nanos").int(),
			RootQueryID:     w0Field(in, "root_query_id").str(),
			Payload: &schedulerpb.SchedulerToQuerier_ProtobufRequest{
				ProtobufRequest: &schedulerpb.ProtobufRequest{
					Payload:  nil,
					Metadata: []schedulerpb.MetadataItem{{Key: "k", Value: []string{"v"}}},
				},
			},
		}, nil
	case "schedulerpb.FrontendToScheduler":
		return &schedulerpb.FrontendToScheduler{
			Type:                      schedulerpb.FrontendToSchedulerType(w0Field(in, "type").int()),
			FrontendAddress:           w0Field(in, "frontend_address").str(),
			QueryID:                   w0Field(in, "query_id").uint(),
			UserID:                    w0Field(in, "user_id").str(),
			StatsEnabled:              w0Field(in, "stats_enabled").boolean(),
			AdditionalQueueDimensions: w0Strings(in),
			RootQueryID:               w0Field(in, "root_query_id").str(),
			ReservationID:             w0Field(in, "reservation_id").str(),
			Slots:                     w0Field(in, "slots").uint(),
			Payload: &schedulerpb.FrontendToScheduler_HttpRequest{
				HttpRequest: &httpgrpc.HTTPRequest{Method: "GET", Url: "/x"},
			},
		}, nil
	case "schedulerpb.SchedulerToFrontend":
		return &schedulerpb.SchedulerToFrontend{
			Status:                    schedulerpb.SchedulerToFrontendStatus(w0Field(in, "status").int()),
			Error:                     w0Field(in, "error").str(),
			QueueReservationSupported: w0Field(in, "queue_reservation_supported").boolean(),
		}, nil

	// statspb
	case "statspb.Stats":
		return &stats.Stats{
			WallTime:                    w0Duration(in, "wall_time"),
			FetchedSeriesCount:          w0Field(in, "fetched_series_count").uint(),
			FetchedChunkBytes:           w0Field(in, "fetched_chunk_bytes").uint(),
			FetchedChunksCount:          w0Field(in, "fetched_chunks_count").uint(),
			ShardedQueries:              uint32(w0Field(in, "sharded_queries").int()),
			SplitQueries:                uint32(w0Field(in, "split_queries").int()),
			FetchedIndexBytes:           w0Field(in, "fetched_index_bytes").uint(),
			EstimatedSeriesCount:        w0Field(in, "estimated_series_count").uint(),
			QueueTime:                   w0Duration(in, "queue_time"),
			EncodeTime:                  w0Duration(in, "encode_time"),
			SamplesProcessed:            w0Field(in, "samples_processed").uint(),
			SpunOffSubqueries:           uint32(w0Field(in, "spun_off_subqueries").int()),
			RemoteExecutionRequestCount: uint32(w0Field(in, "remote_execution_request_count").int()),
			SplitRangeVectors:           uint32(w0Field(in, "split_range_vectors").int()),
			EquivalentSamplesRead:       w0Field(in, "equivalent_samples_read").uint(),
			PhysicalSamplesRead:         w0Field(in, "physical_samples_read").uint(),
			Retries:                     uint32(w0Field(in, "retries").int()),
			SeenSelectorCardinalities: []stats.SelectorCardinality{{
				Matchers:    []stats.LabelMatcher{{Type: 0, Name: "job", Value: "api"}},
				MinT:        1,
				MaxT:        2,
				SeriesCount: 3,
			}},
			EstimatedSelectorCardinalities: []stats.SelectorCardinality{{
				Matchers:    []stats.LabelMatcher{{Type: 1, Name: "instance", Value: "i"}},
				MinT:        4,
				MaxT:        5,
				SeriesCount: 6,
			}},
		}, nil

	// storepb
	case "storepb.SeriesRequest":
		return &storepb.SeriesRequest{
			MinTime: w0Field(in, "min_time").int(),
			MaxTime: w0Field(in, "max_time").int(),
			Matchers: []storepb.LabelMatcher{
				{Type: storepb.LabelMatcher_EQ, Name: "__name__", Value: "up"},
				{Type: storepb.LabelMatcher_RE, Name: "job", Value: "api.*"},
			},
			SkipChunks: w0Field(in, "skip_chunks").boolean(),
			RequestHints: &storepb.SeriesRequestHints{
				BlockMatchers: []storepb.LabelMatcher{
					{Type: storepb.LabelMatcher_NEQ, Name: "x", Value: "y"},
				},
			},
			Limit:                    w0Field(in, "limit").int(),
			StreamingChunksBatchSize: w0Field(in, "streaming_chunks_batch_size").uint(),
		}, nil
	case "storepb.SeriesResponse":
		return &storepb.SeriesResponse{
			Result: &storepb.SeriesResponse_StreamingChunks{
				StreamingChunks: &storepb.StreamingChunksBatch{
					Series: []*storepb.StreamingChunks{{
						SeriesIndex: 1,
						Chunks: []storepb.AggrChunk{{
							MinTime: 1, MaxTime: 2,
							Raw: storepb.Chunk{
								Type: storepb.Chunk_XOR, Data: []byte("raw"),
							},
						}},
					}},
				},
			},
		}, nil
	case "storepb.LabelValuesResponse":
		return &storepb.LabelValuesResponse{
			Values:   w0Strings(in),
			Warnings: []string{"w"},
			ResponseHints: &storepb.LabelValuesResponseHints{
				QueriedBlocks: []storepb.Block{{Id: "block-1"}},
			},
		}, nil
	case "storepb.SearchLabelNamesRequest":
		return &storepb.SearchLabelNamesRequest{
			Start:    w0Field(in, "start").int(),
			End:      w0Field(in, "end").int(),
			Matchers: []storepb.LabelMatcher{{Type: storepb.LabelMatcher_EQ, Name: "a", Value: "b"}},
			Filter: &storepb.SearchFilter{
				Terms:           []string{"foo", "bar"},
				CaseInsensitive: true,
				FuzzAlg:         storepb.FUZZ_ALG_JARO_WINKLER,
				FuzzThreshold:   3,
			},
			Ordering: storepb.ORDER_BY_SCORE_DESC,
			Limit:    w0Field(in, "limit").int(),
		}, nil
	case "storepb.SearchResultBatch":
		return &storepb.SearchResultBatch{
			Results: []storepb.SearchResultBatch_Result{
				{Value: "a", Score: 0.5}, {Value: "b", Score: 1.25},
			},
			Warnings: []string{"w"},
			ResponseHints: &storepb.SearchResponseHints{
				QueriedBlocks: []storepb.Block{{Id: "b1"}, {Id: "b2"}},
			},
		}, nil
	case "storepb.CachedSeries":
		return &storepb.CachedSeries{
			Series: []mimirpb.PreallocatingMetric{{Metric: mimirpb.Metric{
				Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: "up"}},
			}}},
			DiffEncodedPostings: []byte{0x01, 0x02},
		}, nil

	// streamingpromqlpb
	case "streamingpromqlpb.planning.EncodedQueryPlan":
		return &planning.EncodedQueryPlan{
			TimeRange: types.EncodedQueryTimeRange{
				StartT: 1, EndT: 2, IntervalMilliseconds: 3, IsInstant: true,
			},
			Nodes: []*planning.EncodedNode{{
				NodeType:       planning.NODE_TYPE_VECTOR_SELECTOR,
				Details:        []byte{0x01, 0x02},
				Children:       []int64{1, 2},
				Type:           "VectorSelector",
				Description:    "up",
				ChildrenLabels: []string{"child"},
				NodeId:         9,
			}},
			RootNode:                 w0Field(in, "root_node").int(),
			OriginalExpression:       w0Field(in, "original_expression").str(),
			EnableDelayedNameRemoval: w0Field(in, "enable_delayed_name_removal").boolean(),
			Version:                  planning.QueryPlanVersion(w0Field(in, "version").int()),
			LookbackDelta:            w0Duration(in, "lookback_delta"),
			CacheDisabled:            w0Field(in, "cache_disabled").boolean(),
			Explain:                  []types.ExplainValue{types.EXPLAIN_VALUE_COST},
		}, nil
	case "streamingpromqlpb.core.FunctionCallDetails":
		return &corepb.FunctionCallDetails{
			Function:           functions.FUNCTION_RATE,
			AbsentLabels:       []mimirpb.LabelAdapter{{Name: "__name__", Value: "up"}},
			ExpressionPosition: corepb.PositionRange{Start: 1, End: 2},
		}, nil
	case "streamingpromqlpb.core.VectorSelectorDetails":
		return &corepb.VectorSelectorDetails{
			Matchers:               []corepb.LabelMatcher{{Type: 0, Name: "__name__", Value: "up"}},
			Timestamp:              w0OptTime(in, "timestamp"),
			Offset:                 w0Duration(in, "offset"),
			ExpressionPosition:     corepb.PositionRange{Start: 1, End: 2},
			ReturnSampleTimestamps: w0Field(in, "return_sample_timestamps").boolean(),
		}, nil
	case "streamingpromqlpb.core.MatrixSelectorDetails":
		return &corepb.MatrixSelectorDetails{
			Matchers:           []corepb.LabelMatcher{{Type: 0, Name: "__name__", Value: "up"}},
			Timestamp:          w0OptTime(in, "timestamp"),
			Offset:             w0Duration(in, "offset"),
			Range:              w0Duration(in, "range"),
			ExpressionPosition: corepb.PositionRange{Start: 3, End: 9},
			Anchored:           w0Field(in, "anchored").boolean(),
		}, nil
	case "streamingpromqlpb.types.EncodedQueryTimeRange":
		return &types.EncodedQueryTimeRange{
			StartT:               w0Field(in, "start_t").int(),
			EndT:                 w0Field(in, "end_t").int(),
			IntervalMilliseconds: w0Field(in, "interval_ms").int(),
			IsInstant:            w0Field(in, "is_instant").boolean(),
		}, nil

	// usagetrackerpb
	case "usagetrackerpb.TrackSeriesBatchRequest":
		return &usagetrackerpb.TrackSeriesBatchRequest{
			Partitions: []*usagetrackerpb.TrackSeriesBatchPartition{{
				Partition: 1,
				Users: []*usagetrackerpb.TrackSeriesBatchUser{{
					UserID: "u", SeriesHashes: []uint64{1, 2, 3},
				}},
			}},
		}, nil
	case "usagetrackerpb.SeriesCreatedEvent":
		return &usagetrackerpb.SeriesCreatedEvent{
			UserID:       w0Field(in, "user_id").str(),
			Timestamp:    w0Field(in, "timestamp").int(),
			SeriesHashes: w0Uints(in),
		}, nil
	case "usagetrackerpb.GetUsersCloseToLimitResponse":
		return &usagetrackerpb.GetUsersCloseToLimitResponse{
			SortedUserIds: w0Strings(in),
			Partition:     int32(w0Field(in, "partition").int()),
		}, nil
	}
	return nil, fmt.Errorf("unknown w0 proto message %q", in.Message)
}
