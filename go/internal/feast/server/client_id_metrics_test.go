//go:build !integration

package server

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/feast-dev/feast/go/internal/feast/metrics"
	"github.com/feast-dev/feast/go/internal/feast/server/clientid"
	"github.com/feast-dev/feast/go/internal/feast/server/debuglogging"
	"github.com/feast-dev/feast/go/protos/feast/serving"
	"github.com/feast-dev/feast/go/protos/feast/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

type recordedMetric struct {
	name string
	tags []string
}

// recordingStatsdClient records every metric emitted, so tests can assert on tags.
type recordingStatsdClient struct {
	mu    sync.Mutex
	calls []recordedMetric
}

func (r *recordingStatsdClient) Count(name string, _ int64, tags []string, _ float64) error {
	r.record(name, tags)
	return nil
}

func (r *recordingStatsdClient) Distribution(name string, _ float64, tags []string, _ float64) error {
	r.record(name, tags)
	return nil
}

func (r *recordingStatsdClient) record(name string, tags []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, recordedMetric{name: name, tags: append([]string(nil), tags...)})
}

func (r *recordingStatsdClient) metricNames() map[string]bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	names := map[string]bool{}
	for _, c := range r.calls {
		names[c.name] = true
	}
	return names
}

// assertAllTagged checks that every recorded metric carries exactly one
// client_id tag with the expected value.
func (r *recordingStatsdClient) assertAllTagged(t *testing.T, expected string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.NotEmpty(t, r.calls, "expected metrics to be emitted")
	for _, c := range r.calls {
		var clientTags []string
		for _, tag := range c.tags {
			if strings.HasPrefix(tag, "client_id:") {
				clientTags = append(clientTags, tag)
			}
		}
		assert.Equal(t, []string{"client_id:" + expected}, clientTags, "metric %s", c.name)
	}
}

func newRecordingMetricsContext(rec *recordingStatsdClient) *MetricsContext {
	return &MetricsContext{
		FVReadMetrics:            metrics.NewFeatureViewReadMetrics("test", "sqlite", rec, 1.0),
		SampleRate:               1.0,
		Project:                  "test",
		OnlineStore:              "sqlite",
		Client:                   rec,
		MissingKeyMetricsEnabled: true,
	}
}

const clientIDTestRequestJSON = `{
	"features": ["driver_hourly_stats:conv_rate", "driver_hourly_stats:acc_rate"],
	"entities": {"driver_id": [1001, 1003]}
}`

func TestHttpGetOnlineFeatures_TagsMetricsWithClientID(t *testing.T) {
	tests := []struct {
		name     string
		header   string
		expected string
	}{
		{name: "header present", header: "My-Svc", expected: "my-svc"},
		{name: "header absent", header: "", expected: clientid.Unknown},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := &recordingStatsdClient{}
			httpServer := GetHttpServer(testRepoBasePath, "")
			httpServer.metricsCtx = newRecordingMetricsContext(rec)

			req := httptest.NewRequest(http.MethodPost, "/get-online-features", bytes.NewReader([]byte(clientIDTestRequestJSON)))
			if tc.header != "" {
				req.Header.Set(clientid.HTTPHeaderName, tc.header)
			}
			w := httptest.NewRecorder()
			httpServer.getOnlineFeatures(w, req)

			require.Equal(t, http.StatusOK, w.Code)
			names := rec.metricNames()
			assert.True(t, names[metrics.FVReadRequestsMetric])
			assert.True(t, names[metrics.FVReadLatencyMetric])
			assert.True(t, names[metrics.LookupRequestsMetric])
			rec.assertAllTagged(t, tc.expected)
		})
	}
}

func TestGrpcGetOnlineFeatures_TagsMetricsWithClientID(t *testing.T) {
	rec := &recordingStatsdClient{}
	httpServer := GetHttpServer(testRepoBasePath, "")
	grpcServer := &grpcServingServiceServer{
		fs:             httpServer.fs,
		loggingService: httpServer.loggingService,
		metricsCtx:     newRecordingMetricsContext(rec),
		debugLogCfg:    debuglogging.Config{},
		config:         httpServer.config,
	}

	request := &serving.GetOnlineFeaturesRequest{
		Kind: &serving.GetOnlineFeaturesRequest_Features{
			Features: &serving.FeatureList{Val: []string{"driver_hourly_stats:conv_rate"}},
		},
		Entities: map[string]*types.RepeatedValue{
			"driver_id": {Val: []*types.Value{{Val: &types.Value_Int64Val{Int64Val: 1001}}}},
		},
	}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(clientid.GRPCMetadataKey, "Pils-Orchestrator"))

	response, err := grpcServer.GetOnlineFeatures(ctx, request)

	require.NoError(t, err)
	require.NotNil(t, response)
	names := rec.metricNames()
	assert.True(t, names[metrics.FVReadRequestsMetric])
	assert.True(t, names[metrics.LookupRequestsMetric])
	rec.assertAllTagged(t, "pils-orchestrator")
}
