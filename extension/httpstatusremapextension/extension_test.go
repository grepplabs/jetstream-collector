package httpstatusremapextension

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configmiddleware"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/otlphttpexporter"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/pdata/plog"
)

type testHost struct {
	component.Host
	extensions map[component.ID]component.Component
}

func (h testHost) GetExtensions() map[component.ID]component.Component { return h.extensions }

func TestRoundTripperRemapsBadRequestToServiceUnavailable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "backend rejected request", http.StatusBadRequest)
	}))
	defer server.Close()

	ext := &statusRemapExtension{statusCodes: map[int]int{
		http.StatusBadRequest: http.StatusServiceUnavailable,
	}}
	wrap, err := ext.GetHTTPRoundTripper(context.Background())
	require.NoError(t, err)
	transport, err := wrap(context.Background(), http.DefaultTransport)
	require.NoError(t, err)

	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, server.URL, nil)
	require.NoError(t, err)
	response, err := transport.RoundTrip(request)
	require.NoError(t, err)
	defer response.Body.Close()

	require.Equal(t, http.StatusServiceUnavailable, response.StatusCode)
	require.Equal(t, "503 Service Unavailable", response.Status)
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, "backend rejected request\n", string(body))
}

func TestOTLPHTTPExporterUsesStatusRemapMiddleware(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		http.Error(w, "temporary backend error", http.StatusBadRequest)
	}))
	defer server.Close()

	ctx := context.Background()
	extensionID := component.MustNewID("httpstatusremap")
	extCfg := NewDefaultConfig()
	extCfg.StatusCodes["400"] = http.StatusServiceUnavailable
	ext, err := NewFactory().Create(ctx, extension.Settings{
		ID:                extensionID,
		TelemetrySettings: componenttest.NewNopTelemetrySettings(),
	}, extCfg)
	require.NoError(t, err)

	config := otlphttpexporter.NewFactory().CreateDefaultConfig().(*otlphttpexporter.Config)
	config.ClientConfig.Endpoint = server.URL
	config.ClientConfig.Middlewares = []configmiddleware.Config{{ID: extensionID}}
	config.RetryConfig.Enabled = true
	config.RetryConfig.InitialInterval = 5 * time.Millisecond
	config.RetryConfig.MaxInterval = 5 * time.Millisecond
	config.RetryConfig.MaxElapsedTime = 40 * time.Millisecond
	config.QueueConfig = configoptional.None[exporterhelper.QueueBatchConfig]()
	exp, err := otlphttpexporter.NewFactory().CreateLogs(ctx, componenttestExporterSettings(), config)
	require.NoError(t, err)

	host := testHost{
		Host:       componenttest.NewNopHost(),
		extensions: map[component.ID]component.Component{extensionID: ext},
	}
	require.NoError(t, ext.Start(ctx, host))
	require.NoError(t, exp.Start(ctx, host))
	defer func() {
		_ = exp.Shutdown(ctx)
		_ = ext.Shutdown(ctx)
	}()

	logs := plog.NewLogs()
	logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("test")
	err = exp.ConsumeLogs(ctx, logs)
	require.Error(t, err, "expected export to fail after retry deadline")
	require.ErrorContains(t, err, "HTTP Status Code 503")
	require.GreaterOrEqual(t, requests.Load(), int32(2), "the remapped response should be retried")
}

func TestOTLPHTTPExporterDoesNotRetryUnmappedBadRequest(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		http.Error(w, "backend rejected request", http.StatusBadRequest)
	}))
	defer server.Close()

	ctx := context.Background()
	config := otlphttpexporter.NewFactory().CreateDefaultConfig().(*otlphttpexporter.Config)
	config.ClientConfig.Endpoint = server.URL
	config.RetryConfig.Enabled = true
	config.RetryConfig.InitialInterval = 5 * time.Millisecond
	config.RetryConfig.MaxInterval = 5 * time.Millisecond
	config.RetryConfig.MaxElapsedTime = 40 * time.Millisecond
	config.QueueConfig = configoptional.None[exporterhelper.QueueBatchConfig]()
	client, err := otlphttpexporter.NewFactory().CreateLogs(ctx, componenttestExporterSettings(), config)
	require.NoError(t, err)
	require.NoError(t, client.Start(ctx, componenttest.NewNopHost()))
	defer func() { _ = client.Shutdown(ctx) }()

	logs := plog.NewLogs()
	logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("test")
	err = client.ConsumeLogs(ctx, logs)
	require.Error(t, err)
	require.ErrorContains(t, err, "HTTP Status Code 400")
	require.Equal(t, int32(1), requests.Load(), "an unmapped 400 response should not be retried")
}

func componenttestExporterSettings() exporter.Settings {
	return exporter.Settings{
		ID:                component.MustNewID("otlphttp"),
		TelemetrySettings: componenttest.NewNopTelemetrySettings(),
	}
}
