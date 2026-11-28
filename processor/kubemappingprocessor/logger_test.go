package kubemappingprocessor

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/processor"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/grepplabs/jetstream-collector/processor/kubemappingprocessor/internal/metadata"
)

// startDiscoveryServer serves just enough of the Kubernetes discovery API
// (core v1 with configmaps) for the REST mapper to resolve a ConfigMap
// mapping, and returns a kubeconfig file pointing at it.
func startDiscoveryServer(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api":
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"],"serverAddressByClientCIDRs":[]}`))
		case "/apis":
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[]}`))
		case "/api/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","groupVersion":"v1","resources":[` +
				`{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["get","list","watch"]}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(path, []byte(`apiVersion: v1
kind: Config
clusters:
  - name: fake
    cluster:
      server: `+srv.URL+`
contexts:
  - name: fake
    context:
      cluster: fake
      user: test
current-context: fake
users:
  - name: test
    user:
      token: test
`), 0o600))
	return path
}

// controller-runtime needs its process-global logger set (it drops the
// logs of its internals and warns otherwise) and keeps only the first one it
// is given. The processor sets it at most once per process, to the
// Collector's logger, and never to the zap logger built from its own logger
// options. Each instance's manager logs through its own logger. Regression
// test: the processor used to call ctrl.SetLogger with the options logger on
// every create, so the first instance redirected every controller-runtime
// user in the process to stderr.
//
// The instance with logger options is created first: with the old code it
// claims the global logger, and the global probe misses every Collector
// logger.
func TestCreateSetsGlobalControllerRuntimeLoggerOnce(t *testing.T) {
	kubeconfig := startDiscoveryServer(t)

	tests := []struct {
		name   string
		logger LoggerConfig
	}{
		{name: "logger options", logger: LoggerConfig{Encoder: "console", Level: "debug"}},
		{name: "no logger options"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			core, observed := observer.New(zapcore.DebugLevel)
			collectorLogs = append(collectorLogs, observed)
			settings := processor.Settings{
				ID:                component.NewID(metadata.Type),
				TelemetrySettings: component.TelemetrySettings{Logger: zap.New(core)},
			}
			cfg := NewDefaultConfig()
			cfg.Kubeconfig = kubeconfig
			cfg.Logger = tt.logger
			cfg.Mappings = []MappingConfig{{
				Resource: ResourceConfig{Version: "v1", Kind: "ConfigMap", Namespace: "default"},
				Selector: SelectorConfig{Labels: []string{"mapping-id=${header:Token}"}},
				Value:    ValueConfig{Field: "data.tenant"},
				Target:   "tenant",
			}}

			p, err := createBase(settings, cfg)
			require.NoError(t, err)
			lookup, ok := p.lookup.(*resourceLookup)
			require.True(t, ok)

			if tt.logger == (LoggerConfig{}) {
				probe := fmt.Sprintf("manager probe %d", probeRun.Add(1))
				lookup.manager.GetLogger().Info(probe)
				entries := observed.FilterMessage(probe).All()
				require.Len(t, entries, 1, "with no logger options the manager logs through the Collector logger")
				assert.Equal(t, "controller-runtime", entries[0].LoggerName)
			}
		})
	}

	probe := fmt.Sprintf("global probe %d", probeRun.Add(1))
	ctrllog.Log.Info(probe)
	var got []observer.LoggedEntry
	for _, logs := range collectorLogs {
		got = append(got, logs.FilterMessage(probe).All()...)
	}
	require.Len(t, got, 1, "the global controller-runtime logger must be a Collector logger, set once")
	assert.Equal(t, "controller-runtime", got[0].LoggerName)
}

// collectorLogs holds the Collector logger of every instance the test created
// in this test binary: the global logger is set once per process, so with
// go test -count=N it stays the first run's.
var (
	collectorLogs []*observer.ObservedLogs
	probeRun      atomic.Int64
)
