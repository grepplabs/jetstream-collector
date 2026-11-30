// Package httpstatusremapextension rewrites configured HTTP response status codes.
package httpstatusremapextension

import (
	"context"
	"fmt"
	"net/http"
	"strconv"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/extension/extensionmiddleware"
)

const componentType = "httpstatusremap"

type statusRemapExtension struct {
	statusCodes map[int]int
}

var _ extension.Extension = (*statusRemapExtension)(nil)
var _ extensionmiddleware.HTTPClient = (*statusRemapExtension)(nil)

// NewFactory creates the HTTP status remapping middleware extension.
func NewFactory() extension.Factory {
	return extension.NewFactory(component.MustNewType(componentType),
		func() component.Config { return NewDefaultConfig() },
		func(_ context.Context, _ extension.Settings, baseCfg component.Config) (extension.Extension, error) {
			cfg, ok := baseCfg.(*Config)
			if !ok {
				return nil, fmt.Errorf("config structure is not of type *httpstatusremapextension.Config")
			}
			if err := cfg.Validate(); err != nil {
				return nil, err
			}
			codes := make(map[int]int, len(cfg.StatusCodes))
			for from, to := range cfg.StatusCodes {
				code, _ := strconv.Atoi(from) // Validate has already checked the source code.
				codes[code] = to
			}
			return &statusRemapExtension{statusCodes: codes}, nil
		}, component.StabilityLevelDevelopment,
	)
}

func (*statusRemapExtension) Start(context.Context, component.Host) error { return nil }
func (*statusRemapExtension) Shutdown(context.Context) error              { return nil }

func (e *statusRemapExtension) GetHTTPRoundTripper(context.Context) (extensionmiddleware.WrapHTTPRoundTripperFunc, error) {
	return func(_ context.Context, next http.RoundTripper) (http.RoundTripper, error) {
		return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
			resp, err := next.RoundTrip(req)
			if err != nil || resp == nil {
				return resp, err
			}
			if code, ok := e.statusCodes[resp.StatusCode]; ok {
				resp.StatusCode = code
				resp.Status = fmt.Sprintf("%d %s", code, http.StatusText(code))
			}
			return resp, nil
		}), nil
	}, nil
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
