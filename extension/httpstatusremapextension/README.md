# HTTP status remap extension

This extension wraps outgoing HTTP requests and changes configured response status codes before the exporter processes the response. It can be used with HTTP exporters that support Collector HTTP client middleware, including `otlphttp`.

```yaml
extensions:
  httpstatusremap:
    status_codes:
      400: 503
      401: 503
      403: 503
      500: 503

exporters:
  otlphttp:
    endpoint: https://backend:4318
    middlewares:
      - id: httpstatusremap
    retry_on_failure:
      enabled: true

service:
  extensions: [httpstatusremap]
```

Status codes must be between 100 and 599. The response body and headers are preserved; only `StatusCode` and `Status` are changed. Remapping authentication or authorization failures to a retryable code can cause persistent retries.
