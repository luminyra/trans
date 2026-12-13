module github.com/luminyra/trans/examples/observability

go 1.27

require (
	github.com/luminyra/obs/telemetry v0.3.0
	github.com/luminyra/trans/rest v0.1.2
	github.com/luminyra/trans/rpc v0.2.0
	go.opentelemetry.io/otel v1.48.0
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc v1.48.0
	go.opentelemetry.io/otel/sdk v1.48.0
	google.golang.org/grpc v1.85.0
)

require (
	github.com/cenkalti/backoff/v7 v7.0.3 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/felixge/httpsnoop v1.1.0 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.34.0 // indirect
	github.com/luminyra/cask v0.2.0 // indirect
	github.com/luminyra/codec v0.2.0 // indirect
	github.com/luminyra/coll v0.1.1 // indirect
	github.com/luminyra/conc v0.1.0 // indirect
	github.com/luminyra/disc v0.1.0 // indirect
	github.com/luminyra/dove v0.1.0 // indirect
	github.com/luminyra/errs v0.1.0 // indirect
	github.com/luminyra/fp v0.2.0 // indirect
	github.com/luminyra/memo v0.1.1 // indirect
	github.com/luminyra/obs v0.1.1 // indirect
	github.com/luminyra/resil v0.3.1 // indirect
	github.com/luminyra/rx v0.2.0 // indirect
	github.com/luminyra/trans v0.3.0 // indirect
	github.com/luminyra/veto v0.1.0 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc v0.72.0 // indirect
	go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp v0.72.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.48.0 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/otel/metric v1.48.0 // indirect
	go.opentelemetry.io/otel/trace v1.48.0 // indirect
	go.opentelemetry.io/proto/otlp v1.11.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/luminyra/trans => ../..

replace github.com/luminyra/trans/sse => ../../sse

replace github.com/luminyra/trans/rest => ../../rest

replace github.com/luminyra/trans/rpc => ../../rpc
