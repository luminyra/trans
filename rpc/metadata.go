package rpc

import (
	"maps"
	"slices"

	"google.golang.org/grpc/metadata"
)

// MetadataCarrier gives gRPC metadata the Get, Set and Keys methods of a
// text map carrier, such as OpenTelemetry's propagation.TextMapCarrier, for
// propagating trace context.
type MetadataCarrier metadata.MD

// Get returns the first value of key.
func (c MetadataCarrier) Get(key string) string {
	if v := metadata.MD(c).Get(key); len(v) > 0 {
		return v[0]
	}
	return ""
}

// Set replaces the values of key with value.
func (c MetadataCarrier) Set(key, value string) { metadata.MD(c).Set(key, value) }

// Keys returns the keys in the carrier.
func (c MetadataCarrier) Keys() []string { return slices.Collect(maps.Keys(c)) }
