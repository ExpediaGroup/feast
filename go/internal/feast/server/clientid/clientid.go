// Package clientid extracts the caller's client identifier from an incoming
// HTTP or gRPC request so it can be attached to request metrics (EAPC-23541).
//
// The value is caller-supplied, so it is normalized into a bounded,
// tag-safe form before it is used as a metrics tag.
package clientid

import (
	"context"
	"net/http"
	"strings"

	"google.golang.org/grpc/metadata"
)

const (
	// HTTPHeaderName is the HTTP header a caller sets to identify itself.
	// It matches the Client-Id header this server already sends to the registry.
	HTTPHeaderName = "Client-Id"

	// GRPCMetadataKey is the gRPC metadata equivalent of HTTPHeaderName.
	// gRPC metadata keys are lowercase.
	GRPCMetadataKey = "client-id"

	// Unknown is used when the caller does not send a client id, or the value
	// is empty once normalized.
	Unknown = "unknown"

	// MaxLength bounds the length of a normalized client id.
	MaxLength = 64

	// SpanTag is the APM span tag that carries the normalized client id.
	SpanTag = "client_id"
)

// FromHTTP returns the normalized client id from the request headers.
func FromHTTP(header http.Header) string {
	return Normalize(header.Get(HTTPHeaderName))
}

// FromGRPC returns the normalized client id from the incoming gRPC metadata.
func FromGRPC(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return Unknown
	}
	values := md.Get(GRPCMetadataKey)
	if len(values) == 0 {
		return Unknown
	}
	return Normalize(values[0])
}

// Normalize trims and lowercases raw, replaces any character outside
// [a-z0-9._-] with '_', and cuts the result to MaxLength. An empty result
// becomes Unknown.
//
// Normalization is lossy: ids that differ only in case or in illegal
// characters become the same value (for example "svc:a" and "svc/a" both
// become "svc_a"), as do ids that share their first MaxLength characters.
// Callers should use ids made of [a-z0-9._-] to keep them distinct.
func Normalize(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return Unknown
	}

	var b strings.Builder
	b.Grow(min(len(trimmed), MaxLength))
	for _, r := range trimmed {
		if b.Len() >= MaxLength {
			break
		}
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}
