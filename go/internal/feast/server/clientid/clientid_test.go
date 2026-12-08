package clientid

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/metadata"
)

func TestNormalize(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		expected string
	}{
		{name: "empty", raw: "", expected: Unknown},
		{name: "whitespace only", raw: "   ", expected: Unknown},
		{name: "simple", raw: "pils-orchestrator", expected: "pils-orchestrator"},
		{name: "mixed case is lowercased", raw: "My-Service", expected: "my-service"},
		{name: "padded", raw: "  svc.a_b-1  ", expected: "svc.a_b-1"},
		{name: "illegal characters replaced", raw: "svc:a,b c/d", expected: "svc_a_b_c_d"},
		{name: "non-ascii replaced", raw: "svcé", expected: "svc_"},
		{name: "too long is cut", raw: strings.Repeat("a", MaxLength+10), expected: strings.Repeat("a", MaxLength)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, Normalize(tc.raw))
		})
	}
}

func TestFromHTTP(t *testing.T) {
	header := http.Header{}
	assert.Equal(t, Unknown, FromHTTP(header))

	header.Set("client-id", "My-Svc") // header lookup is case-insensitive
	assert.Equal(t, "my-svc", FromHTTP(header))
}

func TestFromGRPC(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(GRPCMetadataKey, "My-Svc"))
	assert.Equal(t, "my-svc", FromGRPC(ctx))
}

func TestFromGRPC_MetadataWithoutClientID(t *testing.T) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("other", "x"))
	assert.Equal(t, Unknown, FromGRPC(ctx))
}

func TestFromGRPC_NoIncomingMetadata(t *testing.T) {
	assert.Equal(t, Unknown, FromGRPC(context.Background()))
}
