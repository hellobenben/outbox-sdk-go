package consumer

import (
	"context"
	"github.com/hellobenben/outbox-sdk-go/protocol"
	"strings"
)

// Header preserves duplicates. Adapters must pass a non-string tracing field as an empty value.
type Header struct{ Name, Value string }

func (Header) String() string   { return "[redacted]" }
func (Header) GoString() string { return "[redacted]" }

// Scope starts a host-owned attempt on an authorized delivery. Both values
// are empty for a new root. The host returns a derived context and a finisher.
type Scope func(ctx context.Context, parent, state string) (context.Context, func(Outcome, error))

func readSource(entries []Header) (string, string) {
	var parent, state string
	for _, e := range entries {
		var dst *string
		switch strings.ToLower(e.Name) {
		case "traceparent":
			dst = &parent
		case "tracestate":
			dst = &state
		default:
			continue
		}
		if *dst != "" || len(e.Value) == 0 || len(e.Value) > 255 {
			return "", ""
		}
		*dst = e.Value
	}
	if !protocol.ValidSource(parent, state) {
		return "", ""
	}
	return parent, state
}
