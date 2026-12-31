package producer

import (
	"github.com/hellobenben/outbox-sdk-go/protocol"
)

// Source must come from the host SDK's injection, never from an event's trace_id.
type Source struct {
	Traceparent string
	Tracestate  string
}

func (Source) String() string   { return "[redacted]" }
func (Source) GoString() string { return "[redacted]" }

// WithSources takes a snapshot for a single host batch. It never mutates the shared writer.
func (w Writer) WithSources(items map[string]Source) *Writer {
	w.sources = make(map[string]Source, len(items))
	for id, item := range items {
		if protocol.ValidSource(item.Traceparent, item.Tracestate) {
			w.sources[id] = item
		}
	}
	return &w
}

func (s Source) columns() (*string, *string) {
	if s.Traceparent == "" {
		return nil, nil
	}
	if s.Tracestate == "" {
		return &s.Traceparent, nil
	}
	return &s.Traceparent, &s.Tracestate
}
