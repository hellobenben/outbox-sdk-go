package protocol_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/hellobenben/outbox-sdk-go/protocol"
)

func validEnvelope() protocol.Envelope {
	route := "generation"
	trace := "trace-1"
	causation := "0198f3d2-45d2-7000-8000-000000000001"
	version := uint64(7)
	return protocol.Envelope{
		EventID:        "0198f3d2-45d2-7abc-8def-1234567890ab",
		EventType:      "call.succeeded",
		EventVersion:   2,
		Source:         "llm-gateway",
		SubjectID:      "call-123",
		SubjectVersion: &version,
		CorrelationID:  "correlation-1",
		CausationID:    &causation,
		TraceID:        &trace,
		Route:          &route,
		OccurredAt:     "2026-12-24T01:02:03.123456789Z",
		Payload:        []byte(`{"answer":"ok"}`),
	}
}

func TestEncodeDecodePreservesOriginalBytes(t *testing.T) {
	event := validEnvelope()
	raw := []byte(`{"event_id":"0198f3d2-45d2-7abc-8def-1234567890ab","event_type":"call.succeeded","event_version":2,"source":"llm-gateway","subject_id":"call-123","subject_version":7,"correlation_id":"correlation-1","causation_id":"0198f3d2-45d2-7000-8000-000000000001","trace_id":"trace-1","route":"generation","occurred_at":"2026-12-24T01:02:03.123456789Z","payload": { "answer" : "ok" }}`)
	message, err := protocol.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(message.OriginalBytes(), raw) {
		t.Fatalf("original bytes changed:\n%s", message.OriginalBytes())
	}
	message.OriginalBytes()[0] = 'x'
	if message.OriginalBytes()[0] != '{' {
		t.Fatal("OriginalBytes exposed mutable storage")
	}
	encoded, err := protocol.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.Decode(encoded); err != nil {
		t.Fatalf("encoded envelope does not decode: %v", err)
	}
}

func TestEnvelopeRejectsInvalidFields(t *testing.T) {
	tests := map[string]func(*protocol.Envelope){
		"missing event id":   func(e *protocol.Envelope) { e.EventID = "" },
		"not uuid v7":        func(e *protocol.Envelope) { e.EventID = "0198f3d2-45d2-4abc-8def-1234567890ab" },
		"empty event type":   func(e *protocol.Envelope) { e.EventType = " " },
		"empty source":       func(e *protocol.Envelope) { e.Source = "" },
		"empty subject":      func(e *protocol.Envelope) { e.SubjectID = "" },
		"empty correlation":  func(e *protocol.Envelope) { e.CorrelationID = "" },
		"zero event version": func(e *protocol.Envelope) { e.EventVersion = 0 },
		"non UTC time":       func(e *protocol.Envelope) { e.OccurredAt = "2026-12-24T01:02:03+00:00" },
		"invalid time":       func(e *protocol.Envelope) { e.OccurredAt = "yesterday" },
		"nil payload":        func(e *protocol.Envelope) { e.Payload = nil },
		"array payload":      func(e *protocol.Envelope) { e.Payload = []byte(`[]`) },
		"empty route":        func(e *protocol.Envelope) { value := " "; e.Route = &value },
		"empty trace":        func(e *protocol.Envelope) { value := ""; e.TraceID = &value },
		"bad causation":      func(e *protocol.Envelope) { value := "not-a-uuid"; e.CausationID = &value },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			event := validEnvelope()
			mutate(&event)
			if _, err := protocol.Marshal(event); !errors.Is(err, protocol.ErrInvalidEnvelope) {
				t.Fatalf("expected ErrInvalidEnvelope, got %v", err)
			}
		})
	}
}

func TestSharedFixtures(t *testing.T) {
	valid, err := filepath.Glob("testdata/v1/valid/*.json")
	if err != nil || len(valid) < 2 {
		t.Fatalf("valid fixtures missing: %v", err)
	}
	for _, name := range valid {
		raw, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := protocol.Decode(raw); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	invalid, err := filepath.Glob("testdata/v1/invalid/*.json")
	if err != nil || len(invalid) < 10 {
		t.Fatalf("invalid fixtures missing: %v", err)
	}
	for _, name := range invalid {
		raw, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := protocol.Decode(raw); !errors.Is(err, protocol.ErrInvalidEnvelope) {
			t.Errorf("%s: expected ErrInvalidEnvelope, got %v", name, err)
		}
	}
}

func TestDecodeRejectsUnknownFieldsAndTrailingJSON(t *testing.T) {
	raw, err := protocol.Marshal(validEnvelope())
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range [][]byte{
		append(raw[:len(raw)-1], []byte(`,"credential":"secret"}`)...),
		append(raw, []byte(`{}`)...),
		[]byte("null"),
	} {
		if _, err := protocol.Decode(invalid); !errors.Is(err, protocol.ErrInvalidEnvelope) {
			t.Fatalf("expected rejection, got %v", err)
		}
	}
}

func TestEnvelopeAcceptsMixedCaseUUIDv7AndCausation(t *testing.T) {
	event := validEnvelope()
	// The canonical schema allows mixed-case hex digits for event_id and
	// causation_id; only the v7 version/variant nibbles are fixed.
	event.EventID = "0198F3D2-45D2-7ABC-8DEF-1234567890AB"
	causation := "0198F3D2-45D2-7000-8000-00000000ABCD"
	event.CausationID = &causation
	raw, err := protocol.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := protocol.Decode(raw); err != nil {
		t.Fatalf("mixed-case envelope rejected: %v", err)
	}
}

func TestEnvelopeRejectsNonV7VariantInMixedCase(t *testing.T) {
	for name, id := range map[string]string{
		"version not 7":   "0198F3D2-45D2-4ABC-8DEF-1234567890AB",
		"variant not rfc": "0198F3D2-45D2-7ABC-CDEF-1234567890AB",
	} {
		t.Run(name, func(t *testing.T) {
			event := validEnvelope()
			event.EventID = id
			if _, err := protocol.Marshal(event); !errors.Is(err, protocol.ErrInvalidEnvelope) {
				t.Fatalf("expected rejection, got %v", err)
			}
		})
	}
}
