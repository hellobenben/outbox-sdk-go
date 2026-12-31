// Package protocol implements the transport-neutral v1 outbox event contract.
package protocol

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"encoding/hex"
)

var ErrInvalidEnvelope = errors.New("outbox protocol: invalid envelope")

//go:embed schema/v1/envelope.schema.json
var schemaV1 string

// SchemaV1 returns an independent copy of the vendored JSON Schema.
func SchemaV1() []byte { return []byte(schemaV1) }

// Envelope is the complete v1 event. Optional fields are pointers so an absent
// value is distinguishable from an explicitly empty value.
type Envelope struct {
	EventID        string          `json:"event_id"`
	EventType      string          `json:"event_type"`
	EventVersion   uint64          `json:"event_version"`
	Source         string          `json:"source"`
	SubjectID      string          `json:"subject_id"`
	SubjectVersion *uint64         `json:"subject_version,omitempty"`
	CorrelationID  string          `json:"correlation_id"`
	CausationID    *string         `json:"causation_id,omitempty"`
	TraceID        *string         `json:"trace_id,omitempty"`
	Route          *string         `json:"route,omitempty"`
	OccurredAt     string          `json:"occurred_at"`
	Payload        json.RawMessage `json:"payload"`
}

// Message couples the decoded event with the exact bytes received on the wire.
type Message struct {
	Envelope Envelope
	raw      []byte
}

// OriginalBytes returns a copy; callers cannot mutate the stored identity.
func (m Message) OriginalBytes() []byte { return append([]byte(nil), m.raw...) }

// Fingerprint identifies exact envelope content, not merely event_id.
func (m Message) Fingerprint() [sha256.Size]byte { return sha256.Sum256(m.raw) }

// Marshal validates and encodes an event. Retries of an existing event should
// decode and reuse Message.OriginalBytes instead of re-marshalling it.
func Marshal(event Envelope) ([]byte, error) {
	if err := event.Validate(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("%w: encode: %v", ErrInvalidEnvelope, err)
	}
	return raw, nil
}

// Decode strictly decodes one UTF-8 JSON object and retains its original bytes.
func Decode(raw []byte) (Message, error) {
	if !utf8.Valid(raw) {
		return Message{}, fmt.Errorf("%w: input is not UTF-8", ErrInvalidEnvelope)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var event Envelope
	if err := decoder.Decode(&event); err != nil {
		return Message{}, fmt.Errorf("%w: decode: %v", ErrInvalidEnvelope, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return Message{}, fmt.Errorf("%w: trailing JSON value", ErrInvalidEnvelope)
	}
	if err := event.Validate(); err != nil {
		return Message{}, err
	}
	return Message{Envelope: event, raw: append([]byte(nil), raw...)}, nil
}

// Validate checks the schema invariants independently of deployment routing.
func (e Envelope) Validate() error {
	if !validUUIDv7(e.EventID) {
		return invalid("event_id must be a canonical UUIDv7")
	}
	for name, value := range map[string]string{
		"event_type": e.EventType, "source": e.Source,
		"subject_id": e.SubjectID, "correlation_id": e.CorrelationID,
	} {
		if strings.TrimSpace(value) == "" {
			return invalid(name + " must be nonempty")
		}
	}
	if e.EventVersion == 0 {
		return invalid("event_version must be positive")
	}
	if e.Route != nil && strings.TrimSpace(*e.Route) == "" {
		return invalid("route must be nonempty when present")
	}
	if e.TraceID != nil && strings.TrimSpace(*e.TraceID) == "" {
		return invalid("trace_id must be nonempty when present")
	}
	if e.CausationID != nil && !validUUID(*e.CausationID) {
		return invalid("causation_id must be a canonical UUID")
	}
	if !strings.HasSuffix(e.OccurredAt, "Z") {
		return invalid("occurred_at must be UTC RFC3339 with Z suffix")
	}
	if _, err := time.Parse(time.RFC3339Nano, e.OccurredAt); err != nil {
		return invalid("occurred_at must be UTC RFC3339")
	}
	trimmed := bytes.TrimSpace(e.Payload)
	if len(trimmed) < 2 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return invalid("payload must be a JSON object")
	}
	return nil
}

func invalid(reason string) error { return fmt.Errorf("%w: %s", ErrInvalidEnvelope, reason) }

func validUUIDv7(value string) bool {
	id, ok := parseUUID(value)
	return ok && id[6]>>4 == 7 && id[8]&0xc0 == 0x80
}

func validUUID(value string) bool { _, ok := parseUUID(value); return ok }

// Preserve the original parser's compact, canonical, URN and wrapped forms.
func parseUUID(value string) (id [16]byte, ok bool) {
	switch len(value) {
	case 45:
		if !strings.EqualFold(value[:9], "urn:uuid:") {
			return id, false
		}
		value = value[9:]
	case 38:
		value = value[1:37]
	case 32:
		_, err := hex.Decode(id[:], []byte(value))
		return id, err == nil
	case 36:
	default:
		return id, false
	}
	if value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return id, false
	}
	compact := value[:8] + value[9:13] + value[14:18] + value[19:23] + value[24:]
	_, err := hex.Decode(id[:], []byte(compact))
	return id, err == nil
}
