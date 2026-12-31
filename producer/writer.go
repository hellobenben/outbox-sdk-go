// Package producer writes immutable events to a host-owned GORM transaction.
package producer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hellobenben/outbox-sdk-go/protocol"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrEventConflict = errors.New("outbox producer: event_id already has different content")
	ErrInvalidConfig = errors.New("outbox producer: invalid config")
)

// insertBatchSize bounds a single multi-row INSERT. The host owns the
// transaction, so a partial batch failure is rolled back by the host, never
// half-committed by this package.
const insertBatchSize = 1000

// Writer validates and persists events using a host-supplied *gorm.DB. The
// supplied handle is already a transaction when the host needs atomicity with
// its own business writes; the Writer never begins, commits or rolls it back.
type Writer struct {
	router  *protocol.Router
	sources map[string]Source
}

func NewWriter(router *protocol.Router) (*Writer, error) {
	if router == nil {
		return nil, fmt.Errorf("%w: router is required", ErrInvalidConfig)
	}
	return &Writer{router: router}, nil
}

// Write validates and inserts one newly encoded event.
func (w *Writer) Write(ctx context.Context, tx *gorm.DB, event protocol.Envelope) error {
	raw, err := protocol.Marshal(event)
	if err != nil {
		return err
	}
	return w.WriteRaw(ctx, tx, raw)
}

// WriteBatch validates and inserts one finite batch. Empty input is a no-op.
func (w *Writer) WriteBatch(ctx context.Context, tx *gorm.DB, events []protocol.Envelope) error {
	raws := make([][]byte, len(events))
	for i, event := range events {
		raw, err := protocol.Marshal(event)
		if err != nil {
			return fmt.Errorf("events[%d]: %w", i, err)
		}
		raws[i] = raw
	}
	return w.WriteRawBatch(ctx, tx, raws)
}

// WriteRaw stores exactly raw, which is required for retrying an existing event.
func (w *Writer) WriteRaw(ctx context.Context, tx *gorm.DB, raw []byte) error {
	return w.write(ctx, tx, [][]byte{raw})
}

// WriteRawBatch stores exact envelope bytes. Repeating identical bytes for an
// existing event_id is idempotent; different bytes are a conflict and never
// overwrite the original row.
func (w *Writer) WriteRawBatch(ctx context.Context, tx *gorm.DB, raws [][]byte) error {
	return w.write(ctx, tx, raws)
}

func (w *Writer) write(ctx context.Context, tx *gorm.DB, raws [][]byte) error {
	if len(raws) == 0 {
		return nil
	}
	if tx == nil {
		return fmt.Errorf("%w: host transaction is required", ErrInvalidConfig)
	}
	rows, err := w.buildRows(raws)
	if err != nil {
		return err
	}
	db := tx.WithContext(ctx)
	insert := db.Clauses(clause.OnConflict{DoNothing: true})
	if len(rows) == 1 {
		err = insert.Create(&rows[0]).Error
	} else {
		err = insert.CreateInBatches(rows, insertBatchSize).Error
	}
	if err != nil {
		return fmt.Errorf("outbox producer: insert batch: %w", err)
	}
	return w.verify(db, rows)
}

// buildRows performs all input validation and intra-batch conflict detection
// before any SQL is issued.
func (w *Writer) buildRows(raws [][]byte) ([]outboxEvent, error) {
	seen := make(map[string][]byte, len(raws))
	rows := make([]outboxEvent, 0, len(raws))
	for i, raw := range raws {
		message, err := protocol.Decode(raw)
		if err != nil {
			return nil, fmt.Errorf("events[%d]: %w", i, err)
		}
		destination, err := w.router.Resolve(message.Envelope)
		if err != nil {
			return nil, fmt.Errorf("events[%d]: %w", i, err)
		}
		id := message.Envelope.EventID
		if previous, exists := seen[id]; exists {
			if !bytes.Equal(previous, raw) {
				return nil, fmt.Errorf("%w: %s (batch index %d)", ErrEventConflict, id, i)
			}
			continue
		}
		occurredAt, err := time.Parse(time.RFC3339Nano, message.Envelope.OccurredAt)
		if err != nil {
			return nil, fmt.Errorf("events[%d]: %w", i, err)
		}
		seen[id] = raw
		fingerprint := message.Fingerprint()
		parent, state := w.sources[id].columns()
		rows = append(rows, outboxEvent{
			Traceparent:   parent,
			Tracestate:    state,
			EventID:       id,
			Envelope:      message.OriginalBytes(),
			ContentHash:   fingerprint[:],
			EventType:     message.Envelope.EventType,
			Source:        message.Envelope.Source,
			SubjectID:     message.Envelope.SubjectID,
			CorrelationID: message.Envelope.CorrelationID,
			Route:         message.Envelope.Route,
			EventVersion:  int32(message.Envelope.EventVersion),
			OccurredAt:    occurredAt.UTC(),
			Stream:        destination.Stream,
			Topic:         destination.Topic,
		})
	}
	return rows, nil
}

// verify re-reads the persisted rows so a pre-existing row with different bytes
// is reported as a conflict instead of silently accepted.
func (w *Writer) verify(db *gorm.DB, rows []outboxEvent) error {
	ids := make([]string, len(rows))
	for i, row := range rows {
		ids[i] = row.EventID
	}
	var stored []outboxEvent
	if err := db.Select("event_id", "envelope").Where("event_id IN ?", ids).Find(&stored).Error; err != nil {
		return fmt.Errorf("outbox producer: verify batch: %w", err)
	}
	byID := make(map[string][]byte, len(stored))
	for _, row := range stored {
		byID[row.EventID] = append([]byte(nil), row.Envelope...)
	}
	for _, row := range rows {
		original, ok := byID[row.EventID]
		if !ok {
			return fmt.Errorf("outbox producer: event %s was not persisted", row.EventID)
		}
		if !bytes.Equal(original, row.Envelope) {
			return fmt.Errorf("%w: %s", ErrEventConflict, row.EventID)
		}
	}
	return nil
}

// outboxEvent mirrors the identity/envelope/routing columns the producer writes.
// Relay-managed columns (status, retry_count, version, lease_*, next_attempt_at,
// last_error, published_at, observation_version, reported_observation_version,
// created_at, updated_at) are intentionally absent and left at their defaults.
type outboxEvent struct {
	Traceparent   *string   `gorm:"column:traceparent"`
	Tracestate    *string   `gorm:"column:tracestate"`
	EventID       string    `gorm:"column:event_id;type:uuid;primaryKey"`
	Envelope      []byte    `gorm:"column:envelope"`
	ContentHash   []byte    `gorm:"column:content_hash"`
	EventType     string    `gorm:"column:event_type"`
	Source        string    `gorm:"column:source"`
	SubjectID     string    `gorm:"column:subject_id"`
	CorrelationID string    `gorm:"column:correlation_id"`
	Route         *string   `gorm:"column:route"`
	EventVersion  int32     `gorm:"column:event_version"`
	OccurredAt    time.Time `gorm:"column:occurred_at"`
	Stream        string    `gorm:"column:stream"`
	Topic         string    `gorm:"column:topic"`
}

func (outboxEvent) TableName() string { return "outbox_event" }
