package local

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/hellobenben/outbox-sdk/uuidv7"
)

var ErrInvalidInput = errors.New("invalid save input")

type SaveInput struct {
	EventID        string
	EventType      string
	Payload        string
	Metadata       *string
	MaxRetryCount  int
	TraceID        *string
	IdempotencyKey *string
	SourceService  string
	SourceDB       string
	CreatedAt      time.Time
}

type eventLocalPO struct {
	ID               uint64     `gorm:"column:id;primaryKey"`
	EventID          string     `gorm:"column:event_id"`
	EventType        string     `gorm:"column:event_type"`
	Payload          string     `gorm:"column:payload"`
	Metadata         *string    `gorm:"column:metadata;type:json"`
	MaxRetryCount    int        `gorm:"column:max_retry_count"`
	TraceID          *string    `gorm:"column:trace_id"`
	IdempotencyKey   *string    `gorm:"column:idempotency_key"`
	SourceService    string     `gorm:"column:source_service"`
	SourceDB         string     `gorm:"column:source_db"`
	CreatedAt        time.Time  `gorm:"column:created_at"`
	SyncStatus       string     `gorm:"column:sync_status"`
	SyncedAt         *time.Time `gorm:"column:synced_at"`
	SyncErrorMessage *string    `gorm:"column:sync_error_message"`
}

func (eventLocalPO) TableName() string { return "outbox_event_local" }

func Save(ctx context.Context, tx *gorm.DB, in SaveInput) error {
	row, err := buildRow(in)
	if err != nil {
		return err
	}
	return tx.WithContext(ctx).Create(&row).Error
}

// SaveBatch inserts multiple local outbox rows in the caller's transaction.
// Empty inputs is a no-op. All inputs are validated before any INSERT.
func SaveBatch(ctx context.Context, tx *gorm.DB, inputs []SaveInput) error {
	if len(inputs) == 0 {
		return nil
	}
	rows, err := buildRows(inputs)
	if err != nil {
		return err
	}
	return tx.WithContext(ctx).Create(&rows).Error
}

func buildRows(inputs []SaveInput) ([]eventLocalPO, error) {
	rows := make([]eventLocalPO, 0, len(inputs))
	for i, in := range inputs {
		row, err := buildRow(in)
		if err != nil {
			return nil, fmt.Errorf("inputs[%d]: %w", i, err)
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func buildRow(in SaveInput) (eventLocalPO, error) {
	if err := validate(in); err != nil {
		return eventLocalPO{}, err
	}
	maxRetry := in.MaxRetryCount
	if maxRetry <= 0 {
		maxRetry = 3
	}
	createdAt := in.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now()
	}
	return eventLocalPO{
		EventID:        in.EventID,
		EventType:      in.EventType,
		Payload:        in.Payload,
		Metadata:       in.Metadata,
		MaxRetryCount:  maxRetry,
		TraceID:        in.TraceID,
		IdempotencyKey: in.IdempotencyKey,
		SourceService:  in.SourceService,
		SourceDB:       in.SourceDB,
		CreatedAt:      createdAt,
		SyncStatus:     "pending_sync",
	}, nil
}

func validate(in SaveInput) error {
	if !uuidv7.Valid(in.EventID) {
		return fmt.Errorf("%w: event_id must be uuid v7", ErrInvalidInput)
	}
	if strings.TrimSpace(in.EventType) == "" ||
		strings.TrimSpace(in.Payload) == "" ||
		strings.TrimSpace(in.SourceService) == "" ||
		strings.TrimSpace(in.SourceDB) == "" {
		return fmt.Errorf("%w: event_type, payload, source_service, source_db are required", ErrInvalidInput)
	}
	return nil
}
