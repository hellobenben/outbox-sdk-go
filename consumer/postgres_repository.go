package consumer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// PostgresRepository implements Inbox with fixed-size SQL operations. It never
// begins, commits or rolls back the host transaction.
type PostgresRepository struct{}

func NewPostgresRepository() *PostgresRepository { return &PostgresRepository{} }

// Claim inserts a 'processed' inbox row inside the host transaction. The row
// commits only when the whole transaction (handler + derived events) commits,
// so there is no transient in-flight state: a failed handler rolls the row back.
// ON CONFLICT DO NOTHING on the composite PRIMARY KEY (consumer, event_id)
// reports 1 affected row for a fresh insert and 0 for a duplicate; the
// duplicate's content_hash is then compared to detect a same-key conflict.
func (r *PostgresRepository) Claim(ctx context.Context, tx *gorm.DB, claim Claim) (ClaimResult, error) {
	contentHash := claim.Message.Fingerprint()
	position := claim.Delivery.Position
	row := inboxEvent{
		Consumer:     claim.Group,
		EventID:      claim.Message.Envelope.EventID,
		Envelope:     claim.Message.OriginalBytes(),
		ContentHash:  contentHash[:],
		Status:       "processed",
		Stream:       position.Partition.Stream,
		Topic:        position.Partition.Topic,
		PartitionID:  int32(position.Partition.ID),
		SourceOffset: int64(position.Offset),
	}
	result := tx.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "consumer"}, {Name: "event_id"}},
		DoNothing: true,
	}).Create(&row)
	if result.Error != nil {
		return ClaimResult{}, fmt.Errorf("outbox consumer: claim inbox: %w", result.Error)
	}
	if result.RowsAffected == 1 {
		return ClaimResult{State: ClaimInserted}, nil
	}
	var existing inboxEvent
	if err := tx.WithContext(ctx).
		Where("consumer = ? AND event_id = ?", claim.Group, claim.Message.Envelope.EventID).
		First(&existing).Error; err != nil {
		return ClaimResult{}, fmt.Errorf("outbox consumer: read claimed inbox: %w", err)
	}
	if !bytes.Equal(existing.ContentHash, contentHash[:]) {
		return ClaimResult{State: ClaimConflict}, nil
	}
	return ClaimResult{State: ClaimDuplicate}, nil
}

// Quarantine writes one isolated row to inbox_exception. A nil Message means the
// envelope could not be decoded, so event_id stays NULL and the raw body is the
// evidence; a non-nil Message preserves the decoded event_id and exact bytes.
func (r *PostgresRepository) Quarantine(ctx context.Context, tx *gorm.DB, item Quarantine) error {
	position := item.Delivery.Position
	var eventID *string
	var envelope []byte
	var contentHash []byte
	if item.Message != nil {
		eventID = &item.Message.Envelope.EventID
		envelope = item.Message.OriginalBytes()
		fingerprint := item.Message.Fingerprint()
		contentHash = fingerprint[:]
	} else {
		envelope = append([]byte(nil), item.Delivery.Body...)
		contentHash = sha256Bytes(item.Delivery.Body)
	}
	row := inboxException{
		Consumer:     item.Group,
		EventID:      eventID,
		Envelope:     envelope,
		ContentHash:  contentHash,
		Stream:       position.Partition.Stream,
		Topic:        position.Partition.Topic,
		PartitionID:  int32(position.Partition.ID),
		SourceOffset: int64(position.Offset),
		Reason:       item.Reason,
		Status:       "isolated",
	}
	if err := tx.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{
			{Name: "consumer"}, {Name: "stream"}, {Name: "topic"}, {Name: "partition_id"}, {Name: "source_offset"}, {Name: "reason"},
		},
		DoNothing: true,
	}).Create(&row).Error; err != nil {
		return fmt.Errorf("outbox consumer: quarantine inbox: %w", err)
	}
	return nil
}

func (r *PostgresRepository) Repair(ctx context.Context, tx *gorm.DB, request RepairRequest) (RecoveryResult, error) {
	if err := validateRepair(request); err != nil {
		return RecoveryResult{}, err
	}
	position := request.Delivery.Position
	var record inboxException
	err := tx.WithContext(ctx).Where(
		"consumer = ? AND stream = ? AND topic = ? AND partition_id = ? AND source_offset = ?",
		request.Group, position.Partition.Stream, position.Partition.Topic, int32(position.Partition.ID), int64(position.Offset),
	).First(&record).Error
	if err != nil {
		return RecoveryResult{}, fmt.Errorf("outbox consumer: repair target: %w", err)
	}
	if record.Status != "isolated" {
		return RecoveryResult{}, fmt.Errorf("outbox consumer: repair target is %q, not isolated", record.Status)
	}
	audit := recoveryAudit{
		ExceptionID: &record.ExceptionID,
		Consumer:    request.Group,
		Stream:      position.Partition.Stream,
		Topic:       position.Partition.Topic,
		PartitionID: int32(position.Partition.ID),
		Operation:   "repair",
		Operator:    request.Operator,
		Reason:      request.Reason,
		Outcome:     "requested",
	}
	if err := tx.WithContext(ctx).Create(&audit).Error; err != nil {
		return RecoveryResult{}, fmt.Errorf("outbox consumer: repair audit: %w", err)
	}
	return RecoveryResult{AuditID: audit.AuditID}, nil
}

func (r *PostgresRepository) Replay(ctx context.Context, tx *gorm.DB, request ReplayRequest) (RecoveryResult, error) {
	if err := validateReplay(request); err != nil {
		return RecoveryResult{}, err
	}
	partition := request.Partition
	requested := int64(request.RequestedOffset)
	audit := recoveryAudit{
		Consumer:              request.Group,
		Stream:                partition.Stream,
		Topic:                 partition.Topic,
		PartitionID:           int32(partition.ID),
		Operation:             "replay",
		RequestedSourceOffset: &requested,
		Operator:              request.Operator,
		Reason:                request.Reason,
		Outcome:               "requested",
	}
	if err := tx.WithContext(ctx).Create(&audit).Error; err != nil {
		return RecoveryResult{}, fmt.Errorf("outbox consumer: replay audit: %w", err)
	}
	return RecoveryResult{AuditID: audit.AuditID}, nil
}

func (r *PostgresRepository) CompleteRecovery(ctx context.Context, tx *gorm.DB, auditID int64, outcome RecoveryOutcome, afterOffset *uint64) error {
	if outcome != RecoverySucceeded && outcome != RecoveryFailed {
		return fmt.Errorf("%w: unknown recovery outcome %q", ErrInvalidConfig, outcome)
	}
	updates := map[string]any{"outcome": string(outcome), "completed_at": time.Now().UTC()}
	if afterOffset != nil {
		updates["after_source_offset"] = int64(*afterOffset)
	}
	if err := tx.WithContext(ctx).Model(&recoveryAudit{}).Where("audit_id = ?", auditID).Updates(updates).Error; err != nil {
		return fmt.Errorf("outbox consumer: complete recovery: %w", err)
	}
	return nil
}

func validateRepair(request RepairRequest) error {
	if request.Group == "" || request.Operator == "" || request.Reason == "" {
		return fmt.Errorf("%w: group, operator and reason are required", ErrInvalidConfig)
	}
	return nil
}

func validateReplay(request ReplayRequest) error {
	if request.Group == "" || request.Operator == "" || request.Reason == "" {
		return fmt.Errorf("%w: group, operator and reason are required", ErrInvalidConfig)
	}
	if request.RequestedOffset < request.OldestOffset {
		return fmt.Errorf("%w: requested %d is older than oldest retained %d", ErrRetentionWindow, request.RequestedOffset, request.OldestOffset)
	}
	return nil
}

func sha256Bytes(raw []byte) []byte {
	digest := sha256.Sum256(raw)
	return digest[:]
}

// inboxEvent mirrors the canonical inbox_event contract. observation_version,
// reported_observation_version, created_at and updated_at are relay-managed and
// left at their database defaults.
type inboxEvent struct {
	Consumer     string  `gorm:"column:consumer;primaryKey"`
	EventID      string  `gorm:"column:event_id;type:uuid;primaryKey"`
	Envelope     []byte  `gorm:"column:envelope"`
	ContentHash  []byte  `gorm:"column:content_hash"`
	Status       string  `gorm:"column:status"`
	Stream       string  `gorm:"column:stream"`
	Topic        string  `gorm:"column:topic"`
	PartitionID  int32   `gorm:"column:partition_id"`
	SourceOffset int64   `gorm:"column:source_offset"`
	Detail       *string `gorm:"column:detail"`
}

func (inboxEvent) TableName() string { return "inbox_event" }

type inboxException struct {
	ExceptionID  int64   `gorm:"column:exception_id;primaryKey"`
	Consumer     string  `gorm:"column:consumer"`
	EventID      *string `gorm:"column:event_id;type:uuid"`
	Envelope     []byte  `gorm:"column:envelope"`
	ContentHash  []byte  `gorm:"column:content_hash"`
	Stream       string  `gorm:"column:stream"`
	Topic        string  `gorm:"column:topic"`
	PartitionID  int32   `gorm:"column:partition_id"`
	SourceOffset int64   `gorm:"column:source_offset"`
	Reason       string  `gorm:"column:reason"`
	Status       string  `gorm:"column:status"`
}

func (inboxException) TableName() string { return "inbox_exception" }

type recoveryAudit struct {
	AuditID               int64   `gorm:"column:audit_id;primaryKey"`
	ExceptionID           *int64  `gorm:"column:exception_id"`
	Consumer              string  `gorm:"column:consumer"`
	Stream                string  `gorm:"column:stream"`
	Topic                 string  `gorm:"column:topic"`
	PartitionID           int32   `gorm:"column:partition_id"`
	Operation             string  `gorm:"column:operation"`
	RequestedSourceOffset *int64  `gorm:"column:requested_source_offset"`
	BeforeSourceOffset    *int64  `gorm:"column:before_source_offset"`
	AfterSourceOffset     *int64  `gorm:"column:after_source_offset"`
	Operator              string  `gorm:"column:operator"`
	Reason                string  `gorm:"column:reason"`
	Outcome               string  `gorm:"column:outcome"`
	Detail                *string `gorm:"column:detail"`
}

func (recoveryAudit) TableName() string { return "inbox_recovery_audit" }
