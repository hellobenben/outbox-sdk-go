package consumer

import (
	"context"

	"github.com/hellobenben/outbox-sdk-go/protocol"
	"gorm.io/gorm"
)

type ClaimState string

const (
	ClaimInserted  ClaimState = "inserted"
	ClaimDuplicate ClaimState = "duplicate"
	ClaimConflict  ClaimState = "conflict"
)

type Claim struct {
	Group    string
	Delivery Delivery
	Message  protocol.Message
}

type ClaimResult struct {
	State ClaimState
}

type Quarantine struct {
	Group    string
	Delivery Delivery
	Message  *protocol.Message
	Reason   string
}

// RepairRequest authorizes re-processing one isolated record. The SDK only
// writes the audit row; the host then re-polls the original broker position.
type RepairRequest struct {
	Group    string
	Delivery Delivery
	Operator string
	Reason   string
}

// ReplayRequest reopens an isolated partition from RequestedOffset. The host
// supplies OldestOffset (the broker/dedup retention floor); replaying older
// offsets is rejected because there is no retained evidence to reprocess.
type ReplayRequest struct {
	Group           string
	Partition       Partition
	RequestedOffset uint64
	OldestOffset    uint64
	Operator        string
	Reason          string
}

type RecoveryOutcome string

const (
	RecoveryRequested RecoveryOutcome = "requested"
	RecoverySucceeded RecoveryOutcome = "succeeded"
	RecoveryFailed    RecoveryOutcome = "failed"
)

type RecoveryResult struct {
	AuditID int64
}

// Repository participates in the caller's transaction and never commits it.
// All methods receive the same *gorm.DB transaction handle as the handler so
// Inbox writes, business writes and derived events commit or roll back together.
type Repository interface {
	Claim(context.Context, *gorm.DB, Claim) (ClaimResult, error)
	Quarantine(context.Context, *gorm.DB, Quarantine) error
	Repair(context.Context, *gorm.DB, RepairRequest) (RecoveryResult, error)
	Replay(context.Context, *gorm.DB, ReplayRequest) (RecoveryResult, error)
	CompleteRecovery(context.Context, *gorm.DB, int64, RecoveryOutcome, *uint64) error
}
