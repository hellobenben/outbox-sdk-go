// Package consumer implements authorized Iggy consumption with transactional Inbox semantics.
package consumer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/hellobenben/outbox-sdk-go/protocol"
	"gorm.io/gorm"
)

var (
	ErrNoMessage        = errors.New("outbox consumer: no message")
	ErrStaleAssignment  = errors.New("outbox consumer: stale assignment")
	ErrPartitionBlocked = errors.New("outbox consumer: partition blocked at unresolved position")
	ErrRetryable        = errors.New("outbox consumer: retryable processing failure")
	ErrPermanent        = errors.New("outbox consumer: permanent processing failure")
	ErrRetentionWindow  = errors.New("outbox consumer: replay outside retention window")
	ErrInvalidConfig    = errors.New("outbox consumer: invalid config")
)

// Partition identifies one physical log partition.
type Partition struct {
	Stream string
	Topic  string
	ID     uint32
}

// Position is the exact polled broker position; Offset is never recomputed.
type Position struct {
	Partition Partition
	Offset    uint64
	Context   []byte
}

// Assignment is one generation-bound ownership grant.
type Assignment struct {
	ID        string
	Partition Partition
}

// Delivery contains one message only; adapters must not use read-commit polling.
type Delivery struct {
	Assignment Assignment
	Position   Position
	Body       []byte
	Headers    []Header
}

// Source owns group assignment, single-message polling and durable manual commits.
type Source interface {
	Assignments(ctx context.Context) ([]Assignment, error)
	Poll(ctx context.Context, assignment Assignment) (Delivery, error)
	Validate(ctx context.Context, delivery Delivery) error
	Commit(ctx context.Context, delivery Delivery) error
	Reset(ctx context.Context, partition Partition) error
}

// Transactor runs fn inside one host-owned GORM transaction. The host retains
// Begin/Commit/Rollback control; the SDK only receives the *gorm.DB handle and
// never starts or ends the transaction itself.
type Transactor interface {
	InTransaction(ctx context.Context, fn func(tx *gorm.DB) error) error
}

// TransactorFunc adapts host transaction machinery to Transactor.
type TransactorFunc func(context.Context, func(tx *gorm.DB) error) error

func (f TransactorFunc) InTransaction(ctx context.Context, fn func(tx *gorm.DB) error) error {
	return f(ctx, fn)
}

// Handler executes business and derived-event writes using the supplied GORM
// transaction. It MUST NOT commit or roll back tx and MUST NOT perform remote
// I/O inside the transaction.
type Handler interface {
	Handle(context.Context, *gorm.DB, protocol.Message) error
}

type HandlerFunc func(context.Context, *gorm.DB, protocol.Message) error

func (f HandlerFunc) Handle(ctx context.Context, tx *gorm.DB, message protocol.Message) error {
	return f(ctx, tx, message)
}

type permanentError struct{ err error }

func (e permanentError) Error() string        { return e.err.Error() }
func (e permanentError) Unwrap() error        { return e.err }
func (e permanentError) Is(target error) bool { return target == ErrPermanent }

// Permanent classifies a handler failure as safe to quarantine after rollback.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err: err}
}

type retryableError struct{ err error }

func (e retryableError) Error() string        { return fmt.Sprintf("%v: %v", ErrRetryable, e.err) }
func (e retryableError) Unwrap() error        { return e.err }
func (e retryableError) Is(target error) bool { return target == ErrRetryable }

// Config is explicitly injected by the host, not loaded from a runtime file.
type Config struct {
	Group                   string
	AllowSkip               bool
	MaxConcurrentPartitions int
	MaxRetries              int
	RetryDelay              time.Duration
	PollInterval            time.Duration
	AssignmentRefresh       time.Duration
}

// Dependencies contains every external capability used by Consumer.
type Dependencies struct {
	Scope      Scope
	Source     Source
	Transactor Transactor
	Router     *protocol.Router
	Handler    Handler
	Inbox      Repository
	Clock      func() time.Time
}

type Consumer struct {
	scope      Scope
	config     Config
	source     Source
	transactor Transactor
	router     *protocol.Router
	handler    Handler
	inbox      Repository
	now        func() time.Time
}

func New(config Config, dependencies Dependencies) (*Consumer, error) {
	if config.Group == "" || config.MaxConcurrentPartitions <= 0 || config.MaxRetries < 0 ||
		config.RetryDelay <= 0 || config.PollInterval <= 0 || config.AssignmentRefresh <= 0 ||
		dependencies.Source == nil || dependencies.Transactor == nil || dependencies.Router == nil ||
		dependencies.Handler == nil || dependencies.Inbox == nil || dependencies.Clock == nil {
		return nil, fmt.Errorf("%w: group, bounds, timing and all dependencies are required", ErrInvalidConfig)
	}
	return &Consumer{scope: dependencies.Scope, config: config, source: dependencies.Source, transactor: dependencies.Transactor,
		router: dependencies.Router, handler: dependencies.Handler, inbox: dependencies.Inbox, now: dependencies.Clock}, nil
}

type Outcome string

const (
	OutcomeProcessed   Outcome = "processed"
	OutcomeDuplicate   Outcome = "duplicate"
	OutcomeQuarantined Outcome = "quarantined"
)

type Result struct {
	Outcome Outcome
}
