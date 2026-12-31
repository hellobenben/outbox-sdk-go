package consumer

import (
	"context"
	"errors"
	"fmt"

	"github.com/hellobenben/outbox-sdk-go/protocol"
	"gorm.io/gorm"
)

// Process handles exactly one original delivery. It never starts a remote call
// inside the database transaction and commits the broker position only after
// the local transaction (or authorized quarantine) has committed.
func (c *Consumer) Process(ctx context.Context, delivery Delivery) (result Result, err error) {
	if delivery.Assignment.ID == "" || delivery.Assignment.Partition != delivery.Position.Partition {
		return Result{}, fmt.Errorf("%w: inconsistent delivery assignment and position", ErrInvalidConfig)
	}
	if err := c.source.Validate(ctx, delivery); err != nil {
		return Result{}, err
	}
	if c.scope != nil {
		parent, state := readSource(delivery.Headers)
		scoped, finish := c.scope(ctx, parent, state)
		ctx = scoped
		defer func() { finish(result.Outcome, err) }()
	}
	message, err := protocol.Decode(delivery.Body)
	if err != nil {
		return c.reject(ctx, delivery, nil, err)
	}
	if _, err := c.router.Resolve(message.Envelope); err != nil {
		return c.reject(ctx, delivery, &message, err)
	}

	var claim ClaimResult
	var handlerErr error
	err = c.transactor.InTransaction(ctx, func(tx *gorm.DB) error {
		var err error
		claim, err = c.inbox.Claim(ctx, tx, Claim{Group: c.config.Group, Delivery: delivery, Message: message})
		if err != nil || claim.State != ClaimInserted {
			return err
		}
		handlerErr = c.handler.Handle(ctx, tx, message)
		return handlerErr
	})
	if err != nil {
		if handlerErr != nil && errors.Is(handlerErr, ErrPermanent) {
			return c.reject(ctx, delivery, &message, handlerErr)
		}
		return Result{}, retryableError{err: err}
	}
	switch claim.State {
	case ClaimConflict:
		return c.reject(ctx, delivery, &message, fmt.Errorf("event_id %s has different content", message.Envelope.EventID))
	case ClaimDuplicate:
		if err := c.source.Commit(ctx, delivery); err != nil {
			return Result{}, err
		}
		return Result{Outcome: OutcomeDuplicate}, nil
	case ClaimInserted:
		if err := c.source.Commit(ctx, delivery); err != nil {
			return Result{}, err
		}
		return Result{Outcome: OutcomeProcessed}, nil
	default:
		return Result{}, retryableError{err: fmt.Errorf("unknown inbox claim state %q", claim.State)}
	}
}

func (c *Consumer) reject(ctx context.Context, delivery Delivery, message *protocol.Message, cause error) (Result, error) {
	if err := c.transactor.InTransaction(ctx, func(tx *gorm.DB) error {
		return c.inbox.Quarantine(ctx, tx, Quarantine{Group: c.config.Group, Delivery: delivery,
			Message: message, Reason: safeReason(cause)})
	}); err != nil {
		return Result{}, retryableError{err: fmt.Errorf("persist quarantine: %w", err)}
	}
	if !c.config.AllowSkip {
		return Result{Outcome: OutcomeQuarantined}, fmt.Errorf("%w: %s/%s/%d@%d", ErrPartitionBlocked,
			delivery.Position.Partition.Stream, delivery.Position.Partition.Topic, delivery.Position.Partition.ID, delivery.Position.Offset)
	}
	if err := c.source.Commit(ctx, delivery); err != nil {
		return Result{}, err
	}
	return Result{Outcome: OutcomeQuarantined}, nil
}

func safeReason(err error) string {
	if err == nil {
		return "unspecified rejection"
	}
	runes := []rune(err.Error())
	const maxReasonRunes = 1024
	if len(runes) > maxReasonRunes {
		return string(runes[:maxReasonRunes])
	}
	return string(runes)
}
