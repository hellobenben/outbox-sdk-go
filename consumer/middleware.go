package consumer

import (
	"context"
	"errors"
	"fmt"

	"github.com/hellobenben/outbox-sdk/confirm"
	"github.com/hellobenben/outbox-sdk/uuidv7"
)

type Acknowledger interface {
	Ack(multiple bool) error
	Nack(multiple, requeue bool) error
}

type Delivery interface {
	Headers() map[string]any
	Acknowledger
}

type HandlerFunc func(ctx context.Context, eventID, eventType string) error

func Wrap(client *confirm.Client, service string, handler HandlerFunc) func(ctx context.Context, d Delivery) error {
	return func(ctx context.Context, d Delivery) error {
		eventID, publishID, eventType, err := parseHeaders(d.Headers())
		if err != nil {
			_ = d.Nack(false, true)
			return err
		}
		if handler != nil {
			if err := handler(ctx, eventID, eventType); err != nil {
				if errors.Is(err, ErrPoisonPayload) {
					return confirmPoison(ctx, client, service, d, eventID, publishID, err)
				}
				_ = d.Nack(false, true)
				return err
			}
		}
		if err := client.Confirm(ctx, confirm.Request{
			EventID:         eventID,
			PublishID:       publishID,
			ConsumerService: service,
			Result:          true,
			Message:         "ok",
		}); err != nil {
			if confirm.IsTerminal(err) {
				_ = d.Ack(false)
				return nil
			}
			_ = d.Nack(false, true)
			return err
		}
		return d.Ack(false)
	}
}

func confirmPoison(
	ctx context.Context,
	client *confirm.Client,
	service string,
	d Delivery,
	eventID, publishID string,
	poisonErr error,
) error {
	msg := truncate(poisonErr.Error(), 500)
	if err := client.Confirm(ctx, confirm.Request{
		EventID:         eventID,
		PublishID:       publishID,
		ConsumerService: service,
		Result:          false,
		Message:         msg,
	}); err != nil {
		if confirm.IsTerminal(err) {
			_ = d.Ack(false)
			return nil
		}
		_ = d.Nack(false, true)
		return err
	}
	return d.Ack(false)
}

func parseHeaders(headers map[string]any) (eventID, publishID, eventType string, err error) {
	eventID, _ = headers["event_id"].(string)
	publishID, _ = headers["publish_id"].(string)
	eventType, _ = headers["event_type"].(string)
	if !uuidv7.Valid(eventID) || !uuidv7.Valid(publishID) || eventType == "" {
		return "", "", "", fmt.Errorf("invalid or missing event_id, publish_id, or event_type headers")
	}
	return eventID, publishID, eventType, nil
}

func truncate(s string, n int) string {
	if n <= 0 || len(s) <= n {
		return s
	}
	return s[:n]
}
