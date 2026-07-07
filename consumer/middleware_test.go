package consumer

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"192.168.1.63/yaozai/outbox/outbox-sdk/confirm"
	"192.168.1.63/yaozai/outbox/outbox-sdk/internal/testfixtures"
)

type mockDelivery struct {
	headers map[string]any
	acked   bool
	nacked  bool
}

func (m *mockDelivery) Headers() map[string]any { return m.headers }
func (m *mockDelivery) Ack(bool) error          { m.acked = true; return nil }
func (m *mockDelivery) Nack(bool, bool) error   { m.nacked = true; return nil }

func TestMiddlewareInvalidHeadersNack(t *testing.T) {
	client := confirm.NewClient(confirm.Config{BaseURL: "http://example.com"})
	d := &mockDelivery{headers: map[string]any{"event_id": "x"}}
	wrapped := Wrap(client, "svc", nil)
	_ = wrapped(context.Background(), d)
	if !d.nacked || d.acked {
		t.Fatalf("expected nack on invalid headers")
	}
}

func TestMiddlewareRepublishStillConfirm(t *testing.T) {
	var confirmed bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		confirmed = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	client := confirm.NewClient(confirm.Config{BaseURL: srv.URL})
	d := &mockDelivery{headers: map[string]any{
		"event_id": testfixtures.EventID1, "publish_id": testfixtures.PublishID2, "event_type": "test.created",
	}}
	wrapped := Wrap(client, "svc", func(context.Context, string, string) error { return nil })
	if err := wrapped(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	if !d.acked || !confirmed {
		t.Fatalf("expected confirm+ack, acked=%v confirmed=%v", d.acked, confirmed)
	}
}

func TestMiddlewareHandlerErrorNacks(t *testing.T) {
	client := confirm.NewClient(confirm.Config{BaseURL: "http://example.com"})
	d := &mockDelivery{headers: map[string]any{
		"event_id": testfixtures.EventID1, "publish_id": testfixtures.PublishID1, "event_type": "t",
	}}
	wrapped := Wrap(client, "svc", func(context.Context, string, string) error {
		return errors.New("boom")
	})
	_ = wrapped(context.Background(), d)
	if !d.nacked {
		t.Fatal("expected nack")
	}
}
