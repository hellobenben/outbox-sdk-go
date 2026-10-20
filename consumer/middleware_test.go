package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hellobenben/outbox-sdk/confirm"
	"github.com/hellobenben/outbox-sdk/internal/testfixtures"
)

type mockDelivery struct {
	headers map[string]any
	acked   bool
	nacked  bool
	requeue bool
}

func (m *mockDelivery) Headers() map[string]any { return m.headers }
func (m *mockDelivery) Ack(bool) error          { m.acked = true; return nil }
func (m *mockDelivery) Nack(_ bool, requeue bool) error {
	m.nacked = true
	m.requeue = requeue
	return nil
}

func TestMiddlewareMismatchedConsumerNacksWithoutConfirm(t *testing.T) {
	called := false
	handled := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	client := confirm.NewClient(confirm.Config{BaseURL: srv.URL})
	d := &mockDelivery{headers: map[string]any{
		"event_id": testfixtures.EventID1, "publish_id": testfixtures.PublishID1, "event_type": "t",
		"consumer_service": "finance-consumer",
	}}
	wrapped := Wrap(client, "play-consumer", func(context.Context, string, string) error {
		handled = true
		return nil
	})
	if err := wrapped(context.Background(), d); err == nil {
		t.Fatal("expected mismatch error")
	}
	if called || handled || d.acked || !d.nacked || d.requeue {
		t.Fatalf("called=%v handled=%v acked=%v nacked=%v requeue=%v", called, handled, d.acked, d.nacked, d.requeue)
	}
}

func TestMiddlewareMatchingConsumerConfirms(t *testing.T) {
	confirmed := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		confirmed = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	client := confirm.NewClient(confirm.Config{BaseURL: srv.URL})
	d := &mockDelivery{headers: map[string]any{
		"event_id": testfixtures.EventID1, "publish_id": testfixtures.PublishID1, "event_type": "t",
		"consumer_service": "play-consumer",
	}}
	wrapped := Wrap(client, "play-consumer", nil)
	if err := wrapped(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	if !confirmed || !d.acked {
		t.Fatalf("confirmed=%v acked=%v", confirmed, d.acked)
	}
}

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
	if !d.nacked || !d.requeue {
		t.Fatal("expected nack requeue")
	}
}

func TestMiddlewarePoisonPayloadConfirmsFalseAndAcks(t *testing.T) {
	var gotResult *bool
	var gotMessage string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var payload map[string]any
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatalf("decode confirm body: %v", err)
		}
		result, ok := payload["result"].(bool)
		if !ok {
			t.Fatalf("result missing: %v", payload)
		}
		gotResult = &result
		gotMessage, _ = payload["message"].(string)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := confirm.NewClient(confirm.Config{BaseURL: srv.URL})
	d := &mockDelivery{headers: map[string]any{
		"event_id": testfixtures.EventID1, "publish_id": testfixtures.PublishID1, "event_type": "t",
	}}
	wrapped := Wrap(client, "svc", func(context.Context, string, string) error {
		return errors.Join(ErrPoisonPayload, errors.New("invalid character 'x' looking for beginning of object"))
	})
	if err := wrapped(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	if gotResult == nil || *gotResult {
		t.Fatalf("expected confirm result=false, got %v", gotResult)
	}
	if gotMessage == "" {
		t.Fatal("expected confirm message")
	}
	if !d.acked || d.nacked {
		t.Fatalf("expected ack without nack, acked=%v nacked=%v", d.acked, d.nacked)
	}
}

func TestMiddlewarePoisonConfirm409Acks(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":409}`))
	}))
	defer srv.Close()

	client := confirm.NewClient(confirm.Config{BaseURL: srv.URL})
	d := &mockDelivery{headers: map[string]any{
		"event_id": testfixtures.EventID1, "publish_id": testfixtures.PublishID1, "event_type": "t",
	}}
	wrapped := Wrap(client, "svc", func(context.Context, string, string) error {
		return ErrPoisonPayload
	})
	if err := wrapped(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	if !d.acked || d.nacked {
		t.Fatalf("expected ack drain on 409, acked=%v nacked=%v", d.acked, d.nacked)
	}
}

func TestMiddlewarePoisonConfirm5xxNacks(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()

	client := confirm.NewClient(confirm.Config{BaseURL: srv.URL})
	d := &mockDelivery{headers: map[string]any{
		"event_id": testfixtures.EventID1, "publish_id": testfixtures.PublishID1, "event_type": "t",
	}}
	wrapped := Wrap(client, "svc", func(context.Context, string, string) error {
		return fmt.Errorf("%w: bad json", ErrPoisonPayload)
	})
	err := wrapped(context.Background(), d)
	if err == nil {
		t.Fatal("expected confirm error")
	}
	if !d.nacked || !d.requeue || d.acked {
		t.Fatalf("expected nack requeue, acked=%v nacked=%v requeue=%v", d.acked, d.nacked, d.requeue)
	}
}

func TestIsPoisonJSONError(t *testing.T) {
	if !IsPoisonJSONError(&json.SyntaxError{}) {
		t.Fatal("expected syntax error to be poison")
	}
	if !IsPoisonJSONError(&json.UnmarshalTypeError{}) {
		t.Fatal("expected unmarshal type error to be poison")
	}
	if IsPoisonJSONError(errors.New("db down")) {
		t.Fatal("business error must not be poison")
	}
}
