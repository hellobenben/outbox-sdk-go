package confirm

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"192.168.1.63/yaozai/outbox/outbox-sdk/internal/testfixtures"
)

func TestConfirmSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/outbox/confirm" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := NewClient(Config{BaseURL: srv.URL, APIKey: "k"})
	err := client.Confirm(context.Background(), Request{
		EventID: testfixtures.EventID1, PublishID: testfixtures.PublishID1,
		ConsumerService: "svc", Result: true, Message: "ok",
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestConfirmFailureStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("bad"))
	}))
	defer srv.Close()

	client := NewClient(Config{BaseURL: srv.URL})
	err := client.Confirm(context.Background(), Request{
		EventID: testfixtures.EventID1, PublishID: testfixtures.PublishID1,
		ConsumerService: "svc", Result: true,
	})
	if err == nil {
		t.Fatal("expected error")
	}
}
