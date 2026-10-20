package confirm

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/hellobenben/outbox-sdk/internal/testfixtures"
)

func TestConfirmSendsSDKVersion(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]any
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Fatal(err)
		}
		got, _ = payload["sdkVersion"].(string)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	client := NewClient(Config{BaseURL: srv.URL})
	err := client.Confirm(context.Background(), Request{
		EventID: testfixtures.EventID1, PublishID: testfixtures.PublishID1,
		ConsumerService: "svc", Result: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got == "" {
		t.Fatal("sdkVersion must be sent")
	}
	if got != sdkVersion() {
		t.Fatalf("sdkVersion=%s want %s", got, sdkVersion())
	}
}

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
	var se *StatusError
	if !errors.As(err, &se) || se.StatusCode != http.StatusBadRequest {
		t.Fatalf("want StatusError 400, got %v", err)
	}
	if IsTerminal(err) {
		t.Fatal("400 must not be terminal")
	}
}

func TestConfirmIsTerminal(t *testing.T) {
	if !IsTerminal(&StatusError{StatusCode: http.StatusNotFound}) {
		t.Fatal("404 should be terminal")
	}
	if !IsTerminal(&StatusError{StatusCode: http.StatusConflict}) {
		t.Fatal("409 should be terminal")
	}
	if IsTerminal(errors.New("network")) {
		t.Fatal("plain error must not be terminal")
	}
}
