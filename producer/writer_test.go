package producer

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hellobenben/outbox-sdk-go/protocol"
)

func testRouter(t *testing.T) *protocol.Router {
	t.Helper()
	router, err := protocol.NewRouter([]protocol.Target{{Source: "worker", EventType: "task.completed", Versions: []uint64{1}}})
	if err != nil {
		t.Fatal(err)
	}
	return router
}

func rawEvent(t *testing.T, id string) []byte {
	t.Helper()
	raw := []byte(`{"event_id":"` + id + `","event_type":"task.completed","event_version":1,"source":"worker","subject_id":"task-9","correlation_id":"correlation-9","occurred_at":"2026-12-24T01:02:03Z","payload": { "done" : true }}`)
	if _, err := protocol.Decode(raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

func testWriter(t *testing.T) *Writer {
	t.Helper()
	writer, err := NewWriter(testRouter(t))
	if err != nil {
		t.Fatal(err)
	}
	return writer
}

func TestNewWriterRequiresRouter(t *testing.T) {
	if _, err := NewWriter(nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil router accepted: %v", err)
	}
}

func TestBuildRowsValidatesAndRoutes(t *testing.T) {
	id := "0198f3d2-45d2-7000-8000-000000000002"
	rows, err := testWriter(t).buildRows([][]byte{rawEvent(t, id)})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows=%d", len(rows))
	}
	row := rows[0]
	if row.EventID != id || row.Stream != "worker" || row.Topic != "task.completed" ||
		row.SubjectID != "task-9" || row.Source != "worker" || row.EventType != "task.completed" ||
		row.CorrelationID != "correlation-9" || row.EventVersion != 1 || len(row.ContentHash) != 32 {
		t.Fatalf("unexpected row: %+v", row)
	}
	if row.OccurredAt != time.Date(2026, 12, 24, 1, 2, 3, 0, time.UTC) {
		t.Fatalf("occurred_at=%v", row.OccurredAt)
	}
	if row.Route != nil {
		t.Fatalf("route=%v", row.Route)
	}
}

func TestBuildRowsRejectsInvalidEnvelopeBeforeSQL(t *testing.T) {
	raw := rawEvent(t, "0198f3d2-45d2-7000-8000-000000000002")
	invalid := []byte(strings.Replace(string(raw), `"source":"worker"`, `"source":"other"`, 1))
	if _, err := testWriter(t).buildRows([][]byte{invalid}); !errors.Is(err, protocol.ErrUnauthorized) {
		t.Fatalf("expected unauthorized, got %v", err)
	}
	malformed := []byte(`{"event_id":"not-a-uuid"}`)
	if _, err := testWriter(t).buildRows([][]byte{malformed}); !errors.Is(err, protocol.ErrInvalidEnvelope) {
		t.Fatalf("expected invalid envelope, got %v", err)
	}
}

func TestBuildRowsRejectsIntraBatchConflictAndDedupsIdentical(t *testing.T) {
	id := "0198f3d2-45d2-7000-8000-000000000002"
	raw := rawEvent(t, id)
	changed := []byte(strings.Replace(string(raw), `"done" : true`, `"done" : false`, 1))

	if _, err := testWriter(t).buildRows([][]byte{raw, changed}); !errors.Is(err, ErrEventConflict) {
		t.Fatalf("expected intra-batch conflict, got %v", err)
	}
	rows, err := testWriter(t).buildRows([][]byte{raw, raw})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("identical duplicate not deduplicated: %d rows", len(rows))
	}
}

func TestWriteRawRequiresHostTransaction(t *testing.T) {
	raw := rawEvent(t, "0198f3d2-45d2-7000-8000-000000000002")
	if err := testWriter(t).WriteRaw(context.Background(), nil, raw); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
}

func TestWriteValidatesEnvelopeBeforeReachingDatabase(t *testing.T) {
	invalid := protocol.Envelope{EventID: "not-a-uuid"}
	if err := testWriter(t).Write(context.Background(), nil, invalid); !errors.Is(err, protocol.ErrInvalidEnvelope) {
		t.Fatalf("expected invalid envelope, got %v", err)
	}
}

func TestOutboxEventTableNameMatchesSQLContract(t *testing.T) {
	var event outboxEvent
	if event.TableName() != "outbox_event" {
		t.Fatalf("table=%s", event.TableName())
	}
}
