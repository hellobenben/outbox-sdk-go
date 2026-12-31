package producer

import (
	"bytes"
	"strings"
	"testing"
)

func TestSourceOutsideEnvelope(t *testing.T) {
	id := "0198f3d2-45d2-7000-8000-000000000002"
	other := "0198f3d2-45d2-7000-8000-000000000003"
	raw := rawEvent(t, id)
	parent := "00-" + strings.Repeat("1", 32) + "-" + strings.Repeat("2", 16) + "-00"
	orig := testWriter(t)
	sources := map[string]Source{id: {Traceparent: parent, Tracestate: "k=sample"}, other: {Traceparent: parent, Tracestate: "k=one,k=two"}}
	w := orig.WithSources(sources)
	delete(sources, id)
	rows, err := w.buildRows([][]byte{raw, rawEvent(t, other), raw})
	if err != nil {
		t.Fatal(err)
	}
	plain, err := orig.buildRows([][]byte{raw})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || plain[0].Traceparent != nil || rows[1].Traceparent != nil || rows[1].Tracestate != nil ||
		rows[0].Traceparent == nil || *rows[0].Traceparent != parent || rows[0].Tracestate == nil || *rows[0].Tracestate != "k=sample" ||
		!bytes.Equal(rows[0].Envelope, raw) || !bytes.Equal(rows[0].ContentHash, plain[0].ContentHash) {
		t.Fatal("source or immutable bytes")
	}
}

func TestAtomicSources(t *testing.T) {
	ctx := t.Context()
	host, reader, _ := producerIntegration(t, ctx)
	a := "0198f3d2-45d2-7000-8000-000000000002"
	b := "0198f3d2-45d2-7000-8000-000000000003"
	raw := [][]byte{rawEvent(t, a), rawEvent(t, b)}
	parent := "00-" + strings.Repeat("1", 32) + "-" + strings.Repeat("2", 16) + "-01"
	plain := testWriter(t)
	w := plain.WithSources(map[string]Source{a: {Traceparent: parent, Tracestate: "k=sample"}, b: {Traceparent: strings.Replace(parent, "-01", "-00", 1)}})
	tx := host.Begin()
	if err := w.WriteRaw(ctx, tx, raw[0]); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback().Error; err != nil {
		t.Fatal(err)
	}
	assertProducerCount(t, ctx, reader, "outbox_event", 0)
	tx = host.Begin()
	if err := w.WriteRawBatch(ctx, tx, raw); err != nil {
		t.Fatal(err)
	}
	if err := plain.WriteRaw(ctx, tx, raw[0]); err != nil {
		t.Fatal(err)
	}
	assertProducerCount(t, ctx, reader, "outbox_event", 0)
	if err := tx.Commit().Error; err != nil {
		t.Fatal(err)
	}
	var count int
	if err := reader.Raw("SELECT count(DISTINCT traceparent) FROM outbox_event").Scan(&count).Error; err != nil || count != 2 {
		t.Fatal("frozen source loss")
	}
}
