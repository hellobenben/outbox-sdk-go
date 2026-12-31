package consumer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hellobenben/outbox-sdk-go/producer"
	"github.com/hellobenben/outbox-sdk-go/protocol"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

type pgConsumerFixture struct {
	pool   *gorm.DB
	reader *gorm.DB
	admin  *gorm.DB
	schema string
}

// newPGConsumerFixture provisions an isolated schema. Set
// OUTBOX_TEST_POSTGRES_DSN to a key/value DSN.
func newPGConsumerFixture(t *testing.T, ctx context.Context) *pgConsumerFixture {
	t.Helper()
	base := os.Getenv("OUTBOX_TEST_POSTGRES_DSN")
	if base == "" {
		t.Skip("real PostgreSQL unverified: OUTBOX_TEST_POSTGRES_DSN is not set")
	}
	admin, err := gorm.Open(postgres.Open(base), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("outbox_consumer_%d", time.Now().UnixNano())
	if err := admin.Exec("CREATE SCHEMA " + schema).Error; err != nil {
		t.Fatal(err)
	}
	schemaDSN := base + " search_path=" + schema
	reader, err := gorm.Open(postgres.Open(schemaDSN), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	migration, err := os.ReadFile("../schema/postgresql/2026-12-24_001_outbox.sql")
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Exec(string(migration)).Error; err != nil {
		t.Fatal(err)
	}
	metadata, err := os.ReadFile("../schema/postgresql/2026-12-31_001_event_source.sql")
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Exec(string(metadata)).Error; err != nil {
		t.Fatal(err)
	}
	if err := reader.Exec("CREATE TABLE business_result (event_id uuid NOT NULL, value text NOT NULL)").Error; err != nil {
		t.Fatal(err)
	}
	pool, err := gorm.Open(postgres.Open(schemaDSN), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	fixture := &pgConsumerFixture{pool: pool, reader: reader, admin: admin, schema: schema}
	t.Cleanup(func() {
		_ = admin.Exec("DROP SCHEMA " + schema + " CASCADE")
	})
	return fixture
}

func (f *pgConsumerFixture) count(t *testing.T, ctx context.Context, table string) int64 {
	t.Helper()
	var count int64
	if err := f.reader.WithContext(ctx).Table(table).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	return count
}

func (f *pgConsumerFixture) transactor() Transactor {
	return TransactorFunc(func(ctx context.Context, fn func(*gorm.DB) error) error {
		return f.pool.WithContext(ctx).Transaction(fn)
	})
}

func (f *pgConsumerFixture) consumer(t *testing.T, source *fakeSource, group string, handler Handler) *Consumer {
	t.Helper()
	cfg := testConfig()
	cfg.Group = group
	consumer, err := New(cfg, Dependencies{Source: source, Transactor: f.transactor(), Router: consumerRouter(t), Handler: handler,
		Inbox: NewPostgresRepository(), Clock: func() time.Time { return time.Now().UTC() }})
	if err != nil {
		t.Fatal(err)
	}
	return consumer
}

func TestConsumerBusinessAndDerivedEventsAreAtomic(t *testing.T) {
	ctx := context.Background()
	fixture := newPGConsumerFixture(t, ctx)
	source := newFakeSource()
	writer, err := producer.NewWriter(consumerRouter(t))
	if err != nil {
		t.Fatal(err)
	}
	var calls int
	handler := HandlerFunc(func(ctx context.Context, tx *gorm.DB, message protocol.Message) error {
		calls++
		if len(source.commits) != 0 {
			t.Error("broker offset committed during database transaction")
		}
		if err := tx.Exec("INSERT INTO business_result VALUES (?, ?)", message.Envelope.EventID, "handled").Error; err != nil {
			return err
		}
		derived := protocol.Envelope{EventID: "0198f3d2-45d2-7000-8000-000000000101", EventType: "task.completed", EventVersion: 1,
			Source: "worker", SubjectID: "derived-1", CorrelationID: message.Envelope.CorrelationID, CausationID: &message.Envelope.EventID,
			OccurredAt: "2026-12-24T01:03:03Z", Payload: []byte(`{"derived":true}`)}
		if err := writer.Write(ctx, tx, derived); err != nil {
			return err
		}
		if calls == 1 {
			return errors.New("temporary after writes")
		}
		return nil
	})
	consumer := fixture.consumer(t, source, "group-a", handler)
	delivery := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000100", Partition{Stream: "worker", Topic: "task.completed"}, 0)
	if _, err := consumer.Process(ctx, delivery); !errors.Is(err, ErrRetryable) {
		t.Fatalf("expected retryable error, got %v", err)
	}
	for _, table := range []string{"business_result", "outbox_event", "inbox_event"} {
		if count := fixture.count(t, ctx, table); count != 0 {
			t.Fatalf("%s count after rollback=%d", table, count)
		}
	}
	if len(source.commits) != 0 {
		t.Fatal("failed transaction advanced offset")
	}
	if _, err := consumer.Process(ctx, delivery); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || fixture.count(t, ctx, "business_result") != 1 || fixture.count(t, ctx, "outbox_event") != 1 || fixture.count(t, ctx, "inbox_event") != 1 {
		t.Fatalf("atomic commit counts calls=%d business=%d outbox=%d inbox=%d", calls, fixture.count(t, ctx, "business_result"), fixture.count(t, ctx, "outbox_event"), fixture.count(t, ctx, "inbox_event"))
	}
	var causation string
	if err := fixture.reader.Raw("SELECT convert_from(envelope,'UTF8')::jsonb->>'causation_id' FROM outbox_event").Scan(&causation).Error; err != nil {
		t.Fatal(err)
	}
	if causation != deliveryMustEventID(t, delivery) {
		t.Fatalf("causation=%s", causation)
	}
	// The offset lives only in the broker; the inbox row stores the source
	// position as identity, not as committed progress.
	var sourceOffset int64
	if err := fixture.reader.Table("inbox_event").Select("source_offset").Scan(&sourceOffset).Error; err != nil {
		t.Fatal(err)
	}
	if sourceOffset != 0 {
		t.Fatalf("inbox identity offset=%d", sourceOffset)
	}
}

func TestConsumerConcurrentDuplicateGroupIsolationAndConflict(t *testing.T) {
	ctx := context.Background()
	fixture := newPGConsumerFixture(t, ctx)
	source := newFakeSource()
	var calls atomic.Int32
	handler := HandlerFunc(func(ctx context.Context, tx *gorm.DB, message protocol.Message) error {
		calls.Add(1)
		time.Sleep(10 * time.Millisecond)
		return tx.Exec("INSERT INTO business_result VALUES (?, ?)", message.Envelope.EventID, message.Envelope.EventID).Error
	})
	consumerA := fixture.consumer(t, source, "group-a", handler)
	delivery := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000110", Partition{Stream: "worker", Topic: "task.completed"}, 0)
	var wait sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wait.Add(1)
		go func() { defer wait.Done(); _, err := consumerA.Process(ctx, delivery); errs <- err }()
	}
	wait.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 1 || fixture.count(t, ctx, "business_result") != 1 || fixture.count(t, ctx, "inbox_event") != 1 {
		t.Fatalf("concurrent duplicate side effects calls=%d", calls.Load())
	}
	consumerB := fixture.consumer(t, source, "group-b", handler)
	if _, err := consumerB.Process(ctx, delivery); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 || fixture.count(t, ctx, "inbox_event") != 2 {
		t.Fatal("groups did not consume independently")
	}

	conflict := delivery
	conflict.Position.Offset = 1
	conflict.Body = []byte(strings.Replace(string(delivery.Body), `"done":true`, `"done":false`, 1))
	if _, err := consumerA.Process(ctx, conflict); !errors.Is(err, ErrPartitionBlocked) {
		t.Fatalf("expected conflict block, got %v", err)
	}
	if calls.Load() != 2 {
		t.Fatal("conflict reached handler")
	}
	var status, original string
	if err := fixture.reader.Raw("SELECT status, convert_from(envelope,'UTF8') FROM inbox_event WHERE consumer = ?", "group-a").Row().Scan(&status, &original); err != nil {
		t.Fatal(err)
	}
	if status != "processed" || original != string(delivery.Body) {
		t.Fatal("conflict changed original inbox result")
	}
	if count := fixture.count(t, ctx, "inbox_exception"); count != 1 {
		t.Fatalf("quarantine row missing, count=%d", count)
	}
}

func TestConsumerRecoveryRepairReplayAndRetentionWindow(t *testing.T) {
	ctx := context.Background()
	fixture := newPGConsumerFixture(t, ctx)
	source := newFakeSource()
	var calls int
	handler := HandlerFunc(func(ctx context.Context, tx *gorm.DB, message protocol.Message) error {
		calls++
		return tx.Exec("INSERT INTO business_result VALUES (?, ?)", message.Envelope.EventID, "handled").Error
	})
	consumer := fixture.consumer(t, source, "group-a", handler)
	partition := Partition{Stream: "worker", Topic: "task.completed", ID: 0}

	corrupt := deliveryFor(t, "0198f3d2-45d2-7000-8000-000000000120", partition, 3)
	corrupt.Body = []byte(`{"corrupt":true}`)
	if _, err := consumer.Process(ctx, corrupt); !errors.Is(err, ErrPartitionBlocked) {
		t.Fatalf("expected block, got %v", err)
	}
	if calls != 0 || fixture.count(t, ctx, "inbox_exception") != 1 {
		t.Fatal("corrupt message not quarantined")
	}
	var exceptionID int64
	if err := fixture.reader.Table("inbox_exception").Select("exception_id").Scan(&exceptionID).Error; err != nil {
		t.Fatal(err)
	}

	repo := NewPostgresRepository()
	if err := fixture.pool.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result, err := repo.Repair(ctx, tx, RepairRequest{Group: "group-a", Delivery: corrupt, Operator: "ops", Reason: "fixed schema"})
		if err != nil {
			return err
		}
		if result.AuditID == 0 {
			t.Fatal("repair did not write audit row")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var repairExceptionID int64
	if err := fixture.reader.Table("inbox_recovery_audit").Select("exception_id").Where("operation = 'repair'").Scan(&repairExceptionID).Error; err != nil {
		t.Fatal(err)
	}
	if repairExceptionID != exceptionID {
		t.Fatalf("repair audit exception_id=%d want %d", repairExceptionID, exceptionID)
	}
	var auditCount int64
	if err := fixture.reader.Table("inbox_recovery_audit").Where("operation = 'repair' AND outcome = 'requested'").Count(&auditCount).Error; err != nil {
		t.Fatal(err)
	}
	if auditCount != 1 {
		t.Fatalf("repair audit count=%d", auditCount)
	}

	// Replay outside the retention window is rejected before any SQL.
	err := fixture.pool.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		_, err := repo.Replay(ctx, tx, ReplayRequest{Group: "group-a", Partition: partition, RequestedOffset: 2, OldestOffset: 3, Operator: "ops", Reason: "replay"})
		return err
	})
	if !errors.Is(err, ErrRetentionWindow) {
		t.Fatalf("expected retention window error, got %v", err)
	}
	var replayCount int64
	if err := fixture.reader.Table("inbox_recovery_audit").Where("operation = 'replay'").Count(&replayCount).Error; err != nil {
		t.Fatal(err)
	}
	if replayCount != 0 {
		t.Fatal("rejected replay still wrote audit row")
	}

	if err := fixture.pool.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result, err := repo.Replay(ctx, tx, ReplayRequest{Group: "group-a", Partition: partition, RequestedOffset: 3, OldestOffset: 3, Operator: "ops", Reason: "replay"})
		if err != nil {
			return err
		}
		after := uint64(5)
		return repo.CompleteRecovery(ctx, tx, result.AuditID, RecoverySucceeded, &after)
	}); err != nil {
		t.Fatal(err)
	}
	var requested, afterOffset int64
	var outcome string
	if err := fixture.reader.Table("inbox_recovery_audit").
		Select("requested_source_offset", "after_source_offset", "outcome").
		Where("operation = 'replay'").Row().Scan(&requested, &afterOffset, &outcome); err != nil {
		t.Fatal(err)
	}
	if requested != 3 || afterOffset != 5 || outcome != "succeeded" {
		t.Fatalf("replay audit requested=%d after=%d outcome=%s", requested, afterOffset, outcome)
	}
}

func deliveryMustEventID(t *testing.T, delivery Delivery) string {
	return mustDecode(t, delivery.Body).Envelope.EventID
}
