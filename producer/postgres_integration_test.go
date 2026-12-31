package producer

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// producerIntegration connects every participant through an isolated schema so
// the shared development database is never touched. Set OUTBOX_TEST_POSTGRES_DSN
// to a pgx key/value DSN, e.g.
//
//	host=127.0.0.1 port=55439 user=outbox password=outbox_test_only dbname=outbox sslmode=disable
func producerIntegration(t *testing.T, ctx context.Context) (host, independent *gorm.DB, cleanup func()) {
	t.Helper()
	base := os.Getenv("OUTBOX_TEST_POSTGRES_DSN")
	if base == "" {
		t.Skip("real PostgreSQL unverified: OUTBOX_TEST_POSTGRES_DSN is not set")
	}
	schema := fmt.Sprintf("outbox_go_%d", time.Now().UnixNano())
	admin, err := gorm.Open(postgres.Open(base), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.Exec("CREATE SCHEMA " + schema).Error; err != nil {
		t.Fatal(err)
	}
	migration, err := os.ReadFile("../schema/postgresql/2026-12-24_001_outbox.sql")
	if err != nil {
		t.Fatal(err)
	}
	schemaDSN := base + " search_path=" + schema
	schemaDB, err := gorm.Open(postgres.Open(schemaDSN), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := schemaDB.Exec(string(migration)).Error; err != nil {
		t.Fatal(err)
	}
	metadata, err := os.ReadFile("../schema/postgresql/2026-12-31_001_event_source.sql")
	if err != nil {
		t.Fatal(err)
	}
	if err := schemaDB.Exec(string(metadata)).Error; err != nil {
		t.Fatal(err)
	}
	host, err = gorm.Open(postgres.Open(schemaDSN), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	independent, err = gorm.Open(postgres.Open(schemaDSN), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	cleanup = func() {
		_ = admin.Exec("DROP SCHEMA " + schema + " CASCADE")
	}
	t.Cleanup(cleanup)
	return host, independent, cleanup
}

func assertProducerCount(t *testing.T, ctx context.Context, db *gorm.DB, table string, want int64) {
	t.Helper()
	var count int64
	if err := db.WithContext(ctx).Table(table).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("%s count=%d, want %d", table, count, want)
	}
}

func TestProducerCommitFailureLeavesNoPartialWrite(t *testing.T) {
	ctx := context.Background()
	host, independent, _ := producerIntegration(t, ctx)
	if err := host.Exec(`CREATE TABLE parent (id int PRIMARY KEY)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := host.Exec(`CREATE TABLE business (id int PRIMARY KEY, parent_id int REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)`).Error; err != nil {
		t.Fatal(err)
	}
	writer := testWriter(t)
	id := "0198f3d2-45d2-7000-8000-000000000002"
	raw := rawEvent(t, id)

	tx := host.WithContext(ctx).Begin()
	if err := tx.Exec("INSERT INTO business VALUES (1, 999)").Error; err != nil {
		t.Fatal(err)
	}
	if err := writer.WriteRaw(ctx, tx, raw); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit().Error; err == nil {
		t.Fatal("expected deferred commit failure")
	}
	assertProducerCount(t, ctx, independent, "business", 0)
	assertProducerCount(t, ctx, independent, "outbox_event", 0)
}

func TestProducerRollbackLeavesNoEvent(t *testing.T) {
	ctx := context.Background()
	host, independent, _ := producerIntegration(t, ctx)
	if err := host.Exec(`CREATE TABLE business (id int PRIMARY KEY)`).Error; err != nil {
		t.Fatal(err)
	}
	writer := testWriter(t)
	id := "0198f3d2-45d2-7000-8000-000000000002"
	raw := rawEvent(t, id)

	tx := host.WithContext(ctx).Begin()
	if err := tx.Exec("INSERT INTO business VALUES (1)").Error; err != nil {
		t.Fatal(err)
	}
	if err := writer.WriteRaw(ctx, tx, raw); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback().Error; err != nil {
		t.Fatal(err)
	}
	assertProducerCount(t, ctx, independent, "business", 0)
	assertProducerCount(t, ctx, independent, "outbox_event", 0)
}

func TestProducerCommitPersistsBatchAndDedupsIdentical(t *testing.T) {
	ctx := context.Background()
	host, independent, _ := producerIntegration(t, ctx)
	writer := testWriter(t)
	id := "0198f3d2-45d2-7000-8000-000000000002"
	raw := rawEvent(t, id)

	if err := host.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return writer.WriteRawBatch(ctx, tx, [][]byte{raw, raw})
	}); err != nil {
		t.Fatal(err)
	}
	assertProducerCount(t, ctx, independent, "outbox_event", 1)

	var stored []byte
	if err := independent.WithContext(ctx).Table("outbox_event").Select("envelope").Where("event_id = ?", id).Row().Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if string(stored) != string(raw) {
		t.Fatalf("stored bytes differ:\n%s", stored)
	}
}

func TestProducerDuplicateSameContentIdempotent(t *testing.T) {
	ctx := context.Background()
	host, independent, _ := producerIntegration(t, ctx)
	writer := testWriter(t)
	id := "0198f3d2-45d2-7000-8000-000000000002"
	raw := rawEvent(t, id)

	for range 2 {
		if err := host.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			return writer.WriteRaw(ctx, tx, raw)
		}); err != nil {
			t.Fatal(err)
		}
	}
	assertProducerCount(t, ctx, independent, "outbox_event", 1)
}

func TestProducerDuplicateDifferentContentConflicts(t *testing.T) {
	ctx := context.Background()
	host, independent, _ := producerIntegration(t, ctx)
	writer := testWriter(t)
	id := "0198f3d2-45d2-7000-8000-000000000002"
	raw := rawEvent(t, id)
	changed := []byte(strings.Replace(string(raw), `"done" : true`, `"done" : false`, 1))

	if err := host.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return writer.WriteRaw(ctx, tx, raw)
	}); err != nil {
		t.Fatal(err)
	}
	err := host.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return writer.WriteRaw(ctx, tx, changed)
	})
	if err == nil {
		t.Fatal("expected conflict")
	}
	if !strings.Contains(err.Error(), "different content") {
		t.Fatalf("unexpected error: %v", err)
	}
	assertProducerCount(t, ctx, independent, "outbox_event", 1)
	var stored []byte
	if err := independent.WithContext(ctx).Table("outbox_event").Select("envelope").Where("event_id = ?", id).Row().Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if string(stored) != string(raw) {
		t.Fatal("conflict overwrote immutable envelope")
	}
}
