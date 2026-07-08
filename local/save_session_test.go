package local

import (
	"context"
	"database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/hellobenben/outbox-sdk/internal/testfixtures"
)

type dbExecSession struct {
	db *sql.DB
}

func (s dbExecSession) ExecCtx(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return s.db.ExecContext(ctx, query, args...)
}

func TestSaveSessionValidation(t *testing.T) {
	db, _, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	err = SaveSession(context.Background(), dbExecSession{db: db}, SaveInput{
		EventID: "bad", EventType: "t", Payload: `{}`,
		SourceService: "svc", SourceDB: "db",
	})
	if err == nil {
		t.Fatal("expected validation error")
	}
}

func TestSaveSessionSuccess(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	mock.ExpectExec("INSERT INTO outbox_event_local").
		WithArgs(
			testfixtures.EventID1,
			"data:room:post:dev:vrspace",
			`{"operationType":3,"roomIds":[1]}`,
			nil,
			3,
			nil,
			nil,
			"vr-space-api-edge",
			"vr_space",
			sqlmock.AnyArg(),
			"pending_sync",
		).
		WillReturnResult(sqlmock.NewResult(1, 1))

	err = SaveSession(context.Background(), dbExecSession{db: db}, SaveInput{
		EventID:       testfixtures.EventID1,
		EventType:     "data:room:post:dev:vrspace",
		Payload:       `{"operationType":3,"roomIds":[1]}`,
		SourceService: "vr-space-api-edge",
		SourceDB:      "vr_space",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
