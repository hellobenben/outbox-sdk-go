package local

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	gmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"

	"github.com/hellobenben/outbox-sdk/internal/testfixtures"
)

func validBatchInputs() []SaveInput {
	return []SaveInput{
		{
			EventID:       testfixtures.EventID1,
			EventType:     "sync.item",
			Payload:       `{"id":1}`,
			SourceService: "sync-svc",
			SourceDB:      "biz",
		},
		{
			EventID:       testfixtures.EventID2,
			EventType:     "sync.item",
			Payload:       `{"id":2}`,
			SourceService: "sync-svc",
			SourceDB:      "biz",
		},
	}
}

func openGormMock(t *testing.T) (*gorm.DB, sqlmock.Sqlmock, *sql.DB) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	gdb, err := gorm.Open(gmysql.New(gmysql.Config{Conn: db, SkipInitializeWithVersion: true}), &gorm.Config{})
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	return gdb, mock, db
}

func TestSaveBatchEmptyNoop(t *testing.T) {
	gdb, mock, db := openGormMock(t)
	defer db.Close()

	mock.ExpectBegin()
	mock.ExpectCommit()

	err := gdb.Transaction(func(tx *gorm.DB) error {
		return SaveBatch(context.Background(), tx, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSaveBatchValidationNoInsert(t *testing.T) {
	gdb, mock, db := openGormMock(t)
	defer db.Close()

	mock.ExpectBegin()
	mock.ExpectRollback()

	inputs := validBatchInputs()
	inputs[1].EventID = "bad"

	err := gdb.Transaction(func(tx *gorm.DB) error {
		return SaveBatch(context.Background(), tx, inputs)
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSaveBatchSuccess(t *testing.T) {
	gdb, mock, db := openGormMock(t)
	defer db.Close()

	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO `outbox_event_local`").
		WillReturnResult(sqlmock.NewResult(1, 2))
	mock.ExpectCommit()

	err := gdb.Transaction(func(tx *gorm.DB) error {
		return SaveBatch(context.Background(), tx, validBatchInputs())
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSaveBatchRollbackLeavesNoRows(t *testing.T) {
	gdb, mock, db := openGormMock(t)
	defer db.Close()

	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO `outbox_event_local`").
		WillReturnResult(sqlmock.NewResult(1, 2))
	mock.ExpectRollback()

	err := gdb.Transaction(func(tx *gorm.DB) error {
		if err := SaveBatch(context.Background(), tx, validBatchInputs()); err != nil {
			return err
		}
		return errors.New("force rollback")
	})
	if err == nil {
		t.Fatal("expected transaction error")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSaveBatchUniqueConflict(t *testing.T) {
	gdb, mock, db := openGormMock(t)
	defer db.Close()

	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO `outbox_event_local`").
		WillReturnError(errors.New("Error 1062: Duplicate entry for key 'uk_event_id'"))
	mock.ExpectRollback()

	err := gdb.Transaction(func(tx *gorm.DB) error {
		return SaveBatch(context.Background(), tx, validBatchInputs())
	})
	if err == nil {
		t.Fatal("expected unique conflict error")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSaveSessionBatchEmptyNoop(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := SaveSessionBatch(context.Background(), dbExecSession{db: db}, nil); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSaveSessionBatchValidationNoInsert(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	inputs := validBatchInputs()
	inputs[0].Payload = "   "

	err = SaveSessionBatch(context.Background(), dbExecSession{db: db}, inputs)
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput, got %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSaveSessionBatchSuccess(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	mock.ExpectExec("INSERT INTO outbox_event_local").
		WithArgs(
			testfixtures.EventID1, "sync.item", `{"id":1}`, nil, 3, nil, nil, "sync-svc", "biz", sqlmock.AnyArg(), "pending_sync",
			testfixtures.EventID2, "sync.item", `{"id":2}`, nil, 3, nil, nil, "sync-svc", "biz", sqlmock.AnyArg(), "pending_sync",
		).
		WillReturnResult(sqlmock.NewResult(1, 2))

	if err := SaveSessionBatch(context.Background(), dbExecSession{db: db}, validBatchInputs()); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSaveSessionBatchUniqueConflict(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	mock.ExpectExec("INSERT INTO outbox_event_local").
		WillReturnError(errors.New("Error 1062: Duplicate entry for key 'uk_event_id'"))

	err = SaveSessionBatch(context.Background(), dbExecSession{db: db}, validBatchInputs())
	if err == nil {
		t.Fatal("expected unique conflict error")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
