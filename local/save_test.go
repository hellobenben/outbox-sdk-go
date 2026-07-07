package local

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	gmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"

	"192.168.1.63/yaozai/outbox/outbox-sdk/internal/testfixtures"
)

func TestSaveValidation(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	gdb, err := gorm.Open(gmysql.New(gmysql.Config{Conn: db, SkipInitializeWithVersion: true}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	mock.ExpectBegin()
	mock.ExpectRollback()

	err = gdb.Transaction(func(tx *gorm.DB) error {
		return Save(context.Background(), tx, SaveInput{
			EventID: "bad", EventType: "t", Payload: `{}`,
			SourceService: "svc", SourceDB: "db",
		})
	})
	if err == nil {
		t.Fatal("expected validation error")
	}
}

func TestSaveSuccess(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	gdb, err := gorm.Open(gmysql.New(gmysql.Config{Conn: db, SkipInitializeWithVersion: true}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO `outbox_event_local`").
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	err = gdb.Transaction(func(tx *gorm.DB) error {
		return Save(context.Background(), tx, SaveInput{
			EventID: testfixtures.EventID1, EventType: "test.created", Payload: `{}`,
			SourceService: "demo", SourceDB: "business",
		})
	})
	if err != nil {
		t.Fatal(err)
	}
}
