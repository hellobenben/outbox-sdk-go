package local

import (
	"context"
	"database/sql"
	"strings"
)

type ExecSession interface {
	ExecCtx(ctx context.Context, query string, args ...any) (sql.Result, error)
}

const insertLocalSQL = `INSERT INTO outbox_event_local (
	event_id, event_type, payload, metadata, max_retry_count,
	trace_id, idempotency_key, source_service, source_db, created_at, sync_status
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

const insertLocalPrefix = `INSERT INTO outbox_event_local (
	event_id, event_type, payload, metadata, max_retry_count,
	trace_id, idempotency_key, source_service, source_db, created_at, sync_status
) VALUES `

const insertLocalValueTuple = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"

func SaveSession(ctx context.Context, session ExecSession, in SaveInput) error {
	row, err := buildRow(in)
	if err != nil {
		return err
	}
	_, err = session.ExecCtx(ctx, insertLocalSQL,
		row.EventID,
		row.EventType,
		row.Payload,
		row.Metadata,
		row.MaxRetryCount,
		row.TraceID,
		row.IdempotencyKey,
		row.SourceService,
		row.SourceDB,
		row.CreatedAt,
		row.SyncStatus,
	)
	return err
}

// SaveSessionBatch inserts multiple local outbox rows via the caller's ExecSession.
// Empty inputs is a no-op. All inputs are validated before any INSERT.
func SaveSessionBatch(ctx context.Context, session ExecSession, inputs []SaveInput) error {
	if len(inputs) == 0 {
		return nil
	}
	rows, err := buildRows(inputs)
	if err != nil {
		return err
	}
	query, args := buildBatchInsert(rows)
	_, err = session.ExecCtx(ctx, query, args...)
	return err
}

func buildBatchInsert(rows []eventLocalPO) (string, []any) {
	tuples := make([]string, len(rows))
	args := make([]any, 0, len(rows)*11)
	for i, row := range rows {
		tuples[i] = insertLocalValueTuple
		args = append(args,
			row.EventID,
			row.EventType,
			row.Payload,
			row.Metadata,
			row.MaxRetryCount,
			row.TraceID,
			row.IdempotencyKey,
			row.SourceService,
			row.SourceDB,
			row.CreatedAt,
			row.SyncStatus,
		)
	}
	return insertLocalPrefix + strings.Join(tuples, ", "), args
}
