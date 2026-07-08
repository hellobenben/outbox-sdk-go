package local

import (
	"context"
	"database/sql"
)

type ExecSession interface {
	ExecCtx(ctx context.Context, query string, args ...any) (sql.Result, error)
}

const insertLocalSQL = `INSERT INTO outbox_event_local (
	event_id, event_type, payload, metadata, max_retry_count,
	trace_id, idempotency_key, source_service, source_db, created_at, sync_status
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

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
