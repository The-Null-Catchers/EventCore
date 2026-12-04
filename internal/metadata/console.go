package metadata

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

type KeySummary struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	Scopes     []string   `json:"scopes"`
	ExpiresAt  time.Time  `json:"expires_at"`
	Revoked    bool       `json:"revoked"`
	LastUsedAt *time.Time `json:"last_used_at"`
}

func (d *DB) ListKeys(ctx context.Context, workspace, after string, limit int) ([]KeySummary, error) {
	rows, err := d.SQL.QueryContext(ctx, `SELECT id,name,scopes,expires_at,revoked,last_used_at
FROM api_keys WHERE workspace_id=$1 AND id>$2 ORDER BY id LIMIT $3`, workspace, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []KeySummary{}
	for rows.Next() {
		var key KeySummary
		var used sql.NullTime
		var scopes []byte
		if err := rows.Scan(&key.ID, &key.Name, &scopes, &key.ExpiresAt, &key.Revoked, &used); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(scopes, &key.Scopes); err != nil {
			return nil, err
		}
		if used.Valid {
			key.LastUsedAt = &used.Time
		}
		out = append(out, key)
	}
	return out, rows.Err()
}

type AuditEntry struct {
	ID        int64     `json:"id"`
	Actor     string    `json:"actor"`
	Action    string    `json:"action"`
	CreatedAt time.Time `json:"created_at"`
}

func (d *DB) DeadLetterAudit(ctx context.Context, workspace, resource string, after int64, limit int) ([]AuditEntry, error) {
	rows, err := d.SQL.QueryContext(ctx, `SELECT id,actor,action,created_at FROM audit
WHERE workspace_id=$1 AND resource=$2 AND id>$3 AND action IN ('attempt.dlq.retry','attempt.dlq.discard') ORDER BY id LIMIT $4`, workspace, resource, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []AuditEntry{}
	for rows.Next() {
		var entry AuditEntry
		if err := rows.Scan(&entry.ID, &entry.Actor, &entry.Action, &entry.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, rows.Err()
}
