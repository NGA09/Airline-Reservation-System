package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

// OutboxEntry represents a row in the outbox table.
type OutboxEntry struct {
	ID            int64
	AggregateType string
	AggregateID   string
	EventType     string
	Payload       []byte
	CreatedAt     time.Time
}

// Store handles outbox table and polling.
type Store struct {
	db        *sql.DB
	tableName string
}

// NewStore creates an outbox store. Call CreateTable before use.
func NewStore(db *sql.DB, tableName string) *Store {
	if tableName == "" {
		tableName = "outbox"
	}
	return &Store{db: db, tableName: tableName}
}

// CreateTable creates the outbox table.
func (s *Store) CreateTable(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS `+s.tableName+` (
			id BIGSERIAL PRIMARY KEY,
			aggregate_type VARCHAR(255) NOT NULL,
			aggregate_id VARCHAR(255) NOT NULL,
			event_type VARCHAR(255) NOT NULL,
			payload JSONB NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			published_at TIMESTAMPTZ
		)
	`)
	return err
}

// Add adds an event to the outbox (call within same transaction as business data).
func (s *Store) Add(ctx context.Context, tx *sql.Tx, aggregateType, aggregateID, eventType string, payload interface{}) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+s.tableName+" (aggregate_type, aggregate_id, event_type, payload, created_at) VALUES ($1, $2, $3, $4, $5)",
		aggregateType, aggregateID, eventType, data, time.Now())
	return err
}

// FetchUnpublished returns up to limit unpublished entries and marks them as published.
func (s *Store) FetchUnpublished(ctx context.Context, limit int) ([]OutboxEntry, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT id, aggregate_type, aggregate_id, event_type, payload, created_at FROM "+s.tableName+" WHERE published_at IS NULL ORDER BY id LIMIT $1", limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []OutboxEntry
	for rows.Next() {
		var e OutboxEntry
		var payload []byte
		if err := rows.Scan(&e.ID, &e.AggregateType, &e.AggregateID, &e.EventType, &payload, &e.CreatedAt); err != nil {
			return nil, err
		}
		e.Payload = payload
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// MarkPublished sets published_at for the given id.
func (s *Store) MarkPublished(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx, "UPDATE "+s.tableName+" SET published_at = $1 WHERE id = $2", time.Now(), id)
	return err
}
