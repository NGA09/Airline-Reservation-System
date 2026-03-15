package idempotency

import (
	"context"
	"database/sql"
	"time"
)

// Store ensures event processing is idempotent by tracking processed event_ids.
type Store struct {
	db *sql.DB
}

// NewStore creates an idempotency store. Call CreateTable before use.
func NewStore(db *sql.DB) *Store {
	return &Store{db: db}
}

// CreateTable creates the processed_events table if not exists.
func (s *Store) CreateTable(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS processed_events (
			event_id VARCHAR(255) PRIMARY KEY,
			processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`)
	return err
}

// AlreadyProcessed returns true if event_id was already processed.
func (s *Store) AlreadyProcessed(ctx context.Context, eventID string) (bool, error) {
	var count int
	err := s.db.QueryRowContext(ctx, "SELECT COUNT(1) FROM processed_events WHERE event_id = $1", eventID).Scan(&count)
	if err == sql.ErrNoRows {
		return false, nil
	}
	return count > 0, err
}

// MarkProcessed records event_id as processed (call within same tx as business logic when possible).
func (s *Store) MarkProcessed(ctx context.Context, eventID string) error {
	_, err := s.db.ExecContext(ctx, "INSERT INTO processed_events (event_id, processed_at) VALUES ($1, $2) ON CONFLICT (event_id) DO NOTHING", eventID, time.Now())
	return err
}
