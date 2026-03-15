package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sirupsen/logrus"
)

const SeatLockTTL = 15 * time.Minute

type Repository struct {
	db    *sql.DB
	redis *redis.Client
	log   *logrus.Entry
}

func New(db *sql.DB, rdb *redis.Client, log *logrus.Entry) *Repository {
	return &Repository{db: db, redis: rdb, log: log}
}

func (r *Repository) Migrate() error {
	_, err := r.db.Exec(`
		CREATE TABLE IF NOT EXISTS seats (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			flight_id UUID NOT NULL,
			number VARCHAR(10) NOT NULL,
			state VARCHAR(20) NOT NULL DEFAULT 'AVAILABLE',
			locked_by_saga_id VARCHAR(255),
			version INT NOT NULL DEFAULT 0,
			UNIQUE(flight_id, number)
		);
		CREATE TABLE IF NOT EXISTS processed_events (
			event_id VARCHAR(255) PRIMARY KEY,
			processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
	`)
	return err
}

func seatLockKey(sagaID string) string {
	return fmt.Sprintf("seat_lock:%s", sagaID)
}

func (r *Repository) SetSeatLock(ctx context.Context, sagaID string, flightID, seatID string) error {
	key := seatLockKey(sagaID)
	val, _ := json.Marshal(map[string]string{"flight_id": flightID, "seat_id": seatID})
	return r.redis.Set(ctx, key, val, SeatLockTTL).Err()
}

func (r *Repository) DeleteSeatLock(ctx context.Context, sagaID string) error {
	return r.redis.Del(ctx, seatLockKey(sagaID)).Err()
}

// ExistsSeatLock returns true if Redis has a lock key for the saga.
func (r *Repository) ExistsSeatLock(ctx context.Context, sagaID string) (bool, error) {
	n, err := r.redis.Exists(ctx, seatLockKey(sagaID)).Result()
	return n > 0, err
}

// LockedSeatRow is a seat currently in LOCKED state.
type LockedSeatRow struct {
	SagaID   string
	FlightID string
	SeatID   string
}

// GetLockedSeats returns all seats with state = 'LOCKED' and non-null locked_by_saga_id.
func (r *Repository) GetLockedSeats(ctx context.Context) ([]LockedSeatRow, error) {
	rows, err := r.db.QueryContext(ctx, "SELECT locked_by_saga_id, flight_id, id FROM seats WHERE state = 'LOCKED' AND locked_by_saga_id IS NOT NULL")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []LockedSeatRow
	for rows.Next() {
		var row LockedSeatRow
		if err := rows.Scan(&row.SagaID, &row.FlightID, &row.SeatID); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (r *Repository) ReserveSeat(ctx context.Context, flightID, seatID, sagaID, bookingID string) (bool, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var version int
	var state string
	err = tx.QueryRowContext(ctx, "SELECT state, version FROM seats WHERE flight_id = $1 AND id = $2 FOR UPDATE", flightID, seatID).Scan(&state, &version)
	if err == sql.ErrNoRows {
		// Create seat if not exists (e.g. first reservation for this flight)
		_, err = tx.ExecContext(ctx, "INSERT INTO seats (flight_id, number, state, locked_by_saga_id, version) VALUES ($1, $2, 'LOCKED', $3, 1)", flightID, seatID, sagaID)
		if err != nil {
			return false, err
		}
		if err = tx.Commit(); err != nil {
			return false, err
		}
		r.SetSeatLock(context.Background(), sagaID, flightID, seatID)
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if state != "AVAILABLE" {
		return false, nil
	}
	res, err := tx.ExecContext(ctx, "UPDATE seats SET state = 'LOCKED', locked_by_saga_id = $1, version = version + 1 WHERE flight_id = $2 AND id = $3 AND version = $4", sagaID, flightID, seatID, version)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return false, nil
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	r.SetSeatLock(context.Background(), sagaID, flightID, seatID)
	return true, nil
}

func (r *Repository) ReleaseSeat(ctx context.Context, flightID, seatID, sagaID string) (bool, error) {
	res, err := r.db.ExecContext(ctx, "UPDATE seats SET state = 'AVAILABLE', locked_by_saga_id = NULL WHERE flight_id = $1 AND id = $2 AND locked_by_saga_id = $3", flightID, seatID, sagaID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	r.DeleteSeatLock(context.Background(), sagaID)
	return n > 0, nil
}

// ReleaseSeatBySagaID releases any seat locked by the given saga_id (for PaymentFailed compensation).
// Returns released, flightID, seatID for publishing SeatReleased event.
func (r *Repository) ReleaseSeatBySagaID(ctx context.Context, sagaID string) (released bool, flightID, seatID string, err error) {
	err = r.db.QueryRowContext(ctx, "SELECT flight_id, id FROM seats WHERE locked_by_saga_id = $1 LIMIT 1", sagaID).Scan(&flightID, &seatID)
	if err == sql.ErrNoRows {
		return false, "", "", nil
	}
	if err != nil {
		return false, "", "", err
	}
	ok, err := r.ReleaseSeat(ctx, flightID, seatID, sagaID)
	return ok, flightID, seatID, err
}

func (r *Repository) ConfirmSeat(ctx context.Context, flightID, seatID string) error {
	_, err := r.db.ExecContext(ctx, "UPDATE seats SET state = 'BOOKED', locked_by_saga_id = NULL WHERE flight_id = $1 AND id = $2", flightID, seatID)
	return err
}

func (r *Repository) GetSeatsByFlight(ctx context.Context, flightID string) ([]SeatRow, error) {
	rows, err := r.db.QueryContext(ctx, "SELECT id, flight_id, number, state FROM seats WHERE flight_id = $1", flightID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SeatRow
	for rows.Next() {
		var row SeatRow
		if err := rows.Scan(&row.ID, &row.FlightID, &row.Number, &row.State); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (r *Repository) GetOneAvailableSeat(ctx context.Context, flightID string) (seatID string, err error) {
	err = r.db.QueryRowContext(ctx, "SELECT id FROM seats WHERE flight_id = $1 AND state = 'AVAILABLE' LIMIT 1 FOR UPDATE SKIP LOCKED", flightID).Scan(&seatID)
	if err == sql.ErrNoRows {
		// Create one seat for this flight for demo
		err = r.db.QueryRowContext(ctx, "INSERT INTO seats (flight_id, number, state) VALUES ($1, '1', 'AVAILABLE') RETURNING id", flightID).Scan(&seatID)
	}
	return seatID, err
}

type SeatRow struct {
	ID       string
	FlightID string
	Number   string
	State    string
}

func (r *Repository) MarkEventProcessed(ctx context.Context, eventID string) error {
	_, err := r.db.ExecContext(ctx, "INSERT INTO processed_events (event_id, processed_at) VALUES ($1, NOW()) ON CONFLICT (event_id) DO NOTHING", eventID)
	return err
}

func (r *Repository) AlreadyProcessed(ctx context.Context, eventID string) (bool, error) {
	var n int
	err := r.db.QueryRowContext(ctx, "SELECT COUNT(1) FROM processed_events WHERE event_id = $1", eventID).Scan(&n)
	return n > 0, err
}
