package repository

import (
	"context"
	"database/sql"
)

type Repository struct {
	db *sql.DB
}

func New(db *sql.DB) *Repository {
	return &Repository{db: db}
}

func (r *Repository) Migrate() error {
	_, err := r.db.Exec(`
		CREATE TABLE IF NOT EXISTS bookings (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			flight_id UUID NOT NULL,
			user_id VARCHAR(255) NOT NULL,
			status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
			seat_id VARCHAR(255),
			saga_id VARCHAR(255),
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
		CREATE TABLE IF NOT EXISTS processed_events (
			event_id VARCHAR(255) PRIMARY KEY,
			processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
	`)
	return err
}

func (r *Repository) CreateBooking(ctx context.Context, flightID, userID, sagaID string) (bookingID string, err error) {
	err = r.db.QueryRowContext(ctx,
		"INSERT INTO bookings (flight_id, user_id, status, saga_id) VALUES ($1, $2, 'PENDING', $3) RETURNING id",
		flightID, userID, sagaID,
	).Scan(&bookingID)
	return bookingID, err
}

// BeginTx starts a new transaction.
func (r *Repository) BeginTx(ctx context.Context) (*sql.Tx, error) {
	return r.db.BeginTx(ctx, nil)
}

// CreateBookingTx inserts a booking within the given transaction.
func (r *Repository) CreateBookingTx(ctx context.Context, tx *sql.Tx, flightID, userID, sagaID string) (bookingID string, err error) {
	err = tx.QueryRowContext(ctx,
		"INSERT INTO bookings (flight_id, user_id, status, saga_id) VALUES ($1, $2, 'PENDING', $3) RETURNING id",
		flightID, userID, sagaID,
	).Scan(&bookingID)
	return bookingID, err
}

func (r *Repository) SetSeatAndStatus(ctx context.Context, bookingID, seatID, status string) error {
	_, err := r.db.ExecContext(ctx, "UPDATE bookings SET seat_id = $1, status = $2 WHERE id = $3", seatID, status, bookingID)
	return err
}

func (r *Repository) SetStatus(ctx context.Context, bookingID, status string) error {
	_, err := r.db.ExecContext(ctx, "UPDATE bookings SET status = $1 WHERE id = $2", status, bookingID)
	return err
}

func (r *Repository) GetBooking(ctx context.Context, bookingID string) (*BookingRow, error) {
	var row BookingRow
	err := r.db.QueryRowContext(ctx,
		"SELECT id, flight_id, user_id, status, COALESCE(seat_id,''), COALESCE(saga_id,'') FROM bookings WHERE id = $1",
		bookingID,
	).Scan(&row.ID, &row.FlightID, &row.UserID, &row.Status, &row.SeatID, &row.SagaID)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func (r *Repository) GetBookingBySagaID(ctx context.Context, sagaID string) (*BookingRow, error) {
	var row BookingRow
	err := r.db.QueryRowContext(ctx,
		"SELECT id, flight_id, user_id, status, COALESCE(seat_id,''), COALESCE(saga_id,'') FROM bookings WHERE saga_id = $1",
		sagaID,
	).Scan(&row.ID, &row.FlightID, &row.UserID, &row.Status, &row.SeatID, &row.SagaID)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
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

type BookingRow struct {
	ID       string
	FlightID string
	UserID   string
	Status   string
	SeatID   string
	SagaID   string
}
