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
		CREATE TABLE IF NOT EXISTS payments (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			booking_id VARCHAR(255) NOT NULL,
			saga_id VARCHAR(255) NOT NULL,
			amount_cents BIGINT NOT NULL,
			status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
		CREATE TABLE IF NOT EXISTS processed_events (
			event_id VARCHAR(255) PRIMARY KEY,
			processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
	`)
	return err
}

func (r *Repository) CreatePayment(ctx context.Context, bookingID, sagaID string, amountCents int64) (paymentID string, err error) {
	err = r.db.QueryRowContext(ctx,
		"INSERT INTO payments (booking_id, saga_id, amount_cents, status) VALUES ($1, $2, $3, 'PENDING') RETURNING id",
		bookingID, sagaID, amountCents,
	).Scan(&paymentID)
	return paymentID, err
}

func (r *Repository) SetStatus(ctx context.Context, paymentID, status string) error {
	_, err := r.db.ExecContext(ctx, "UPDATE payments SET status = $1 WHERE id = $2", status, paymentID)
	return err
}

func (r *Repository) GetPaymentByBooking(ctx context.Context, bookingID string) (*PaymentRow, error) {
	var row PaymentRow
	err := r.db.QueryRowContext(ctx,
		"SELECT id, booking_id, saga_id, amount_cents, status FROM payments WHERE booking_id = $1 ORDER BY created_at DESC LIMIT 1",
		bookingID,
	).Scan(&row.ID, &row.BookingID, &row.SagaID, &row.AmountCents, &row.Status)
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

type PaymentRow struct {
	ID           string
	BookingID    string
	SagaID       string
	AmountCents  int64
	Status       string
}
