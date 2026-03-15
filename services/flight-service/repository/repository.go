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
		CREATE TABLE IF NOT EXISTS routes (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			origin VARCHAR(10) NOT NULL,
			destination VARCHAR(10) NOT NULL
		);
		CREATE TABLE IF NOT EXISTS aircraft (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			model VARCHAR(100) NOT NULL,
			capacity INT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS flights (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			route_id UUID NOT NULL REFERENCES routes(id),
			aircraft_id UUID NOT NULL REFERENCES aircraft(id),
			departure_time VARCHAR(10) NOT NULL,
			arrival_time VARCHAR(10) NOT NULL,
			date VARCHAR(10) NOT NULL
		);
	`)
	if err != nil {
		return err
	}
	// Seed minimal data if empty
	var count int
	_ = r.db.QueryRow("SELECT COUNT(*) FROM routes").Scan(&count)
	if count == 0 {
		_, _ = r.db.Exec("INSERT INTO routes (origin, destination) VALUES ('JFK', 'LAX'), ('LAX', 'JFK')")
	}
	var acCount int
	_ = r.db.QueryRow("SELECT COUNT(*) FROM aircraft").Scan(&acCount)
	if acCount == 0 {
		_, _ = r.db.Exec("INSERT INTO aircraft (model, capacity) VALUES ('B737', 180)")
	}
	var flightCount int
	_ = r.db.QueryRow("SELECT COUNT(*) FROM flights").Scan(&flightCount)
	if flightCount == 0 {
		_, _ = r.db.Exec(`
			INSERT INTO flights (route_id, aircraft_id, departure_time, arrival_time, date)
			SELECT r.id, a.id, '08:00', '11:00', '2025-06-01' FROM routes r, aircraft a LIMIT 1
		`)
	}
	return nil
}

type FlightRow struct {
	ID             string
	RouteID        string
	AircraftID     string
	DepartureTime  string
	ArrivalTime    string
	Date           string
	Origin         string
	Destination    string
}

func (r *Repository) SearchFlights(ctx context.Context, origin, destination, date string) ([]FlightRow, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT f.id, f.route_id, f.aircraft_id, f.departure_time, f.arrival_time, f.date, ro.origin, ro.destination
		FROM flights f
		JOIN routes ro ON f.route_id = ro.id
		WHERE ro.origin = $1 AND ro.destination = $2 AND f.date = $3
	`, origin, destination, date)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []FlightRow
	for rows.Next() {
		var row FlightRow
		if err := rows.Scan(&row.ID, &row.RouteID, &row.AircraftID, &row.DepartureTime, &row.ArrivalTime, &row.Date, &row.Origin, &row.Destination); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (r *Repository) GetFlight(ctx context.Context, flightID string) (*FlightRow, error) {
	var row FlightRow
	err := r.db.QueryRowContext(ctx, `
		SELECT f.id, f.route_id, f.aircraft_id, f.departure_time, f.arrival_time, f.date, ro.origin, ro.destination
		FROM flights f
		JOIN routes ro ON f.route_id = ro.id
		WHERE f.id = $1
	`, flightID).Scan(&row.ID, &row.RouteID, &row.AircraftID, &row.DepartureTime, &row.ArrivalTime, &row.Date, &row.Origin, &row.Destination)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return &row, err
}
