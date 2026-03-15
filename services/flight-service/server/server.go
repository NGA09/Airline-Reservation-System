package server

import (
	"context"

	"github.com/sirupsen/logrus"

	"airline-booking/api-proto/flight/v1"
	"airline-booking/services/flight-service/repository"
)

type Server struct {
	flightv1.UnimplementedFlightServiceServer
	repo   *repository.Repository
	logger *logrus.Entry
}

func New(repo *repository.Repository, logger *logrus.Entry) *Server {
	return &Server{repo: repo, logger: logger}
}

func (s *Server) SearchFlights(ctx context.Context, req *flightv1.SearchFlightsRequest) (*flightv1.SearchFlightsResponse, error) {
	rows, err := s.repo.SearchFlights(ctx, req.Origin, req.Destination, req.Date)
	if err != nil {
		return nil, err
	}
	flights := make([]*flightv1.Flight, 0, len(rows))
	for _, r := range rows {
		flights = append(flights, &flightv1.Flight{
			Id:             r.ID,
			RouteId:        r.RouteID,
			AircraftId:     r.AircraftID,
			DepartureTime:  r.DepartureTime,
			ArrivalTime:    r.ArrivalTime,
			Date:           r.Date,
			Origin:         r.Origin,
			Destination:    r.Destination,
		})
	}
	return &flightv1.SearchFlightsResponse{Flights: flights}, nil
}

func (s *Server) GetFlight(ctx context.Context, req *flightv1.GetFlightRequest) (*flightv1.GetFlightResponse, error) {
	row, err := s.repo.GetFlight(ctx, req.FlightId)
	if err != nil || row == nil {
		return &flightv1.GetFlightResponse{}, nil
	}
	return &flightv1.GetFlightResponse{
		Flight: &flightv1.Flight{
			Id:            row.ID,
			RouteId:       row.RouteID,
			AircraftId:    row.AircraftID,
			DepartureTime: row.DepartureTime,
			ArrivalTime:   row.ArrivalTime,
			Date:          row.Date,
			Origin:        row.Origin,
			Destination:   row.Destination,
		},
	}, nil
}
