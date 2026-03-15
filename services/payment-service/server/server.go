package server

import (
	"context"

	"github.com/sirupsen/logrus"

	"airline-booking/api-proto/payment/v1"
	"airline-booking/services/payment-service/repository"
)

type Server struct {
	paymentv1.UnimplementedPaymentServiceServer
	repo   *repository.Repository
	logger *logrus.Entry
}

func New(repo *repository.Repository, logger *logrus.Entry) *Server {
	return &Server{repo: repo, logger: logger}
}

func (s *Server) ProcessPayment(ctx context.Context, req *paymentv1.ProcessPaymentRequest) (*paymentv1.ProcessPaymentResponse, error) {
	paymentID, err := s.repo.CreatePayment(ctx, req.BookingId, req.SagaId, req.AmountCents)
	if err != nil {
		return nil, err
	}
	// Simulate: always succeed for demo
	_ = s.repo.SetStatus(ctx, paymentID, "COMPLETED")
	return &paymentv1.ProcessPaymentResponse{
		PaymentId: paymentID,
		Success:   true,
		Message:   "Payment completed",
	}, nil
}

func (s *Server) GetPaymentStatus(ctx context.Context, req *paymentv1.GetPaymentStatusRequest) (*paymentv1.GetPaymentStatusResponse, error) {
	row, err := s.repo.GetPaymentByBooking(ctx, req.BookingId)
	if err != nil || row == nil {
		return &paymentv1.GetPaymentStatusResponse{}, nil
	}
	return &paymentv1.GetPaymentStatusResponse{
		PaymentId:   row.ID,
		Status:      row.Status,
		AmountCents: row.AmountCents,
	}, nil
}
