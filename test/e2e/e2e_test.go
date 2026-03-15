// Package e2e contains end-to-end tests for the full booking flow.
// Run against Minikube or docker-compose. Flow: search flight -> create booking -> reserve seat -> payment -> confirm.
package e2e

import (
	"testing"
)

func TestPlaceholder(t *testing.T) {
	// TODO: E2E test: search flight, create booking, verify SeatReserved -> PaymentCompleted -> BookingConfirmed
	// Include failure scenario: payment rejected -> seat released.
	t.Skip("e2e tests not implemented yet")
}
