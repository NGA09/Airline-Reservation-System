package logger

import (
	"os"

	"github.com/sirupsen/logrus"
)

// New creates a structured logger with service name.
// If OPENOBSERVE_URL is set (e.g. "http://openobserve:5080"), logs are also sent to OpenObserve.
func New(serviceName string) *logrus.Entry {
	log := logrus.New()
	log.SetOutput(os.Stdout)
	log.SetFormatter(&logrus.JSONFormatter{})
	log.SetLevel(logrus.InfoLevel)
	AddOpenObserveHook(log, serviceName)
	return log.WithField("service", serviceName)
}

// WithRequestID adds request_id to the logger.
func WithRequestID(log *logrus.Entry, requestID string) *logrus.Entry {
	return log.WithField("request_id", requestID)
}

// WithSagaID adds saga_id to the logger.
func WithSagaID(log *logrus.Entry, sagaID string) *logrus.Entry {
	return log.WithField("saga_id", sagaID)
}

// WithEventID adds event_id to the logger.
func WithEventID(log *logrus.Entry, eventID string) *logrus.Entry {
	return log.WithField("event_id", eventID)
}
