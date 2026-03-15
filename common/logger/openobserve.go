package logger

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
)

// openobserveHook sends log entries to OpenObserve via HTTP JSON API.
type openobserveHook struct {
	baseURL    string
	org        string
	stream     string
	user       string
	password   string
	serviceName string
	client     *http.Client
}

func (h *openobserveHook) Levels() []logrus.Level {
	return logrus.AllLevels
}

func (h *openobserveHook) Fire(entry *logrus.Entry) error {
	rec := make(map[string]interface{})
	rec["log"] = entry.Message
	rec["service"] = h.serviceName
	rec["level"] = entry.Level.String()
	rec["_timestamp"] = entry.Time.UTC().Format(time.RFC3339Nano)
	for k, v := range entry.Data {
		rec[k] = v
	}
	body, err := json.Marshal([]map[string]interface{}{rec})
	if err != nil {
		return nil
	}
	url := h.baseURL + "/api/" + h.org + "/" + h.stream + "/_json"
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil
	}
	req.Header.Set("Content-Type", "application/json")
	if h.user != "" || h.password != "" {
		req.SetBasicAuth(h.user, h.password)
	}
	go func() {
		_, _ = h.client.Do(req)
	}()
	return nil
}

var (
	openobserveOnce sync.Once
	openobserveConfig *openobserveHook
)

// AddOpenObserveHook adds an OpenObserve hook when OPENOBSERVE_URL is set.
// OPENOBSERVE_URL is the base URL (e.g. http://openobserve:5080).
// Optional: OPENOBSERVE_ORG (default "default"), OPENOBSERVE_STREAM (default "logs"),
// OPENOBSERVE_USER, OPENOBSERVE_PASSWORD for basic auth.
func AddOpenObserveHook(log *logrus.Logger, serviceName string) {
	url := os.Getenv("OPENOBSERVE_URL")
	if url == "" {
		return
	}
	org := os.Getenv("OPENOBSERVE_ORG")
	if org == "" {
		org = "default"
	}
	stream := os.Getenv("OPENOBSERVE_STREAM")
	if stream == "" {
		stream = "logs"
	}
	user := os.Getenv("OPENOBSERVE_USER")
	password := os.Getenv("OPENOBSERVE_PASSWORD")

	openobserveOnce.Do(func() {
		openobserveConfig = &openobserveHook{
			baseURL:     url,
			org:         org,
			stream:      stream,
			user:        user,
			password:    password,
			serviceName: "",
			client:      &http.Client{Timeout: 10 * time.Second},
		}
	})
	hook := &openobserveHook{
		baseURL:     openobserveConfig.baseURL,
		org:         openobserveConfig.org,
		stream:      openobserveConfig.stream,
		user:        openobserveConfig.user,
		password:    openobserveConfig.password,
		serviceName: serviceName,
		client:      openobserveConfig.client,
	}
	log.AddHook(hook)
}
