package confirm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/hellobenben/outbox-sdk/uuidv7"
)

type Config struct {
	BaseURL string
	APIKey  string
	Timeout time.Duration
}

type Client struct {
	cfg    Config
	client *http.Client
}

func NewClient(cfg Config) *Client {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &Client{
		cfg:    cfg,
		client: &http.Client{Timeout: timeout},
	}
}

type Request struct {
	EventID         string
	PublishID       string
	ConsumerService string
	Result          bool
	Message         string
}

func (c *Client) Confirm(ctx context.Context, req Request) error {
	if !uuidv7.Valid(req.EventID) || !uuidv7.Valid(req.PublishID) {
		return fmt.Errorf("eventId and publishId must be uuid v7")
	}
	if strings.TrimSpace(req.ConsumerService) == "" {
		return fmt.Errorf("consumerService is required")
	}
	if !req.Result && strings.TrimSpace(req.Message) == "" {
		return fmt.Errorf("message is required when result is false")
	}
	body, err := json.Marshal(map[string]any{
		"eventId":         req.EventID,
		"publishId":       req.PublishID,
		"consumerService": req.ConsumerService,
		"sdkVersion":      sdkVersion(),
		"result":          req.Result,
		"message":         req.Message,
	})
	if err != nil {
		return err
	}
	url := strings.TrimRight(c.cfg.BaseURL, "/") + "/internal/outbox/confirm"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.cfg.APIKey != "" {
		httpReq.Header.Set("X-API-Key", c.cfg.APIKey)
	}
	resp, err := c.client.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return &StatusError{StatusCode: resp.StatusCode, Body: string(b)}
	}
	return nil
}

func sdkVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	const modulePath = "github.com/hellobenben/outbox-sdk"
	version := ""
	if info.Main.Path == modulePath {
		version = info.Main.Version
	} else {
		for _, dep := range info.Deps {
			if dep.Path != modulePath {
				continue
			}
			if dep.Replace != nil {
				version = dep.Replace.Version
			} else {
				version = dep.Version
			}
			break
		}
	}
	if strings.TrimSpace(version) == "" {
		return "unknown"
	}
	return version
}
