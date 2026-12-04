//go:build portfolio_demo

package main

import (
	"crypto/subtle"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/The-Null-Catchers/EventCore/internal/webhooks"
)

const demoDestination = "https://receiver.eventcore.invalid/orders"

type demoTransport struct {
	upstream http.RoundTripper
	secret   string
}

func (d demoTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if d.secret == "" || r.URL.String() != demoDestination {
		return d.upstream.RoundTrip(r)
	}
	defer r.Body.Close()
	payload, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	signature := webhooks.Sign(d.secret, r.Header.Get("X-EventCore-Timestamp"), payload)
	status := http.StatusInternalServerError
	if subtle.ConstantTimeCompare([]byte(signature), []byte(r.Header.Get("X-EventCore-Signature"))) != 1 {
		status = http.StatusUnauthorized
	}
	return &http.Response{
		Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
		StatusCode: status,
		Body:       io.NopCloser(strings.NewReader("")),
		Header:     make(http.Header),
		Request:    r,
	}, nil
}

func demoWebhookClient() *http.Client {
	client := webhooks.SafeClient()
	client.Transport = demoTransport{upstream: client.Transport, secret: os.Getenv("DEMO_WEBHOOK_SECRET")}
	return client
}
