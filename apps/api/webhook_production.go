//go:build !portfolio_demo

package main

import "net/http"

func demoWebhookClient() *http.Client { return nil }
