package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/The-Null-Catchers/EventCore/internal/deadletters"
	"github.com/The-Null-Catchers/EventCore/internal/metadata"
	"github.com/The-Null-Catchers/EventCore/internal/storage"
)

type consoleAuth struct{ testAuth }

func (consoleAuth) ListKeys(_ context.Context, workspace, _ string, _ int) ([]metadata.KeySummary, error) {
	return []metadata.KeySummary{{ID: workspace + "-key", Name: "Example", Scopes: []string{"metrics:read"}}}, nil
}

func (consoleAuth) DeadLetterAudit(_ context.Context, workspace, resource string, after int64, _ int) ([]metadata.AuditEntry, error) {
	return []metadata.AuditEntry{{ID: after + 1, Actor: workspace + " / " + resource, Action: "attempt.dlq.discard"}}, nil
}

func TestConsoleGroupInventoryAndLease(t *testing.T) {
	h, b := apiFixture(t)
	if err := b.Create(storage.Topic{Workspace: "other", Name: "orders", Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	path := "/v1/topics/orders/groups"
	for _, input := range []struct{ token, group string }{{"admin", "billing"}, {"other", "foreign"}} {
		w := request(h, http.MethodPost, path, input.token, "{\"name\":\""+input.group+"\",\"start\":\"earliest\"}")
		if w.Code != 201 {
			t.Fatal(w.Code, w.Body)
		}
	}
	for _, tc := range []struct {
		path, token, body string
		status            int
	}{
		{path, "", "authentication", 401},
		{path, "read", "scope denied", 403},
		{path, "consume", "{\"groups\":[\"billing\"],\"next_cursor\":\"\"}", 200},
		{path + "?after=foreign", "consume", "\"groups\":[]", 200},
		{path + "?after=!", "consume", "invalid group cursor", 400},
		{path, "other", "{\"groups\":[\"foreign\"],\"next_cursor\":\"\"}", 200},
	} {
		w := request(h, http.MethodGet, tc.path, tc.token, "")
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.body) {
			t.Fatalf("%s as %s: %d %s", tc.path, tc.token, w.Code, w.Body)
		}
	}
	if w := request(h, http.MethodPost, "/v1/topics/orders/events", "admin", "{\"type\":\"order\",\"data\":{}}"); w.Code != 201 {
		t.Fatal(w.Code, w.Body)
	}
	g := path + "/billing"
	joined := request(h, http.MethodPost, g+"/join", "consume", "{\"member\":\"member\"}")
	var snap struct{ Epoch uint64 }
	if err := json.Unmarshal(joined.Body.Bytes(), &snap); err != nil || snap.Epoch == 0 {
		t.Fatal(joined.Code, joined.Body, err)
	}
	data, err := json.Marshal(map[string]any{"member": "member", "epoch": snap.Epoch})
	if err != nil {
		t.Fatal(err)
	}
	if w := request(h, http.MethodPost, g+"/pull", "consume", string(data)); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	w := request(h, http.MethodGet, g, "consume", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "\"lease_expires_at\"") || strings.Contains(w.Body.String(), "\"token\"") {
		t.Fatal(w.Code, w.Body)
	}
}

func TestConsoleKeyInventory(t *testing.T) {
	h := (&Server{Auth: consoleAuth{}}).Handler()
	for _, tc := range []struct {
		token, query, match string
		status              int
	}{
		{"", "", "authentication", 401},
		{"metrics", "", "admin required", 403},
		{"admin", "?after=!", "invalid key cursor", 400},
		{"admin", "", "demo-key", 200},
		{"other", "", "other-key", 200},
	} {
		w := request(h, http.MethodGet, "/v1/keys"+tc.query, tc.token, "")
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.match) || strings.Contains(w.Body.String(), "token") {
			t.Fatalf("%s: %d %s", tc.token, w.Code, w.Body)
		}
	}
}

func TestConsoleDLQAuditAuthorization(t *testing.T) {
	_, broker := apiFixture(t)
	if err := broker.Create(storage.Topic{Workspace: "demo", Name: "orders.DLQ", Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	h := (&Server{Broker: broker, Auth: consoleAuth{}, DeadLetters: &deadletters.Manager{Broker: broker}}).Handler()
	base := "/v1/topics/orders.DLQ/dead-letters/audit"
	for _, tc := range []struct {
		token, query string
		status       int
	}{
		{"", "?partition=0&offset=0", 401},
		{"read", "?partition=0&offset=0", 403},
		{"other", "?partition=0&offset=0", 404},
		{"admin", "?partition=0&offset=-1", 400},
		{"admin", "?partition=1&offset=0", 400},
		{"admin", "?partition=0&offset=0&after=-1", 400},
		{"admin", "?partition=0&offset=3&after=1", 200},
	} {
		w := request(h, http.MethodGet, base+tc.query, tc.token, "")
		if w.Code != tc.status {
			t.Fatalf("%s as %s: %d %s", tc.query, tc.token, w.Code, w.Body)
		}
		if w.Code == 200 && (!strings.Contains(w.Body.String(), "demo / orders.DLQ/0/3") ||
			!strings.Contains(w.Body.String(), "\"id\":2")) {
			t.Fatal(w.Body)
		}
	}
}

func TestConsolePostgresReadsAreScoped(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL required for real PostgreSQL integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, err := metadata.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.SQL.Close()
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	workspace := "console-" + storage.ID()
	other := "console-" + storage.ID()
	for _, w := range []string{workspace, other} {
		if err := db.Bootstrap(ctx, w, w+"@example.com", "synthetic-test-password"); err != nil {
			t.Fatal(err)
		}
	}
	p := metadata.Principal{Workspace: workspace, ID: "operator"}
	id, _, err := db.CreateKey(ctx, p, "example", []string{"metrics:read"}, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, "/v1/topics/orders.DLQ/dead-letters/retry", nil)
	if w := httptest.NewRecorder(); !(&Server{Auth: db}).audit(w, r, p, "dlq.retry", "orders.DLQ/0/0") {
		t.Fatal(w.Code, w.Body)
	}
	for _, w := range []string{workspace, other} {
		keys, err := db.ListKeys(ctx, w, "", 2)
		audit, auditErr := db.DeadLetterAudit(ctx, w, "orders.DLQ/0/0", 0, 2)
		if err != nil || auditErr != nil {
			t.Fatal(err, auditErr)
		}
		if w == other {
			if len(keys) != 0 || len(audit) != 0 {
				t.Fatal("foreign workspace metadata leaked")
			}
		} else if len(keys) != 1 || keys[0].ID != id || len(audit) != 1 || audit[0].Actor != "operator" {
			t.Fatal(keys, audit)
		}
	}
}
