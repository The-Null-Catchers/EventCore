package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/The-Null-Catchers/EventCore/internal/metadata"
	"github.com/The-Null-Catchers/EventCore/internal/storage"
)

const consolePageSize = 50

type consoleMetadata interface {
	ListKeys(context.Context, string, string, int) ([]metadata.KeySummary, error)
	DeadLetterAudit(context.Context, string, string, int64, int) ([]metadata.AuditEntry, error)
}

func (s *Server) listGroups(w http.ResponseWriter, r *http.Request, p metadata.Principal, topic string) {
	after := r.URL.Query().Get("after")
	if after != "" && !storage.ValidName(after) {
		fail(w, 400, errors.New("invalid group cursor"))
		return
	}
	if _, err := s.Broker.Config(p.Workspace, topic); err != nil {
		fail(w, 404, err)
		return
	}
	names, more := s.Groups.Names(p.Workspace, topic, after, consolePageSize)
	next := ""
	if more {
		next = names[len(names)-1]
	}
	reply(w, 200, map[string]any{"groups": names, "next_cursor": next})
}

func (s *Server) listKeys(w http.ResponseWriter, r *http.Request, p metadata.Principal) {
	if !Allowed(p, "*", "admin") {
		fail(w, 403, errors.New("admin required"))
		return
	}
	after := r.URL.Query().Get("after")
	if after != "" && !storage.ValidName(after) {
		fail(w, 400, errors.New("invalid key cursor"))
		return
	}
	db, ok := s.Auth.(consoleMetadata)
	if !ok {
		fail(w, 503, errors.New("key inventory unavailable"))
		return
	}
	keys, err := db.ListKeys(r.Context(), p.Workspace, after, consolePageSize+1)
	if err != nil {
		s.internal(w, err)
		return
	}
	next := ""
	if len(keys) > consolePageSize {
		keys = keys[:consolePageSize]
		next = keys[len(keys)-1].ID
	}
	reply(w, 200, map[string]any{"keys": keys, "next_cursor": next})
}

func (s *Server) deadLetterAudit(w http.ResponseWriter, r *http.Request, p metadata.Principal, topic string) {
	if !Allowed(p, topic, "admin") {
		fail(w, 403, errors.New("admin required"))
		return
	}
	cfg, err := s.Broker.Config(p.Workspace, topic)
	if err != nil {
		fail(w, 404, err)
		return
	}
	q := r.URL.Query()
	partition, pErr := strconv.Atoi(q.Get("partition"))
	offset, oErr := strconv.ParseInt(q.Get("offset"), 10, 64)
	after := int64(0)
	var cursorErr error
	if value := q.Get("after"); value != "" {
		after, cursorErr = strconv.ParseInt(value, 10, 64)
	}
	if pErr != nil || oErr != nil || cursorErr != nil || partition < 0 || partition >= cfg.Partitions || offset < 0 || after < 0 {
		fail(w, 400, errors.New("valid partition, offset and audit cursor required"))
		return
	}
	db, ok := s.Auth.(consoleMetadata)
	if !ok {
		fail(w, 503, errors.New("audit inventory unavailable"))
		return
	}
	resource := fmt.Sprintf("%s/%d/%d", topic, partition, offset)
	entries, err := db.DeadLetterAudit(r.Context(), p.Workspace, resource, after, consolePageSize+1)
	if err != nil {
		s.internal(w, err)
		return
	}
	next := ""
	if len(entries) > consolePageSize {
		entries = entries[:consolePageSize]
		next = strconv.FormatInt(entries[len(entries)-1].ID, 10)
	}
	reply(w, 200, map[string]any{"entries": entries, "next_cursor": next})
}
