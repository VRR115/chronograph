package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/udaykr117/chronograph/internal/storage"
)

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 1*time.Second)
	defer cancel()

	checks := map[string]any{}
	overall := "ok"
	code := http.StatusOK

	start := time.Now()
	if err := s.store.Ping(ctx); err != nil {
		checks["postgres"] = map[string]any{
			"status":  "down",
			"error":   err.Error(),
			"checked": time.Since(start).Milliseconds(),
		}
		overall = "degraded"
		code = http.StatusServiceUnavailable
	} else {
		checks["postgres"] = map[string]any{
			"status":  "ok",
			"checked": time.Since(start).Milliseconds(),
		}
	}

	writeJSON(w, code, map[string]any{
		"status": overall,
		"checks": checks,
	})
}

func (s *Server) handleEntity(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, errors.New("entity id required"))
		return
	}
	view, err := s.store.ReadEntity(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if view == nil {
		writeError(w, http.StatusNotFound, fmt.Errorf("entity %s not found", id))
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleEntityAt(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	tsStr := r.URL.Query().Get("ts")
	if tsStr == "" {
		writeError(w, http.StatusBadRequest, errors.New("ts query parameter required (RFC3339)"))
		return
	}
	ts, err := time.Parse(time.RFC3339, tsStr)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid ts: %w", err))
		return
	}
	view, err := s.store.EntityStateAt(r.Context(), id, ts)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if view == nil {
		writeError(w, http.StatusNotFound, fmt.Errorf("entity %s had no events at or before %s", id, tsStr))
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleEntityDiff(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	fromStr := r.URL.Query().Get("from")
	toStr := r.URL.Query().Get("to")
	if fromStr == "" || toStr == "" {
		writeError(w, http.StatusBadRequest, errors.New("from and to query parameters required (RFC3339)"))
		return
	}
	from, err := time.Parse(time.RFC3339, fromStr)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid from: %w", err))
		return
	}
	to, err := time.Parse(time.RFC3339, toStr)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Errorf("invalid to: %w", err))
		return
	}
	if to.Before(from) {
		writeError(w, http.StatusBadRequest, errors.New("to must be >= from"))
		return
	}
	diff, err := s.store.EntityDiff(r.Context(), id, from, to)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if diff == nil {
		writeError(w, http.StatusNotFound, fmt.Errorf("entity %s has no state at %s", id, toStr))
		return
	}
	writeJSON(w, http.StatusOK, diff)
}

func (s *Server) handleCausalChain(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	depth := intParam(r, "depth", 3)
	limit := intParam(r, "limit", 20)
	chain, err := s.store.CausalChain(r.Context(), id, depth, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, chain)
}

func (s *Server) handleDownstream(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	relationship := r.URL.Query().Get("relationship")
	if relationship == "" {
		writeError(w, http.StatusBadRequest, errors.New("relationship query parameter required"))
		return
	}
	depth := intParam(r, "depth", 3)

	asOf := time.Now().UTC()
	if tsStr := r.URL.Query().Get("ts"); tsStr != "" {
		ts, err := time.Parse(time.RFC3339, tsStr)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Errorf("invalid ts: %w", err))
			return
		}
		asOf = ts
	}

	view, err := s.store.Downstream(r.Context(), id, relationship, depth, asOf)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleEntityContext(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, errors.New("entity id required"))
		return
	}
	opts := storage.ContextOptions{
		EventLimit: intParam(r, "event_limit", 20),
		ChainDepth: intParam(r, "chain_depth", 3),
		ChainLimit: intParam(r, "chain_limit", 5),
	}
	if tsStr := r.URL.Query().Get("ts"); tsStr != "" {
		ts, err := time.Parse(time.RFC3339, tsStr)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Errorf("invalid ts: %w", err))
			return
		}
		opts.AsOf = ts
	}
	view, err := s.store.EntityContext(r.Context(), id, opts)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	if view == nil {
		writeError(w, http.StatusNotFound, fmt.Errorf("entity %s not found", id))
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleGraph(w http.ResponseWriter, r *http.Request) {
	var asOf time.Time
	if tsStr := r.URL.Query().Get("ts"); tsStr != "" {
		ts, err := time.Parse(time.RFC3339, tsStr)
		if err != nil {
			writeError(w, http.StatusBadRequest, fmt.Errorf("invalid ts: %w", err))
			return
		}
		asOf = ts
	}
	view, err := s.store.Graph(r.Context(), asOf)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleTimeline(w http.ResponseWriter, r *http.Request) {
	limit := intParam(r, "limit", 200)
	view, err := s.store.Timeline(r.Context(), limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request) {
	eventType := r.URL.Query().Get("event_type")
	entityID := r.URL.Query().Get("entity_id")
	limit := intParam(r, "limit", 50)
	if eventType == "" && entityID == "" {
		writeError(w, http.StatusBadRequest, errors.New("at least one of event_type or entity_id required"))
		return
	}
	result, err := s.store.SearchEvents(r.Context(), eventType, entityID, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func intParam(r *http.Request, key string, fallback int) int {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return fallback
	}
	return v
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if v == nil {
		return
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
