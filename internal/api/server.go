package api

import (
	"context"
	"errors"
	"io/fs"
	"log"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/udaykr117/chronograph/internal/storage"
)

// staticFS holds the embedded web UI. cmd/chronograph wires this via
// SetWebUI at startup so the api package stays free of the embed dependency
// (lets tests run without baking the UI in).
var staticFS fs.FS

// SetWebUI registers the filesystem served at /. Pass the result of
// fs.Sub(chronograph.WebUI, "web") so paths are relative to the directory.
func SetWebUI(f fs.FS) { staticFS = f }

// Server wraps the read-side projection store behind HTTP handlers.
type Server struct {
	store *storage.ProjectionStore
}

func NewServer(pool *pgxpool.Pool) *Server {
	return &Server{store: storage.NewProjectionStore(pool)}
}

// Handler returns the http.Handler with all routes wired and middlewares applied.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /entities/{id}", s.handleEntity)
	mux.HandleFunc("GET /entities/{id}/at", s.handleEntityAt)
	mux.HandleFunc("GET /entities/{id}/diff", s.handleEntityDiff)
	mux.HandleFunc("GET /entities/{id}/causal-chain", s.handleCausalChain)
	mux.HandleFunc("GET /entities/{id}/downstream", s.handleDownstream)
	mux.HandleFunc("GET /entities/{id}/context", s.handleEntityContext)
	mux.HandleFunc("GET /graph", s.handleGraph)
	mux.HandleFunc("GET /timeline", s.handleTimeline)
	mux.HandleFunc("GET /search", s.handleSearch)
	if staticFS != nil {
		// Serve UI on /, /app.js, /app.css, /index.html. The Go 1.22 mux
		// treats "/" as a catch-all only when no more specific pattern wins,
		// so the explicit API routes above still take precedence.
		mux.Handle("GET /", http.FileServer(http.FS(staticFS)))
	}
	return withMiddleware(mux)
}

// ListenAndServe runs the HTTP server until ctx is cancelled, then drains
// in-flight requests with a 5s shutdown timeout.
func (s *Server) ListenAndServe(ctx context.Context, addr string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			return err
		}
		<-errCh
		return nil
	case err := <-errCh:
		return err
	}
}

// withMiddleware applies logging to every handler. JSON content-type is set by
// the writeJSON helper per response so error pages stay typed too.
func withMiddleware(h http.Handler) http.Handler {
	return logRequest(h)
}

func logRequest(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: 200}
		h.ServeHTTP(rec, r)
		log.Printf("api %s %s %d %s", r.Method, r.URL.RequestURI(), rec.status, time.Since(start).Truncate(time.Microsecond))
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}
