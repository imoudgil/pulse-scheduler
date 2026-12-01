package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"
)

// MaxRequestBytes bounds request bodies.
const MaxRequestBytes = 4 << 20

// Protocols returns the protocol set used by servers: HTTP/1.1 (curl, the Python chaos driver) and h2c.
func Protocols() *http.Protocols {
	p := new(http.Protocols)
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	return p
}

// NewServer returns an *http.Server serving handler over HTTP/1.1 and HTTP/2 cleartext (h2c).
func NewServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		Protocols:         Protocols(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second, // bounds slow request bodies; long-poll responses are not affected
		IdleTimeout:       2 * time.Minute,
	}
}

// Register mounts every SchedulerService RPC on mux.
func Register(mux *http.ServeMux, svc SchedulerService) {
	mux.Handle("POST "+ServicePrefix+MethodSubmitJob, unary(svc.SubmitJob))
	mux.Handle("POST "+ServicePrefix+MethodGetJob, unary(svc.GetJob))
	mux.Handle("POST "+ServicePrefix+MethodCancelJob, unary(svc.CancelJob))
	mux.Handle("POST "+ServicePrefix+MethodRegisterWorker, unary(svc.RegisterWorker))
	mux.Handle("POST "+ServicePrefix+MethodHeartbeat, unary(svc.Heartbeat))
	mux.Handle("POST "+ServicePrefix+MethodPollAssignments, unary(svc.PollAssignments))
	mux.Handle("POST "+ServicePrefix+MethodAckResult, unary(svc.AckResult))
}

// NewHandler returns a handler serving only SchedulerService.
func NewHandler(svc SchedulerService) http.Handler {
	mux := http.NewServeMux()
	Register(mux, svc)
	return mux
}

func unary[Req, Resp any](fn func(context.Context, *Req) (*Resp, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := new(Req)
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxRequestBytes))
		if err := dec.Decode(req); err != nil && !errors.Is(err, io.EOF) {
			WriteError(w, &Error{Code: CodeInvalidArgument, Message: "decode request: " + err.Error()})
			return
		}
		resp, err := fn(r.Context(), req)
		if err != nil {
			WriteError(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, resp)
	})
}

// WriteJSON writes v as a JSON response.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// WriteError writes err as the wire error envelope with the matching HTTP status.
func WriteError(w http.ResponseWriter, err error) {
	ae := ToError(err)
	WriteJSON(w, ae.HTTPStatus(), ae)
}
