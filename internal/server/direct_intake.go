// Direct intake (WS-21, DESIGN-direct-intake §7): the held harness socket of a
// coordinator-origin job. The waiter slot receives the job's terminal envelope
// from the dispatcher (JobTerminal); the relay re-frames the serving child's
// raw lines for a plain OpenAI client, keeps a queued stream alive, and renders
// the client-facing terminal - a Go port of the router's origin relay
// (pool-dispatch.cpp: sse_feed_response, render_interrupted,
// render_interrupted_terminal).
package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"pool-coordinator/internal/config"
	"pool-coordinator/protocol/go/poolproto"
)

// directTerminalWait bounds the wait for the terminal envelope after the relay
// ends (pool-dispatch.cpp:656-692): the completion event may lag the push EOF.
const directTerminalWait = 300 * time.Millisecond

// directTerminal is the terminal envelope a held harness socket renders.
type directTerminal struct {
	Type, Code, Message string
}

// addWaiter creates the job's terminal slot and its relay pipe, before
// Register: a terminal that lands before the relay attaches still finds both
// (the envelope waits in the slot, the pipe is closed).
func (s *Server) addWaiter(jobID string) (chan directTerminal, *relayPipe) {
	ch := make(chan directTerminal, 1)
	s.waitersMu.Lock()
	s.waiters[jobID] = ch
	s.waitersMu.Unlock()
	return ch, s.getPipe(jobID)
}

func (s *Server) dropWaiter(jobID string) {
	s.waitersMu.Lock()
	delete(s.waiters, jobID)
	s.waitersMu.Unlock()
}

// deliverTerminal hands a terminal envelope to the job's waiter (no-op for a
// job without one). Non-blocking: the dispatcher calls it from its goroutine.
func (s *Server) deliverTerminal(jobID string, data []byte) {
	s.waitersMu.Lock()
	ch, ok := s.waiters[jobID]
	s.waitersMu.Unlock()
	if !ok {
		return
	}
	var env poolproto.Event
	if json.Unmarshal(data, &env) != nil {
		return
	}
	t := directTerminal{Type: env.Type}
	if env.Type == poolproto.TypeError {
		var rep poolproto.ErrorReport
		_ = json.Unmarshal(env.Payload, &rep)
		t.Code, t.Message = rep.Code, rep.Message
	}
	select {
	case ch <- t:
	default:
	}
}

// relayDirect holds the harness socket from attach to the terminal: 200 +
// headers, the keepalive while no data line has arrived (bounded by the job
// expiry), the re-framed relay, and the client-facing terminal. A harness
// disconnect at any point fails the job (D-G4).
func (s *Server) relayDirect(w http.ResponseWriter, r *http.Request, jobID string, stream bool,
	term <-chan directTerminal, pipe *relayPipe) {
	// The terminal may already have landed between Register and attach; the
	// pipe is then closed and the loop below renders it at once.
	if job, ok := s.jobRow(r.Context(), jobID); ok && (job.Status == jobStatusFailed || job.Status == jobStatusDone) {
		pipe.close()
	}

	if stream {
		w.Header().Set("Content-Type", "text/event-stream")
	} else {
		w.Header().Set("Content-Type", "application/json")
	}
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	f := &directFramer{w: w, stream: stream, flush: func() {
		if flusher != nil {
			flusher.Flush()
		}
	}}
	f.flush()

	expiry := time.Duration(s.cfg.JobExpiryMS) * time.Millisecond
	if expiry <= 0 {
		expiry = config.DefaultJobExpiryMS * time.Millisecond
	}
	kaUntil := time.Now().Add(expiry)
	ka := time.NewTicker(s.keepalive)
	defer ka.Stop()
	for open := true; open; {
		select {
		case <-r.Context().Done():
			s.closePipe(jobID)
			_ = s.disp.FailClientDisconnected(jobID)
			s.logf("direct: job %s harness disconnected; failed client_disconnected", jobID)
			return
		case line := <-pipe.lines:
			f.feed(line)
		case <-pipe.closed:
			for drained := false; !drained; {
				select {
				case line := <-pipe.lines:
					f.feed(line)
				default:
					drained = true
				}
			}
			open = false
		case <-ka.C:
			if stream && !f.sentData && time.Now().Before(kaUntil) {
				io.WriteString(w, ": keepalive\n\n")
				f.flush()
			}
		}
	}
	if !stream || !f.sawDone {
		f.finish(term)
	}
	s.logf("direct: job %s relay ended (%d lines)", jobID, f.lines)
}

// directFramer re-frames the child's raw lines for the harness (Go port of
// sse_feed_response, pool-dispatch.cpp:567-604). The pipe carries the child's
// lines verbatim ("data: {...}" / blank), not double-framed.
type directFramer struct {
	w        io.Writer
	flush    func()
	stream   bool
	lines    int
	sentData bool
	sawDone  bool
}

// feed forwards one child line. stream: only "data:" lines, each with its
// terminating blank line (blanks and heartbeats dropped); "data: [DONE]" marks
// a completed stream. blob: the lines re-joined with "\n".
func (f *directFramer) feed(line string) {
	line = strings.TrimSuffix(line, "\r")
	if f.stream {
		if !strings.HasPrefix(line, "data:") {
			return
		}
		if line == "data: [DONE]" {
			f.sawDone = true
		}
		f.sentData = true
		io.WriteString(f.w, line+"\n\n")
	} else {
		if f.lines > 0 {
			io.WriteString(f.w, "\n")
		}
		io.WriteString(f.w, line)
	}
	f.lines++
	f.flush()
}

// finish renders the client-facing terminal of a relay that ended without the
// child's [DONE] (or of a blob), after a bounded wait for the envelope
// (render_interrupted_terminal): an error envelope renders with its message -
// the D-C5 overflow substring reaches the harness only this way; a stream with
// no envelope in time ended as an interruption; a completion stands as is.
func (f *directFramer) finish(term <-chan directTerminal) {
	var t directTerminal
	have := false
	select {
	case t = <-term:
		have = true
	case <-time.After(directTerminalWait):
	}
	if have && t.Type == poolproto.TypeError {
		reason := "pool: response ended without completion"
		if t.Message != "" {
			msg := t.Message
			if len(msg) > 200 {
				msg = msg[:200]
			}
			reason = "pool: " + msg
		}
		f.renderInterrupted(reason)
		return
	}
	if f.stream && !have {
		f.renderInterrupted("pool: response ended without completion (serving member may have failed)")
	}
}

// renderInterrupted writes the structured end-of-stream error (Go port of
// render_interrupted, pool-dispatch.cpp:632): stream = a network_error finish
// chunk + an error chunk + [DONE]; blob = an error object.
func (f *directFramer) renderInterrupted(reason string) {
	errField := map[string]any{"type": "server_error", "message": reason}
	if f.stream {
		finish, _ := json.Marshal(map[string]any{
			"id": "chatcmpl-pool", "object": "chat.completion.chunk", "created": 0, "model": "pool",
			"choices": []any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": "network_error"}},
			"error":   errField,
		})
		errChunk, _ := json.Marshal(map[string]any{"error": errField})
		fmt.Fprintf(f.w, "data: %s\n\ndata: %s\n\ndata: [DONE]\n\n", finish, errChunk)
	} else {
		blob, _ := json.Marshal(map[string]any{"error": errField})
		fmt.Fprintf(f.w, "\n%s\n", blob)
	}
	f.flush()
}
