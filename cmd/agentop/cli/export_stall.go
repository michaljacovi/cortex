package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/rossoctl/cortex/cmd/agentop/apiclient"
)

// exportStallTimeout is how long an export waits for its next byte before it gives up. There is
// no bound on the whole transfer: an export of a large archive can take many minutes while bytes
// keep arriving, and a total bound cut such an export off part-way (#2529).
//
// TEN MINUTES, the total bound it replaces. A healthy export can be silent for a long time: before
// each session's first line the proxy reads that session, a session that yields no line (withheld,
// or no calls within --since) adds its silence to the next one's, and the proxy buffers small
// lines. How long that can be has no good bound to derive from. So the bound is the old total: a
// silence the old bound let through was shorter than the whole export, so no export that finished
// before is cut off now. A proxy that has truly stopped is caught as late as before, not later.
//
// Only network silence counts: the clock stops while a write to the output blocks (a pipe into a
// pager nobody scrolls, a slow consumer), since the data is there then.
//
// A var so a test can shorten it.
var exportStallTimeout = 10 * time.Minute

// errExportStalled is the cause an export's context is canceled with when no byte arrived for
// exportStallTimeout.
type errExportStalled struct{ after time.Duration }

func (e errExportStalled) Error() string {
	return fmt.Sprintf("no data arrived for %s; is Cortex still running? `cortex service status`", plainDuration(e.after))
}

// plainDuration says d in words: "5 minutes", "1 minute", or Go's form below a minute.
func plainDuration(d time.Duration) string {
	if d >= time.Minute && d%time.Minute == 0 {
		if d == time.Minute {
			return "1 minute"
		}
		return fmt.Sprintf("%d minutes", d/time.Minute)
	}
	return d.String()
}

// stallBound is the context of one export request, canceled when no byte arrives for
// exportStallTimeout.
//
// IT CARRIES NO DEADLINE, and says so to apiclient (WithOwnLiveness), which otherwise adds its
// 60-second default to a streamed call with none. A caller that scripts apiclient with its own
// deadline is unaffected: that path is apiclient's, not this one.
//
// The clock runs from the request. Before the proxy's first header, apiclient.HeaderTimeout
// (two minutes) ends the wait first; after it, each read that returns bytes starts the clock
// again (body).
type stallBound struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	timer  *time.Timer
	after  time.Duration
}

func newStallBound() *stallBound {
	ctx, cancel := context.WithCancelCause(context.Background())
	s := &stallBound{ctx: apiclient.WithOwnLiveness(ctx), cancel: cancel, after: exportStallTimeout}
	s.timer = time.AfterFunc(s.after, func() { cancel(errExportStalled{after: s.after}) })
	return s
}

// stop releases the clock and the context.
func (s *stallBound) stop() {
	s.timer.Stop()
	s.cancel(nil)
}

// err is what to tell the person for an error the request or its body returned: the stall, said
// plainly, when that is what ended it, and err itself otherwise.
func (s *stallBound) err(err error) error {
	if s.stalled(err) {
		return errExportStalled{after: s.after}
	}
	return err
}

// stalled is whether the stall bound is what ended the request with err. The bound having fired
// is not enough: a connection reset can arrive in the same instant, and it is the walk's failure,
// so err itself has to be the cancel.
func (s *stallBound) stalled(err error) bool {
	var st errExportStalled
	if !errors.As(context.Cause(s.ctx), &st) {
		return false
	}
	return errors.As(err, &st) || errors.Is(err, context.Canceled)
}

// body wraps r so that each read that returns bytes starts the clock again.
func (s *stallBound) body(r io.Reader) io.Reader { return stallReader{r: r, s: s} }

// out wraps w so that the clock is stopped while a write blocks: a slow output is not a silent
// proxy.
func (s *stallBound) out(w io.Writer) io.Writer { return stallWriter{w: w, s: s} }

type stallReader struct {
	r io.Reader
	s *stallBound
}

func (r stallReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		r.s.timer.Reset(r.s.after)
	}
	return n, err
}

type stallWriter struct {
	w io.Writer
	s *stallBound
}

func (w stallWriter) Write(p []byte) (int, error) {
	if !w.s.timer.Stop() {
		// It fired already: the request is canceled, and the write is the last one.
		return w.w.Write(p)
	}
	n, err := w.w.Write(p)
	w.s.timer.Reset(w.s.after)
	return n, err
}

// wholeLines writes only whole lines to w: it holds back the bytes after the last newline until
// the line ends. Close writes a last line that has no newline, for a stream that ended cleanly;
// after a failure the caller does not call it, so the held part is dropped and w ends on a
// whole line (#2529: a stream cut mid-line left half a line in the file).
//
// It holds at most one line, the one still arriving, so it can hold as much as the longest line:
// a raw content line with images can be tens of MB. No cap, because a capped line would end the
// file in a part line again.
type wholeLines struct {
	w    io.Writer
	held []byte
}

func (l *wholeLines) Write(p []byte) (int, error) {
	i := bytes.LastIndexByte(p, '\n')
	if i < 0 {
		l.held = append(l.held, p...)
		return len(p), nil
	}
	if len(l.held) > 0 {
		if _, err := l.w.Write(l.held); err != nil {
			return 0, err
		}
		l.held = l.held[:0]
	}
	if _, err := l.w.Write(p[:i+1]); err != nil {
		return 0, err
	}
	l.held = append(l.held, p[i+1:]...)
	return len(p), nil
}

// Close writes the held bytes, a last line without its newline.
func (l *wholeLines) Close() error {
	if len(l.held) == 0 {
		return nil
	}
	_, err := l.w.Write(l.held)
	l.held = nil
	return err
}

// dropped is how many bytes of a part line are held back.
func (l *wholeLines) dropped() int {
	return len(l.held)
}
