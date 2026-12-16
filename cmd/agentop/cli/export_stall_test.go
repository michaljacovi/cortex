package cli

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// shortStall sets exportStallTimeout to d for one test.
func shortStall(t *testing.T, d time.Duration) {
	t.Helper()
	prev := exportStallTimeout
	exportStallTimeout = d
	t.Cleanup(func() { exportStallTimeout = prev })
}

// stallLines is n records in the shape both export endpoints write a line in.
func stallLines(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = `{"schema":1,"sessionId":"s1","seq":` + string(rune('1'+i)) + "}\n"
	}
	return out
}

// partLine is the start of a record the stream stops in the middle of.
const partLine = `{"schema":1,"sessionId":"s1","se`

// end is how a dripServer's stream ends after its lines.
type end int

const (
	endClean end = iota // the body ends after the last line
	endStall            // a part line, then nothing until the client gives up
	endCut              // a part line, then the connection is reset
)

// dripServer writes lines one at a time, gap apart, flushing each, then ends as e says.
func dripServer(t *testing.T, lines []string, gap time.Duration, e end) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		for _, l := range lines {
			select {
			case <-time.After(gap):
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, l)
			w.(http.Flusher).Flush()
		}
		if e == endClean {
			return
		}
		_, _ = io.WriteString(w, partLine)
		w.(http.Flusher).Flush()
		if e == endCut {
			// What the proxy does when a walk dies past its first line: no terminating chunk.
			panic(http.ErrAbortHandler)
		}
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return srv
}

// exportCmd is one of the two commands, run the way a person runs it.
type exportCmd struct {
	name string
	run  func(args []string, stdout, stderr io.Writer) int
	args []string
}

var exportCmds = []exportCmd{
	{"export", runExport, nil},
	{"export-content", runExportContent, []string{"--session", "s1"}},
}

func (c exportCmd) runTo(t *testing.T, srv *httptest.Server, out string, gz bool) (int, string) {
	t.Helper()
	args := append([]string{"--endpoint", srv.URL, "--out", out}, c.args...)
	if gz {
		args = append(args, "--gzip")
	}
	var stdout, stderr strings.Builder
	code := c.run(args, &stdout, &stderr)
	return code, stderr.String()
}

// readGz reads a gzip file, returning what it holds and the error reading it ended on.
func readGz(t *testing.T, path string) (string, error) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip.NewReader(%s): %v", path, err)
	}
	b, err := io.ReadAll(zr)
	return string(b), err
}

// AN EXPORT THAT KEEPS SENDING IS NEVER CUT OFF, however long it takes (#2529: a total bound of
// ten minutes cut a large export off part-way). Every gap is well under the stall bound; the
// whole transfer is well over it.
func TestExport_SlowButSteadyFinishes(t *testing.T) {
	shortStall(t, 600*time.Millisecond)
	lines := stallLines(10)
	want := strings.Join(lines, "")
	for _, c := range exportCmds {
		t.Run(c.name, func(t *testing.T) {
			srv := dripServer(t, lines, 100*time.Millisecond, endClean)
			out := filepath.Join(t.TempDir(), "export.jsonl")
			start := time.Now()
			code, stderr := c.runTo(t, srv, out, false)
			if code != 0 {
				t.Fatalf("exit %d after %v, want 0 for an export that kept sending; stderr:\n%s", code, time.Since(start), stderr)
			}
			if took := time.Since(start); took <= exportStallTimeout {
				t.Fatalf("the transfer took %v, not over the stall bound %v: the test asserts nothing", took, exportStallTimeout)
			}
			if b, _ := os.ReadFile(out); string(b) != want {
				t.Fatalf("file = %q, want every line", b)
			}
		})
	}
}

// AN EXPORT THAT GOES SILENT GIVES UP, SAYS WHY, AND LEAVES ONLY WHOLE LINES. The stream stops in
// the middle of a line; the file holds the lines before it and not the part, and the message
// names the silence rather than a bare "context deadline exceeded".
func TestExport_StallLeavesWholeLinesAndSaysWhy(t *testing.T) {
	shortStall(t, 300*time.Millisecond)
	lines := stallLines(2)
	want := strings.Join(lines, "")
	for _, c := range exportCmds {
		for _, gz := range []bool{false, true} {
			name := c.name
			if gz {
				name += "/gzip"
			}
			t.Run(name, func(t *testing.T) {
				srv := dripServer(t, lines, 10*time.Millisecond, endStall)
				out := filepath.Join(t.TempDir(), "export.jsonl")
				if gz {
					out += ".gz"
				}
				code, stderr := c.runTo(t, srv, out, gz)
				if code != 1 {
					t.Fatalf("exit %d, want 1 for a stalled export; stderr:\n%s", code, stderr)
				}
				if !strings.Contains(stderr, "no data arrived for 300ms") || !strings.Contains(stderr, "cortex service status") {
					t.Fatalf("stderr = %q, want the silence named and where to look", stderr)
				}
				if strings.Contains(stderr, "deadline exceeded") || strings.Contains(stderr, "the walk failed") {
					t.Fatalf("stderr = %q, want the stall said plainly, not as a deadline or a failed walk", stderr)
				}
				if !strings.Contains(stderr, "the export stopped part-way") {
					t.Fatalf("stderr = %q, want the stop named", stderr)
				}
				got := ""
				if gz {
					var rerr error
					if got, rerr = readGz(t, out); rerr == nil {
						t.Fatal("reading the gzip file: no error, want the missing trailer to show it is incomplete")
					}
				} else {
					b, _ := os.ReadFile(out)
					got = string(b)
				}
				if got != want {
					t.Fatalf("file holds %q, want the whole lines before the stall and not the part line", got)
				}
			})
		}
	}
}

// slowWriter is an output that takes longer than the stall bound to take each write: a pager
// nobody scrolls, a slow consumer.
type slowWriter struct {
	b     strings.Builder
	delay time.Duration
}

func (w *slowWriter) Write(p []byte) (int, error) {
	time.Sleep(w.delay)
	return w.b.Write(p)
}

// A SLOW OUTPUT IS NOT A SILENT PROXY. The output takes longer than the stall bound for each
// write, and the proxy sends each next line while the write before it is still blocked, past
// the bound: a clock that ran during the write would cancel before that line came.
func TestExport_BlockedOutputIsNotAStall(t *testing.T) {
	shortStall(t, 200*time.Millisecond)
	lines := stallLines(3)
	want := strings.Join(lines, "")
	for _, c := range exportCmds {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-ndjson")
				for i, l := range lines {
					if i > 0 {
						select {
						case <-time.After(300 * time.Millisecond):
						case <-r.Context().Done():
							return
						}
					}
					_, _ = io.WriteString(w, l)
					w.(http.Flusher).Flush()
				}
			}))
			t.Cleanup(srv.Close)
			w := &slowWriter{delay: 500 * time.Millisecond}
			var stderr strings.Builder
			if code := c.run(append([]string{"--endpoint", srv.URL}, c.args...), w, &stderr); code != 0 {
				t.Fatalf("exit %d, want 0 when only the output was slow; stderr:\n%s", code, stderr.String())
			}
			if w.b.String() != want {
				t.Fatalf("output = %q, want every line", w.b.String())
			}
		})
	}
}

// A RESET THAT RACES THE STALL IS STILL A RESET. Once the bound has fired, only the cancel it
// caused is reported as the stall; any other error is the walk's own and is said as itself.
func TestStallBound_OnlyTheCancelIsTheStall(t *testing.T) {
	shortStall(t, time.Millisecond)
	s := newStallBound()
	defer s.stop()
	<-s.ctx.Done()
	reset := errors.New("read: connection reset by peer")
	if got := s.err(reset); got != reset || s.stalled(reset) {
		t.Fatalf("err(reset) = %v, stalled = %v; want the reset itself", got, s.stalled(reset))
	}
	if got := s.err(context.Canceled); !s.stalled(context.Canceled) || !strings.Contains(got.Error(), "no data arrived") {
		t.Fatalf("err(canceled) = %v; want the stall", got)
	}
	if got := s.err(context.Cause(s.ctx)); !strings.Contains(got.Error(), "no data arrived") {
		t.Fatalf("err(cause) = %v; want the stall", got)
	}
}

// A STREAM CUT MID-LINE LEAVES ONLY WHOLE LINES, in a plain file and in a gzip one (#2529: the
// file ended in a part line). A gzip file keeps its documented shape, a stream without its
// trailer that every tool reports incomplete, now ending on a whole line.
func TestExport_CutMidLineLeavesWholeLines(t *testing.T) {
	lines := stallLines(3)
	want := strings.Join(lines, "")
	for _, c := range exportCmds {
		for _, gz := range []bool{false, true} {
			name := c.name
			if gz {
				name += "/gzip"
			}
			t.Run(name, func(t *testing.T) {
				srv := dripServer(t, lines, 0, endCut)
				out := filepath.Join(t.TempDir(), "export.jsonl")
				if gz {
					out += ".gz"
				}
				code, stderr := c.runTo(t, srv, out, gz)
				if code != 1 {
					t.Fatalf("exit %d, want 1 for a cut export; stderr:\n%s", code, stderr)
				}
				var got string
				var rerr error
				if gz {
					got, rerr = readGz(t, out)
				} else {
					b, _ := os.ReadFile(out)
					got = string(b)
				}
				if got != want {
					t.Fatalf("file holds %q, want the whole lines before the cut and not the part line", got)
				}
				if gz && rerr == nil {
					t.Fatal("reading the gzip file: no error, want the missing trailer to show it is incomplete")
				}
				sc := bufio.NewScanner(strings.NewReader(got))
				for sc.Scan() {
					if !json.Valid(sc.Bytes()) {
						t.Fatalf("line %q does not parse", sc.Text())
					}
				}
				if c.name == "export-content" && !strings.Contains(stderr, "the 3 complete lines") {
					t.Fatalf("stderr = %q, want how many lines the file holds", stderr)
				}
				if c.name == "export" && !strings.Contains(stderr, "the walk failed part-way") {
					t.Fatalf("stderr = %q, want the failed walk named", stderr)
				}
			})
		}
	}
}

// wholeLines passes on whole lines however the writes split them, holds the rest, and Close
// writes a last line without its newline.
func TestWholeLines_HoldsThePartLine(t *testing.T) {
	var b strings.Builder
	l := &wholeLines{w: &b}
	for _, p := range []string{"ab", "c\nde", "f\ng", "h\n", "ij"} {
		if n, err := l.Write([]byte(p)); n != len(p) || err != nil {
			t.Fatalf("Write(%q) = %d, %v", p, n, err)
		}
	}
	if b.String() != "abc\ndef\ngh\n" || l.dropped() != 2 {
		t.Fatalf("before Close: %q with %d held, want the three whole lines and 2 held", b.String(), l.dropped())
	}
	if err := l.Close(); err != nil || b.String() != "abc\ndef\ngh\nij" {
		t.Fatalf("after Close: %q, %v, want the last line too", b.String(), err)
	}
}
