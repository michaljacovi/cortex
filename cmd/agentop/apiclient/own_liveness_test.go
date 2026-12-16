package apiclient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// A CALLER THAT BOUNDS LIVENESS ITSELF GETS NO 60-SECOND DEFAULT (#2529). An export streams for as
// long as the archive takes to walk, and the command ends it when no bytes arrive for a while, not
// at a total. The default still applies to a caller without the mark, and a deadline the caller
// set still applies with it.
func TestGetBody_OwnLivenessSkipsTheStreamDefault(t *testing.T) {
	prev := streamDefaultTimeout
	streamDefaultTimeout = 50 * time.Millisecond
	t.Cleanup(func() { streamDefaultTimeout = prev })

	const line = `{"schema":1,"sessionId":"s1","seq":1}` + "\n"
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		// Past the default, well before any bound the test sets on purpose.
		select {
		case <-time.After(300 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, line)
	}))
	defer ts.Close()
	c := New(ts.URL)

	read := func(ctx context.Context) (string, error) {
		body, err := c.Export(ctx, nil, "", false)
		if err != nil {
			return "", err
		}
		defer body.Close()
		b, err := io.ReadAll(body)
		return string(b), err
	}

	if got, err := read(WithOwnLiveness(context.Background())); err != nil || got != line {
		t.Fatalf("own liveness: %q, %v; want the whole body past the stream default", got, err)
	}
	if _, err := read(context.Background()); err == nil {
		t.Fatal("no mark: the body read past the stream default, want it cut at the default")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := read(WithOwnLiveness(ctx)); err == nil {
		t.Fatal("own liveness with a deadline: the body read past the deadline, want the deadline kept")
	}
}
