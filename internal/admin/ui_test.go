package admin

import (
	"strings"
	"testing"
)

// TestUIServesWithoutToken verifies /ui/ returns the embedded HTML with no auth,
// while /admin/* on the same mux still requires a token. The embedded asset is
// whatever `make web` last produced (or the committed placeholder), so we only
// assert it is real HTML with a body, not a blank 404.
func TestUIServesWithoutToken(t *testing.T) {
	s, _ := testServer(t)

	rec := serve(s, "GET", "/ui/", "")
	if rec.Code != 200 {
		t.Fatalf("/ui/ status=%d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "<html") && !strings.Contains(body, "<!doctype") {
		t.Fatalf("/ui/ body is not HTML: %q", body[:min(80, len(body))])
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("/ui/ content-type=%q, want text/html", ct)
	}

	// The console page is open, but the data endpoints it calls are not.
	if rec := serve(s, "GET", "/admin/requests", ""); rec.Code != 401 {
		t.Fatalf("/admin/requests without token: %d, want 401", rec.Code)
	}
}
