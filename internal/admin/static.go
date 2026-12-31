package admin

import (
	"embed"
	"io/fs"
	"net/http"
)

// The built SPA lives in dist/ next to this file. `//go:embed all:dist` embeds
// every file under dist (including the committed placeholder index.html), so the
// binary serves the console without a node toolchain present. Rebuild with
// `make web`.
//
//go:embed all:dist
var uiFS embed.FS

// uiHandler serves the embedded console at /ui/, stripping the prefix so
// index.html sits at the root and its relative asset URLs resolve.
func uiHandler() http.Handler {
	sub, err := fs.Sub(uiFS, "dist")
	if err != nil {
		// dist/ is guaranteed by the embed directive above; a failure here is a
		// build-time impossibility, so panic loudly rather than serve a blank page.
		panic("admin: embedded dist/ is missing: " + err.Error())
	}
	return http.StripPrefix("/ui/", http.FileServer(http.FS(sub)))
}
