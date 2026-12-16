// Package webui embeds the built web console (web/ Vite output copied into
// dist/ by scripts/build-web.sh) and exposes it as an fs.FS rooted at dist.
package webui

import (
	"embed"
	"io/fs"
)

//go:embed all:dist
var dist embed.FS

// FS returns the embedded dist subtree. When the web app has not been built
// the subtree holds only .keep and index.html is absent; the HTTP layer serves
// a built-in "not built" page in that case.
func FS() fs.FS {
	sub, err := fs.Sub(dist, "dist")
	if err != nil {
		panic(err)
	}
	return sub
}
