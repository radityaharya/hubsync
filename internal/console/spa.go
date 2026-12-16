package console

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"path"
	"strings"
	"time"

	"hubsync/internal/console/dto"
)

const builtinPage = `<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>Hubsync console</title></head>
<body><p>Hubsync console is not built. Run scripts/build-web.sh</p></body>
</html>
`

func (s *server) handleSPA(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		s.writeErrorBody(w, r, http.StatusMethodNotAllowed, "bad_request", "method not allowed", 0)
		return
	}
	name, ok := s.spaPath(r.URL.Path)
	if !ok {
		s.writeError(w, r, dto.ErrNotFound)
		return
	}
	if name != "" {
		if info, err := fs.Stat(s.assets, name); err == nil && !info.IsDir() {
			data, err := fs.ReadFile(s.assets, name)
			if err != nil {
				s.writeError(w, r, fmt.Errorf("read asset %q: %w", name, err))
				return
			}
			s.serveAsset(w, r, name, data)
			return
		}
	}
	s.serveIndex(w, r)
}

func (s *server) spaPath(rawPath string) (string, bool) {
	if !strings.HasPrefix(rawPath, s.prefix) {
		return "", false
	}
	rel := strings.TrimPrefix(rawPath, s.prefix)
	for _, seg := range strings.Split(rel, "/") {
		// ".." is traversal; any other leading dot (.env, .git, ..x) is never
		// part of a built SPA and is refused rather than served.
		if strings.HasPrefix(seg, ".") || strings.ContainsAny(seg, "\\\x00") {
			return "", false
		}
	}
	clean := path.Clean("/" + rel)
	return strings.TrimPrefix(clean, "/"), true
}

func (s *server) serveAsset(w http.ResponseWriter, r *http.Request, name string, data []byte) {
	if strings.HasPrefix(name, "assets/") {
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	} else {
		w.Header().Set("Cache-Control", "no-store")
	}
	http.ServeContent(w, r, path.Base(name), time.Time{}, bytes.NewReader(data))
}

func (s *server) serveIndex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	data, err := fs.ReadFile(s.assets, "index.html")
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			s.writeError(w, r, fmt.Errorf("read index.html: %w", err))
			return
		}
		data = []byte(builtinPage)
	}
	http.ServeContent(w, r, "index.html", time.Time{}, bytes.NewReader(data))
}
