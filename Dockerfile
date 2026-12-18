# syntax=docker/dockerfile:1

# Build the embedded web console when web/ exists; when it is absent the Go
# build still works and the console serves the built-in "not built" page.
FROM node:22-alpine AS web
WORKDIR /src
COPY . .
RUN if [ -f web/package.json ]; then \
      cd web && npm ci && npm run build; \
    else \
      mkdir -p web/dist && touch web/dist/.keep; \
    fi

FROM golang:1.26 AS build

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
COPY --from=web /src/web/dist/ /src/internal/console/webui/dist/

ARG VERSION=dev
ARG COMMIT=
ARG DATE=

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.date=${DATE}" -o /out/hubsync ./cmd/hubsync

# Minimal static HTTP probe for the distroless final image: hits the hub
# admin /healthz (default :9090) or the agent admin /healthz (default :9091),
# or HS_HEALTHCHECK_URL when set. The variable deliberately has no HUBSYNC_
# prefix because the config loader rejects unknown HUBSYNC_* variables.
RUN mkdir -p /tmp/healthcheck \
 && printf '%s\n' \
    'package main' \
    '' \
    'import (' \
    '	"net/http"' \
    '	"os"' \
    '	"time"' \
    ')' \
    '' \
    'func main() {' \
    '	client := &http.Client{Timeout: 2 * time.Second}' \
    '	urls := []string{"http://127.0.0.1:9090/healthz", "http://127.0.0.1:9091/healthz"}' \
    '	if u := os.Getenv("HS_HEALTHCHECK_URL"); u != "" {' \
    '		urls = []string{u}' \
    '	}' \
    '	for _, u := range urls {' \
    '		resp, err := client.Get(u)' \
    '		if err == nil {' \
    '			_ = resp.Body.Close()' \
    '			if resp.StatusCode == http.StatusOK {' \
    '				return' \
    '			}' \
    '		}' \
    '	}' \
    '	os.Exit(1)' \
    '}' > /tmp/healthcheck/main.go \
 && cd /tmp/healthcheck && go mod init healthcheck >/dev/null \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/healthcheck .

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/hubsync /hubsync
COPY --from=build /out/healthcheck /healthcheck

USER nonroot:nonroot

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 CMD ["/healthcheck"]

ENTRYPOINT ["/hubsync"]
