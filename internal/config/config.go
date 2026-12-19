// Package config loads and validates hubsync process configuration.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Role string

const (
	RoleHub   Role = "hub"
	RoleAgent Role = "agent"
)

var ErrInvalid = errors.New("config: invalid")

var nodeIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

type Config struct {
	NodeID          string      `yaml:"node_id"`
	Role            Role        `yaml:"role"`
	DatabaseURL     string      `yaml:"database_url"`
	DatabaseURLFile string      `yaml:"database_url_file"` // secret form; exactly one of the two
	Log             LogConfig   `yaml:"log"`
	Compression     string      `yaml:"compression"` // zstd | gzip
	Agent           AgentConfig `yaml:"agent"`
	Hub             HubConfig   `yaml:"hub"`
}

type LogConfig struct {
	Level  string `yaml:"level"`  // debug | info | warn | error
	Format string `yaml:"format"` // json | text
}

type AgentConfig struct {
	HubURL              string        `yaml:"hub_url"`
	TokenFile           string        `yaml:"token_file"`
	Token               string        `yaml:"-"`                    // filled by Load from TokenFile
	TLSCAFile           string        `yaml:"tls_ca_file"`          // optional PEM bundle trusted for the hub cert, added to system roots
	TLSClientCertFile   string        `yaml:"tls_client_cert_file"` // optional client certificate for hub mTLS
	TLSClientKeyFile    string        `yaml:"tls_client_key_file"`  // optional client key paired with tls_client_cert_file
	AdminListen         string        `yaml:"admin_listen"`         // /healthz /readyz /metrics
	InsecurePlaintext   bool          `yaml:"insecure_plaintext"`   // allow http:// hub_url (in-process tests only)
	PollInterval        time.Duration `yaml:"poll_interval"`
	MaxParallelChannels int           `yaml:"max_parallel_channels"`
	MaxAttempts         int           `yaml:"max_attempts"`
	DataDir             string        `yaml:"data_dir"`     // optional Postgres data dir for free-disk telemetry
	OnRowError          string        `yaml:"on_row_error"` // optional, block | dead_letter; applies to hub-to-spoke batches (default block)
}

type HubConfig struct {
	Listen                string        `yaml:"listen"`
	AdminListen           string        `yaml:"admin_listen"`
	TLSCertFile           string        `yaml:"tls_cert_file"`
	TLSKeyFile            string        `yaml:"tls_key_file"`
	TLSClientCAFile       string        `yaml:"tls_client_ca_file"` // optional; require and verify agent client certs against this CA
	InsecurePlaintext     bool          `yaml:"insecure_plaintext"` // serve plain HTTP (in-process tests only)
	ApplyWorkers          int           `yaml:"apply_workers"`
	ChannelBacklogLimit   int64         `yaml:"channel_backlog_limit"` // per-store unacked hub-outbox rows on a channel before 429
	MaxOutboxAge          time.Duration `yaml:"max_outbox_age"`
	MaxConcurrentLoads    int           `yaml:"max_concurrent_loads"`
	LoadTTL               time.Duration `yaml:"load_ttl"`
	OnRowError            string        `yaml:"on_row_error"`        // block | dead_letter
	LWWMaxFutureSkew      time.Duration `yaml:"lww_max_future_skew"` // reject LWW rows stamped further ahead; 0 disables
	TokenGrace            time.Duration `yaml:"token_grace"`
	PushMinBytesPerSec    int64         `yaml:"push_min_bytes_per_sec"`
	PushMaxDuration       time.Duration `yaml:"push_max_duration"`
	PullMinBytesPerSec    int64         `yaml:"pull_min_bytes_per_sec"`
	PullMaxDuration       time.Duration `yaml:"pull_max_duration"`
	SpoolDir              string        `yaml:"spool_dir"`
	MaxCompressedBody     int64         `yaml:"max_compressed_body"`
	MaxUncompressedBody   int64         `yaml:"max_uncompressed_body"`
	MaxDecompressionRatio int           `yaml:"max_decompression_ratio"` // 0 disables
	PullPoolSize          int           `yaml:"pull_pool_size"`
	HelloPoolSize         int           `yaml:"hello_pool_size"`
	AdminPoolSize         int           `yaml:"admin_pool_size"`
	Console               ConsoleConfig `yaml:"console"`
}

const (
	// DefaultPushMinBytesPerSec is the default minimum sustained upload rate
	// for /v1/push before the stream deadline aborts it.
	DefaultPushMinBytesPerSec = 4096
	// DefaultPushMaxDuration bounds one /v1/push request including apply.
	DefaultPushMaxDuration = 30 * time.Minute
	// DefaultPullMinBytesPerSec is the default minimum sustained download rate
	// for /v1/pull before the stream deadline aborts it.
	DefaultPullMinBytesPerSec = 4096
	// DefaultPullMaxDuration bounds one /v1/pull request.
	DefaultPullMaxDuration = 30 * time.Minute
	// DefaultMaxCompressedBody is the compressed wire-body cap for /v1/push.
	DefaultMaxCompressedBody = 256 << 20
	// DefaultMaxUncompressedBody is the decompressed batch-body cap.
	DefaultMaxUncompressedBody = 1 << 30
	// DefaultMaxDecompressionRatio is the decompressed/compressed ratio guard.
	// It leaves headroom above the measured 92.6:1 gzip ratio of a legitimate
	// 10k-row repeated-value batch while still rejecting typical zip bombs.
	// Setting hub.max_decompression_ratio to 0 disables the guard.
	DefaultMaxDecompressionRatio = 500
	// DefaultPullPoolSize, DefaultHelloPoolSize and DefaultAdminPoolSize are
	// per-class request concurrency limits over the hub database pool.
	DefaultPullPoolSize  = 8
	DefaultHelloPoolSize = 8
	DefaultAdminPoolSize = 2
	// HubDBExtraConns reserves connections for background work (janitor,
	// metrics scrape and console insight sampling) outside the request classes.
	HubDBExtraConns = 4
)

// EffectivePullPoolSize returns PullPoolSize or its default when unset.
func (h HubConfig) EffectivePullPoolSize() int {
	if h.PullPoolSize > 0 {
		return h.PullPoolSize
	}
	return DefaultPullPoolSize
}

// EffectiveHelloPoolSize returns HelloPoolSize or its default when unset.
func (h HubConfig) EffectiveHelloPoolSize() int {
	if h.HelloPoolSize > 0 {
		return h.HelloPoolSize
	}
	return DefaultHelloPoolSize
}

// EffectiveAdminPoolSize returns AdminPoolSize or its default when unset.
func (h HubConfig) EffectiveAdminPoolSize() int {
	if h.AdminPoolSize > 0 {
		return h.AdminPoolSize
	}
	return DefaultAdminPoolSize
}

// DBPoolConns returns the hub database pool size: apply_workers plus the
// isolated classes (pull, hello/auth/config, admin/console) plus background
// headroom. Zero-valued fields use their defaults.
func (h HubConfig) DBPoolConns() int {
	apply := h.ApplyWorkers
	if apply <= 0 {
		apply = 16
	}
	return apply + h.EffectivePullPoolSize() + h.EffectiveHelloPoolSize() + h.EffectiveAdminPoolSize() + HubDBExtraConns
}

// ConsoleConfig configures the optional web console served by the hub.
type ConsoleConfig struct {
	Enabled     bool          `yaml:"enabled"`     // default true
	Listen      string        `yaml:"listen"`      // empty: served on hub.admin_listen
	Environment string        `yaml:"environment"` // sidebar label, default "prod"
	LagTarget   time.Duration `yaml:"lag_target"`  // must be positive, default 30s
	PublicURL   string        `yaml:"public_url"`  // empty: request host
	// TrustedProxies lists CIDR ranges whose X-Forwarded-Proto and
	// X-Forwarded-For headers are trusted. Empty means untrusted.
	TrustedProxies []string `yaml:"trusted_proxies"`
	// AllowPlaintextRemote permits the console to serve plaintext HTTP on a
	// non-loopback listener. Off by default; the hub refuses to start otherwise.
	AllowPlaintextRemote bool `yaml:"allow_plaintext_remote"`
}

// Default returns a Config with all default values applied.
func Default() *Config {
	return &Config{
		Log: LogConfig{
			Level:  "info",
			Format: "json",
		},
		Compression: "zstd",
		Agent: AgentConfig{
			TLSCAFile:           "",
			PollInterval:        5 * time.Second,
			MaxParallelChannels: 2,
			MaxAttempts:         10,
			AdminListen:         "127.0.0.1:9091",
			OnRowError:          "block",
		},
		Hub: HubConfig{
			Listen:                ":8443",
			AdminListen:           "127.0.0.1:9090",
			ApplyWorkers:          16,
			ChannelBacklogLimit:   2000000,
			MaxOutboxAge:          168 * time.Hour,
			MaxConcurrentLoads:    2,
			LoadTTL:               30 * time.Minute,
			OnRowError:            "block",
			LWWMaxFutureSkew:      5 * time.Minute,
			TokenGrace:            24 * time.Hour,
			PushMinBytesPerSec:    DefaultPushMinBytesPerSec,
			PushMaxDuration:       DefaultPushMaxDuration,
			PullMinBytesPerSec:    DefaultPullMinBytesPerSec,
			PullMaxDuration:       DefaultPullMaxDuration,
			MaxCompressedBody:     DefaultMaxCompressedBody,
			MaxUncompressedBody:   DefaultMaxUncompressedBody,
			MaxDecompressionRatio: DefaultMaxDecompressionRatio,
			PullPoolSize:          DefaultPullPoolSize,
			HelloPoolSize:         DefaultHelloPoolSize,
			AdminPoolSize:         DefaultAdminPoolSize,
			Console: ConsoleConfig{
				Enabled:     true,
				Environment: "prod",
				LagTarget:   30 * time.Second,
			},
		},
	}
}

// Load reads the YAML file at path, applies environment overrides and secret
// files, validates the result and returns it. Relative *_file paths are
// resolved against the directory containing path.
func Load(path string, environ []string) (*Config, error) {
	doc, err := os.ReadFile(path) //nolint:gosec // path comes from operator config file location
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	return Parse(doc, environ, filepath.Dir(path))
}

// Parse loads config from yamlDoc. environ is in os.Environ form. baseDir
// resolves relative *_file paths.
func Parse(yamlDoc []byte, environ []string, baseDir string) (*Config, error) {
	c := Default()

	dec := yaml.NewDecoder(bytes.NewReader(yamlDoc))
	dec.KnownFields(true)
	if err := dec.Decode(c); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: yaml: %w", ErrInvalid, err)
	}

	if err := applyEnv(c, environ); err != nil {
		return nil, err
	}

	c.resolvePaths(baseDir)

	if err := c.loadSecrets(); err != nil {
		return nil, err
	}

	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Config) resolvePaths(baseDir string) {
	resolve := func(p string) string {
		if p == "" || filepath.IsAbs(p) || baseDir == "" {
			return p
		}
		return filepath.Join(baseDir, p)
	}
	c.DatabaseURLFile = resolve(c.DatabaseURLFile)
	c.Agent.TokenFile = resolve(c.Agent.TokenFile)
	c.Agent.TLSCAFile = resolve(c.Agent.TLSCAFile)
	c.Agent.TLSClientCertFile = resolve(c.Agent.TLSClientCertFile)
	c.Agent.TLSClientKeyFile = resolve(c.Agent.TLSClientKeyFile)
	c.Hub.TLSCertFile = resolve(c.Hub.TLSCertFile)
	c.Hub.TLSKeyFile = resolve(c.Hub.TLSKeyFile)
	c.Hub.TLSClientCAFile = resolve(c.Hub.TLSClientCAFile)
}

func (c *Config) loadSecrets() error {
	if c.DatabaseURLFile != "" && c.DatabaseURL == "" {
		v, err := readSecret(c.DatabaseURLFile, "database_url_file")
		if err != nil {
			return err
		}
		c.DatabaseURL = v
		c.DatabaseURLFile = ""
	}
	if c.Role == RoleAgent && c.Agent.TokenFile != "" {
		v, err := readSecret(c.Agent.TokenFile, "agent.token_file")
		if err != nil {
			return err
		}
		c.Agent.Token = v
	}
	return nil
}

func readSecret(path, field string) (string, error) {
	b, err := os.ReadFile(path) //nolint:gosec // path comes from operator config (*_file)
	if err != nil {
		return "", fmt.Errorf("%w: %s: %w", ErrInvalid, field, err)
	}
	v := strings.TrimRight(string(b), "\r\n\t ")
	if v == "" {
		return "", fmt.Errorf("%w: %s: secret file %s is empty", ErrInvalid, field, path)
	}
	return v, nil
}

var durationType = reflect.TypeOf(time.Duration(0))

type envTarget struct {
	key   string
	path  string
	field reflect.Value
}

func collectEnvTargets(prefix string, v reflect.Value, out *[]envTarget) {
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := f.Tag.Get("yaml")
		if tag == "-" {
			continue
		}
		if tag == "" {
			tag = f.Name
		}
		path := tag
		if prefix != "" {
			path = prefix + "." + tag
		}
		fv := v.Field(i)
		if fv.Kind() == reflect.Struct && fv.Type() != durationType {
			collectEnvTargets(path, fv, out)
			continue
		}
		key := "HUBSYNC_" + strings.ToUpper(strings.ReplaceAll(path, ".", "__"))
		*out = append(*out, envTarget{key: key, path: path, field: fv})
	}
}

func applyEnv(c *Config, environ []string) error {
	var targets []envTarget
	collectEnvTargets("", reflect.ValueOf(c).Elem(), &targets)
	byKey := make(map[string]envTarget, len(targets))
	for _, t := range targets {
		byKey[t.key] = t
	}

	set := make(map[string]bool)
	for _, entry := range environ {
		key, val, ok := strings.Cut(entry, "=")
		if !ok || !strings.HasPrefix(key, "HUBSYNC_") || isCLIOwnedEnv(key) {
			continue
		}
		t, found := byKey[key]
		if !found {
			return fmt.Errorf("%w: %s: unknown environment variable", ErrInvalid, key)
		}
		if err := setEnvField(t.field, val); err != nil {
			return fmt.Errorf("%w: %s: %s: %w", ErrInvalid, t.path, key, err)
		}
		set[key] = true
	}
	// database_url and database_url_file are two forms of the same setting.
	// An environment override of one supersedes the other form from the YAML
	// file; setting both in the environment is still rejected by Validate.
	const (
		dbURLKey     = "HUBSYNC_DATABASE_URL"
		dbURLFileKey = "HUBSYNC_DATABASE_URL_FILE"
	)
	if set[dbURLKey] && !set[dbURLFileKey] {
		c.DatabaseURLFile = ""
	}
	if set[dbURLFileKey] && !set[dbURLKey] {
		c.DatabaseURL = ""
	}
	return nil
}

// isCLIOwnedEnv reports HUBSYNC_* variables consumed directly by CLI commands
// rather than by the config loader.
func isCLIOwnedEnv(key string) bool {
	switch key {
	case "HUBSYNC_CONFIG", "HUBSYNC_VERIFY_HUB_DSN", "HUBSYNC_VERIFY_NODE_DSN":
		return true
	default:
		return false
	}
}

func setEnvField(f reflect.Value, val string) error {
	if f.Type() == durationType {
		d, err := time.ParseDuration(val)
		if err != nil {
			return err
		}
		f.SetInt(int64(d))
		return nil
	}
	switch f.Kind() {
	case reflect.String:
		f.SetString(val)
	case reflect.Int:
		n, err := strconv.ParseInt(val, 10, 0)
		if err != nil {
			return err
		}
		f.SetInt(n)
	case reflect.Int64:
		n, err := strconv.ParseInt(val, 10, 64)
		if err != nil {
			return err
		}
		f.SetInt(n)
	case reflect.Bool:
		b, err := strconv.ParseBool(val)
		if err != nil {
			return err
		}
		f.SetBool(b)
	case reflect.Slice:
		if f.Type().Elem().Kind() != reflect.String {
			return fmt.Errorf("unsupported field type %s", f.Type())
		}
		sl := reflect.MakeSlice(f.Type(), 0, 0)
		if strings.TrimSpace(val) != "" {
			for _, part := range strings.Split(val, ",") {
				part = strings.TrimSpace(part)
				if part != "" {
					sl = reflect.Append(sl, reflect.ValueOf(part).Convert(f.Type().Elem()))
				}
			}
		}
		f.Set(sl)
	default:
		return fmt.Errorf("unsupported field type %s", f.Type())
	}
	return nil
}

// Validate returns all configuration violations joined into one error.
func (c *Config) Validate() error {
	var errs []error
	add := func(path, format string, args ...any) {
		errs = append(errs, fmt.Errorf("%w: %s: %s", ErrInvalid, path, fmt.Sprintf(format, args...)))
	}

	if !nodeIDPattern.MatchString(c.NodeID) {
		add("node_id", "must match %s", nodeIDPattern.String())
	}
	switch c.Role {
	case RoleHub:
		if c.NodeID != "hub" {
			add("node_id", "must be %q for role hub", "hub")
		}
	case RoleAgent:
		if c.NodeID == "hub" {
			add("node_id", "must not be %q for role agent", "hub")
		}
	default:
		add("role", "must be hub or agent (got %q)", c.Role)
	}

	if (c.DatabaseURL == "") == (c.DatabaseURLFile == "") {
		add("database_url", "exactly one of database_url and database_url_file is required")
	}

	if !oneOf(c.Log.Level, "debug", "info", "warn", "error") {
		add("log.level", "must be one of debug, info, warn, error (got %q)", c.Log.Level)
	}
	if !oneOf(c.Log.Format, "json", "text") {
		add("log.format", "must be json or text (got %q)", c.Log.Format)
	}
	if !oneOf(c.Compression, "zstd", "gzip") {
		add("compression", "must be zstd or gzip (got %q)", c.Compression)
	}

	switch c.Role {
	case RoleAgent:
		c.validateAgent(add)
	case RoleHub:
		c.validateHub(add)
	}

	return errors.Join(errs...)
}

func (c *Config) validateAgent(add func(path, format string, args ...any)) {
	a := c.Agent
	if a.HubURL == "" {
		add("agent.hub_url", "required")
	} else if u, err := url.Parse(a.HubURL); err != nil {
		add("agent.hub_url", "invalid URL: %v", err)
	} else if u.Host == "" {
		add("agent.hub_url", "missing host")
	} else {
		switch u.Scheme {
		case "https":
		case "http":
			if !a.InsecurePlaintext {
				add("agent.hub_url", "http requires insecure_plaintext: true")
			}
		default:
			add("agent.hub_url", "scheme must be https (got %q)", u.Scheme)
		}
	}
	if a.Token == "" {
		add("agent.token_file", "token required")
	}
	if a.PollInterval < 100*time.Millisecond {
		add("agent.poll_interval", "must be at least 100ms")
	}
	if a.MaxParallelChannels < 1 {
		add("agent.max_parallel_channels", "must be at least 1")
	}
	if a.MaxAttempts < 1 {
		add("agent.max_attempts", "must be at least 1")
	}
	if !oneOf(a.OnRowError, "block", "dead_letter") {
		add("agent.on_row_error", "must be block or dead_letter (got %q)", a.OnRowError)
	}
	if a.AdminListen == "" {
		add("agent.admin_listen", "required")
	}
	if a.TLSCAFile != "" {
		checkFile(add, "agent.tls_ca_file", a.TLSCAFile)
	}
	if (a.TLSClientCertFile == "") != (a.TLSClientKeyFile == "") {
		add("agent.tls_client_cert_file", "tls_client_cert_file and tls_client_key_file must be set together")
	}
	if a.TLSClientCertFile != "" {
		checkFile(add, "agent.tls_client_cert_file", a.TLSClientCertFile)
		checkFile(add, "agent.tls_client_key_file", a.TLSClientKeyFile)
	}
}

func (c *Config) validateHub(add func(path, format string, args ...any)) {
	h := c.Hub
	if h.Listen == "" {
		add("hub.listen", "required")
	}
	if h.AdminListen == "" {
		add("hub.admin_listen", "required")
	}
	switch {
	case h.TLSCertFile != "" && h.TLSKeyFile != "":
	case h.TLSCertFile != "" || h.TLSKeyFile != "":
		add("hub.tls_cert_file", "tls_cert_file and tls_key_file must be set together")
	case !h.InsecurePlaintext:
		add("hub.tls_cert_file", "tls_cert_file and tls_key_file or insecure_plaintext: true required")
	}
	if h.TLSCertFile != "" {
		checkFile(add, "hub.tls_cert_file", h.TLSCertFile)
	}
	if h.TLSKeyFile != "" {
		checkFile(add, "hub.tls_key_file", h.TLSKeyFile)
	}
	if h.TLSClientCAFile != "" {
		if h.TLSCertFile == "" || h.TLSKeyFile == "" {
			add("hub.tls_client_ca_file", "requires hub.tls_cert_file and hub.tls_key_file")
		}
		checkFile(add, "hub.tls_client_ca_file", h.TLSClientCAFile)
	}
	if h.ApplyWorkers < 1 {
		add("hub.apply_workers", "must be at least 1")
	}
	if h.ChannelBacklogLimit < 1 {
		add("hub.channel_backlog_limit", "must be at least 1")
	}
	if h.MaxOutboxAge < 24*time.Hour {
		add("hub.max_outbox_age", "must be at least 24h")
	}
	if h.MaxConcurrentLoads < 1 {
		add("hub.max_concurrent_loads", "must be at least 1")
	}
	if h.LoadTTL <= 0 {
		add("hub.load_ttl", "must be positive")
	}
	if !oneOf(h.OnRowError, "block", "dead_letter") {
		add("hub.on_row_error", "must be block or dead_letter (got %q)", h.OnRowError)
	}
	if h.LWWMaxFutureSkew < 0 {
		add("hub.lww_max_future_skew", "must not be negative (0 disables)")
	}
	if h.TokenGrace < 0 {
		add("hub.token_grace", "must not be negative")
	}
	if h.PushMinBytesPerSec < 1 {
		add("hub.push_min_bytes_per_sec", "must be at least 1")
	}
	if h.PushMaxDuration <= 0 {
		add("hub.push_max_duration", "must be positive")
	}
	if h.PullMinBytesPerSec < 1 {
		add("hub.pull_min_bytes_per_sec", "must be at least 1")
	}
	if h.PullMaxDuration <= 0 {
		add("hub.pull_max_duration", "must be positive")
	}
	if h.MaxCompressedBody <= 0 {
		add("hub.max_compressed_body", "must be positive")
	}
	if h.MaxUncompressedBody <= 0 {
		add("hub.max_uncompressed_body", "must be positive")
	}
	if h.MaxDecompressionRatio < 0 {
		add("hub.max_decompression_ratio", "must not be negative (0 disables)")
	}
	if h.PullPoolSize < 1 {
		add("hub.pull_pool_size", "must be at least 1")
	}
	if h.HelloPoolSize < 1 {
		add("hub.hello_pool_size", "must be at least 1")
	}
	if h.AdminPoolSize < 1 {
		add("hub.admin_pool_size", "must be at least 1")
	}
	if h.Console.LagTarget <= 0 {
		add("hub.console.lag_target", "must be positive")
	}
	for i, raw := range h.Console.TrustedProxies {
		if _, err := netip.ParsePrefix(strings.TrimSpace(raw)); err != nil {
			add(fmt.Sprintf("hub.console.trusted_proxies[%d]", i), "must be a CIDR prefix (got %q)", raw)
		}
	}
}

func checkFile(add func(path, format string, args ...any), path, file string) {
	info, err := os.Stat(file)
	if err != nil {
		add(path, "must exist and be readable: %v", err)
		return
	}
	if info.IsDir() {
		add(path, "must be a file, got a directory")
	}
}

func oneOf(v string, allowed ...string) bool {
	for _, a := range allowed {
		if v == a {
			return true
		}
	}
	return false
}

// Redacted returns a copy of c safe for logging: the agent token and the
// database password are removed.
func (c *Config) Redacted() Config {
	r := *c
	r.Agent.Token = ""
	r.DatabaseURL = redactURLPassword(r.DatabaseURL)
	return r
}

// redactURLPassword masks passwords in a pgx connection string. pgx accepts
// two forms: a postgres:// URL (password in the userinfo or in a "password" /
// "sslpassword" query parameter) and a libpq keyword/value string
// ("password=..."). A value that cannot be parsed with confidence is replaced
// as a whole.
func redactURLPassword(raw string) string {
	if raw == "" {
		return ""
	}
	leadEnd := 0
	for leadEnd < len(raw) && isDSNSpace(raw[leadEnd]) {
		leadEnd++
	}
	trimmed := raw[leadEnd:]
	if prefix, rest, ok := splitPostgresScheme(trimmed); ok {
		red := redactPostgresURL(prefix, rest)
		if red == "REDACTED" {
			return red
		}
		return raw[:leadEnd] + red
	}
	return redactKeywordDSN(raw)
}

// splitPostgresScheme detects a URL scheme without relying on the original
// case or byte position, so a mistyped leading space or capitalised scheme is
// still redacted as a URL.
func splitPostgresScheme(raw string) (prefix, rest string, ok bool) {
	for _, scheme := range []string{"postgres://", "postgresql://"} {
		if len(raw) >= len(scheme) && strings.EqualFold(raw[:len(scheme)], scheme) {
			return raw[:len(scheme)], raw[len(scheme):], true
		}
	}
	return "", "", false
}

// redactPostgresURL mirrors pgx's libpq-compatible URI parser closely enough
// to find every password pgx would use. It fails closed on ambiguity: a raw
// '/' or extra '@' around mistyped userinfo, or a query pair pgx would reject,
// replaces the whole value instead of risking a partial reveal.
func redactPostgresURL(prefix, rest string) string {
	var out strings.Builder
	out.WriteString(prefix)
	userinfoSeen := false
	if i := strings.IndexAny(rest, "@/"); i >= 0 && rest[i] == '@' {
		userinfoSeen = true
		userinfo := rest[:i]
		user, pass, hasPass := strings.Cut(userinfo, ":")
		if _, ok := decodeURIComponent(user); !ok {
			return "REDACTED"
		}
		if hasPass {
			if _, ok := decodeURIComponent(pass); !ok {
				return "REDACTED"
			}
		}
		out.WriteString(user)
		if hasPass {
			out.WriteString(":REDACTED")
		}
		out.WriteByte('@')
		rest = rest[i+1:]
	}

	// With no userinfo before the first '/', a raw '@' anywhere later (even
	// inside the query) is a mistyped password containing '/' followed by a
	// '?' that cut the userinfo scan short; fail closed on the whole value.
	if !userinfoSeen && strings.Contains(rest, "@") {
		return "REDACTED"
	}
	beforeQuery, query, hasQuery, ok := splitPostgresURIQuery(rest)
	if !ok {
		return "REDACTED"
	}
	// Any '@' left before the query is either a second userinfo terminator or
	// a mistyped password containing a raw '/': we cannot tell which part was
	// the secret, so drop the whole value.
	if strings.Contains(beforeQuery, "@") {
		return "REDACTED"
	}
	out.WriteString(beforeQuery)
	if !hasQuery {
		return out.String()
	}
	if query == "" {
		out.WriteByte('?')
		return out.String()
	}
	out.WriteByte('?')
	for i, pair := range strings.Split(query, "&") {
		if i > 0 {
			out.WriteByte('&')
		}
		rawKey, rawValue, found := strings.Cut(pair, "=")
		if !found || strings.Contains(rawValue, "=") {
			return "REDACTED"
		}
		key, keyOK := decodeURIComponent(rawKey)
		if !keyOK {
			return "REDACTED"
		}
		if _, valueOK := decodeURIComponent(rawValue); !valueOK {
			return "REDACTED"
		}
		if isPasswordKey(key) {
			out.WriteString(rawKey)
			out.WriteString("=REDACTED")
			continue
		}
		out.WriteString(pair)
	}
	return out.String()
}

// splitPostgresURIQuery splits the part after scheme/userinfo into the host
// and path prefix and the raw query string, following libpq's multi-host URI
// grammar. ok is false when the structure cannot be parsed safely.
func splitPostgresURIQuery(s string) (before, query string, hasQuery, ok bool) {
	i := 0
	for {
		if i < len(s) && s[i] == '[' {
			end := strings.IndexByte(s[i:], ']')
			if end < 0 {
				return "", "", false, false
			}
			i += end + 1
			if i < len(s) && s[i] != ':' && s[i] != '/' && s[i] != '?' && s[i] != ',' {
				return "", "", false, false
			}
		} else if j := strings.IndexAny(s[i:], ":/?,"); j < 0 {
			i = len(s)
		} else {
			i += j
		}
		if i < len(s) && s[i] == ':' {
			i++
			if j := strings.IndexAny(s[i:], "/?,"); j < 0 {
				i = len(s)
			} else {
				i += j
			}
		}
		if i < len(s) && s[i] == ',' {
			i++
			continue
		}
		break
	}
	if i < len(s) && s[i] == '/' {
		i++
		if j := strings.IndexByte(s[i:], '?'); j < 0 {
			i = len(s)
		} else {
			i += j
		}
	}
	if i < len(s) && s[i] == '?' {
		return s[:i], s[i+1:], true, true
	}
	return s, "", false, true
}

// decodeURIComponent follows libpq's uriDecode validation: raw leading and
// trailing spaces are ignored, percent escapes must be complete non-NUL bytes,
// and raw interior spaces are rejected.
func decodeURIComponent(raw string) (string, bool) {
	raw = strings.Trim(raw, " ")
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); {
		c := raw[i]
		if c == ' ' {
			return "", false
		}
		if c == '%' {
			if i+2 >= len(raw) {
				return "", false
			}
			hi, ok1 := uriHex(raw[i+1])
			lo, ok2 := uriHex(raw[i+2])
			if !ok1 || !ok2 {
				return "", false
			}
			v := hi<<4 | lo
			if v == 0 {
				return "", false
			}
			b.WriteByte(v)
			i += 3
			continue
		}
		b.WriteByte(c)
		i++
	}
	return b.String(), true
}

func uriHex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

func isPasswordKey(key string) bool {
	key = strings.Trim(key, " \t\r\n")
	return strings.EqualFold(key, "password") || strings.EqualFold(key, "sslpassword")
}

// redactKeywordDSN replaces the value of every password keyword in a libpq
// keyword/value connection string, keeping the rest of the text.
func redactKeywordDSN(raw string) string {
	var out strings.Builder
	i := 0
	for i < len(raw) {
		// Whitespace between pairs is kept as is.
		if isDSNSpace(raw[i]) {
			out.WriteByte(raw[i])
			i++
			continue
		}
		keyStart := i
		for i < len(raw) && raw[i] != '=' && !isDSNSpace(raw[i]) {
			i++
		}
		key := raw[keyStart:i]
		sep := i
		for i < len(raw) && isDSNSpace(raw[i]) {
			i++
		}
		if i >= len(raw) || raw[i] != '=' {
			return "REDACTED"
		}
		i++
		for i < len(raw) && isDSNSpace(raw[i]) {
			i++
		}
		if i < len(raw) && raw[i] == '\'' {
			i++
			closed := false
			for i < len(raw) {
				if raw[i] == '\\' && i+1 < len(raw) {
					i += 2
					continue
				}
				if raw[i] == '\'' {
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return "REDACTED"
			}
		} else {
			for i < len(raw) && !isDSNSpace(raw[i]) {
				if raw[i] == '\\' && i+1 < len(raw) {
					i++
				}
				i++
			}
		}
		if isPasswordKey(key) {
			out.WriteString(raw[keyStart:sep])
			out.WriteString("=REDACTED")
		} else {
			out.WriteString(raw[keyStart:i])
		}
	}
	return out.String()
}

func isDSNSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

// String implements fmt.Stringer without printing secrets.
func (c *Config) String() string {
	type plain Config
	r := c.Redacted()
	return fmt.Sprintf("%+v", plain(r))
}

// LogValue implements slog.LogValuer without printing secrets.
func (c *Config) LogValue() slog.Value {
	type plain Config
	r := c.Redacted()
	return slog.AnyValue(plain(r))
}

// IsLoopbackListen reports whether addr binds only to a loopback address
// (localhost, 127.0.0.0/8, ::1). Wildcard and hostname listeners are not
// loopback.
func IsLoopbackListen(addr string) bool {
	if addr == "" {
		return true
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	host = strings.Trim(strings.TrimSpace(host), "[]")
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// ConsolePlaintextRemote reports whether the hub console is enabled and will
// be served over plaintext HTTP on a non-loopback listener. The admin listener
// is always plaintext, even when the public hub listener has TLS; a separate
// hub.console.listen uses hub TLS when both TLS files are configured. The
// returned listen is the effective plaintext listener address.
func (c *Config) ConsolePlaintextRemote() (listen string, risky bool) {
	if c == nil || c.Role != RoleHub || !c.Hub.Console.Enabled {
		return "", false
	}
	if c.Hub.Console.Listen != "" {
		if c.Hub.TLSCertFile != "" && c.Hub.TLSKeyFile != "" {
			return c.Hub.Console.Listen, false
		}
		listen = c.Hub.Console.Listen
	} else {
		listen = c.Hub.AdminListen
	}
	if IsLoopbackListen(listen) {
		return listen, false
	}
	return listen, true
}
