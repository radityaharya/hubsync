package db

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestApplyPoolDefaults(t *testing.T) {
	t.Run("sets lifetimes and connect timeout", func(t *testing.T) {
		cfg, err := pgxpool.ParseConfig("postgres://u:p@localhost:5432/db")
		if err != nil {
			t.Fatal(err)
		}
		applyPoolDefaults(cfg)
		if cfg.MaxConnLifetime != time.Hour || cfg.MaxConnLifetimeJitter != 5*time.Minute {
			t.Errorf("lifetime = %v jitter %v", cfg.MaxConnLifetime, cfg.MaxConnLifetimeJitter)
		}
		if cfg.MaxConnIdleTime != 15*time.Minute || cfg.HealthCheckPeriod != 30*time.Second {
			t.Errorf("idle = %v health = %v", cfg.MaxConnIdleTime, cfg.HealthCheckPeriod)
		}
		if cfg.ConnConfig.ConnectTimeout != 10*time.Second {
			t.Errorf("connect timeout = %v, want 10s", cfg.ConnConfig.ConnectTimeout)
		}
	})
	t.Run("keeps connect_timeout from the DSN", func(t *testing.T) {
		cfg, err := pgxpool.ParseConfig("postgres://u:p@localhost:5432/db?connect_timeout=2")
		if err != nil {
			t.Fatal(err)
		}
		applyPoolDefaults(cfg)
		if cfg.ConnConfig.ConnectTimeout != 2*time.Second {
			t.Errorf("connect timeout = %v, want 2s", cfg.ConnConfig.ConnectTimeout)
		}
	})
	t.Run("jitter below lifetime", func(t *testing.T) {
		if defaultMaxConnLifetimeJitter >= defaultMaxConnLifetime {
			t.Fatal("jitter must be smaller than the lifetime")
		}
	})
}
