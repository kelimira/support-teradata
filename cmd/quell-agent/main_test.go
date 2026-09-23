package main

import (
	"strings"
	"testing"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

var complete = map[string]string{
	"QUELL_SERVER_URL":   "https://tenant.example.com/agent",
	"QUELL_API_KEY":      "t",
	"QUELL_DATABASE_URL": "postgres://quell@db/app",
	"QUELL_SLOT":         "quell",
	"QUELL_PUBLICATION":  "quell",
}

func TestEveryRequiredVariableIsNamedWhenMissing(t *testing.T) {
	_, err := configFromEnv(env(map[string]string{}))
	if err == nil {
		t.Fatal("an empty environment was accepted")
	}
	for _, name := range []string{"QUELL_SERVER_URL", "QUELL_API_KEY", "QUELL_DATABASE_URL", "QUELL_SLOT", "QUELL_PUBLICATION"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("the refusal does not name %s: %v", name, err)
		}
	}
}

func TestDefaultsAndTheSecretLength(t *testing.T) {
	cfg, err := configFromEnv(env(complete))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LedgerPath != "/var/lib/quell/ledger" {
		t.Errorf("ledger path defaults to %q", cfg.LedgerPath)
	}
	if cfg.HashSecret != nil {
		t.Error("a secret appeared from nowhere")
	}

	short := map[string]string{"QUELL_HASH_SECRET": "too short"}
	for k, v := range complete {
		short[k] = v
	}
	if _, err := configFromEnv(env(short)); err == nil {
		t.Fatal("a short hashing secret was accepted")
	}
}
