package teradata

import (
	"strings"
	"testing"
)

func TestParseURL(t *testing.T) {
	c, err := ParseURL("teradata://u:p%40ss%3Aw@db.example:1026/sales?sslmode=verify-full")
	if err != nil || c.Host != "db.example" || c.Port != 1026 || c.User != "u" || c.Password != "p@ss:w" || c.Database != "sales" || c.SSLMode != "verify-full" {
		t.Fatalf("%+v %v", c, err)
	}
	c, err = ParseURL("teradata://u:p@db.example")
	if err != nil || c.Port != 1025 || c.SSLMode != "require" || c.Database != "" {
		t.Fatalf("defaults: %+v %v", c, err)
	}
	if c, err = ParseURL("teradata://u:p@[::1]:1025/"); err != nil || c.Host != "::1" || c.Addr() != "[::1]:1025" {
		t.Fatalf("ipv6: %+v %v", c, err)
	}
	for _, m := range []string{"disable", "prefer", "require", "verify-ca", "verify-full", "REQUIRE"} {
		if c, err = ParseURL("teradata://u:p@h/?sslmode=" + m); err != nil || c.SSLMode != strings.ToLower(m) {
			t.Errorf("%s: %+v %v", m, c, err)
		}
	}
}

func TestParseURLRefusalsNeverEchoThePassword(t *testing.T) {
	for _, raw := range []string{"teradata://u:hunter2@h/?sslmode=bogus", "teradata://u:hunter2@h:99999/", "teradata://u:hunter2@h:x/", "postgres://u:hunter2@h/", "teradata://:hunter2@h/", "teradata://u:hunter2@/", "teradata://u:hunter2@h%zz/"} {
		_, err := ParseURL(raw)
		if err == nil {
			t.Errorf("accepted %s", raw)
			continue
		}
		if strings.Contains(err.Error(), "hunter2") || strings.Contains(err.Error(), "teradata://") {
			t.Errorf("error leaks the URL: %v", err)
		}
	}
}

func TestPlaintextWarnsOnceWithoutCredentials(t *testing.T) {
	var buf strings.Builder
	f := &fakeDB{}
	logger := newLogger(&buf)
	connectWith(t, f, Config{Host: "h", Port: 1025, User: "u", Password: "hunter2", SSLMode: "disable"}, logger)
	connectWith(t, (&fakeDB{}), Config{Host: "h", Port: 1025, User: "u", Password: "hunter2", SSLMode: "require"}, logger)
	out := buf.String()
	if strings.Count(out, "TLS is disabled") != 1 || strings.Contains(out, "hunter2") || !strings.Contains(out, "h:1025") {
		t.Fatalf("log: %q", out)
	}
}
