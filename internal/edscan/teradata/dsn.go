// Package teradata is the Teradata engine for the on-demand scan. It is the only
// package that imports the Teradata driver, and every statement it sends passes
// through run, which refuses anything that is not a read.
package teradata

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
)

// Config is a parsed teradata:// URL. It has no String method on purpose: the
// password must never reach a log line by formatting the struct.
type Config struct {
	Host, User, Password, Database string
	Port                           int
	SSLMode                        string // lower case: disable, prefer, require, verify-ca, verify-full
	IncludeSystem                  bool
}

var sslModes = map[string]bool{"disable": true, "prefer": true, "require": true, "verify-ca": true, "verify-full": true}

// ParseURL reads teradata://user:pass@host[:1025]/[defaultdb]?sslmode=... Errors
// never contain the URL, because it carries the password.
func ParseURL(raw string) (Config, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "teradata" {
		return Config{}, errors.New("invalid Teradata connection URL")
	}
	c := Config{Host: u.Hostname(), Port: 1025, SSLMode: "require", Database: strings.TrimPrefix(u.Path, "/")}
	if c.Host == "" || u.User == nil || u.User.Username() == "" {
		return Config{}, errors.New("Teradata connection URL needs a host and a user")
	}
	c.User = u.User.Username()
	c.Password, _ = u.User.Password() // url.Userinfo percent-decodes once
	if p := u.Port(); p != "" {
		if c.Port, err = strconv.Atoi(p); err != nil || c.Port < 1 || c.Port > 65535 {
			return Config{}, errors.New("invalid Teradata port")
		}
	}
	if m := strings.ToLower(u.Query().Get("sslmode")); m != "" {
		if !sslModes[m] {
			return Config{}, fmt.Errorf("unsupported sslmode %q; use disable, prefer, require, verify-ca or verify-full", m)
		}
		c.SSLMode = m
	}
	return c, nil
}

// Addr is host:port without credentials, safe to log.
func (c Config) Addr() string { return net.JoinHostPort(c.Host, strconv.Itoa(c.Port)) }
