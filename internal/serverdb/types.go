// Package serverdb discovers and prepares databases on the configured server.
package serverdb

import "time"

type Database struct {
	Name       string `json:"name"`
	Accessible bool   `json:"accessible"`
	CanScan    bool   `json:"can_scan"`
	CanMonitor bool   `json:"can_monitor"`
	Reason     string `json:"reason"`
}

type Target struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Database    string `json:"database"`
	Monitor     bool   `json:"monitor"`
	Slot        string `json:"slot"`
	Publication string `json:"publication"`
}

type Work struct {
	Discover bool     `json:"discover"`
	Disabled bool     `json:"disabled"`
	Targets  []Target `json:"targets"`
}

type Catalog struct {
	Databases  []Database `json:"databases"`
	ObservedAt time.Time  `json:"observed_at"`
	Error      string     `json:"error"`
}
