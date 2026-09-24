//go:build dbmon_pprof

// Profiling for the bench rig, and never in a release: the release image is
// built without the dbmon_pprof tag, so none of this is in it.
//
//	docker build --build-arg GOTAGS=dbmon_pprof -t elastio-dbmon-agent:pprof .
//
// serves net/http/pprof and expvar (runtime.MemStats as /debug/vars) on
// ELASTIO_DBMON_PPROF_ADDR, default :6060.
package main

import (
	_ "expvar"
	"net/http"
	_ "net/http/pprof"
	"os"
)

func init() {
	addr := os.Getenv("ELASTIO_DBMON_PPROF_ADDR")
	if addr == "" {
		addr = ":6060"
	}
	go func() { _ = http.ListenAndServe(addr, nil) }()
}
