package limits

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// files is a fake filesystem: a path is readable when it is in the map.
func files(m map[string]string) func(string) ([]byte, error) {
	return func(p string) ([]byte, error) {
		if v, ok := m[p]; ok {
			return []byte(v), nil
		}
		return nil, errors.New("no such file: " + p)
	}
}

func noEnv(string) string { return "" }

// metadata is a fake ECS task metadata endpoint answering /task with body,
// and counting what it was asked.
func metadata(t *testing.T, body string) (string, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v4/abc/task" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv.URL + "/v4/abc", &calls
}

func envWith(uri string) func(string) string {
	return func(k string) string {
		if k == "ECS_CONTAINER_METADATA_URI_V4" {
			return uri
		}
		return ""
	}
}

// The four places, each on its own, and the first that answers wins.
func TestEachPlaceALimitCanBeFound(t *testing.T) {
	const fargateTask = `{"Cluster":"c","TaskARN":"arn","Limits":{"CPU":0.25,"Memory":512}}`
	uri, _ := metadata(t, fargateTask)

	for _, c := range []struct {
		name    string
		files   map[string]string
		getenv  func(string) string
		mem     int64
		memFrom string
		cpu     int64
		cpuFrom string
	}{
		{
			name: "cgroup v2, the container's own",
			files: map[string]string{
				"/sys/fs/cgroup/memory.max": "536870912\n",
				"/sys/fs/cgroup/cpu.max":    "25000 100000\n",
			},
			getenv: noEnv, mem: 512 << 20, memFrom: FromCgroup, cpu: 250, cpuFrom: FromCgroup,
		},
		{
			name: "cgroup v1, the container's own",
			files: map[string]string{
				"/sys/fs/cgroup/memory/memory.limit_in_bytes": "1073741824\n",
				"/sys/fs/cgroup/cpu/cpu.cfs_quota_us":         "50000\n",
				"/sys/fs/cgroup/cpu/cpu.cfs_period_us":        "100000\n",
			},
			getenv: noEnv, mem: 1 << 30, memFrom: FromCgroup, cpu: 500, cpuFrom: FromCgroup,
		},
		{
			// The container reads "max"; the task above it holds the limit,
			// and the hierarchy is visible because there is no namespace.
			name: "cgroup v2, the task above the container",
			files: map[string]string{
				"/proc/self/cgroup":                        "0::/ecs/task1/ctr1\n",
				"/sys/fs/cgroup/memory.max":                "max\n",
				"/sys/fs/cgroup/cpu.max":                   "max 100000\n",
				"/sys/fs/cgroup/ecs/task1/ctr1/memory.max": "max\n",
				"/sys/fs/cgroup/ecs/task1/memory.max":      "536870912\n",
				"/sys/fs/cgroup/ecs/task1/cpu.max":         "25000 100000\n",
				"/sys/fs/cgroup/ecs/memory.max":            "max\n",
			},
			getenv: noEnv, mem: 512 << 20, memFrom: FromParentCgroup, cpu: 250, cpuFrom: FromParentCgroup,
		},
		{
			name: "cgroup v1, the task above the container",
			files: map[string]string{
				"/proc/self/cgroup":                                          "11:cpu,cpuacct:/ecs/task1/ctr1\n5:memory:/ecs/task1/ctr1\n",
				"/sys/fs/cgroup/memory/memory.limit_in_bytes":                "9223372036854771712\n",
				"/sys/fs/cgroup/memory/ecs/task1/ctr1/memory.limit_in_bytes": "9223372036854771712\n",
				"/sys/fs/cgroup/memory/ecs/task1/memory.limit_in_bytes":      "2147483648\n",
			},
			getenv: noEnv, mem: 2 << 30, memFrom: FromParentCgroup, cpuFrom: FromNone,
		},
		{
			// UAT's shape: "max" everywhere the container can see, because
			// the cgroup namespace makes the container its own root. Only
			// the metadata knows.
			name: "Fargate: the metadata endpoint",
			files: map[string]string{
				"/proc/self/cgroup":         "0::/\n",
				"/sys/fs/cgroup/memory.max": "max\n",
				"/sys/fs/cgroup/cpu.max":    "max 100000\n",
			},
			getenv: envWith(uri), mem: 512 << 20, memFrom: FromECSMetadata, cpu: 250, cpuFrom: FromECSMetadata,
		},
		{
			name: "a cgroup limit wins over the metadata",
			files: map[string]string{
				"/sys/fs/cgroup/memory.max": "268435456\n",
			},
			getenv: envWith(uri), mem: 256 << 20, memFrom: FromCgroup, cpu: 250, cpuFrom: FromECSMetadata,
		},
		{
			name:   "nowhere",
			files:  map[string]string{"/sys/fs/cgroup/memory.max": "max\n"},
			getenv: noEnv, memFrom: FromNone, cpuFrom: FromNone,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := Detect(context.Background(), Env{Getenv: c.getenv, ReadFile: files(c.files)})
			if got.MemoryBytes != c.mem || got.MemoryFrom != c.memFrom {
				t.Errorf("memory %d from %q, want %d from %q", got.MemoryBytes, got.MemoryFrom, c.mem, c.memFrom)
			}
			if got.CPUMillis != c.cpu || got.CPUFrom != c.cpuFrom {
				t.Errorf("cpu %d from %q, want %d from %q", got.CPUMillis, got.CPUFrom, c.cpu, c.cpuFrom)
			}
		})
	}
}

// The endpoint is asked only when a cgroup has not answered both, and a
// broken one is no limit rather than a failure to start.
func TestTheMetadataEndpointIsALastResort(t *testing.T) {
	uri, calls := metadata(t, `{"Limits":{"CPU":1,"Memory":2048}}`)
	both := map[string]string{"/sys/fs/cgroup/memory.max": "536870912", "/sys/fs/cgroup/cpu.max": "25000 100000"}
	Detect(context.Background(), Env{Getenv: envWith(uri), ReadFile: files(both)})
	if n := calls.Load(); n != 0 {
		t.Errorf("the metadata endpoint was asked %d time(s) with both limits in the cgroup", n)
	}

	for _, body := range []string{`not json`, `{"Limits":{}}`} {
		uri, _ := metadata(t, body)
		got := Detect(context.Background(), Env{Getenv: envWith(uri), ReadFile: files(nil)})
		if got.MemoryFrom != FromNone || got.CPUFrom != FromNone {
			t.Errorf("metadata %q produced %+v", body, got)
		}
	}
	got := Detect(context.Background(), Env{Getenv: envWith("http://127.0.0.1:1/v4/x"), ReadFile: files(nil)})
	if got.MemoryFrom != FromNone {
		t.Errorf("an unreachable endpoint produced %+v", got)
	}
}

// The smallest ancestor wins: a child cannot use more than any cgroup above
// it allows.
func TestTheSmallestAncestorLimitWins(t *testing.T) {
	got := Detect(context.Background(), Env{Getenv: noEnv, ReadFile: files(map[string]string{
		"/proc/self/cgroup":               "0::/a/b/c\n",
		"/sys/fs/cgroup/a/b/memory.max":   "2147483648",
		"/sys/fs/cgroup/a/memory.max":     "1073741824",
		"/sys/fs/cgroup/a/b/c/memory.max": "max",
	})})
	if got.MemoryBytes != 1<<30 || got.MemoryFrom != FromParentCgroup {
		t.Errorf("got %d from %q, want the 1 GiB grandparent", got.MemoryBytes, got.MemoryFrom)
	}
}

func TestProcs(t *testing.T) {
	for millis, want := range map[int64]int{250: 1, 1000: 1, 1001: 2, 2000: 2, 4000: 4, 0: 1} {
		if got := Procs(millis); got != want {
			t.Errorf("Procs(%d) = %d, want %d", millis, got, want)
		}
	}
}

func TestPeakRSSIsTheHighWaterMark(t *testing.T) {
	status := "Name:\tagent\nVmPeak:\t  900000 kB\nVmHWM:\t  104857 kB\nVmRSS:\t   50000 kB\n"
	got, ok := PeakRSS(files(map[string]string{"/proc/self/status": status}))
	if !ok || got != 104857<<10 {
		t.Errorf("PeakRSS = %d %v, want VmHWM, %d", got, ok, 104857<<10)
	}
	if _, ok := PeakRSS(files(nil)); ok {
		t.Error("PeakRSS claimed a value with no /proc")
	}
}
