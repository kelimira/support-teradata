// Package limits finds the memory and CPU the agent was given, and how much
// memory it has used.
//
// It exists because the obvious place to look is not where Fargate puts it.
// A Fargate task's limits are set on the TASK, the parent cgroup; the
// container's own cgroup reads "max", and 0.1.5, which read only that, found
// no limit on UAT and set no GOMEMLIMIT at all:
//
//	{"msg":"starting","version":"0.1.5","gomaxprocs":2,
//	 "memory_limit_bytes":9223372036854775807,"memory_limit_from":"none"}
//
// So each limit is looked for in four places, and the first that answers
// wins: the container's cgroup, the cgroups above it as far as they are
// visible, and the ECS task metadata endpoint, which states the task's limits
// outright. The caller logs which one it was, so the next surprise is visible
// on the first line of the log.
package limits

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"
)

// Where a limit was found. None means nowhere.
const (
	FromCgroup       = "cgroup"
	FromParentCgroup = "cgroup-parent"
	FromECSMetadata  = "ecs-metadata"
	FromNone         = "none"
)

// Env is how Detect reaches the system, so a test can hand it a fake cgroup
// filesystem and a fake metadata endpoint.
type Env struct {
	Getenv   func(string) string
	ReadFile func(string) ([]byte, error)
	// Client fetches the ECS metadata. Nil means a client with a two-second
	// timeout: the endpoint is link-local and answers at once or not at all.
	Client *http.Client
}

// Limits is what Detect found. A zero value means not found.
type Limits struct {
	MemoryBytes int64
	MemoryFrom  string
	// CPUMillis is thousandths of a vCPU: 250 for a quarter.
	CPUMillis int64
	CPUFrom   string
}

// cgroupRoot is where the cgroup filesystem is mounted in a container.
const cgroupRoot = "/sys/fs/cgroup"

// Detect finds the memory and CPU limits.
func Detect(ctx context.Context, env Env) Limits {
	l := Limits{MemoryFrom: FromNone, CPUFrom: FromNone}
	if n, ok := readMemory(env.ReadFile, ""); ok {
		l.MemoryBytes, l.MemoryFrom = n, FromCgroup
	} else if n, ok := walkUp(env.ReadFile, readMemory); ok {
		l.MemoryBytes, l.MemoryFrom = n, FromParentCgroup
	}
	if n, ok := readCPU(env.ReadFile, ""); ok {
		l.CPUMillis, l.CPUFrom = n, FromCgroup
	} else if n, ok := walkUp(env.ReadFile, readCPU); ok {
		l.CPUMillis, l.CPUFrom = n, FromParentCgroup
	}
	if l.MemoryFrom != FromNone && l.CPUFrom != FromNone {
		return l
	}
	mem, cpu, ok := ecsTask(ctx, env)
	if !ok {
		return l
	}
	if l.MemoryFrom == FromNone && mem > 0 {
		l.MemoryBytes, l.MemoryFrom = mem, FromECSMetadata
	}
	if l.CPUFrom == FromNone && cpu > 0 {
		l.CPUMillis, l.CPUFrom = cpu, FromECSMetadata
	}
	return l
}

// readMemory reads one cgroup's memory limit: v2 memory.max, else v1
// memory.limit_in_bytes. dir is relative to the controller's mount; "" is
// the mount itself, which inside a container is the container's own cgroup.
func readMemory(read func(string) ([]byte, error), dir string) (int64, bool) {
	for _, p := range []string{
		path.Join(cgroupRoot, dir, "memory.max"),
		path.Join(cgroupRoot, "memory", dir, "memory.limit_in_bytes"),
	} {
		b, err := read(p)
		if err != nil {
			continue
		}
		// "max" is v2 for no limit, and v1 says the same with a number near
		// 2^63. Either way the next place is tried: unlimited HERE is not
		// unlimited, on Fargate, which is the whole point of this package.
		n, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		if err == nil && n > 0 && n < 1<<60 {
			return n, true
		}
	}
	return 0, false
}

// readCPU reads one cgroup's CPU quota as thousandths of a CPU: v2 cpu.max,
// "quota period", else v1 cpu.cfs_quota_us over cpu.cfs_period_us.
func readCPU(read func(string) ([]byte, error), dir string) (int64, bool) {
	if b, err := read(path.Join(cgroupRoot, dir, "cpu.max")); err == nil {
		f := strings.Fields(string(b))
		if len(f) == 2 && f[0] != "max" {
			if q, p, ok := quota(f[0], f[1]); ok {
				return q * 1000 / p, true
			}
		}
	}
	qb, qerr := read(path.Join(cgroupRoot, "cpu", dir, "cpu.cfs_quota_us"))
	pb, perr := read(path.Join(cgroupRoot, "cpu", dir, "cpu.cfs_period_us"))
	if qerr == nil && perr == nil {
		if q, p, ok := quota(strings.TrimSpace(string(qb)), strings.TrimSpace(string(pb))); ok {
			return q * 1000 / p, true
		}
	}
	return 0, false
}

func quota(q, p string) (int64, int64, bool) {
	qn, err1 := strconv.ParseInt(q, 10, 64)
	pn, err2 := strconv.ParseInt(p, 10, 64)
	if err1 != nil || err2 != nil || qn <= 0 || pn <= 0 {
		return 0, 0, false
	}
	return qn, pn, true
}

// walkUp reads a limit from each cgroup above this process's own, as named
// in /proc/self/cgroup, and returns the smallest: a child can never use more
// than any ancestor allows. Under a private cgroup namespace the path is "/"
// and there is nothing above to see, which is when the metadata endpoint is
// the only way left.
func walkUp(read func(string) ([]byte, error), limit func(func(string) ([]byte, error), string) (int64, bool)) (int64, bool) {
	b, err := read("/proc/self/cgroup")
	if err != nil {
		return 0, false
	}
	var best int64
	found := false
	for _, dir := range cgroupDirs(string(b)) {
		for d := path.Dir(dir); d != "/" && d != "." && d != ""; d = path.Dir(d) {
			if n, ok := limit(read, d); ok && (!found || n < best) {
				best, found = n, true
			}
		}
		// The process's own cgroup, by path rather than by the mount's
		// root: without a namespace the mount is the whole hierarchy.
		if dir != "/" {
			if n, ok := limit(read, dir); ok && (!found || n < best) {
				best, found = n, true
			}
		}
	}
	return best, found
}

// cgroupDirs is every cgroup path /proc/self/cgroup names: the v2 entry
// ("0::/path") and the v1 memory and cpu entries ("4:memory:/path").
func cgroupDirs(s string) []string {
	var out []string
	for _, line := range strings.Split(s, "\n") {
		parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(parts) != 3 || !strings.HasPrefix(parts[2], "/") {
			continue
		}
		if parts[1] == "" {
			out = append(out, parts[2])
			continue
		}
		for _, ctl := range strings.Split(parts[1], ",") {
			if ctl == "memory" || ctl == "cpu" {
				out = append(out, parts[2])
				break
			}
		}
	}
	return out
}

// ecsTask reads the task's limits from the ECS task metadata endpoint, v4:
// Limits.Memory in MiB and Limits.CPU in vCPUs, at the task level. ok is
// false off ECS, where the variable is not set.
func ecsTask(ctx context.Context, env Env) (memBytes, cpuMillis int64, ok bool) {
	base := strings.TrimRight(env.Getenv("ECS_CONTAINER_METADATA_URI_V4"), "/")
	if base == "" {
		return 0, 0, false
	}
	client := env.Client
	if client == nil {
		client = &http.Client{Timeout: 2 * time.Second}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/task", nil)
	if err != nil {
		return 0, 0, false
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, 0, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, 0, false
	}
	var task struct {
		Limits struct {
			CPU    float64 `json:"CPU"`
			Memory float64 `json:"Memory"`
		} `json:"Limits"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		return 0, 0, false
	}
	if task.Limits.Memory > 0 {
		memBytes = int64(task.Limits.Memory) << 20
	}
	if task.Limits.CPU > 0 {
		cpuMillis = int64(math.Round(task.Limits.CPU * 1000))
	}
	return memBytes, cpuMillis, memBytes > 0 || cpuMillis > 0
}

// Procs is the GOMAXPROCS a CPU limit calls for: whole CPUs, rounded up, at
// least one.
func Procs(cpuMillis int64) int {
	return max(1, int((cpuMillis+999)/1000))
}

// PeakRSS is the most memory the process has held resident since it
// started: VmHWM, the kernel's own high-water mark, from /proc/self/status.
// ok is false where there is no such file.
func PeakRSS(read func(string) ([]byte, error)) (int64, bool) {
	b, err := read("/proc/self/status")
	if err != nil {
		return 0, false
	}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "VmHWM:") {
			continue
		}
		var kb int64
		if _, err := fmt.Sscanf(strings.TrimPrefix(line, "VmHWM:"), "%d kB", &kb); err != nil {
			return 0, false
		}
		return kb << 10, true
	}
	return 0, false
}
