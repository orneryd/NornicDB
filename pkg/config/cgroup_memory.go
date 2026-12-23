package config

import (
	"bufio"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
)

// Runtime memory limit from the container's cgroup or physical host.
//
// Go's soft memory limit (GOMEMLIMIT) only helps while it sits below the
// hard limit the kernel enforces: a soft target of 7 GiB in a 6 GiB cgroup
// lets the heap grow until the process is OOM-killed. memory.runtime_limit
// unset or "auto" is therefore derived from the cgroup limit, and an
// explicit limit above it is clamped.

// RuntimeLimitAuto is the memory.runtime_limit value (and default) that
// derives the limit from the tighter finite cgroup or physical-host limit.
const RuntimeLimitAuto = "auto"

// RuntimeLimitCgroupPercent is the share of the tighter finite cgroup or
// physical-host ceiling used as the automatic Go runtime soft target. The
// remainder is headroom for Go limit overshoot, storage mappings and cache,
// native allocations, and operating-system memory. It is not a process RSS
// cap: a 16 GiB installation with a large vector index needed substantially
// more headroom than the prior 85% target during concurrent updates.
const RuntimeLimitCgroupPercent = 60

// cgroupUnlimited is the smallest value treated as "no limit": cgroup v1
// reports an unlimited memory.limit_in_bytes as the page-aligned maximum
// (9223372036854771712), not "max".
const cgroupUnlimited = int64(1) << 62

// cgroupFS locates the files cgroup detection reads; tests point root at a
// directory of fake files.
type cgroupFS struct {
	root string
}

func (fs cgroupFS) path(name string) string {
	return filepath.Join(fs.root, filepath.FromSlash(name))
}

// DetectCgroupMemoryLimit is the memory limit, in bytes, of the cgroup the
// process runs in (v2 memory.max, v1 memory.limit_in_bytes), the tightest
// of its own and its ancestors' limits; false when none is set or the
// files can't be read (not on Linux, no cgroup mounted).
func DetectCgroupMemoryLimit() (int64, bool) {
	return cgroupFS{root: "/"}.memoryLimit()
}

// detectCgroupMemoryLimitChecked distinguishes an unlimited hierarchy from
// one whose limit cannot be read. The latter must not be sized from host RAM.
func (fs cgroupFS) detectCgroupMemoryLimitChecked() (int64, error) {
	return fs.detectCgroupMemoryLimitCheckedForOS(runtime.GOOS)
}

func (fs cgroupFS) detectCgroupMemoryLimitCheckedForOS(goos string) (int64, error) {
	data, err := os.ReadFile(fs.path("proc/self/cgroup"))
	if os.IsNotExist(err) {
		if goos == "linux" {
			return 0, fmt.Errorf("read cgroup membership: %w", err)
		}
		return 0, nil // No cgroup hierarchy on non-Linux hosts.
	}
	if err != nil {
		return 0, fmt.Errorf("read cgroup membership: %w", err)
	}
	hasUnified, hasV1, validMembership := false, false, false
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.SplitN(line, ":", 3)
		if len(fields) != 3 || !strings.HasPrefix(fields[2], "/") {
			continue
		}
		validMembership = true
		hasUnified = hasUnified || (fields[0] == "0" && fields[1] == "")
		for _, controller := range strings.Split(fields[1], ",") {
			hasV1 = hasV1 || controller == "memory"
		}
	}
	if !validMembership {
		return 0, fmt.Errorf("invalid cgroup membership")
	}
	unified, v1 := fs.selfCgroups()
	mountInfo, mountInfoErr := os.ReadFile(fs.path("proc/self/mountinfo"))
	if mountInfoErr != nil && !os.IsNotExist(mountInfoErr) {
		return 0, fmt.Errorf("read cgroup mounts: %w", mountInfoErr)
	}
	mounts := fs.cgroupMounts()
	if len(mounts) == 0 {
		if mountInfoErr == nil {
			if strings.Contains(string(mountInfo), " - cgroup2 ") ||
				(strings.Contains(string(mountInfo), " - cgroup ") && strings.Contains(string(mountInfo), "memory")) {
				return 0, fmt.Errorf("cannot locate mounted cgroup memory hierarchy")
			}
			if hasUnified && !hasV1 && fs.memoryControllerDisabled() {
				return 0, nil // The kernel reports no memory controller.
			}
			if hasUnified || hasV1 {
				return 0, fmt.Errorf("cgroup memory hierarchy is not mounted or readable")
			}
			return 0, nil // No mounted memory hierarchy.
		}
		// Preserve the conventional mount-point fallback for older kernels.
		// Membership tells us which limit file must exist, so a missing file
		// cannot silently become an unlimited hierarchy.
		if hasUnified {
			limit, _, err := fs.tightestLimitChecked("sys/fs/cgroup", unified, "memory.max")
			if err != nil || limit > 0 {
				return limit, err
			}
		}
		if hasV1 {
			limit, _, err := fs.tightestLimitChecked("/sys/fs/cgroup/memory", path.Clean("/"+v1), "memory.limit_in_bytes")
			return limit, err
		}
		return 0, nil
	}
	var tightest int64
	matched := false
	memoryDisabled := hasUnified && !hasV1 && fs.memoryControllerDisabled()
	for _, mount := range mounts {
		if (mount.unified && !hasUnified) || (!mount.unified && !hasV1) {
			continue
		}
		cgroup := v1
		file := "memory.limit_in_bytes"
		if mount.unified {
			cgroup, file = unified, "memory.max"
		}
		relative, contains := mount.relative(cgroup)
		if !contains {
			continue
		}
		if mount.unified && memoryDisabled {
			// A unified hierarchy can be mounted even when the kernel has no
			// memory controller. A present limit file is still validated.
			if _, err := os.Stat(fs.path(path.Join(mount.point, relative, file))); os.IsNotExist(err) {
				continue
			}
		}
		if mount.unified && path.Clean(mount.root) == "/" && relative == "/" {
			// Linux does not expose memory.max on the v2 hierarchy root. A
			// missing file there means no cgroup limit, provided the root
			// controller file confirms that the mounted hierarchy is readable.
			// Non-root cgroups and unreadable or malformed limit files still
			// fail closed below.
			if _, err := os.Lstat(fs.path(path.Join(mount.point, relative, file))); os.IsNotExist(err) {
				if _, err := os.ReadFile(fs.path(path.Join(mount.point, "cgroup.controllers"))); err != nil {
					return 0, fmt.Errorf("read cgroup root controllers: %w", err)
				}
				matched = true
				continue
			}
		}
		matched = true
		limit, _, err := fs.tightestLimitChecked(mount.point, relative, file)
		if err != nil {
			return 0, err
		}
		if limit > 0 && (tightest == 0 || limit < tightest) {
			tightest = limit
		}
	}
	if !matched {
		if memoryDisabled {
			return 0, nil
		}
		return 0, fmt.Errorf("no mounted cgroup memory hierarchy contains this process")
	}
	return tightest, nil
}

func (fs cgroupFS) memoryControllerDisabled() bool {
	data, err := os.ReadFile(fs.path("proc/cgroups"))
	if err != nil {
		return false // Unknown must remain fail closed.
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 4 && fields[0] == "memory" {
			return fields[3] == "0"
		}
	}
	return false
}

func (fs cgroupFS) tightestLimitChecked(mount, cgroup, file string) (int64, bool, error) {
	var tightest int64
	found := false
	var readErr error
	walkCgroupAncestorDirs(cgroup, func(dir string) bool {
		name := fs.path(path.Join(mount, dir, file))
		data, err := os.ReadFile(name)
		if err != nil {
			readErr = fmt.Errorf("read cgroup memory limit %s: %w", name, err)
			return false
		}
		value := strings.TrimSpace(string(data))
		if value == "max" && file == "memory.max" {
			return true
		}
		limit, err := strconv.ParseInt(value, 10, 64)
		if err != nil || limit <= 0 {
			readErr = fmt.Errorf("invalid cgroup memory limit %s: %q", name, value)
			return false
		}
		if limit < cgroupUnlimited && (!found || limit < tightest) {
			tightest, found = limit, true
		}
		return true
	})
	if readErr != nil {
		return 0, false, readErr
	}
	if file == "memory.limit_in_bytes" {
		// v1 can hide a limiting ancestor above the mount; memory.stat
		// reports that effective hierarchy limit.
		name := fs.path(path.Join(mount, cgroup, "memory.stat"))
		data, err := os.ReadFile(name)
		if err != nil {
			return 0, false, fmt.Errorf("read cgroup hierarchy %s: %w", name, err)
		}
		hierarchical, err := parseHierarchicalLimit(data)
		if err != nil {
			return 0, false, fmt.Errorf("invalid cgroup hierarchy %s: %w", name, err)
		}
		if hierarchical > 0 && (!found || hierarchical < tightest) {
			tightest, found = hierarchical, true
		}
	}
	return tightest, found, nil
}

func parseHierarchicalLimit(data []byte) (int64, error) {
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || fields[0] != "hierarchical_memory_limit" {
			continue
		}
		if len(fields) != 2 {
			return 0, fmt.Errorf("malformed hierarchical_memory_limit %q", line)
		}
		limit, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || limit <= 0 {
			return 0, fmt.Errorf("malformed hierarchical_memory_limit %q", fields[1])
		}
		if limit >= cgroupUnlimited {
			return 0, nil
		}
		return limit, nil
	}
	return 0, fmt.Errorf("hierarchical_memory_limit missing")
}

func (fs cgroupFS) memoryLimit() (int64, bool) {
	unified, v1 := fs.selfCgroups()
	mounts := fs.cgroupMounts()
	if len(mounts) == 0 {
		// No mountinfo (an older kernel, a test layout): the conventional
		// mount points.
		if limit, ok := fs.tightestLimit("sys/fs/cgroup", unified, "memory.max"); ok {
			return limit, true
		}
		return fs.tightestLimit("/sys/fs/cgroup/memory", path.Clean("/"+v1), "memory.limit_in_bytes")
	}
	// Every mount that contains the process's cgroup, in whatever order
	// mountinfo lists them: the unified hierarchy (v2) and the memory
	// controller's (v1, possibly mounted with other controllers). A mount of
	// another part of the hierarchy holds another cgroup's limit.
	var tightest int64
	found := false
	for _, mount := range mounts {
		cgroup := v1
		if mount.unified {
			cgroup = unified
		}
		relative, contains := mount.relative(cgroup)
		if !contains {
			continue
		}
		var limit int64
		var ok bool
		if mount.unified {
			limit, ok = fs.tightestLimit(mount.point, relative, "memory.max")
		} else {
			limit, ok = fs.tightestLimit(mount.point, relative, "memory.limit_in_bytes")
		}
		if ok && (!found || limit < tightest) {
			tightest, found = limit, true
		}
	}
	return tightest, found
}

// cgroupMount is a cgroup hierarchy mounted in the process's mount
// namespace: root is the hierarchy path mounted, point where it is mounted.
type cgroupMount struct {
	root, point string
	unified     bool // cgroup v2
	memory      bool // cgroup v1 with the memory controller
}

// relative is cgroup's path below the mount's point, and whether the mount
// contains it: the process's cgroup path (from /proc/self/cgroup) with the
// mount's root removed. Both paths are relative to the process's cgroup
// namespace; a path outside it ("/../sibling") names no mounted cgroup,
// and a mount of another part of the hierarchy doesn't contain the
// process's.
func (mount cgroupMount) relative(cgroup string) (string, bool) {
	if outsideCgroupNamespace(cgroup) || outsideCgroupNamespace(mount.root) {
		return "", false
	}
	cgroup, root := path.Clean("/"+cgroup), path.Clean("/"+mount.root)
	switch {
	case root == "/":
		return cgroup, true
	case cgroup == root:
		return "/", true
	case strings.HasPrefix(cgroup, root+"/"):
		return cgroup[len(root):], true
	default:
		return "", false
	}
}

// outsideCgroupNamespace reports whether a cgroup path climbs above the
// namespace's root, as the kernel shows a cgroup outside it.
func outsideCgroupNamespace(cgroup string) bool {
	for _, element := range strings.Split(cgroup, "/") {
		if element == ".." {
			return true
		}
	}
	return false
}

// cgroupMounts reads the process's cgroup mounts from /proc/self/mountinfo
// ("id parent major:minor root mount-point options [optional...] - type
// source super-options"), nil when it can't be read.
func (fs cgroupFS) cgroupMounts() []cgroupMount {
	file, err := os.Open(fs.path("proc/self/mountinfo"))
	if err != nil {
		return nil
	}
	defer file.Close()
	var mounts []cgroupMount
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		separator := -1
		for index := 6; index < len(fields); index++ {
			if fields[index] == "-" {
				separator = index
				break
			}
		}
		if separator < 0 || separator+1 >= len(fields) || len(fields) < 5 {
			continue
		}
		mount := cgroupMount{root: unescapeMountPath(fields[3]), point: unescapeMountPath(fields[4])}
		switch fields[separator+1] {
		case "cgroup2":
			mount.unified = true
		case "cgroup":
			if separator+3 < len(fields) {
				for _, option := range strings.Split(fields[separator+3], ",") {
					if option == "memory" {
						mount.memory = true
					}
				}
			}
		}
		if mount.unified || mount.memory {
			mounts = append(mounts, mount)
		}
	}
	return mounts
}

// unescapeMountPath undoes mountinfo's octal escapes (\040 for a space,
// \011, \012, \134).
func unescapeMountPath(value string) string {
	if !strings.Contains(value, `\`) {
		return value
	}
	var out strings.Builder
	for index := 0; index < len(value); index++ {
		if value[index] == '\\' && index+3 < len(value) {
			if code, err := strconv.ParseUint(value[index+1:index+4], 8, 8); err == nil {
				out.WriteByte(byte(code))
				index += 3
				continue
			}
		}
		out.WriteByte(value[index])
	}
	return out.String()
}

// readHierarchicalLimit reads v1 memory.stat's hierarchical_memory_limit:
// the effective limit of the cgroup and every ancestor.
func readHierarchicalLimit(name string) (int64, bool) {
	file, err := os.Open(name)
	if err != nil {
		return 0, false
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 2 && fields[0] == "hierarchical_memory_limit" {
			limit, err := strconv.ParseInt(fields[1], 10, 64)
			if err != nil || limit <= 0 || limit >= cgroupUnlimited {
				return 0, false
			}
			return limit, true
		}
	}
	return 0, false
}

// selfCgroups is the process's cgroup paths from /proc/self/cgroup: the v2
// unified one ("0::/path") and the v1 memory controller's
// ("N:memory:/path", possibly with other controllers listed alongside).
// Each is "/" when absent, so the mount's root is still read.
func (fs cgroupFS) selfCgroups() (unified, v1 string) {
	unified, v1 = "/", "/"
	file, err := os.Open(fs.path("proc/self/cgroup"))
	if err != nil {
		return unified, v1
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		fields := strings.SplitN(scanner.Text(), ":", 3)
		if len(fields) != 3 {
			continue
		}
		if fields[0] == "0" && fields[1] == "" {
			unified = fields[2]
			continue
		}
		for _, controller := range strings.Split(fields[1], ",") {
			if controller == "memory" {
				v1 = fields[2]
			}
		}
	}
	return unified, v1
}

// tightestLimit is the lowest limit in file along cgroup's path and its
// ancestors under mount. Inside a container with its own cgroup namespace
// the path is "/" and the mount's root is the container's cgroup; without
// one, the path names the container's cgroup below the host's root, and
// parts of it that aren't mounted are skipped.
func (fs cgroupFS) tightestLimit(mount, cgroup, file string) (int64, bool) {
	var tightest int64
	found := false
	walkCgroupAncestorDirs(cgroup, func(dir string) bool {
		if limit, ok := readCgroupLimit(fs.path(path.Join(mount, dir, file))); ok && (!found || limit < tightest) {
			tightest, found = limit, true
		}
		return true
	})
	// A cgroup v1 container may hide ancestors above its mount. The effective
	// hierarchy limit reported in memory.stat covers those hidden ancestors.
	if file == "memory.limit_in_bytes" {
		if hierarchical, ok := readHierarchicalLimit(fs.path(path.Join(mount, cgroup, "memory.stat"))); ok && (!found || hierarchical < tightest) {
			tightest, found = hierarchical, true
		}
	}
	return tightest, found
}

func walkCgroupAncestorDirs(cgroup string, visit func(string) bool) {
	for dir := path.Clean("/" + cgroup); ; dir = path.Dir(dir) {
		if !visit(dir) || dir == "/" {
			return
		}
	}
}

// readCgroupLimit reads a memory limit file: a byte count, or "max" (v2)
// or a value of at least cgroupUnlimited (v1) for none.
func readCgroupLimit(name string) (int64, bool) {
	data, err := os.ReadFile(name)
	if err != nil {
		return 0, false
	}
	value := strings.TrimSpace(string(data))
	if value == "max" {
		return 0, false
	}
	limit, err := strconv.ParseInt(value, 10, 64)
	if err != nil || limit <= 0 || limit >= cgroupUnlimited {
		return 0, false
	}
	return limit, true
}

// RuntimeLimitResolution is how ResolveRuntimeLimit set the runtime limit.
type RuntimeLimitResolution struct {
	// CgroupLimit is the container's memory limit, 0 when none was found.
	CgroupLimit int64
	// PhysicalLimit is the detected host RAM, 0 when unavailable.
	PhysicalLimit int64
	// Ceiling is the tighter detected limit used for auto sizing and clamping.
	Ceiling int64

	// Derived is true when the limit was derived from Ceiling
	// (memory.runtime_limit unset or "auto").
	Derived bool

	// Clamped is true when the configured limit, Configured, was above
	// Ceiling and was lowered to the derived limit.
	Clamped    bool
	Configured int64
}

// ResolveRuntimeLimit settles RuntimeLimit against the tighter detected
// cgroup or physical-host limit, before ApplyRuntimeMemory applies it:
//   - unset or "auto": RuntimeLimitCgroupPercent of the tighter cgroup or
//     physical-host limit, or a GOMEMLIMIT from the environment; unlimited
//     only when neither limit can be detected;
//   - an explicit limit, or GOMEMLIMIT, above that ceiling is clamped
//     to the derived limit (the CLI warns for either detected ceiling);
//   - "0" stays unlimited.
func (c *MemoryConfig) ResolveRuntimeLimit() RuntimeLimitResolution {
	cgroup, _ := DetectCgroupMemoryLimit()
	return c.resolveRuntimeLimit(cgroup, detectPhysicalMemory(), environmentMemoryLimit())
}

// ResolveRuntimeLimitChecked is the fail-closed form for server startup. It
// returns an error when an active cgroup's memory limit is unreadable or
// malformed, rather than applying an unsafe physical-host fallback. Embedded
// callers that rely on automatic memory sizing should use this method.
func (c *MemoryConfig) ResolveRuntimeLimitChecked() (RuntimeLimitResolution, error) {
	return c.resolveRuntimeLimitChecked(cgroupFS{root: "/"}, detectPhysicalMemory(), environmentMemoryLimit())
}

func (c *MemoryConfig) resolveRuntimeLimitChecked(fs cgroupFS, physical, environment int64) (RuntimeLimitResolution, error) {
	cgroup, err := fs.detectCgroupMemoryLimitChecked()
	if err != nil {
		return RuntimeLimitResolution{}, err
	}
	return c.resolveRuntimeLimit(cgroup, physical, environment), nil
}

// environmentMemoryLimit is the Go runtime's limit when GOMEMLIMIT set it,
// -1 for explicit "off", and 0 otherwise.
func environmentMemoryLimit() int64 {
	raw := strings.TrimSpace(os.Getenv("GOMEMLIMIT"))
	if strings.EqualFold(raw, "off") {
		return -1
	}
	if raw == "" {
		return 0
	}
	if limit := debug.SetMemoryLimit(-1); limit > 0 && limit < cgroupUnlimited {
		return limit
	}
	return 0
}

func (c *MemoryConfig) resolveRuntimeLimit(cgroup, physical, environment int64) RuntimeLimitResolution {
	ceiling := cgroup
	if physical > 0 && (ceiling <= 0 || physical < ceiling) {
		ceiling = physical
	}
	resolution := RuntimeLimitResolution{CgroupLimit: cgroup, PhysicalLimit: physical, Ceiling: ceiling}
	raw := strings.TrimSpace(c.RuntimeLimitStr)
	// An explicit "auto" remains auto on a second resolution after the first
	// call populated RuntimeLimit. An empty raw setting with a positive
	// programmatic RuntimeLimit remains explicit.
	auto := strings.EqualFold(raw, RuntimeLimitAuto) || (raw == "" && c.RuntimeLimit <= 0)
	if auto && raw == "" {
		c.RuntimeLimitStr = RuntimeLimitAuto
	}
	// On an uncapped host, honor an explicit Go runtime "off" rather than
	// silently replacing it with the new physical auto target. A cgroup still
	// gets its existing protective auto target, as before this fallback.
	if auto && environment < 0 && cgroup <= 0 {
		c.RuntimeLimit = 0
		return resolution
	}
	configured := c.RuntimeLimit
	if auto {
		configured = environment
	}
	if ceiling <= 0 {
		if auto {
			c.RuntimeLimit = configured
		}
		return resolution
	}
	derived := ceiling / 100 * RuntimeLimitCgroupPercent
	switch {
	case configured > ceiling:
		resolution.Clamped = true
		resolution.Configured = configured
		c.RuntimeLimit = derived
	case configured > 0:
		c.RuntimeLimit = configured
	case auto:
		resolution.Derived = true
		c.RuntimeLimit = derived
	}
	return resolution
}
