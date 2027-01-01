package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// fakeCgroupFS is a root holding the given files (slash paths relative to
// "/", e.g. "proc/self/cgroup").
func fakeCgroupFS(t *testing.T, files map[string]string) cgroupFS {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	}
	return cgroupFS{root: root}
}

func TestDetectCgroupMemoryLimit(t *testing.T) {
	const gib = int64(1) << 30
	type files = map[string]string
	for _, test := range []struct {
		name  string
		files files
		limit int64
		found bool
	}{
		// v2 inside a cgroup namespace: the mount's root is the container's.
		{"v2 with a cgroup namespace", files{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "6442450944\n", "sys/fs/cgroup/memory.high": "max\n"}, 6 * gib, true},
		{"v2 without a limit", files{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "max\n"}, 0, false},
		// v2 without a namespace: the path names the container's cgroup, and
		// the tightest of it and its ancestors applies.
		{"v2 parent's limit below the container's", files{"proc/self/cgroup": "0::/system.slice/docker-abc.scope\n", "sys/fs/cgroup/system.slice/docker-abc.scope/memory.max": "4294967296\n", "sys/fs/cgroup/system.slice/memory.max": "2147483648\n"}, 2 * gib, true},
		{"v2 container's limit below its parent's", files{"proc/self/cgroup": "0::/kubepods/pod1/c1\n", "sys/fs/cgroup/kubepods/pod1/c1/memory.max": "1073741824\n", "sys/fs/cgroup/kubepods/pod1/memory.max": "3221225472\n", "sys/fs/cgroup/kubepods/memory.max": "max\n"}, gib, true},
		// v1: the memory controller's hierarchy, "unlimited" a huge value.
		{"v1 with the container's cgroup mounted at the root", files{"proc/self/cgroup": "12:memory:/docker/abc\n11:cpu,cpuacct:/docker/abc\n0::/\n", "sys/fs/cgroup/memory/memory.limit_in_bytes": "1073741824\n"}, gib, true},
		{"v1 memory listed with other controllers", files{"proc/self/cgroup": "4:cpuacct,memory:/app\n", "sys/fs/cgroup/memory/app/memory.limit_in_bytes": "536870912\n", "sys/fs/cgroup/memory/memory.limit_in_bytes": "9223372036854771712\n"}, gib / 2, true},
		{"v1 unlimited", files{"proc/self/cgroup": "12:memory:/\n", "sys/fs/cgroup/memory/memory.limit_in_bytes": "9223372036854771712\n"}, 0, false},
		{"no cgroup files", nil, 0, false},
		{"unreadable value", files{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "lots\n"}, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			limit, found := fakeCgroupFS(t, test.files).memoryLimit()
			require.Equal(t, test.found, found)
			require.Equal(t, test.limit, limit)
		})
	}
}

func TestCheckedCgroupMemoryLimitRejectsUnmeasurableActiveHierarchy(t *testing.T) {
	const gib = int64(1) << 30
	for _, tc := range []struct {
		name    string
		files   map[string]string
		want    int64
		wantErr bool
	}{
		{"malformed membership", map[string]string{"proc/self/cgroup": "invalid\n"}, 0, true},
		{"no memory controller", map[string]string{
			"proc/self/cgroup": "2:cpu:/\n", "proc/self/mountinfo": "22 1 8:1 / / rw,relatime - ext4 /dev/sda1 rw\n",
		}, 0, false},
		{"active v2 memory hierarchy not mounted", map[string]string{
			"proc/self/cgroup": "0::/\n", "proc/self/mountinfo": "22 1 8:1 / / rw,relatime - ext4 /dev/sda1 rw\n",
		}, 0, true},
		{"v2 kernel without memory controller", map[string]string{
			"proc/self/cgroup": "0::/\n", "proc/self/mountinfo": "22 1 8:1 / / rw,relatime - ext4 /dev/sda1 rw\n", "proc/cgroups": "#subsys_name hierarchy num_cgroups enabled\nmemory 0 1 0\n",
		}, 0, false},
		{"v2 mount without memory controller", map[string]string{
			"proc/self/cgroup": "0::/\n", "proc/self/mountinfo": "30 25 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n", "proc/cgroups": "#subsys_name hierarchy num_cgroups enabled\nmemory 0 1 0\n",
		}, 0, false},
		{"active v1 memory hierarchy not mounted", map[string]string{
			"proc/self/cgroup": "9:memory:/\n", "proc/self/mountinfo": "22 1 8:1 / / rw,relatime - ext4 /dev/sda1 rw\n",
		}, 0, true},
		{"v2 finite", map[string]string{
			"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "17179869184\n",
		}, 16 * gib, false},
		{"v2 unlimited", map[string]string{
			"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "max\n",
		}, 0, false},
		{"v2 missing limit", map[string]string{
			"proc/self/cgroup": "0::/\n",
		}, 0, true},
		{"v2 malformed limit", map[string]string{
			"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "invalid\n",
		}, 0, true},
		{"v2 unreadable limit", map[string]string{
			"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "ignored\n",
		}, 0, true},
		{"v1 finite", map[string]string{
			"proc/self/cgroup": "9:memory:/\n", "sys/fs/cgroup/memory/memory.limit_in_bytes": "17179869184\n", "sys/fs/cgroup/memory/memory.stat": "hierarchical_memory_limit 17179869184\n",
		}, 16 * gib, false},
		{"v1 unlimited", map[string]string{
			"proc/self/cgroup": "9:memory:/\n", "sys/fs/cgroup/memory/memory.limit_in_bytes": "9223372036854771712\n", "sys/fs/cgroup/memory/memory.stat": "hierarchical_memory_limit 9223372036854771712\n",
		}, 0, false},
		{"v1 malformed limit", map[string]string{
			"proc/self/cgroup": "9:memory:/\n", "sys/fs/cgroup/memory/memory.limit_in_bytes": "invalid\n", "sys/fs/cgroup/memory/memory.stat": "hierarchical_memory_limit 17179869184\n",
		}, 0, true},
		{"v1 unreadable hierarchy", map[string]string{
			"proc/self/cgroup": "9:memory:/\n", "sys/fs/cgroup/memory/memory.limit_in_bytes": "17179869184\n",
		}, 0, true},
		{"v1 malformed hierarchy", map[string]string{
			"proc/self/cgroup": "9:memory:/\n", "sys/fs/cgroup/memory/memory.limit_in_bytes": "17179869184\n", "sys/fs/cgroup/memory/memory.stat": "hierarchical_memory_limit invalid\n",
		}, 0, true},
		{"v2 mounted ancestor missing", map[string]string{
			"proc/self/cgroup": "0::/tenant/app\n", "proc/self/mountinfo": "30 25 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n", "sys/fs/cgroup/tenant/app/memory.max": "17179869184\n",
		}, 0, true},
		{"v2 hierarchy root has no memory.max", map[string]string{
			"proc/self/cgroup": "0::/\n", "proc/self/mountinfo": "30 25 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n", "sys/fs/cgroup/cgroup.controllers": "cpu io memory\n",
		}, 0, false},
		{"v2 nested service under hierarchy root", map[string]string{
			"proc/self/cgroup": "0::/system.slice/nornicdb.service\n", "proc/self/mountinfo": "30 25 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
			"sys/fs/cgroup/cgroup.controllers": "cpu io memory", "sys/fs/cgroup/system.slice/memory.max": "8589934592",
			"sys/fs/cgroup/system.slice/nornicdb.service/memory.max": "max",
		}, 8 * gib, false},
		{"v2 delegated mount root must expose its limit", map[string]string{
			"proc/self/cgroup": "0::/tenant/app\n", "proc/self/mountinfo": "30 25 0:26 /tenant /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
			"sys/fs/cgroup/cgroup.controllers": "memory", "sys/fs/cgroup/app/memory.max": "max",
		}, 0, true},
		{"v2 hierarchy root with malformed memory.max", map[string]string{
			"proc/self/cgroup": "0::/\n", "proc/self/mountinfo": "30 25 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n", "sys/fs/cgroup/cgroup.controllers": "cpu io memory\n", "sys/fs/cgroup/memory.max": "invalid\n",
		}, 0, true},
		{"v2 purported hierarchy root is not readable", map[string]string{
			"proc/self/cgroup": "0::/\n", "proc/self/mountinfo": "30 25 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
		}, 0, true},
		{"v2 mounted child without memory.max remains an error", map[string]string{
			"proc/self/cgroup": "0::/tenant/app\n", "proc/self/mountinfo": "30 25 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n", "sys/fs/cgroup/tenant/memory.max": "17179869184\n",
		}, 0, true},
		{"v2 mount outside membership", map[string]string{
			"proc/self/cgroup": "0::/tenant/app\n", "proc/self/mountinfo": "30 25 0:26 /other /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n", "sys/fs/cgroup/memory.max": "max\n",
		}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := fakeCgroupFS(t, tc.files)
			if tc.name == "v2 unreadable limit" {
				// A directory at the expected file path fails even when tests
				// execute as root (chmod-based probes do not).
				name := fs.path("sys/fs/cgroup/memory.max")
				require.NoError(t, os.Remove(name))
				require.NoError(t, os.Mkdir(name, 0o755))
			}
			got, err := fs.detectCgroupMemoryLimitChecked()
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestCheckedCgroupMemoryLimitMissingLinuxMembershipFailsClosed(t *testing.T) {
	fs := fakeCgroupFS(t, nil)
	_, err := fs.detectCgroupMemoryLimitCheckedForOS("linux")
	require.ErrorContains(t, err, "read cgroup membership")
	limit, err := fs.detectCgroupMemoryLimitCheckedForOS("darwin")
	require.NoError(t, err)
	require.Zero(t, limit)
}

func TestResolveRuntimeLimitCheckedDoesNotApplyHostFallbackAfterCgroupError(t *testing.T) {
	fs := fakeCgroupFS(t, map[string]string{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.max": "invalid\n"})
	c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
	_, err := c.resolveRuntimeLimitChecked(fs, 32<<30, 0)
	require.ErrorContains(t, err, "invalid cgroup memory limit")
	require.Zero(t, c.RuntimeLimit)
}

func TestResolveRuntimeLimitCheckedUsesPhysicalCeilingAtCgroupRoot(t *testing.T) {
	const physical = int64(16) << 30
	fs := fakeCgroupFS(t, map[string]string{
		"proc/self/cgroup":                 "0::/\n",
		"proc/self/mountinfo":              "30 25 0:26 / /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
		"sys/fs/cgroup/cgroup.controllers": "cpu io memory\n",
	})
	for _, tc := range []struct {
		name       string
		memory     MemoryConfig
		wantClamp  bool
		wantDerive bool
		configured int64
	}{
		{name: "automatic", memory: MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}, wantDerive: true},
		{name: "explicit above physical", memory: MemoryConfig{RuntimeLimitStr: "21474836480", RuntimeLimit: 20 << 30}, wantClamp: true, configured: 20 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.memory.resolveRuntimeLimitChecked(fs, physical, 0)
			require.NoError(t, err)
			require.Equal(t, RuntimeLimitResolution{PhysicalLimit: physical, Ceiling: physical, Derived: tc.wantDerive, Clamped: tc.wantClamp, Configured: tc.configured}, got)
			require.Equal(t, physical/100*RuntimeLimitCgroupPercent, tc.memory.RuntimeLimit)
		})
	}
}

func TestCgroupMemoryHeadroomPairsAncestorUsageWithItsLimit(t *testing.T) {
	fs := fakeCgroupFS(t, map[string]string{
		"proc/self/cgroup":                          "0::/parent/child\n",
		"sys/fs/cgroup/parent/memory.max":           "1000\n",
		"sys/fs/cgroup/parent/memory.current":       "950\n",
		"sys/fs/cgroup/parent/child/memory.max":     "max\n",
		"sys/fs/cgroup/parent/child/memory.current": "100\n",
	})
	usage, ok := fs.memoryUsage()
	require.True(t, ok)
	require.Equal(t, int64(100), usage)
	available, ok := fs.memoryHeadroom()
	require.True(t, ok)
	require.Equal(t, int64(50), available)
}

func TestCgroupFileCacheIsTheProcessesOwn(t *testing.T) {
	require.EqualValues(t, 70, fakeCgroupFS(t, map[string]string{
		"proc/self/cgroup":                       "0::/parent/child\n",
		"sys/fs/cgroup/parent/memory.stat":       "active_file 900\ninactive_file 900\n",
		"sys/fs/cgroup/parent/child/memory.stat": "anon 5\nfile 100\nshmem 30\ninactive_file 50\nactive_file 20\n",
	}).fileCache(), "without what is held in shared memory")
	require.EqualValues(t, 70, fakeCgroupFS(t, map[string]string{
		"proc/self/cgroup": "12:memory:/docker/child\n",
		"sys/fs/cgroup/memory/docker/child/memory.stat": "active_file 1\ninactive_file 1\ntotal_active_file 20\ntotal_inactive_file 50\n",
	}).fileCache())
	require.Zero(t, fakeCgroupFS(t, map[string]string{"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.stat": "active_file many\n"}).fileCache())
	require.Zero(t, fakeCgroupFS(t, map[string]string{"proc/self/cgroup": "0::/\n"}).fileCache())
}

func TestCgroupMemoryHeadroomRejectsHiddenV1AncestorUsage(t *testing.T) {
	fs := fakeCgroupFS(t, map[string]string{
		"proc/self/cgroup": "12:memory:/docker/child\n",
		"sys/fs/cgroup/memory/docker/child/memory.limit_in_bytes": "2000\n",
		"sys/fs/cgroup/memory/docker/child/memory.usage_in_bytes": "100\n",
		"sys/fs/cgroup/memory/docker/child/memory.stat":           "hierarchical_memory_limit 1000\n",
	})
	_, ok := fs.memoryHeadroom()
	require.False(t, ok, "hidden ancestor usage cannot be inferred from leaf usage")
}

func TestResolveRuntimeLimit(t *testing.T) {
	const gib = int64(1) << 30
	cgroup := 6 * gib
	derived := cgroup / 100 * RuntimeLimitCgroupPercent

	t.Run("auto derives the limit from the cgroup", func(t *testing.T) {
		c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
		resolution := c.resolveRuntimeLimit(cgroup, 0, 0)
		require.Equal(t, RuntimeLimitResolution{CgroupLimit: cgroup, Ceiling: cgroup, Derived: true}, resolution)
		require.Equal(t, derived, c.RuntimeLimit)
		require.Less(t, c.RuntimeLimit, cgroup)
	})
	t.Run("unset is auto", func(t *testing.T) {
		c := &MemoryConfig{}
		require.True(t, c.resolveRuntimeLimit(cgroup, 0, 0).Derived)
		require.Equal(t, derived, c.RuntimeLimit)
	})
	t.Run("an explicit limit above the cgroup is clamped", func(t *testing.T) {
		c := &MemoryConfig{RuntimeLimitStr: "7168", RuntimeLimit: 7 * gib}
		resolution := c.resolveRuntimeLimit(cgroup, 0, 0)
		require.Equal(t, RuntimeLimitResolution{CgroupLimit: cgroup, Ceiling: cgroup, Clamped: true, Configured: 7 * gib}, resolution)
		require.Equal(t, derived, c.RuntimeLimit)
	})
	t.Run("an explicit limit within the cgroup stands", func(t *testing.T) {
		c := &MemoryConfig{RuntimeLimitStr: "4096", RuntimeLimit: 4 * gib}
		require.Equal(t, RuntimeLimitResolution{CgroupLimit: cgroup, Ceiling: cgroup}, c.resolveRuntimeLimit(cgroup, 0, 0))
		require.Equal(t, 4*gib, c.RuntimeLimit)
	})
	t.Run("0 stays unlimited", func(t *testing.T) {
		c := &MemoryConfig{RuntimeLimitStr: "0"}
		require.Equal(t, RuntimeLimitResolution{CgroupLimit: cgroup, Ceiling: cgroup}, c.resolveRuntimeLimit(cgroup, 0, 0))
		require.Zero(t, c.RuntimeLimit)
	})
	t.Run("no cgroup limit leaves auto unlimited", func(t *testing.T) {
		c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
		require.Equal(t, RuntimeLimitResolution{}, c.resolveRuntimeLimit(0, 0, 0))
		require.Zero(t, c.RuntimeLimit)
	})
	t.Run("GOMEMLIMIT within the cgroup stands", func(t *testing.T) {
		c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
		require.Equal(t, RuntimeLimitResolution{CgroupLimit: cgroup, Ceiling: cgroup}, c.resolveRuntimeLimit(cgroup, 0, 3*gib))
		require.Equal(t, 3*gib, c.RuntimeLimit)
	})
	t.Run("GOMEMLIMIT above the cgroup is clamped", func(t *testing.T) {
		c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
		resolution := c.resolveRuntimeLimit(cgroup, 0, 8*gib)
		require.True(t, resolution.Clamped)
		require.Equal(t, 8*gib, resolution.Configured)
		require.Equal(t, derived, c.RuntimeLimit)
	})
	t.Run("an explicit limit wins over GOMEMLIMIT", func(t *testing.T) {
		c := &MemoryConfig{RuntimeLimitStr: "2048", RuntimeLimit: 2 * gib}
		c.resolveRuntimeLimit(cgroup, 0, 8*gib)
		require.Equal(t, 2*gib, c.RuntimeLimit)
	})
	t.Run("bare host auto derives a bounded limit and resolves twice", func(t *testing.T) {
		physical := 16 * gib
		c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
		want := physical / 100 * RuntimeLimitCgroupPercent
		for range 2 {
			resolution := c.resolveRuntimeLimit(0, physical, 0)
			require.Equal(t, RuntimeLimitResolution{PhysicalLimit: physical, Ceiling: physical, Derived: true}, resolution)
			require.Equal(t, want, c.RuntimeLimit)
		}
	})
	t.Run("empty default resolves twice but programmatic bytes stay explicit", func(t *testing.T) {
		physical := 16 * gib
		c := &MemoryConfig{}
		require.True(t, c.resolveRuntimeLimit(0, physical, 0).Derived)
		require.True(t, c.resolveRuntimeLimit(0, physical, 0).Derived)
		require.Equal(t, RuntimeLimitAuto, c.RuntimeLimitStr)
		c = &MemoryConfig{RuntimeLimit: 3 * gib}
		require.False(t, c.resolveRuntimeLimit(0, physical, 0).Derived)
		require.Equal(t, 3*gib, c.RuntimeLimit)
	})
	t.Run("tighter cgroup wins over physical", func(t *testing.T) {
		physical := 16 * gib
		c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
		resolution := c.resolveRuntimeLimit(cgroup, physical, 0)
		require.Equal(t, cgroup, resolution.Ceiling)
		require.Equal(t, cgroup/100*RuntimeLimitCgroupPercent, c.RuntimeLimit)
	})
	t.Run("16 GiB cgroup and bare host select the same bounded target", func(t *testing.T) {
		const ceiling = 16 * gib
		const want = ceiling / 100 * 60
		for _, tc := range []struct {
			name     string
			cgroup   int64
			physical int64
		}{
			{name: "finite cgroup", cgroup: ceiling, physical: 32 * gib},
			{name: "bare host", physical: ceiling},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
				for range 2 {
					resolution := c.resolveRuntimeLimit(tc.cgroup, tc.physical, 0)
					require.True(t, resolution.Derived)
					require.Equal(t, ceiling, resolution.Ceiling)
					require.Equal(t, want, c.RuntimeLimit)
				}
			})
		}
	})
	t.Run("bare host respects explicit zero and bytes", func(t *testing.T) {
		physical := 16 * gib
		c := &MemoryConfig{RuntimeLimitStr: "0"}
		require.False(t, c.resolveRuntimeLimit(0, physical, 0).Derived)
		require.Zero(t, c.RuntimeLimit)
		c = &MemoryConfig{RuntimeLimitStr: "6442450944", RuntimeLimit: 6 * gib}
		require.False(t, c.resolveRuntimeLimit(0, physical, 0).Derived)
		require.Equal(t, 6*gib, c.RuntimeLimit)
	})
	t.Run("bare host respects GOMEMLIMIT and clamps above physical", func(t *testing.T) {
		physical := 16 * gib
		c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
		require.False(t, c.resolveRuntimeLimit(0, physical, 8*gib).Derived)
		require.Equal(t, 8*gib, c.RuntimeLimit)
		resolution := c.resolveRuntimeLimit(0, physical, 20*gib)
		require.True(t, resolution.Clamped)
		require.Equal(t, 20*gib, resolution.Configured)
		require.Equal(t, physical/100*RuntimeLimitCgroupPercent, c.RuntimeLimit)
	})
	t.Run("unavailable cgroup and host preserve existing unlimited auto", func(t *testing.T) {
		c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
		require.Equal(t, RuntimeLimitResolution{}, c.resolveRuntimeLimit(0, 0, 0))
		require.Zero(t, c.RuntimeLimit)
	})
	t.Run("GOMEMLIMIT off remains explicit on bare host but cgroup keeps old protection", func(t *testing.T) {
		t.Setenv("GOMEMLIMIT", "off")
		require.Equal(t, int64(-1), environmentMemoryLimit())
		physical := 16 * gib
		c := &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
		require.False(t, c.resolveRuntimeLimit(0, physical, -1).Derived)
		require.Zero(t, c.RuntimeLimit)
		c = &MemoryConfig{RuntimeLimitStr: RuntimeLimitAuto}
		require.True(t, c.resolveRuntimeLimit(cgroup, physical, -1).Derived)
		require.Equal(t, cgroup/100*RuntimeLimitCgroupPercent, c.RuntimeLimit)
	})
}

func TestParseRuntimeLimit(t *testing.T) {
	for _, raw := range []string{"auto", "AUTO", " Auto "} {
		limit, err := ParseRuntimeLimit(raw)
		require.NoError(t, err, raw)
		require.Zero(t, limit, raw)
	}
	limit, err := ParseRuntimeLimit("500")
	require.NoError(t, err)
	require.Equal(t, int64(500)<<20, limit)
	_, err = ParseRuntimeLimit("lots")
	require.Error(t, err)
}

func TestRuntimeLimitDefaultsToAuto(t *testing.T) {
	require.Equal(t, "auto", LoadDefaults().Memory.RuntimeLimitStr)

	t.Setenv("NORNICDB_MEMORY_LIMIT", "auto")
	config := LoadDefaults()
	require.NoError(t, applyEnvVars(config))
	require.Equal(t, "auto", config.Memory.RuntimeLimitStr)
	require.Zero(t, config.Memory.RuntimeLimit)
}

// TestDetectCgroupMemoryLimitFromMountinfo: the hierarchies are found where
// mountinfo says they are mounted, the process's path is read relative to
// each mount's root, and v1's inherited hierarchical limit counts.
func TestDetectCgroupMemoryLimitFromMountinfo(t *testing.T) {
	const gib = int64(1) << 30
	type files = map[string]string
	for _, test := range []struct {
		name  string
		files files
		limit int64
		found bool
	}{
		// The review's layout: hierarchy root /tenant mounted at
		// /sys/fs/cgroup; the process is in /tenant/app, whose limit is
		// sys/fs/cgroup/app/memory.max.
		{"v2 partially mounted hierarchy", files{
			"proc/self/cgroup":             "0::/tenant/app\n",
			"proc/self/mountinfo":          "30 25 0:26 /tenant /sys/fs/cgroup rw,nosuid,nodev,noexec,relatime shared:4 - cgroup2 cgroup2 rw,nsdelegate\n",
			"sys/fs/cgroup/app/memory.max": "6442450944\n",
			"sys/fs/cgroup/memory.max":     "max\n",
		}, 6 * gib, true},
		{"v2 mounted elsewhere, with an escaped space", files{
			"proc/self/cgroup":         "0::/c1\n",
			"proc/self/mountinfo":      "30 25 0:26 / /run/cg\\040two rw,relatime - cgroup2 cgroup2 rw\n",
			"run/cg two/c1/memory.max": "2147483648\n",
		}, 2 * gib, true},
		// v1 memory controller co-mounted with cpu at a combined mount point.
		{"v1 combined controllers mount", files{
			"proc/self/cgroup":    "5:cpu,memory:/docker/abc\n4:pids:/docker/abc\n",
			"proc/self/mountinfo": "35 25 0:31 / /sys/fs/cgroup/cpu,memory rw,nosuid - cgroup cgroup rw,cpu,memory\n36 25 0:32 / /sys/fs/cgroup/pids rw - cgroup cgroup rw,pids\n",
			"sys/fs/cgroup/cpu,memory/docker/abc/memory.limit_in_bytes": "5368709120\n",
		}, 5 * gib, true},
		// v1 with only the container's subtree mounted: its own file says
		// unlimited, its parent's limit shows only in memory.stat.
		{"v1 inherited hierarchical limit", files{
			"proc/self/cgroup":                           "9:memory:/docker/abc\n",
			"proc/self/mountinfo":                        "40 25 0:35 /docker/abc /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n",
			"sys/fs/cgroup/memory/memory.limit_in_bytes": "9223372036854771712\n",
			"sys/fs/cgroup/memory/memory.stat":           "cache 0\nrss 0\nhierarchical_memory_limit 6442450944\nhierarchical_memsw_limit 9223372036854771712\n",
		}, 6 * gib, true},
		{"v1 hierarchical limit unlimited too", files{
			"proc/self/cgroup":                           "9:memory:/\n",
			"proc/self/mountinfo":                        "40 25 0:35 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n",
			"sys/fs/cgroup/memory/memory.limit_in_bytes": "9223372036854771712\n",
			"sys/fs/cgroup/memory/memory.stat":           "hierarchical_memory_limit 9223372036854771712\n",
		}, 0, false},
		{"mountinfo without cgroup mounts", files{
			"proc/self/cgroup":    "0::/\n",
			"proc/self/mountinfo": "22 1 8:1 / / rw,relatime - ext4 /dev/sda1 rw\n",
		}, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			limit, found := fakeCgroupFS(t, test.files).memoryLimit()
			require.Equal(t, test.found, found)
			require.Equal(t, test.limit, limit)
		})
	}
	require.Equal(t, "a b\tc", unescapeMountPath(`a\040b\011c`))
	require.Equal(t, `no\escape`, unescapeMountPath(`no\escape`))
}

// A mount exposing another part of the hierarchy doesn't hold the process's
// limit, wherever mountinfo lists it: detection reads the mounts that
// contain the process's cgroup and takes the tightest limit among them.
func TestCgroupMemoryMountSelection(t *testing.T) {
	const gib = int64(1) << 30
	type files = map[string]string
	v2Other := "31 25 0:26 /other /run/other-cg rw,relatime - cgroup2 cgroup2 rw\n"
	v2Root := "30 25 0:26 / /sys/fs/cgroup rw,relatime - cgroup2 cgroup2 rw\n"
	v1Other := "41 25 0:35 /other /run/other-mem rw - cgroup cgroup rw,memory\n"
	v1Root := "40 25 0:35 / /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n"
	for _, test := range []struct {
		name  string
		files files
		limit int64
		found bool
	}{
		{"v2 unrelated subtree listed first", files{
			"proc/self/cgroup":                    "0::/tenant/app\n",
			"proc/self/mountinfo":                 v2Other + v2Root,
			"run/other-cg/memory.max":             "8589934592\n",
			"sys/fs/cgroup/tenant/app/memory.max": "1073741824\n",
		}, 1 * gib, true},
		{"v2 unrelated subtree listed last", files{
			"proc/self/cgroup":                    "0::/tenant/app\n",
			"proc/self/mountinfo":                 v2Root + v2Other,
			"run/other-cg/memory.max":             "8589934592\n",
			"sys/fs/cgroup/tenant/app/memory.max": "1073741824\n",
		}, 1 * gib, true},
		{"v1 unrelated subtree listed first", files{
			"proc/self/cgroup":                                      "9:memory:/tenant/app\n",
			"proc/self/mountinfo":                                   v1Other + v1Root,
			"run/other-mem/memory.limit_in_bytes":                   "8589934592\n",
			"sys/fs/cgroup/memory/tenant/app/memory.limit_in_bytes": "1073741824\n",
		}, 1 * gib, true},
		{"v1 unrelated subtree listed last", files{
			"proc/self/cgroup":                                      "9:memory:/tenant/app\n",
			"proc/self/mountinfo":                                   v1Root + v1Other,
			"run/other-mem/memory.limit_in_bytes":                   "8589934592\n",
			"sys/fs/cgroup/memory/tenant/app/memory.limit_in_bytes": "1073741824\n",
		}, 1 * gib, true},
		{"only an unrelated subtree mounted", files{
			"proc/self/cgroup":        "0::/tenant/app\n",
			"proc/self/mountinfo":     v2Other,
			"run/other-cg/memory.max": "8589934592\n",
		}, 0, false},
		// Outside the process's cgroup namespace: its path can't be mapped
		// onto a mount, and the namespace root's limit isn't its own.
		{"v2 cgroup outside the namespace", files{
			"proc/self/cgroup":                 "0::/../sibling\n",
			"proc/self/mountinfo":              v2Root,
			"sys/fs/cgroup/memory.max":         "8589934592\n",
			"sys/fs/cgroup/sibling/memory.max": "1073741824\n",
		}, 0, false},
		{"v2 unlimited leaf below a finite parent", files{
			"proc/self/cgroup":                          "0::/kubepods/pod1/c1\n",
			"proc/self/mountinfo":                       v2Root,
			"sys/fs/cgroup/kubepods/pod1/c1/memory.max": "max\n",
			"sys/fs/cgroup/kubepods/pod1/memory.max":    "3221225472\n",
		}, 3 * gib, true},
		{"v1 limit without memory.stat", files{
			"proc/self/cgroup":    "9:memory:/docker/abc\n",
			"proc/self/mountinfo": v1Root,
			"sys/fs/cgroup/memory/docker/abc/memory.limit_in_bytes": "2147483648\n",
		}, 2 * gib, true},
		{"v1 limit with a malformed memory.stat", files{
			"proc/self/cgroup":    "9:memory:/docker/abc\n",
			"proc/self/mountinfo": v1Root,
			"sys/fs/cgroup/memory/docker/abc/memory.limit_in_bytes": "2147483648\n",
			"sys/fs/cgroup/memory/docker/abc/memory.stat":           "hierarchical_memory_limit lots\n",
		}, 2 * gib, true},
		{"v1 hierarchical limit without a leaf limit file", files{
			"proc/self/cgroup":                            "9:memory:/docker/abc\n",
			"proc/self/mountinfo":                         v1Root,
			"sys/fs/cgroup/memory/docker/abc/memory.stat": "hierarchical_memory_limit 4294967296\n",
		}, 4 * gib, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			limit, found := fakeCgroupFS(t, test.files).memoryLimit()
			require.Equal(t, test.found, found)
			require.Equal(t, test.limit, limit)
		})
	}
	for _, test := range []struct {
		name  string
		files files
		usage int64
		found bool
	}{
		{"v2 usage ignores unrelated mount", files{
			"proc/self/cgroup": "0::/tenant/app\n", "proc/self/mountinfo": v2Other + v2Root,
			"run/other-cg/memory.current": "9999\n", "sys/fs/cgroup/tenant/app/memory.current": "2048\n",
		}, 2048, true},
		{"v1 usage follows memory controller", files{
			"proc/self/cgroup": "9:memory:/docker/abc\n", "proc/self/mountinfo": v1Root,
			"sys/fs/cgroup/memory/docker/abc/memory.usage_in_bytes": "4096\n",
		}, 4096, true},
		{"zero usage is unavailable", files{
			"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.current": "0\n",
		}, 0, false},
		{"malformed usage is unavailable", files{
			"proc/self/cgroup": "0::/\n", "sys/fs/cgroup/memory.current": "unknown\n",
		}, 0, false},
		{"no cgroup usage files", nil, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			usage, found := fakeCgroupFS(t, test.files).memoryUsage()
			require.Equal(t, test.found, found)
			require.Equal(t, test.usage, usage)
		})
	}
}
