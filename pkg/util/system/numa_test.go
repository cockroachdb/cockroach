// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package system

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestParseLinuxList(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    []int
		wantErr bool
	}{
		{name: "empty", input: "", want: nil},
		{name: "whitespace", input: "  \n\t ", want: nil},
		{name: "single", input: "0", want: []int{0}},
		{name: "simple_range", input: "0-3", want: []int{0, 1, 2, 3}},
		{name: "mixed_and_interleaved", input: "0-2,8,10-11\n", want: []int{0, 1, 2, 8, 10, 11}},
		{name: "dedup_and_sort", input: "4-5,1,2-4", want: []int{1, 2, 3, 4, 5}},
		{name: "above_64_cores", input: "64-66,128", want: []int{64, 65, 66, 128}},
		{name: "reversed_range", input: "5-2", wantErr: true},
		{name: "negative", input: "-1", wantErr: true},
		{name: "non_numeric", input: "0-abc", wantErr: true},
		{name: "empty_element", input: "0,,2", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseLinuxList(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got %v", tc.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.input, err)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("parseLinuxList(%q) = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestGetNUMATopologyFromRoot(t *testing.T) {
	t.Run("missing_sysfs_not_applicable", func(t *testing.T) {
		root := t.TempDir()
		_, ok, err := getNUMATopologyFromRoot(root)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ok {
			t.Fatalf("expected ok=false when sysfs node/online is missing")
		}
	})

	t.Run("single_numa_node", func(t *testing.T) {
		root := t.TempDir()
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/online"), "0\n")
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/node0/cpulist"), "0-7\n")
		writeTestFile(t, filepath.Join(root, "proc/self/status"),
			"Name:\tcockroach\nCpus_allowed_list:\t0-7\nMems_allowed_list:\t0\n")

		topo, ok, err := getNUMATopologyFromRoot(root)
		if err != nil || !ok {
			t.Fatalf("got ok=%v err=%v, want ok=true err=nil", ok, err)
		}
		if topo.SpansMultipleNodes() {
			t.Fatalf("expected SpansMultipleNodes=false, got true (active=%v)", topo.ActiveNodeIDs)
		}
		if !slices.Equal(topo.ActiveNodeIDs, []int{0}) {
			t.Fatalf("ActiveNodeIDs = %v, want [0]", topo.ActiveNodeIDs)
		}
		wantStr := "1 node (node0: cpus 0-7); process allowed CPUs: 0-7 (active NUMA nodes: 0)"
		if got := topo.String(); got != wantStr {
			t.Fatalf("String() = %q, want %q", got, wantStr)
		}
	})

	t.Run("multi_numa_spanning_multiple_nodes", func(t *testing.T) {
		root := t.TempDir()
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/online"), "0-1\n")
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/node0/cpulist"), "0-7\n")
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/node1/cpulist"), "8-15\n")
		writeTestFile(t, filepath.Join(root, "proc/self/status"),
			"Cpus_allowed_list:\t0-15\nMems_allowed_list:\t0-1\n")

		topo, ok, err := getNUMATopologyFromRoot(root)
		if err != nil || !ok {
			t.Fatalf("got ok=%v err=%v, want ok=true err=nil", ok, err)
		}
		if !topo.SpansMultipleNodes() {
			t.Fatalf("expected SpansMultipleNodes=true")
		}
		if !slices.Equal(topo.ActiveNodeIDs, []int{0, 1}) {
			t.Fatalf("ActiveNodeIDs = %v, want [0 1]", topo.ActiveNodeIDs)
		}
		wantStr := "2 nodes (node0: cpus 0-7, node1: cpus 8-15); process allowed CPUs: 0-15 (active NUMA nodes: 0, 1)"
		if got := topo.String(); got != wantStr {
			t.Fatalf("String() = %q, want %q", got, wantStr)
		}
	})

	t.Run("multi_numa_pinned_to_single_node", func(t *testing.T) {
		root := t.TempDir()
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/online"), "0-1\n")
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/node0/cpulist"), "0-7,16-23\n")
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/node1/cpulist"), "8-15,24-31\n")
		writeTestFile(t, filepath.Join(root, "proc/self/status"),
			"Cpus_allowed_list:\t8-15,24-31\nMems_allowed_list:\t1\n")

		topo, ok, err := getNUMATopologyFromRoot(root)
		if err != nil || !ok {
			t.Fatalf("got ok=%v err=%v, want ok=true err=nil", ok, err)
		}
		if topo.SpansMultipleNodes() {
			t.Fatalf("expected SpansMultipleNodes=false when pinned to node 1, active=%v", topo.ActiveNodeIDs)
		}
		if !slices.Equal(topo.ActiveNodeIDs, []int{1}) {
			t.Fatalf("ActiveNodeIDs = %v, want [1]", topo.ActiveNodeIDs)
		}
	})

	t.Run("non_contiguous_nodes_and_missing_proc_status", func(t *testing.T) {
		root := t.TempDir()
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/online"), "0,2\n")
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/node0/cpulist"), "0-63\n")
		writeTestFile(t, filepath.Join(root, "sys/devices/system/node/node2/cpulist"), "64-127\n")

		topo, ok, err := getNUMATopologyFromRoot(root)
		if err != nil || !ok {
			t.Fatalf("got ok=%v err=%v, want ok=true err=nil", ok, err)
		}
		if !topo.SpansMultipleNodes() {
			t.Fatalf("expected SpansMultipleNodes=true when proc/self/status is unavailable")
		}
		if !slices.Equal(topo.ActiveNodeIDs, []int{0, 2}) {
			t.Fatalf("ActiveNodeIDs = %v, want [0 2]", topo.ActiveNodeIDs)
		}
	})
}
