// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package system

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// NUMANode describes a single online NUMA node and the logical CPUs belonging
// to it.
type NUMANode struct {
	// ID is the numeric Linux NUMA node identifier (e.g. 0 for node0).
	ID int
	// CPUList is the raw Linux cpulist string (e.g. "0-7,16-23").
	CPUList string
	// CPUs contains the sorted, deduplicated logical CPU IDs on this node.
	CPUs []int
}

// NUMATopology describes the host's NUMA layout and which NUMA nodes the
// current process is allowed to execute on.
type NUMATopology struct {
	// Nodes holds all online NUMA nodes discovered on the machine, sorted by ID.
	Nodes []NUMANode
	// AllowedCPUList is the process's Cpus_allowed_list from /proc/self/status.
	AllowedCPUList string
	// AllowedMemList is the process's Mems_allowed_list from /proc/self/status.
	AllowedMemList string
	// ActiveNodeIDs lists the sorted NUMA node IDs whose CPUs intersect the
	// process's allowed CPUs. When Cpus_allowed_list is unavailable, this falls
	// back to all online nodes with CPUs.
	ActiveNodeIDs []int
}

// SpansMultipleNodes reports whether the current process is allowed to run
// across more than one NUMA node.
func (t NUMATopology) SpansMultipleNodes() bool {
	return len(t.ActiveNodeIDs) > 1
}

// String formats a concise, human-readable summary of the NUMA topology
// suitable for startup logs.
//
// Example output:
//
//	2 nodes (node0: cpus 0-7, node1: cpus 8-15); process allowed CPUs: 0-15 (active NUMA nodes: 0, 1)
func (t NUMATopology) String() string {
	var b strings.Builder
	if len(t.Nodes) == 1 {
		b.WriteString("1 node (")
	} else {
		fmt.Fprintf(&b, "%d nodes (", len(t.Nodes))
	}
	for i, n := range t.Nodes {
		if i > 0 {
			b.WriteString(", ")
		}
		cpus := n.CPUList
		if cpus == "" {
			cpus = "none"
		}
		fmt.Fprintf(&b, "node%d: cpus %s", n.ID, cpus)
	}
	b.WriteString(")")

	if t.AllowedCPUList != "" {
		fmt.Fprintf(&b, "; process allowed CPUs: %s", t.AllowedCPUList)
	}
	if len(t.ActiveNodeIDs) > 0 {
		b.WriteString(" (active NUMA nodes: ")
		for i, id := range t.ActiveNodeIDs {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(strconv.Itoa(id))
		}
		b.WriteString(")")
	}
	return b.String()
}

// parseLinuxList parses a Linux kernel list format string (such as "0-3,8-11"
// or "0,2") into a sorted, deduplicated slice of non-negative integers.
// An empty or whitespace-only string returns an empty slice and nil error.
func parseLinuxList(s string) ([]int, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return nil, nil
	}

	seen := make(map[int]struct{})
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, fmt.Errorf("empty entry in list %q", s)
		}
		if startStr, endStr, hasDash := strings.Cut(part, "-"); hasDash {
			start, err := strconv.Atoi(strings.TrimSpace(startStr))
			if err != nil || start < 0 {
				return nil, fmt.Errorf("invalid range start in %q", part)
			}
			end, err := strconv.Atoi(strings.TrimSpace(endStr))
			if err != nil || end < start {
				return nil, fmt.Errorf("invalid range end in %q", part)
			}
			for id := start; id <= end; id++ {
				seen[id] = struct{}{}
			}
		} else {
			id, err := strconv.Atoi(part)
			if err != nil || id < 0 {
				return nil, fmt.Errorf("invalid id %q in list %q", part, s)
			}
			seen[id] = struct{}{}
		}
	}

	res := make([]int, 0, len(seen))
	for id := range seen {
		res = append(res, id)
	}
	slices.Sort(res)
	return res, nil
}

// parseProcSelfStatus extracts Cpus_allowed_list and Mems_allowed_list from
// the contents of /proc/self/status.
func parseProcSelfStatus(content string) (cpusAllowedList, memsAllowedList string) {
	scanner := bufio.NewScanner(strings.NewReader(content))
	for scanner.Scan() {
		line := scanner.Text()
		if val, ok := strings.CutPrefix(line, "Cpus_allowed_list:"); ok {
			cpusAllowedList = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "Mems_allowed_list:"); ok {
			memsAllowedList = strings.TrimSpace(val)
		}
	}
	return cpusAllowedList, memsAllowedList
}

// getNUMATopologyFromRoot reads Linux NUMA topology from sysfs and process CPU
// affinity from procfs rooted at root ("/" in production, or a temporary
// directory in unit tests).
//
// Returns (topo, true, nil) when NUMA topology is present, (zero, false, nil)
// when sysfs NUMA files do not exist (not applicable), or an error if the
// files exist but cannot be parsed.
func getNUMATopologyFromRoot(root string) (NUMATopology, bool, error) {
	onlinePath := filepath.Join(root, "sys", "devices", "system", "node", "online")
	onlineBytes, err := os.ReadFile(onlinePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return NUMATopology{}, false, nil
		}
		return NUMATopology{}, false, err
	}

	nodeIDs, err := parseLinuxList(string(onlineBytes))
	if err != nil {
		return NUMATopology{}, false, fmt.Errorf("parsing %s: %w", onlinePath, err)
	}
	if len(nodeIDs) == 0 {
		return NUMATopology{}, false, nil
	}

	nodes := make([]NUMANode, 0, len(nodeIDs))
	for _, id := range nodeIDs {
		cpulistPath := filepath.Join(
			root, "sys", "devices", "system", "node", fmt.Sprintf("node%d", id), "cpulist",
		)
		rawBytes, err := os.ReadFile(cpulistPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				// Memory-only or hot-unplugged node without cpulist.
				nodes = append(nodes, NUMANode{ID: id})
				continue
			}
			return NUMATopology{}, false, err
		}
		rawStr := strings.TrimSpace(string(rawBytes))
		cpus, err := parseLinuxList(rawStr)
		if err != nil {
			return NUMATopology{}, false, fmt.Errorf("parsing %s: %w", cpulistPath, err)
		}
		nodes = append(nodes, NUMANode{
			ID:      id,
			CPUList: rawStr,
			CPUs:    cpus,
		})
	}

	topo := NUMATopology{Nodes: nodes}

	// Best-effort read of /proc/self/status for process CPU/memory affinity.
	statusPath := filepath.Join(root, "proc", "self", "status")
	if statusBytes, err := os.ReadFile(statusPath); err == nil {
		topo.AllowedCPUList, topo.AllowedMemList = parseProcSelfStatus(string(statusBytes))
	}

	var allowedCPUSet map[int]struct{}
	if topo.AllowedCPUList != "" {
		allowedCPUs, err := parseLinuxList(topo.AllowedCPUList)
		if err != nil {
			return NUMATopology{}, false, fmt.Errorf("parsing Cpus_allowed_list: %w", err)
		}
		allowedCPUSet = make(map[int]struct{}, len(allowedCPUs))
		for _, cpu := range allowedCPUs {
			allowedCPUSet[cpu] = struct{}{}
		}
	}

	for _, n := range topo.Nodes {
		if len(n.CPUs) == 0 {
			continue
		}
		if allowedCPUSet == nil {
			topo.ActiveNodeIDs = append(topo.ActiveNodeIDs, n.ID)
			continue
		}
		for _, cpu := range n.CPUs {
			if _, ok := allowedCPUSet[cpu]; ok {
				topo.ActiveNodeIDs = append(topo.ActiveNodeIDs, n.ID)
				break
			}
		}
	}

	return topo, true, nil
}
