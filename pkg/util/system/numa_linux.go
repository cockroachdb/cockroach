// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

//go:build linux

package system

// GetNUMATopology introspects the host's Linux NUMA topology and the current
// process's CPU affinity. It returns ok=false when NUMA topology information is
// unavailable on the host.
func GetNUMATopology() (topo NUMATopology, ok bool, err error) {
	return getNUMATopologyFromRoot("/")
}
