// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

//go:build !linux

package system

// GetNUMATopology is a no-op on non-Linux platforms, returning ok=false.
func GetNUMATopology() (topo NUMATopology, ok bool, err error) {
	return NUMATopology{}, false, nil
}
