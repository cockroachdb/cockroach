// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package rttanalysis

import "testing"

// BenchmarkIndexRecommendation benchmarks the KV round-trips taken to generate
// index recommendations, which needs the fully qualified name of each table
// that receives a recommendation. EXPLAIN generates recommendations on every
// execution, so it is used to trigger generation.
//
// This benchmark can be run with the command:
//
//	./dev test pkg/bench/rttanalysis -f TestBenchmarkExpectation/IndexRecommendation
func BenchmarkIndexRecommendation(b *testing.B) {
	reg.Run(b)
}

func init() {
	reg.Register("IndexRecommendation", []RoundTripBenchTestCase{
		{
			Name: "explain with index recommendation",
			SetupEx: []string{
				`CREATE TABLE t (k INT PRIMARY KEY, v INT)`,
				`SELECT * FROM t`,
			},
			Stmt: `EXPLAIN SELECT * FROM t WHERE v = 1`,
		},
		{
			// A schema whose functions have user-defined types in their signatures
			// must be hydrated when it is fetched, which looks up each of those
			// types.
			Name: "explain with index recommendation in schema with udf",
			SetupEx: []string{
				`CREATE SCHEMA sc`,
				`CREATE TYPE sc.typ AS ENUM ('a', 'b')`,
				`CREATE FUNCTION sc.f(x sc.typ) RETURNS INT LANGUAGE SQL AS $$ SELECT 1 $$`,
				`CREATE TABLE sc.t (k INT PRIMARY KEY, v INT)`,
				`SELECT * FROM sc.t`,
				`SELECT sc.f('a')`,
			},
			Stmt: `EXPLAIN SELECT * FROM sc.t WHERE v = 1`,
		},
	})
}
