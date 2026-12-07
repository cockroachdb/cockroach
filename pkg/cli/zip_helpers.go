// Copyright 2021 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package cli

import (
	"archive/zip"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/cockroach/pkg/roachpb"
	"github.com/cockroachdb/cockroach/pkg/util/syncutil"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/redact"
)

// zipper is the interface to the zip file stored on disk.
type zipper struct {
	// zipper implements Mutex because it's not possible for multiple
	// goroutines to write concurrently to a zip.Writer.
	syncutil.Mutex

	f *os.File
	z *zip.Writer
	manifest *zipCollectionManifest
}


// zipManifestEntry describes an observed operation, rather than an exhaustive
// inventory of all artifacts potentially available on the server.
type zipManifestEntry struct {
	Path string `json:"path,omitempty"`
	Kind string `json:"kind"`
	Outcome string `json:"outcome"`
}

const zipManifestEntryLimit = 4096
const zipManifestPath = "debug/collection-manifest.json"

type zipManifestReport struct {
	Version int `json:"version"`
	Status string `json:"status"`
	Redacted bool `json:"redacted"`
	TenantsPlanned int `json:"tenants_planned"`
	TenantsCompleted int `json:"tenants_completed"`
	Collected int `json:"collected"`
	Failed int `json:"failed"`
	ExcludedChecks int `json:"excluded_checks"`
	OmittedEntries int `json:"omitted_entries"`
	Entries []zipManifestEntry `json:"entries"`
}

// zipCollectionManifest serializes observations from concurrent collectors.
// It stores bounded detail, but aggregate counters include omitted entries.
type zipCollectionManifest struct {
	mu syncutil.Mutex
	report zipManifestReport
}

func newZipCollectionManifest(redacted bool, tenants int) *zipCollectionManifest {
	return &zipCollectionManifest{report: zipManifestReport{
		Version: 1, Redacted: redacted, TenantsPlanned: tenants,
		Entries: make([]zipManifestEntry, 0),
	}}
}

func (m *zipCollectionManifest) record(name, kind, outcome string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	switch outcome {
	case "collected":
		m.report.Collected++
	case "failed":
		m.report.Failed++
	case "excluded":
		m.report.ExcludedChecks++
	}
	if len(m.report.Entries) >= zipManifestEntryLimit {
		m.report.OmittedEntries++
		return
	}
	// Never include names of excluded artifacts or paths in redacted mode.
	if m.report.Redacted || outcome == "excluded" {
		name = ""
	}
	// Bound path memory as well as entry count; do not emit a misleading prefix.
	if len(name) > 1024 {
		name = ""
	}
	m.report.Entries = append(m.report.Entries, zipManifestEntry{
		Path: name, Kind: kind, Outcome: outcome,
	})
}

func (m *zipCollectionManifest) recordResult(name, kind string, err error) {
	outcome := "collected"
	if err != nil {
		outcome = "failed"
	}
	m.record(name, kind, outcome)
}

func (m *zipCollectionManifest) tenantCompleted() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.report.TenantsCompleted++
}

func (m *zipCollectionManifest) snapshot(aborted bool) zipManifestReport {
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.report
	r.Entries = append(make([]zipManifestEntry, 0, len(r.Entries)), r.Entries...)
	switch {
	case aborted || r.TenantsCompleted != r.TenantsPlanned:
		r.Status = "aborted"
	case r.Failed > 0:
		r.Status = "completed_with_recorded_errors"
	default:
		r.Status = "completed_no_recorded_errors"
	}
	return r
}

func (z *zipper) writeCollectionManifest(aborted bool) error {
	if z.manifest == nil {
		return nil
	}
	r := z.manifest.snapshot(aborted)
	z.Lock()
	defer z.Unlock()
	w, err := z.createLocked(zipManifestPath, time.Time{})
	if err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(r)
}

func newZipper(f *os.File) *zipper {
	return &zipper{
		f: f,
		z: zip.NewWriter(f),
	}
}

func (z *zipper) close() error {
	z.Lock()
	defer z.Unlock()

	err1 := z.z.Close()
	err2 := z.f.Close()
	return errors.CombineErrors(err1, err2)
}

// createLocked opens a new entry in the zip file. The caller is
// responsible for locking the zipper beforehand.
// Unsafe for concurrent use otherwise.
func (z *zipper) createLocked(name string, mtime time.Time) (io.Writer, error) {
	z.AssertHeld()
	if mtime.IsZero() {
		mtime = timeutil.Now()
	}
	return z.z.CreateHeader(&zip.FileHeader{
		Name:     name,
		Method:   zip.Deflate,
		Modified: mtime,
	})
}

// createRaw creates an entry and writes its contents as a byte slice.
// Safe for concurrent use.
func (z *zipper) createRaw(s *zipReporter, name string, b []byte) (retErr error) {
	defer func() { z.manifest.recordResult(name, "raw", retErr) }()
	z.Lock()
	defer z.Unlock()

	s.progress("writing binary output: %s", name)
	w, err := z.createLocked(name, time.Time{})
	if err != nil {
		return s.fail(err)
	}
	_, err = w.Write(b)
	return s.result(err)
}

// createJSON creates an entry and writes its contents from a struct payload, converted to JSON.
// Safe for concurrent use.
func (z *zipper) createJSON(s *zipReporter, name string, m interface{}) (err error) {
	defer func() { z.manifest.recordResult(name, "json", err) }()
	if !strings.HasSuffix(name, ".json") {
		return s.fail(errors.Errorf("%s does not have .json suffix", name))
	}
	s.progress("writing JSON output: %s", name)

	z.Lock()
	defer z.Unlock()
	// Stream directly to file to avoid buffering large amounts of JSON in memory.
	w, err := z.createLocked(name, time.Time{})
	if err != nil {
		return s.fail(err)
	}
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(m); err != nil {
		return s.fail(err)
	}
	s.done()
	return nil
}

// createError reports an error payload.
// Safe for concurrent use.
func (z *zipper) createError(s *zipReporter, name string, e error) error {
	z.manifest.record(name, "collection_error", "failed")
	z.Lock()
	defer z.Unlock()

	s.shout("last request failed: %v", e)
	out := name + ".err.txt"
	s.progress("creating error output: %s", out)
	w, err := z.createLocked(out, time.Time{})
	if err != nil {
		return s.fail(err)
	}
	fmt.Fprintf(w, "%+v\n", e)
	s.done()
	return nil
}

// createJSONOrError calls either createError() or createJSON()
// depending on whether the error argument is nil.
// Safe for concurrent use.
func (z *zipper) createJSONOrError(s *zipReporter, name string, m interface{}, e error) error {
	if e != nil {
		return z.createError(s, name, e)
	}
	return z.createJSON(s, name, m)
}

// createJSONOrError calls either createError() or createRaw()
// depending on whether the error argument is nil.
// Safe for concurrent use.
func (z *zipper) createRawOrError(s *zipReporter, name string, b []byte, e error) error {
	if filepath.Ext(name) == "" {
		return errors.Errorf("%s has no extension", name)
	}
	if e != nil {
		return z.createError(s, name, e)
	}
	return z.createRaw(s, name, b)
}

// nodeSelection is used to define a subset of the nodes on the command line.
type nodeSelection struct {
	manifest *zipCollectionManifest
	inclusive     rangeSelection
	exclusive     rangeSelection
	includedCache map[int]struct{}
	excludedCache map[int]struct{}
}

func (n *nodeSelection) isIncluded(nodeID roachpb.NodeID) bool {
	// Avoid recomputing the maps on every call.
	if n.includedCache == nil {
		n.includedCache = n.inclusive.items()
	}
	if n.excludedCache == nil {
		n.excludedCache = n.exclusive.items()
	}

	// If the included cache is empty, then we're assuming the node is included.
	isIncluded := true
	if len(n.includedCache) > 0 {
		_, isIncluded = n.includedCache[int(nodeID)]
	}
	// Then filter out excluded IDs.
	if _, excluded := n.excludedCache[int(nodeID)]; excluded {
		isIncluded = false
	}
	if !isIncluded {
		n.manifest.record("", "node_filter", "excluded")
	}
	return isIncluded
}

// rangeSelection enables the selection of multiple ranges of
// consecutive integers. Used in combination with the node selection
// to enable selecting ranges of node IDs.
type rangeSelection struct {
	input  string
	ranges []vrange
}

type vrange struct {
	a, b int
}

func (r *rangeSelection) String() string { return r.input }

func (r *rangeSelection) Type() string {
	return "a-b,c,d-e,..."
}

func (r *rangeSelection) Set(v string) error {
	r.input = v
	for _, rs := range strings.Split(v, ",") {
		var thisRange vrange
		if strings.Contains(rs, "-") {
			ab := strings.SplitN(rs, "-", 2)
			a, err := strconv.Atoi(ab[0])
			if err != nil {
				return err
			}
			b, err := strconv.Atoi(ab[1])
			if err != nil {
				return err
			}
			if b < a {
				return errors.New("invalid range")
			}
			thisRange = vrange{a, b}
		} else {
			a, err := strconv.Atoi(rs)
			if err != nil {
				return err
			}
			thisRange = vrange{a, a}
		}
		r.ranges = append(r.ranges, thisRange)
	}
	return nil
}

// items returns the values selected by the range selection.
func (r *rangeSelection) items() map[int]struct{} {
	s := map[int]struct{}{}
	for _, vr := range r.ranges {
		for i := vr.a; i <= vr.b; i++ {
			s[i] = struct{}{}
		}
	}
	return s
}

// fileSelection is used to define a subset of the files on the command line.
type fileSelection struct {
	manifest *zipCollectionManifest
	includePatterns []string
	excludePatterns []string
	startTimestamp  timestampValue
	endTimestamp    timestampValue
}

// validate checks that all specified patterns are valid.
func (fs *fileSelection) validate() error {
	for _, p := range append(fs.includePatterns, fs.excludePatterns...) {
		if _, err := filepath.Match(p, ""); err != nil {
			return err
		}
	}
	return nil
}

// retrievalPatterns returns the list of glob patterns to send to the
// server, when listing which files are remotely available. We perform
// this filtering server-side so that the inclusion pattern can be
// used to reduce the amount of data retrieved in the "get file list"
// response.
//
// Only base-name patterns (those without '/') are sent to the server,
// since the server does not know about the zip directory layout.
// Path-based patterns are applied client-side only.
func (fs *fileSelection) retrievalPatterns() []string {
	if len(fs.includePatterns) == 0 {
		// No include pattern defined: retrieve all files.
		return []string{"*"}
	}
	var basePatterns []string
	for _, p := range fs.includePatterns {
		if !strings.Contains(p, "/") {
			basePatterns = append(basePatterns, p)
		}
	}
	if len(basePatterns) == 0 {
		// All include patterns are path-based; we must retrieve all
		// files and filter client-side.
		return []string{"*"}
	}
	return basePatterns
}

// isIncluded determines whether the given file is included in the
// selection. The zipPath is the full path of the file within the zip
// archive (e.g. "debug/nodes/1/details.json"), or just the base file
// name when the full path is not available (e.g. "cpu.pprof").
// Patterns containing '/' are matched against zipPath; patterns
// without '/' are matched against filepath.Base(zipPath).
func (fs *fileSelection) isIncluded(zipPath string, ctime, mtime time.Time) bool {
	if !fs.shouldIncludeFile(zipPath) {
		return false
	}
	// Then its mtime must not be before the selected "from" time.
	if mtime.Before(time.Time(fs.startTimestamp)) {
		fs.manifest.record("", "time_filter", "excluded")
		return false
	}
	// And the selected "until" time must not be before the ctime.
	// Note: the inverted call is because `Before` uses strict
	// inequality.
	if (*time.Time)(&fs.endTimestamp).Before(ctime) {
		fs.manifest.record("", "time_filter", "excluded")
		return false
	}
	return true
}

// matchPattern matches a single pattern against a zip path. If the
// pattern contains '/', it is matched against the full zipPath.
// Otherwise it is matched against filepath.Base(zipPath).
func matchPattern(pattern, zipPath string) bool {
	if strings.Contains(pattern, "/") {
		matched, _ := filepath.Match(pattern, zipPath)
		return matched
	}
	matched, _ := filepath.Match(pattern, filepath.Base(zipPath))
	return matched
}

// shouldIncludeFile determines whether the given file is included in
// the selection based on include & exclude patterns. The zipPath is
// the full path of the file within the zip archive (e.g.
// "debug/nodes/1/details.json"), or just the base file name when the
// full path is not available (e.g. "cpu.pprof"). Patterns containing
// '/' are matched against zipPath; patterns without '/' are matched
// against filepath.Base(zipPath).
func (fs *fileSelection) shouldIncludeFile(zipPath string) (selected bool) {
	defer func() {
		if !selected {
			fs.manifest.record("", "file_filter", "excluded")
		}
	}()
	// To be included, a file must match at least one include pattern.
	// Use includePatterns directly rather than retrievalPatterns(),
	// which is intended only for server-side pre-filtering.
	included := false
	patterns := fs.includePatterns
	if len(patterns) == 0 {
		// No include patterns: include everything by default.
		patterns = []string{"*"}
	}
	for _, p := range patterns {
		if matchPattern(p, zipPath) {
			included = true
			break
		}
	}
	if !included {
		return false
	}
	// Then it must not match any of the exclusion patterns.
	for _, p := range fs.excludePatterns {
		if matchPattern(p, zipPath) {
			included = false
			break
		}
	}
	return included
}

// to prevent interleaved output.
var zipReportingMu syncutil.Mutex

// zipReporter is a helper struct that is responsible for printing
// progress messages for the zip command.
type zipReporter struct {
	// prefix is the string printed at the start of new lines.
	prefix redact.RedactableString

	// flowing when set indicates the reporter should attempt to print
	// progress about a single item of work on the same line of output.
	flowing bool

	// newline is true when flowing is true and a newline has just been
	// printed, so that the next output can avoid emitting an extraneous
	// newline.
	newline bool

	// inItem helps asserting that the API is used in the right order:
	// withPrefix(), start(), info() are only valid while inItem is false,
	// whereas progress(), done() and fail() are only valid while inItem is true.
	inItem bool

	// The file name extension for SQL table contents
	// retrieved via RunQueryAndFormatResults().
	sqlOutputFilenameExtension string
}

func (zc *zipContext) newZipReporter(prefix redact.RedactableString) *zipReporter {
	return &zipReporter{
		flowing: zc.concurrency == 1,
		prefix:  "[" + prefix + "]",
		newline: true,
		inItem:  false,
	}
}

// withPrefix creates a reported which adds the provided formatted
// message as additional prefix at the start of new lines.
func (z *zipReporter) withPrefix(prefix redact.RedactableString) *zipReporter {
	zipReportingMu.Lock()
	defer zipReportingMu.Unlock()

	if z.inItem {
		panic(errors.AssertionFailedf("can't use withPrefix() under start()"))
	}

	z.completeprevLocked()
	return &zipReporter{
		prefix:  z.prefix + " [" + prefix + "]",
		flowing: z.flowing,
		newline: z.newline,
	}
}

// start begins a new unit of work. The returning reporter is
// specific to that unit of work. The caller can call .progress()
// zero or more times, and complete with .done() / .fail() /
// .result().
func (z *zipReporter) start(description redact.RedactableString) *zipReporter {
	zipReportingMu.Lock()
	defer zipReportingMu.Unlock()

	if z.inItem {
		panic(errors.AssertionFailedf("can't use start() under start()"))
	}

	z.completeprevLocked()
	msg := z.prefix + " " + description
	nz := &zipReporter{
		prefix:  msg,
		flowing: z.flowing,
		inItem:  true,
	}
	fmt.Print(msg.StripMarkers() + "...")
	nz.flowLocked()
	return nz
}

// flowLocked is used internally by the reporter when progress on a
// unit of work can be followed with additional output.
//
// zipReportingMu is held.
func (z *zipReporter) flowLocked() {
	if !z.flowing {
		// Prevent multi-line output.
		fmt.Println()
	} else {
		z.newline = false
	}
}

// resumeLocked is used internally by the reporter when progress
// on a unit of work is resuming.
//
// zipReportingMu is held.
func (z *zipReporter) resumeLocked() {
	zipReportingMu.AssertHeld()
	if !z.flowing || z.newline {
		fmt.Print(z.prefix.StripMarkers() + ":")
	}
	if z.flowing {
		z.newline = false
	}
}

// completeprevLocked is used internally by the reporter when a
// message that needs to stand out on its own is about to be printed,
// to complete any ongoing output and start a new line.
//
// zipReportingMu is held.
func (z *zipReporter) completeprevLocked() {
	zipReportingMu.AssertHeld()
	if z.flowing && !z.newline {
		fmt.Println()
		z.newline = true
	}
}

// endlLocked is used internally by the reported when
// completing a message that needs to stand out on its own.
//
// zipReportingMu is held.
func (z *zipReporter) endlLocked() {
	zipReportingMu.AssertHeld()
	fmt.Println()
	if z.flowing {
		z.newline = true
	}
}

// info prints a message through the reporter that
// needs to stand on its own.
func (z *zipReporter) info(format string, args ...interface{}) {
	zipReportingMu.Lock()
	defer zipReportingMu.Unlock()

	z.completeprevLocked()
	fmt.Print(z.prefix.StripMarkers())
	fmt.Print(" ")
	fmt.Printf(format, args...)
	z.endlLocked()
}

// progress reports a step towards the current unit of work.
// Only valid for reporters generated via start(), before
// done/fail/result have been called.
func (z *zipReporter) progress(format string, args ...interface{}) {
	zipReportingMu.Lock()
	defer zipReportingMu.Unlock()

	if !z.inItem {
		panic(errors.AssertionFailedf("can't use progress() without start()"))
	}

	z.resumeLocked()
	fmt.Print(" ")
	fmt.Printf(format, args...)
	fmt.Print("...")
	z.flowLocked()
}

// shout is a variant of info which prints a colon after the
// prefix. This is intended for use after start().
func (z *zipReporter) shout(format string, args ...interface{}) {
	zipReportingMu.Lock()
	defer zipReportingMu.Unlock()

	z.completeprevLocked()
	fmt.Print(z.prefix.StripMarkers() + ": ")
	fmt.Printf(format, args...)
	z.endlLocked()
}

// done completes a unit of work started with start().
func (z *zipReporter) done() {
	zipReportingMu.Lock()
	defer zipReportingMu.Unlock()

	if !z.inItem {
		panic(errors.AssertionFailedf("can't use done() without start()"))
	}
	z.resumeLocked()
	fmt.Print(" done")
	z.endlLocked()
	z.inItem = false
}

// done completes a unit of work started with start().
func (z *zipReporter) fail(err error) error {
	zipReportingMu.Lock()
	defer zipReportingMu.Unlock()

	if !z.inItem {
		panic(errors.AssertionFailedf("can't use fail() without start()"))
	}

	z.resumeLocked()
	fmt.Print(" error:", err)
	z.endlLocked()
	z.inItem = false
	return err
}

// done completes a unit of work started with start().
func (z *zipReporter) result(err error) error {
	if err == nil {
		z.done()
		return nil
	}
	return z.fail(err)
}

// timestampValue is a wrapper around time.Time which supports the
// pflag.Value interface and can be initialized from a command line flag.
// It recognizes the following input formats:
//
//	YYYY-MM-DD
//	YYYY-MM-DD HH:MM
//	YYYY-MM-DD HH:MM:SS
type timestampValue time.Time

// Type implements the pflag.Value interface.
func (t *timestampValue) Type() string {
	return "YYYY-MM-DD [HH:MM[:SS]]"
}

func (t *timestampValue) String() string {
	return (*time.Time)(t).Format("2006-01-02 15:04:05")
}

// Set implements the pflag.Value interface.
func (t *timestampValue) Set(v string) error {
	v = strings.TrimSpace(v)
	var tm time.Time
	var err error
	if len(v) <= len("YYYY-MM-DD") {
		tm, err = time.ParseInLocation("2006-01-02", v, time.UTC)
	} else if len(v) <= len("YYYY-MM-DD HH:MM") {
		tm, err = time.ParseInLocation("2006-01-02 15:04", v, time.UTC)
	} else {
		tm, err = time.ParseInLocation("2006-01-02 15:04:05", v, time.UTC)
	}
	if err != nil {
		return err
	}
	*t = timestampValue(tm)
	return nil
}
