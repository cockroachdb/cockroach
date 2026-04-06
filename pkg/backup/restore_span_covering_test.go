// Copyright 2022 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package backup

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach/pkg/backup/backupinfo"
	"github.com/cockroachdb/cockroach/pkg/backup/backuppb"
	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/cloud"
	"github.com/cockroachdb/cockroach/pkg/cloud/cloudpb"
	"github.com/cockroachdb/cockroach/pkg/cloud/nodelocal"
	"github.com/cockroachdb/cockroach/pkg/jobs/jobspb"
	"github.com/cockroachdb/cockroach/pkg/keys"
	"github.com/cockroachdb/cockroach/pkg/roachpb"
	"github.com/cockroachdb/cockroach/pkg/security/username"
	"github.com/cockroachdb/cockroach/pkg/settings/cluster"
	"github.com/cockroachdb/cockroach/pkg/sql"
	"github.com/cockroachdb/cockroach/pkg/sql/execinfrapb"
	"github.com/cockroachdb/cockroach/pkg/testutils/serverutils"
	"github.com/cockroachdb/cockroach/pkg/util/ctxgroup"
	"github.com/cockroachdb/cockroach/pkg/util/encoding"
	"github.com/cockroachdb/cockroach/pkg/util/hlc"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/cockroach/pkg/util/randutil"
	spanUtils "github.com/cockroachdb/cockroach/pkg/util/span"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

// MockBackupChain returns a chain of mock backup manifests that have spans and
// file spans suitable for checking coverage computations. Every 3rd inc backup
// reintroduces a span. On a random backup, one random span is dropped and
// another is added. Incremental backups have half as many files as the base.
// Files spans are ordered by start key but may overlap.
func MockBackupChain(
	ctx context.Context,
	length, spans, baseFiles, fileSize int,
	r *rand.Rand,
	hasExternalFilesList bool,
	storageFactory cloud.ExternalStorageFactory,
) ([]backuppb.BackupManifest, error) {
	backups := make([]backuppb.BackupManifest, length)
	ts := hlc.Timestamp{WallTime: time.Second.Nanoseconds()}

	// spanIdxToDrop represents that span that will get dropped during this mock backup chain.
	spanIdxToDrop := r.Intn(spans)

	// backupWithDroppedSpan represents the first backup that will observe the dropped span.
	backupWithDroppedSpan := r.Intn(len(backups))

	genTableID := func(j int) uint32 {
		return uint32(10 + j*2)
	}

	for i := range backups {
		backups[i].HasExternalManifestSSTs = hasExternalFilesList
		backups[i].Spans = make(roachpb.Spans, spans)
		backups[i].IntroducedSpans = make(roachpb.Spans, 0)
		for j := range backups[i].Spans {
			tableID := genTableID(j)
			backups[i].Spans[j] = makeTableSpan(keys.SystemSQLCodec, tableID)
		}
		backups[i].EndTime = ts.Add(time.Minute.Nanoseconds()*int64(i), 0)
		if i > 0 {
			backups[i].StartTime = backups[i-1].EndTime

			if i >= backupWithDroppedSpan {
				// At and after the backupWithDroppedSpan, drop the span at
				// span[spanIdxToDrop], present in the first i backups, and add a new
				// one.
				newTableID := genTableID(spanIdxToDrop) + 1
				backups[i].Spans[spanIdxToDrop] = makeTableSpan(keys.SystemSQLCodec, newTableID)
				backups[i].IntroducedSpans = append(backups[i].IntroducedSpans, backups[i].Spans[spanIdxToDrop])
			}

			if i%3 == 0 {
				// Reintroduce an existing span
				spanIdx := r.Intn(spans)
				backups[i].IntroducedSpans = append(backups[i].IntroducedSpans, backups[i].Spans[spanIdx])
			}
		}

		files := baseFiles
		if i == 0 {
			backups[i].Files = make([]backuppb.BackupManifest_File, files)
		} else {
			files = baseFiles / 2
			backups[i].Files = make([]backuppb.BackupManifest_File, files)
		}

		for f := range backups[i].Files {
			start := f*5 + r.Intn(4)
			end := start + r.Intn(25) // Intentionally testing files with zero size spans.
			k := encoding.EncodeVarintAscending(backups[i].Spans[f*spans/files].Key, 1)
			k = k[:len(k):len(k)]
			backups[i].Files[f].Span.Key = encoding.EncodeVarintAscending(k, int64(start))
			backups[i].Files[f].Span.EndKey = encoding.EncodeVarintAscending(k, int64(end))
			backups[i].Files[f].Path = fmt.Sprintf("12345-b%d-f%d.sst", i, f)
			backups[i].Files[f].EntryCounts.DataSize = int64(fileSize)
		}

		config := cloudpb.ExternalStorage{
			Provider: cloudpb.ExternalStorageProvider_nodelocal,
			LocalFileConfig: cloudpb.ExternalStorage_LocalFileConfig{
				Path: fmt.Sprintf("/mock%d-%s", i, timeutil.Now().String()),
			},
		}
		es, err := storageFactory(ctx, config)
		if err != nil {
			return nil, err
		}
		if backups[i].HasExternalManifestSSTs {
			// Write the Files to an SST and put them at a well known location.
			manifestCopy := backups[i]
			err = backupinfo.WriteFilesListSST(ctx, es, nil, nil, &manifestCopy,
				backupinfo.BackupMetadataFilesListPath)
			if err != nil {
				return nil, err
			}
			backups[i].Files = nil

			err = backupinfo.WriteDescsSST(ctx, &manifestCopy, es, nil, nil, backupinfo.BackupMetadataDescriptorsListPath)
			if err != nil {
				return nil, err
			}
			backups[i].Descriptors = nil
			backups[i].DescriptorChanges = nil
		}
		// A non-nil Dir more accurately models the footprint of produced coverings.
		backups[i].Dir = config
	}
	return backups, nil
}

// checkRestoreCovering verifies that a covering actually uses every span of
// every file in the passed backups that overlaps with any part of the passed
// spans. It does by constructing a map from every file name to a SpanGroup that
// contains the overlap of that file span with every required span, and then
// iterating through the partitions of the cover and removing that partition's
// span from the group for every file specified by that partition, and then
// checking that all the groups are empty, indicating no needed span was missed.
//
// The function also verifies that a cover does not cross a span boundary.
//
// TODO(rui): this check previously contained a partition count check.
// Partitions are now generated differently, so this is a reminder to add this
// check back in when I figure out what the expected partition count should be.
func checkRestoreCovering(
	ctx context.Context,
	backups []backuppb.BackupManifest,
	spans roachpb.Spans,
	cov []execinfrapb.RestoreSpanEntry,
	merged bool,
	storageFactory cloud.ExternalStorageFactory,
) error {
	required := make(map[string]*roachpb.SpanGroup)
	requiredKey := make(map[string]roachpb.Key)

	introducedSpanFrontier, err := createIntroducedSpanFrontier(backups, hlc.Timestamp{})
	if err != nil {
		return err
	}

	layerToIterFactory, err := backupinfo.GetBackupManifestIterFactories(ctx, storageFactory, backups, nil, nil)
	if err != nil {
		return err
	}

	for _, span := range spans {
		var last roachpb.Key
		for i, b := range backups {
			var coveredLater bool
			for s, ts := range introducedSpanFrontier.Entries() {
				if span.Overlaps(s) {
					if b.EndTime.Less(ts) {
						coveredLater = true
					}
					break
				}
			}
			if coveredLater {
				// Skip spans that were later re-introduced. See makeSimpleImportSpans
				// for explanation.
				continue
			}
			it, err := layerToIterFactory[i].NewFileIter(ctx)
			if err != nil {
				return err
			}
			defer it.Close()
			for ; ; it.Next() {
				if ok, err := it.Valid(); err != nil {
					return err
				} else if !ok {
					break
				}
				f := it.Value()
				if sp := span.Intersect(f.Span); sp.Valid() {
					if required[f.Path] == nil {
						required[f.Path] = &roachpb.SpanGroup{}
					}
					required[f.Path].Add(sp)
					if sp.EndKey.Compare(last) > 0 {
						last = sp.EndKey
					}
				}

				if span.ContainsKey(f.Span.EndKey) {
					// Since file spans are end key inclusive, we have to check
					// if the end key is in the covering.
					requiredKey[f.Path] = f.Span.EndKey
				}
			}
		}
	}
	var spanIdx int
	for _, c := range cov {
		if len(c.Files) > 500 {
			return errors.Errorf("%d files in span %v", len(c.Files), c.Span)
		}
		for _, f := range c.Files {
			if requireSpan, ok := required[f.Path]; ok {
				requireSpan.Sub(c.Span)
			}

			if requireKey, ok := requiredKey[f.Path]; ok {
				if c.Span.ContainsKey(requireKey) {
					delete(requiredKey, f.Path)
				}
			}
		}
		for spans[spanIdx].EndKey.Compare(c.Span.Key) < 0 {
			spanIdx++
		}
		// Assert that every cover is contained by a required span.
		requiredSpan := spans[spanIdx]
		if requiredSpan.Overlaps(c.Span) && !requiredSpan.Contains(c.Span) {
			return errors.Errorf("cover with requiredSpan %v is not contained by required requiredSpan"+
				" %v", c.Span, requiredSpan)
		}

	}
	for name, uncovered := range required {
		for _, missing := range uncovered.Slice() {
			return errors.Errorf("file %s was supposed to cover span %s", name, missing)
		}
	}

	for name, uncoveredKey := range requiredKey {
		return errors.Errorf("file %s was supposed to cover key %s", name, uncoveredKey)
	}

	return nil
}

const noSpanTargetSize = 0

func makeImportSpans(
	ctx context.Context,
	spans []roachpb.Span,
	backups []backuppb.BackupManifest,
	layerToIterFactory backupinfo.LayerToBackupManifestFileIterFactory,
	targetSize int64,
	introducedSpanFrontier spanUtils.Frontier,
	completedSpans []jobspb.RestoreProgress_FrontierEntry,
	useLink bool,
	maxLevels ...int,
) ([]execinfrapb.RestoreSpanEntry, error) {
	ml := 0
	if len(maxLevels) > 0 {
		ml = maxLevels[0]
	}
	cover := make([]execinfrapb.RestoreSpanEntry, 0)
	spanCh := make(chan execinfrapb.RestoreSpanEntry)
	g := ctxgroup.WithContext(context.Background())
	g.Go(func() error {
		for entry := range spanCh {
			cover = append(cover, entry)
		}
		return nil
	})

	filter, err := makeSpanCoveringFilter(
		spans,
		completedSpans,
		introducedSpanFrontier,
		targetSize,
		defaultMaxFileCount,
	)
	if err != nil {
		return nil, err
	}
	defer filter.close()

	err = generateAndSendImportSpans(
		ctx,
		spans,
		backups,
		layerToIterFactory,
		nil,
		filter,
		&inclusiveEndKeyComparator{},
		spanCh,
		useLink,
		ml,
	)
	close(spanCh)

	if err != nil {
		return nil, err
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return cover, nil
}

type coverutils struct {
	dir cloudpb.ExternalStorage
}

func makeCoverUtils(ctx context.Context, t *testing.T, execCfg *sql.ExecutorConfig) coverutils {
	es, err := execCfg.DistSQLSrv.ExternalStorageFromURI(ctx,
		fmt.Sprintf("nodelocal://1/mock%s", timeutil.Now().String()), username.RootUserName())
	require.NoError(t, err)
	dir := es.Conf()
	return coverutils{
		dir: dir,
	}
}

func (c coverutils) sp(start, end string) roachpb.Span {
	return roachpb.Span{Key: roachpb.Key(start), EndKey: roachpb.Key(end)}
}

func (c coverutils) makeManifests(manifests []roachpb.Spans) []backuppb.BackupManifest {
	ms := make([]backuppb.BackupManifest, len(manifests))
	fileCount := 1
	for i, manifest := range manifests {
		ms[i].StartTime = hlc.Timestamp{WallTime: int64(i)}
		ms[i].EndTime = hlc.Timestamp{WallTime: int64(i + 1)}
		ms[i].Files = make([]backuppb.BackupManifest_File, len(manifest))
		ms[i].Dir = c.dir
		for j, sp := range manifest {
			ms[i].Files[j] = backuppb.BackupManifest_File{
				Span: sp,
				Path: fmt.Sprintf("%d", fileCount),

				// Pretend every span has 1MB.
				EntryCounts: roachpb.RowCount{DataSize: 1 << 20},
			}
			fileCount++
		}
	}
	return ms
}

func (c coverutils) paths(names ...string) []execinfrapb.RestoreFileSpec {
	r := make([]execinfrapb.RestoreFileSpec, len(names))
	for i := range names {
		r[i].Path = names[i]
		r[i].Dir = c.dir
	}
	return r
}
func TestRestoreEntryCoverExample(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	const numAccounts = 2
	ctx := context.Background()

	tc, _, _, cleanupFn := backupRestoreTestSetup(t, singleNode, numAccounts,
		InitManualReplication)
	defer cleanupFn()

	execCfg := tc.Server(0).ApplicationLayer().ExecutorConfig().(sql.ExecutorConfig)
	c := makeCoverUtils(ctx, t, &execCfg)

	// Setup and test the example in the comment of makeSimpleImportSpans.
	spans := []roachpb.Span{c.sp("a", "f"), c.sp("f", "i"), c.sp("l", "p")}

	backups := c.makeManifests([]roachpb.Spans{
		{c.sp("a", "c"), c.sp("c", "e"), c.sp("h", "i")},
		{c.sp("b", "d"), c.sp("g", "i")},
		{c.sp("a", "h"), c.sp("j", "k")},
		{c.sp("h", "i"), c.sp("l", "m")}})

	emptySpanFrontier, err := spanUtils.MakeFrontier()
	require.NoError(t, err)

	layerToIterFactory, err := backupinfo.GetBackupManifestIterFactories(ctx, execCfg.DistSQLSrv.ExternalStorage,
		backups, nil, nil)
	require.NoError(t, err)

	emptyCompletedSpans := []jobspb.RestoreProgress_FrontierEntry{}

	type simpleRestoreSpanEntry struct {
		span  roachpb.Span
		paths []string
	}
	reduce := func(entries []execinfrapb.RestoreSpanEntry) []simpleRestoreSpanEntry {
		reduced := make([]simpleRestoreSpanEntry, len(entries))
		for i := range entries {
			reduced[i].span = entries[i].Span
			reduced[i].paths = make([]string, len(entries[i].Files))
			for j := range entries[i].Files {
				reduced[i].paths[j] = entries[i].Files[j].Path
			}
		}
		return reduced
	}
	t.Run("base", func(t *testing.T) {
		cover, err := makeImportSpans(
			ctx,
			spans,
			backups,
			layerToIterFactory,
			noSpanTargetSize,
			emptySpanFrontier,
			emptyCompletedSpans, false)
		require.NoError(t, err)
		require.Equal(t, reduce([]execinfrapb.RestoreSpanEntry{
			{Span: c.sp("a", "b"), Files: c.paths("1", "6")},
			{Span: c.sp("b", "c"), Files: c.paths("1", "4", "6")},
			{Span: c.sp("c", "f"), Files: c.paths("2", "1", "4", "6")},
			{Span: c.sp("f", "g"), Files: c.paths("6")},
			{Span: c.sp("g", "h"), Files: c.paths("5", "6")},
			{Span: c.sp("h", "i"), Files: c.paths("3", "5", "6", "8")},
			{Span: c.sp("l", "p"), Files: c.paths("9")},
		}), reduce(cover))
	})

	t.Run("target-size", func(t *testing.T) {
		coverSized, err := makeImportSpans(
			ctx,
			spans,
			backups,
			layerToIterFactory,
			2<<20,
			emptySpanFrontier,
			emptyCompletedSpans, false)
		require.NoError(t, err)
		require.Equal(t, reduce([]execinfrapb.RestoreSpanEntry{
			{Span: c.sp("a", "b"), Files: c.paths("1", "6")},
			{Span: c.sp("b", "c"), Files: c.paths("1", "4", "6")},
			{Span: c.sp("c", "f"), Files: c.paths("2", "1", "4", "6")},
			{Span: c.sp("f", "h"), Files: c.paths("5", "6")},
			{Span: c.sp("h", "i"), Files: c.paths("3", "5", "6", "8")},
			{Span: c.sp("l", "p"), Files: c.paths("9")},
		}), reduce(coverSized))
	})

	t.Run("introduced-spans", func(t *testing.T) {
		backups[2].IntroducedSpans = []roachpb.Span{c.sp("a", "f")}
		introducedSpanFrontier, err := createIntroducedSpanFrontier(backups, hlc.Timestamp{})
		require.NoError(t, err)
		coverIntroduced, err := makeImportSpans(
			ctx,
			spans,
			backups,
			layerToIterFactory,
			noSpanTargetSize,
			introducedSpanFrontier,
			emptyCompletedSpans, false)
		require.NoError(t, err)
		require.Equal(t, reduce([]execinfrapb.RestoreSpanEntry{
			{Span: c.sp("a", "f"), Files: c.paths("6")},
			{Span: c.sp("f", "g"), Files: c.paths("6")},
			{Span: c.sp("g", "h"), Files: c.paths("5", "6")},
			{Span: c.sp("h", "i"), Files: c.paths("3", "5", "6", "8")},
			{Span: c.sp("l", "p"), Files: c.paths("9")},
		}), reduce(coverIntroduced))
	})
	t.Run("completed-spans", func(t *testing.T) {

		completedSpans := []roachpb.Span{
			// log some progress on part of a restoreSpanEntry.
			c.sp("b", "c"),

			// Log some progress over multiple restoreSpanEntries.
			c.sp("g", "i")}

		frontier, err := spanUtils.MakeFrontierAt(completedSpanTime, completedSpans...)
		require.NoError(t, err)
		coverCompleted, err := makeImportSpans(
			ctx,
			spans,
			backups,
			layerToIterFactory,
			noSpanTargetSize,
			emptySpanFrontier,
			persistFrontier(frontier, 0),
			false)
		require.NoError(t, err)
		require.Equal(t, reduce([]execinfrapb.RestoreSpanEntry{
			{Span: c.sp("a", "b"), Files: c.paths("1", "6")},
			{Span: c.sp("c", "f"), Files: c.paths("2", "1", "4", "6")},
			{Span: c.sp("f", "g"), Files: c.paths("6")},
			{Span: c.sp("l", "p"), Files: c.paths("9")},
		}), reduce(coverCompleted))
	})
	t.Run("zero-size-file-spans", func(t *testing.T) {
		spans := []roachpb.Span{c.sp("a", "f")}

		backups := c.makeManifests([]roachpb.Spans{
			{c.sp("a", "a")},
		})

		layerToIterFactory, err := backupinfo.GetBackupManifestIterFactories(ctx, execCfg.DistSQLSrv.ExternalStorage,
			backups, nil, nil)
		require.NoError(t, err)

		cover, err := makeImportSpans(
			ctx,
			spans,
			backups,
			layerToIterFactory,
			noSpanTargetSize,
			emptySpanFrontier,
			emptyCompletedSpans, false)
		require.NoError(t, err)
		require.Equal(t, reduce([]execinfrapb.RestoreSpanEntry{
			{Span: c.sp("a", "f"), Files: c.paths("1")},
		}), reduce(cover))
	})
}

func TestFileSpanStartKeyIterator(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	srv := serverutils.StartServerOnly(t, base.TestServerArgs{})
	defer srv.Stopper().Stop(ctx)
	s := srv.ApplicationLayer()

	execCfg := s.ExecutorConfig().(sql.ExecutorConfig)
	c := makeCoverUtils(ctx, t, &execCfg)

	type testSpec struct {
		manifestFiles []roachpb.Spans
		keysSurfaced  []string
		expectedError string
	}

	for i, sp := range []testSpec{
		{
			// adjacent and disjoint files.
			manifestFiles: []roachpb.Spans{
				{c.sp("a", "b"), c.sp("c", "d"), c.sp("d\x00", "e")},
			},
			keysSurfaced: []string{"a", "c", "d\x00"},
		},
		{
			// overlapping file spans.
			manifestFiles: []roachpb.Spans{
				{c.sp("a", "c"), c.sp("b", "d")},
			},
			keysSurfaced: []string{"a", "b"},
		},
		{
			// swap the file order and expect an error.
			manifestFiles: []roachpb.Spans{
				{c.sp("b", "d"), c.sp("a", "c")},
			},
			keysSurfaced:  []string{"b", "a"},
			expectedError: "out of order backup keys",
		},
		{
			// overlapping files within a level.
			manifestFiles: []roachpb.Spans{
				{c.sp("b", "f"), c.sp("c", "d"), c.sp("e", "g")},
			},
			keysSurfaced: []string{"b", "c", "e"},
		},
		{
			// overlapping files within and across levels.
			manifestFiles: []roachpb.Spans{
				{c.sp("a", "e"), c.sp("d", "f")},
				{c.sp("b", "c")},
			},
			keysSurfaced: []string{"a", "b", "d"},
		},
		{
			// overlapping start key in one level, but non overlapping in another level.
			manifestFiles: []roachpb.Spans{
				{c.sp("a", "c"), c.sp("b", "d")},
				{c.sp("b", "c")},
			},
			keysSurfaced: []string{"a", "b"},
		},
		{
			// overlapping files in both levels.
			manifestFiles: []roachpb.Spans{
				{c.sp("b", "e"), c.sp("d", "i")},
				{c.sp("a", "c"), c.sp("b", "h")},
			},
			keysSurfaced: []string{"a", "b", "d"},
		},
		{
			// ensure everything works with 3 layers.
			manifestFiles: []roachpb.Spans{
				{c.sp("a", "e"), c.sp("e", "f")},
				{c.sp("b", "e"), c.sp("e", "f")},
				{c.sp("c", "e"), c.sp("d", "f")},
			},
			keysSurfaced: []string{"a", "b", "c", "d", "e"},
		},
	} {
		backups := c.makeManifests(sp.manifestFiles)

		// randomly shuffle the order of the manifests, as order should not matter.
		for i := range backups {
			j := rand.Intn(i + 1)
			backups[i], backups[j] = backups[j], backups[i]
		}

		// ensure all the expected keys are surfaced.
		layerToBackupManifestFileIterFactory, err := backupinfo.GetBackupManifestIterFactories(ctx, execCfg.DistSQLSrv.ExternalStorage,
			backups, nil, nil)
		require.NoError(t, err)

		sanityCheckFileIterator(ctx, t, layerToBackupManifestFileIterFactory[0], backups[0])

		startEndKeyIt, err := newFileSpanStartKeyIterator(ctx, backups, layerToBackupManifestFileIterFactory)
		require.NoError(t, err)

		for _, expectedKey := range sp.keysSurfaced {
			if ok, err := startEndKeyIt.valid(); !ok {
				if err != nil {
					require.Error(t, err, sp.expectedError, "test case %d", i)
				}
				break
			}
			expected := roachpb.Key(expectedKey)
			require.Equal(t, expected, startEndKeyIt.value(), "test case %d", i)
			startEndKeyIt.next()
		}
	}
}

// TestCheckpointFilter ensures the filterCompleted( ) function properly splits
// a required span into remaining toDo spans.
func TestCheckpointFilter(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	s := serverutils.StartServerOnly(t, base.TestServerArgs{})
	defer s.Stopper().Stop(ctx)

	execCfg := s.ApplicationLayer().ExecutorConfig().(sql.ExecutorConfig)
	c := makeCoverUtils(ctx, t, &execCfg)

	requiredSpan := c.sp("b", "e")

	type testCase struct {
		completedSpans    roachpb.Spans
		expectedToDoSpans roachpb.Spans
	}

	for _, tc := range []testCase{
		{
			completedSpans:    roachpb.Spans{c.sp("a", "c")},
			expectedToDoSpans: roachpb.Spans{c.sp("c", "e")},
		},
		{
			completedSpans:    roachpb.Spans{c.sp("c", "d")},
			expectedToDoSpans: roachpb.Spans{c.sp("b", "c"), c.sp("d", "e")},
		},
		{
			completedSpans:    roachpb.Spans{c.sp("a", "c"), c.sp("d", "e")},
			expectedToDoSpans: roachpb.Spans{c.sp("c", "d")},
		},
	} {
		var checkpointedSpans []jobspb.RestoreProgress_FrontierEntry
		for i := range tc.completedSpans {
			checkpointedSpans = append(checkpointedSpans,
				jobspb.RestoreProgress_FrontierEntry{Span: tc.completedSpans[i], Timestamp: completedSpanTime})
		}

		f, err := makeSpanCoveringFilter(
			[]roachpb.Span{requiredSpan},
			checkpointedSpans,
			nil,
			0,
			defaultMaxFileCount,
		)
		require.NoError(t, err)
		defer f.close()
		require.Equal(t, tc.expectedToDoSpans, f.filterCompleted(requiredSpan))
	}
}

// sanityCheckFileIterator ensures the backup files are surfaced in the order they are stored in
// the manifest.
func sanityCheckFileIterator(
	ctx context.Context,
	t *testing.T,
	iterFactory *backupinfo.IterFactory,
	backup backuppb.BackupManifest,
) {
	iter, err := iterFactory.NewFileIter(ctx)
	require.NoError(t, err)
	defer iter.Close()

	for _, expectedFile := range backup.Files {
		if ok, err := iter.Valid(); err != nil {
			t.Fatal(err)
		} else if !ok {
			t.Fatalf("file iterator should have file with path %s", expectedFile.Path)
		}

		file := iter.Value()
		require.Equal(t, expectedFile, *file)
		iter.Next()
	}
}

func TestRestoreEntryCover(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	dir := t.TempDir()
	settings := cluster.MakeTestingClusterSettings()
	storageFactory := func(ctx context.Context, dest cloudpb.ExternalStorage, opts ...cloud.ExternalStorageOption) (cloud.ExternalStorage, error) {
		return nodelocal.TestingMakeNodelocalStorage(dir, settings, dest), nil
	}

	r, _ := randutil.NewTestRand()

	// Number of backups in the chain (1 full + up to 19 incrementals).
	numBackups := r.Intn(20) + 1

	// Number of table spans covered by the backup.
	numSpans := r.Intn(12) + 1

	// Number of SST files per backup (0 exercises the empty-files edge case).
	// High values (up to 5000) exercise the many-small-files merging path.
	numFiles := r.Intn(5000)

	// Simulated size in bytes of each SST file (1 B to 1 MiB). This value is
	// set on each file's EntryCounts.DataSize and drives the size-based span
	// merging decisions in the covering logic.
	fileSize := r.Intn(1<<20) + 1

	// Target size in MiB for each restore span entry. Adjacent spans are merged
	// until their combined file sizes exceed targetSize<<20. A value of 0
	// disables size-based merging (spans are only merged when file sets are
	// subsets). The production default is 384 MiB.
	targetSize := r.Intn(1000)
	if r.Intn(5) == 0 {
		// 20% of the time, choose a 0 targetSize, to exercise the disabled size-based merging path.
		targetSize = 0
	}

	// Whether file metadata is stored in external SSTs (true) or kept in-memory
	// in the manifest (false). Tests the SST serialization roundtrip.
	hasExternalFilesList := r.Intn(2) == 1

	ctx := t.Context()
	log.Dev.Infof(ctx,
		"running TestRestoreEntryCover with: numBackups=%d, numSpans=%d, numFiles=%d, fileSize=%d, targetSize=%d, hasExternalFilesList=%t",
		numBackups,
		numSpans,
		numFiles,
		fileSize,
		targetSize,
		hasExternalFilesList,
	)
	runTestRestoreEntryCover(
		t,
		r,
		ctx,
		storageFactory,
		numBackups,
		numSpans,
		numFiles,
		fileSize,
		targetSize,
		hasExternalFilesList,
	)
}

func runTestRestoreEntryCover(
	t *testing.T,
	r *rand.Rand,
	ctx context.Context,
	storageFactory cloud.ExternalStorageFactory,
	numBackups int,
	numSpans int,
	numFiles int,
	fileSize int,
	targetSize int,
	hasExternalFilesList bool,
) {
	backups, err := MockBackupChain(
		ctx, numBackups, numSpans, numFiles, fileSize, r, hasExternalFilesList, storageFactory,
	)
	require.NoError(t, err)
	layerToIterFactory, err := backupinfo.GetBackupManifestIterFactories(ctx,
		storageFactory, backups, nil, nil)
	require.NoError(t, err)
	randLayer := r.Intn(len(backups))
	randBackup := backups[randLayer]
	sanityCheckFileIterator(ctx, t, layerToIterFactory[randLayer], randBackup)

	introducedSpanFrontier, err := createIntroducedSpanFrontier(backups, hlc.Timestamp{})
	require.NoError(t, err)
	cover, err := makeImportSpans(
		ctx,
		backups[numBackups-1].Spans,
		backups,
		layerToIterFactory,
		int64(targetSize)<<20,
		introducedSpanFrontier,
		[]jobspb.RestoreProgress_FrontierEntry{},
		false)
	require.NoError(t, err)
	require.NoError(t, checkRestoreCovering(ctx, backups, backups[numBackups-1].Spans,
		cover, targetSize != noSpanTargetSize, storageFactory))

	// getRandomCompletedSpans randomly gets up to maxNumSpans completed spans from the cover.
	// A completed span can cover 1 or more RestoreSpanEntry in the cover.
	getRandomCompletedSpans := func(cover []execinfrapb.RestoreSpanEntry, maxNumSpans int) []roachpb.Span {
		var completedSpans []roachpb.Span
		for i := 0; i < maxNumSpans; i++ {
			start := r.Intn(len(cover) + 1)
			length := r.Intn(len(cover) + 1 - start)
			if length == 0 {
				continue
			}

			sp := roachpb.Span{
				Key:    cover[start].Span.Key,
				EndKey: cover[start+length-1].Span.EndKey,
			}
			completedSpans = append(completedSpans, sp)
		}

		merged, _ := roachpb.MergeSpans(completedSpans)
		return merged
	}

	// Check that the correct import spans are created if the job is
	// resumed after the completion of some random entries in the cover.
	if len(cover) > 0 {
		for n := 1; n <= 5; n++ {
			var completedSpans []roachpb.Span
			var frontierEntries []jobspb.RestoreProgress_FrontierEntry

			// Randomly choose to use frontier checkpointing instead of
			// explicitly testing both forms to avoid creating an exponential
			// number of tests.
			completedSpans = getRandomCompletedSpans(cover, n)
			for _, sp := range completedSpans {
				frontierEntries = append(frontierEntries, jobspb.RestoreProgress_FrontierEntry{
					Span:      sp,
					Timestamp: completedSpanTime,
				})
			}
			resumeCover, err := makeImportSpans(
				ctx,
				backups[numBackups-1].Spans,
				backups,
				layerToIterFactory,
				int64(targetSize)<<20,
				introducedSpanFrontier,
				frontierEntries,
				false)
			require.NoError(t, err)

			// Compute the spans that are required on resume by subtracting
			// completed spans from the original required spans.
			var resumedRequiredSpans roachpb.Spans
			for _, origReq := range backups[numBackups-1].Spans {
				resumeReq := roachpb.SubtractSpans([]roachpb.Span{origReq}, completedSpans)
				resumedRequiredSpans = append(resumedRequiredSpans, resumeReq...)
			}

			errorMsg := fmt.Sprintf("completed spans in frontier: %v", completedSpans)

			require.NoError(t, checkRestoreCovering(ctx, backups, resumedRequiredSpans,
				resumeCover, targetSize != noSpanTargetSize, storageFactory),
				errorMsg)
		}
	}
}

// TestRestoreEntryCover tests that the restore spans are correctly created
// in the presence of files that have zero sized spans.
func TestRestoreEntryCoverZeroSizeFiles(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	tc, _, _, cleanupFn := backupRestoreTestSetup(t, singleNode, 2, InitManualReplication)
	defer cleanupFn()
	execCfg := tc.ApplicationLayer(0).ExecutorConfig().(sql.ExecutorConfig)
	c := makeCoverUtils(ctx, t, &execCfg)

	emptySpanFrontier, err := spanUtils.MakeFrontierAt(completedSpanTime)
	require.NoError(t, err)

	emptyCompletedSpans := []jobspb.RestoreProgress_FrontierEntry{}

	type simpleRestoreSpanEntry struct {
		span  roachpb.Span
		paths []string
	}

	type testCase struct {
		name                   string
		requiredSpans          []roachpb.Span
		backupSpans            []roachpb.Spans
		expectedCover          []simpleRestoreSpanEntry
		expectedCoverSimple    []simpleRestoreSpanEntry
		expectedCoverGenerated []simpleRestoreSpanEntry
	}

	for _, tt := range []testCase{
		{
			name:          "file at start of span",
			requiredSpans: []roachpb.Span{c.sp("a", "b")},
			backupSpans: []roachpb.Spans{
				{c.sp("a", "a")},
			},
			expectedCover: []simpleRestoreSpanEntry{
				{span: c.sp("a", "b"), paths: []string{"1"}},
			},
		},
		{
			name:          "file at end of span",
			requiredSpans: []roachpb.Span{c.sp("a", "b")},
			backupSpans: []roachpb.Spans{
				{c.sp("b", "b")},
			},
			expectedCover: []simpleRestoreSpanEntry{},
		},
		{
			name:          "file at middle of span",
			requiredSpans: []roachpb.Span{c.sp("a", "c")},
			backupSpans: []roachpb.Spans{
				{c.sp("b", "b")},
			},
			expectedCoverSimple: []simpleRestoreSpanEntry{
				{span: c.sp("a", "c"), paths: []string{"1"}},
			},
			expectedCoverGenerated: []simpleRestoreSpanEntry{
				{span: c.sp("b", "c"), paths: []string{"1"}},
			},
		},
		{
			name:          "sz0 file at end of prev file",
			requiredSpans: []roachpb.Span{c.sp("a", "f")},
			backupSpans: []roachpb.Spans{
				{c.sp("a", "b"), c.sp("b", "b"), c.sp("b", "c")},
			},
			expectedCoverSimple: []simpleRestoreSpanEntry{
				{span: c.sp("a", "b"), paths: []string{"1"}},
				{span: c.sp("b", "f"), paths: []string{"1", "2", "3"}},
			},
			expectedCoverGenerated: []simpleRestoreSpanEntry{
				{span: c.sp("a", "b"), paths: []string{"1"}},
				{span: c.sp("b", "f"), paths: []string{"2", "3", "1"}},
			},
		},
		{
			name: "sz0 file contained by prev file",
			requiredSpans: []roachpb.Span{
				c.sp("a", "f"),
			},
			backupSpans: []roachpb.Spans{
				{c.sp("a", "c"), c.sp("b", "b"), c.sp("b", "d")},
			},
			expectedCoverSimple: []simpleRestoreSpanEntry{
				{span: c.sp("a", "c"), paths: []string{"1", "2", "3"}},
				{span: c.sp("c", "f"), paths: []string{"1", "3"}},
			},
			expectedCoverGenerated: []simpleRestoreSpanEntry{
				{span: c.sp("a", "b"), paths: []string{"1"}},
				{span: c.sp("b", "f"), paths: []string{"2", "3", "1"}},
			},
		},
		{
			name: "sz0 file contained by following file",
			requiredSpans: []roachpb.Span{
				c.sp("a", "f"),
			},
			backupSpans: []roachpb.Spans{
				{c.sp("b", "b"), c.sp("b", "c"), c.sp("b", "d")},
			},
			expectedCoverSimple: []simpleRestoreSpanEntry{
				{span: c.sp("a", "b"), paths: []string{"1"}},
				{span: c.sp("b", "c"), paths: []string{"1", "2", "3"}},
				{span: c.sp("c", "f"), paths: []string{"2", "3"}},
			},
			expectedCoverGenerated: []simpleRestoreSpanEntry{
				{span: c.sp("b", "f"), paths: []string{"1", "2", "3"}},
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := makeCoverUtils(ctx, t, &execCfg)
			backups := c.makeManifests(tt.backupSpans)

			layerToIterFactory, err := backupinfo.GetBackupManifestIterFactories(ctx, execCfg.DistSQLSrv.ExternalStorage, backups, nil, nil)
			require.NoError(t, err)

			expectedCover := tt.expectedCover
			if len(expectedCover) == 0 && (len(tt.expectedCoverSimple) > 0 || len(tt.expectedCoverGenerated) > 0) {
				expectedCover = tt.expectedCoverGenerated
			}

			cover, err := makeImportSpans(ctx, tt.requiredSpans, backups, layerToIterFactory, noSpanTargetSize, emptySpanFrontier, emptyCompletedSpans, false)
			require.NoError(t, err)

			simpleCover := make([]simpleRestoreSpanEntry, len(cover))
			for i, entry := range cover {
				simpleCover[i] = simpleRestoreSpanEntry{
					span: entry.Span,
				}
				for _, file := range entry.Files {
					simpleCover[i].paths = append(simpleCover[i].paths, file.Path)
				}
			}

			require.Equal(t, expectedCover, simpleCover)
		})
	}
}

// TestUseLinkLayerOrdering verifies that UseLink is set as a strict oldest
// prefix: once a layer must be ingested -- because it carries revision history
// or because its store cannot be linked -- that layer and every newer layer are
// ingested too. This preserves the invariant the hybrid link+ingest path relies
// on: every linked layer is older than every ingested layer, so tombstones drawn
// from the (newer) ingested layers only ever shadow older linked data.
func TestUseLinkLayerOrdering(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	// Register nodelocal for early boot so nodelocal-backed layers are linkable
	// (linkSupportedForURI). Otherwise every file would fall back to ingest and
	// the per-layer UseLink assignment under test could not be exercised.
	defer nodelocal.ReplaceNodeLocalForTesting(t.TempDir())()
	tc, _, _, cleanupFn := backupRestoreTestSetup(t, singleNode, 2, InitManualReplication)
	defer cleanupFn()
	execCfg := tc.ApplicationLayer(0).ExecutorConfig().(sql.ExecutorConfig)

	c := makeCoverUtils(ctx, t, &execCfg)

	// unlinkableDir is a userfile store, reachable only from the SQL layer and so
	// not linkable. Its nodelocal backing keeps it openable for
	// GetBackupManifestIterFactories; linkability keys off the userfile URI.
	unlinkableES, err := execCfg.DistSQLSrv.ExternalStorageFromURI(
		ctx, "userfile:///mock", username.RootUserName())
	require.NoError(t, err)
	unlinkableDir := unlinkableES.Conf()

	makeSpan := func(start, end string) roachpb.Span {
		return roachpb.Span{Key: roachpb.Key(start), EndKey: roachpb.Key(end)}
	}

	// layerSpec describes one backup layer: where its files live and whether it
	// carries revision history.
	type layerSpec struct {
		dir             cloudpb.ExternalStorage
		revisionHistory bool
	}
	testCases := []struct {
		name         string
		layers       []layerSpec
		expectLinked []int32
	}{
		{
			name: "revision-history layer and all newer layers are ingested",
			layers: []layerSpec{
				{dir: c.dir},
				{dir: c.dir},
				{dir: c.dir, revisionHistory: true},
				{dir: c.dir},
			},
			expectLinked: []int32{0, 1},
		},
		{
			// An older unlinkable layer forces the newer linkable layer to ingest
			// too, so linked layers stay strictly older than ingested ones.
			name: "unlinkable layer and all newer layers are ingested",
			layers: []layerSpec{
				{dir: c.dir},
				{dir: unlinkableDir},
				{dir: c.dir},
			},
			expectLinked: []int32{0},
		},
	}

	emptySpanFrontier, err := spanUtils.MakeFrontierAt(hlc.Timestamp{})
	require.NoError(t, err)

	// linkedLayers returns the set of layer indices linked in the cover.
	linkedLayers := func(cover []execinfrapb.RestoreSpanEntry) map[int32]bool {
		linked := make(map[int32]bool)
		for _, entry := range cover {
			for _, file := range entry.Files {
				if file.UseLink {
					linked[file.Layer] = true
				}
			}
		}
		return linked
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			backups := make([]backuppb.BackupManifest, len(tt.layers))
			for i, l := range tt.layers {
				mvccFilter := backuppb.MVCCFilter_Latest
				var revStart hlc.Timestamp
				if l.revisionHistory {
					mvccFilter = backuppb.MVCCFilter_All
					revStart = hlc.Timestamp{WallTime: int64(i)}
				}
				backups[i] = backuppb.BackupManifest{
					Spans:             roachpb.Spans{makeSpan("a", "z")},
					StartTime:         hlc.Timestamp{WallTime: int64(i)},
					EndTime:           hlc.Timestamp{WallTime: int64(i + 1)},
					RevisionStartTime: revStart,
					MVCCFilter:        mvccFilter,
					Dir:               l.dir,
					Files: []backuppb.BackupManifest_File{
						{Span: makeSpan("a", "m"), Path: fmt.Sprintf("layer%d-file1", i)},
					},
				}
			}

			layerToIterFactory, err := backupinfo.GetBackupManifestIterFactories(
				ctx, execCfg.DistSQLSrv.ExternalStorage, backups, nil, nil)
			require.NoError(t, err)

			cover, err := makeImportSpans(
				ctx,
				roachpb.Spans{makeSpan("a", "z")},
				backups,
				layerToIterFactory,
				noSpanTargetSize,
				emptySpanFrontier,
				nil,
				true, /* useLink */
			)
			require.NoError(t, err)
			require.NotEmpty(t, cover)

			linked := linkedLayers(cover)
			expected := make(map[int32]bool)
			for _, l := range tt.expectLinked {
				expected[l] = true
			}
			for layer := range tt.layers {
				require.Equalf(t, expected[int32(layer)], linked[int32(layer)],
					"layer %d: unexpected UseLink", layer)
			}

			// With useLink=false, no layer is linked.
			coverNoLink, err := makeImportSpans(
				ctx,
				roachpb.Spans{makeSpan("a", "z")},
				backups,
				layerToIterFactory,
				noSpanTargetSize,
				emptySpanFrontier,
				nil,
				false, /* useLink */
			)
			require.NoError(t, err)
			require.NotEmpty(t, coverNoLink)
			require.Empty(t, linkedLayers(coverNoLink))
		})
	}
}

// TestUseLinkLevelLimit verifies the count-based link->ingest switch: when a
// chain has more than maxLevels layers, only the first maxLevels-1 are linked
// and the rest are ingested; chains within maxLevels are linked in full.
func TestUseLinkLevelLimit(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	ctx := context.Background()
	// Register nodelocal for early boot so its files are considered linkable
	// (linkSupportedForURI). Otherwise every file would fall back to ingest and
	// the count-based UseLink switch under test could not be exercised.
	defer nodelocal.ReplaceNodeLocalForTesting(t.TempDir())()
	tc, _, _, cleanupFn := backupRestoreTestSetup(t, singleNode, 2, InitManualReplication)
	defer cleanupFn()
	execCfg := tc.ApplicationLayer(0).ExecutorConfig().(sql.ExecutorConfig)

	c := makeCoverUtils(ctx, t, &execCfg)

	makeSpan := func(start, end string) roachpb.Span {
		return roachpb.Span{Key: roachpb.Key(start), EndKey: roachpb.Key(end)}
	}

	// makeBackups builds a chain of n layers, each with a single file covering
	// the whole span. If revLayer is in [0, n), that layer is marked as a
	// revision-history layer (which forces it and all layers above it to be
	// ingested); revLayer < 0 means no revision history.
	makeBackups := func(n, revLayer int) []backuppb.BackupManifest {
		backups := make([]backuppb.BackupManifest, n)
		for i := range backups {
			mvccFilter := backuppb.MVCCFilter_Latest
			if i == revLayer {
				mvccFilter = backuppb.MVCCFilter_All
			}
			backups[i] = backuppb.BackupManifest{
				Spans:      roachpb.Spans{makeSpan("a", "z")},
				StartTime:  hlc.Timestamp{WallTime: int64(i)},
				EndTime:    hlc.Timestamp{WallTime: int64(i + 1)},
				MVCCFilter: mvccFilter,
				Dir:        c.dir,
				Files: []backuppb.BackupManifest_File{
					{Span: makeSpan("a", "m"), Path: fmt.Sprintf("layer%d-file1", i)},
				},
			}
		}
		return backups
	}

	emptySpanFrontier, err := spanUtils.MakeFrontierAt(hlc.Timestamp{})
	require.NoError(t, err)

	// linkedLayers returns the set of layer indices that were linked in the cover.
	linkedLayers := func(cover []execinfrapb.RestoreSpanEntry) map[int32]bool {
		linked := make(map[int32]bool)
		for _, entry := range cover {
			for _, file := range entry.Files {
				if file.UseLink {
					linked[file.Layer] = true
				}
			}
		}
		return linked
	}

	testCases := []struct {
		name         string
		numLayers    int
		maxLevels    int
		revLayer     int // < 0 for no revision history
		expectLinked []int32
		expectIngest []int32
	}{
		{name: "within limit links all", numLayers: 6, maxLevels: 6, revLayer: -1,
			expectLinked: []int32{0, 1, 2, 3, 4, 5}},
		{name: "over limit links first maxLevels-1", numLayers: 8, maxLevels: 6, revLayer: -1,
			expectLinked: []int32{0, 1, 2, 3, 4}, expectIngest: []int32{5, 6, 7}},
		{name: "far over limit still links only maxLevels-1", numLayers: 30, maxLevels: 6, revLayer: -1,
			expectLinked: []int32{0, 1, 2, 3, 4},
			expectIngest: []int32{5, 10, 20, 29}},
		{name: "disabled links all", numLayers: 30, maxLevels: 0, revLayer: -1,
			expectLinked: []int32{0, 4, 5, 29}},
		// The switch to ingest is the lower bound of the count boundary and the
		// first revision-history layer.
		{name: "revision history below count boundary switches earlier",
			numLayers: 10, maxLevels: 6, revLayer: 3,
			expectLinked: []int32{0, 1, 2}, expectIngest: []int32{3, 4, 5, 9}},
		{name: "count boundary below revision history switches at count",
			numLayers: 10, maxLevels: 6, revLayer: 8,
			expectLinked: []int32{0, 1, 2, 3, 4}, expectIngest: []int32{5, 8, 9}},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			backups := makeBackups(tt.numLayers, tt.revLayer)
			layerToIterFactory, err := backupinfo.GetBackupManifestIterFactories(
				ctx, execCfg.DistSQLSrv.ExternalStorage, backups, nil, nil)
			require.NoError(t, err)

			cover, err := makeImportSpans(
				ctx,
				roachpb.Spans{makeSpan("a", "z")},
				backups,
				layerToIterFactory,
				noSpanTargetSize,
				emptySpanFrontier,
				nil,
				true, /* useLink */
				tt.maxLevels,
			)
			require.NoError(t, err)
			require.NotEmpty(t, cover)

			linked := linkedLayers(cover)
			for _, l := range tt.expectLinked {
				require.Truef(t, linked[l], "layer %d should be linked", l)
			}
			for _, l := range tt.expectIngest {
				require.Falsef(t, linked[l], "layer %d should be ingested (not linked)", l)
			}
		})
	}
}
