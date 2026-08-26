// Copyright 2018 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package cat

import (
	"context"
	"math"
	"time"

	"github.com/cockroachdb/cockroach/pkg/security/username"
	"github.com/cockroachdb/cockroach/pkg/sql/catalog/descpb"
	"github.com/cockroachdb/cockroach/pkg/sql/sem/tree"
	"github.com/cockroachdb/cockroach/pkg/sql/types"
	"github.com/cockroachdb/cockroach/pkg/util/hlc"
)

// Table is an interface to a database table, exposing only the information
// needed by the query optimizer.
//
// Both columns and indexes are grouped into three sets: public, write-only, and
// delete-only. When a column or index is added or dropped, it proceeds through
// each of the three states as that schema change is incrementally rolled out to
// the cluster without blocking ongoing queries. In the public state, reads,
// writes, and deletes are allowed. In the write-only state, only writes and
// deletes are allowed. Finally, in the delete-only state, only deletes are
// allowed. Further details about "online schema change" can be found in:
//
//	docs/RFCS/20151014_online_schema_change.md
//
// Calling code must take care to use the right collection of columns or
// indexes. Usually this should be the public collections, since most usages are
// read-only, but mutation operators generally need to consider non-public
// columns and indexes.
type Table interface {
	DataSource

	// IsVirtualTable returns true if this table is a special system table that
	// constructs its rows "on the fly" when it's queried. An example is the
	// information_schema tables.
	IsVirtualTable() bool

	// IsSystemTable returns true if this table is a special system table.
	IsSystemTable() bool

	// IsMaterializedView returns true if this table is actually a materialized
	// view. Materialized views are the same as tables in all aspects, other than
	// that they cannot be mutated.
	IsMaterializedView() bool

	// LookupColumnOrdinal returns the ordinal of the column with the given ID.
	LookupColumnOrdinal(colID descpb.ColumnID) (int, error)

	// ColumnCount returns the number of columns in the table. This includes
	// public columns, write-only columns, etc.
	ColumnCount() int

	// Column returns a Column interface to the column at the ith ordinal
	// position within the table, where i < ColumnCount. The Columns collections
	// is the union of all columns in all indexes. It may include mutation
	// columns. Mutation columns are in the process of being added or dropped
	// from the table, and may need to have default or computed values set when
	// inserting or updating rows. See this RFC for more details:
	//
	//   cockroachdb/cockroach/docs/RFCS/20151014_online_schema_change.md
	//
	Column(i int) *Column

	// IndexCount returns the number of public indexes defined on this table.
	// Public indexes are not currently being added or dropped from the table.
	// This method should be used when mutation columns can be ignored (the common
	// case). The returned indexes include the primary index, so the count is
	// always >= 1.
	// This count excludes secondary indexes that are not ready for reads yet.
	// Those are indexes that are created during a primary index swap and are not
	// usable until the new primary index goes public.
	IndexCount() int

	// WritableIndexCount returns the number of public and write-only indexes
	// defined on this table. Although write-only indexes are not visible, any
	// table mutation operations must still be applied to them. WritableIndexCount
	// is always >= IndexCount.
	WritableIndexCount() int

	// DeletableIndexCount returns the number of public, write-only, and
	// delete-only indexes defined on this table. DeletableIndexCount is always
	// >= WritableIndexCount.
	DeletableIndexCount() int

	// Index returns the ith index, where i < DeletableIndexCount. The table's
	// primary index is always the 0th index, and is always present (use
	// cat.PrimaryIndex to select it). The primary index corresponds to the
	// table's primary key. If a primary key was not explicitly specified, then
	// the system implicitly creates one based on a hidden rowid column. For
	// virtual tables, the primary index contains a single, synthesized column.
	Index(i IndexOrdinal) Index

	// StatisticCount returns the number of statistics available for the table.
	StatisticCount() int

	// Statistic returns the ith statistic, where i < StatisticCount.
	// The statistics must be ordered from new to old, according to the
	// CreatedAt() times.
	Statistic(i int) TableStatistic

	// CheckCount returns the number of check constraints present on the table.
	CheckCount() int

	// Check returns the ith check constraint, where i < CheckCount.
	Check(i int) CheckConstraint

	// FamilyCount returns the number of column families present on the table.
	// There is always at least one primary family (always family 0) where columns
	// go if they are not explicitly assigned to another family. The primary
	// family is the first family that was explicitly specified by the user, or
	// is a synthesized family if no families were explicitly specified.
	FamilyCount() int

	// Family returns the interface for the ith column family, where
	// i < FamilyCount.
	Family(i int) Family

	// OutboundForeignKeyCount returns the number of outbound foreign key
	// references (where this is the origin table).
	OutboundForeignKeyCount() int

	// OutboundForeignKey returns the ith outbound foreign key reference.
	OutboundForeignKey(i int) ForeignKeyConstraint

	// InboundForeignKeyCount returns the number of inbound foreign key references
	// (where this is the referenced table).
	InboundForeignKeyCount() int

	// InboundForeignKey returns the ith inbound foreign key reference.
	InboundForeignKey(i int) ForeignKeyConstraint

	// UniqueCount returns the number of unique constraints defined on this table.
	// Includes any unique constraints implied by unique indexes.
	UniqueCount() int

	// Unique returns the ith unique constraint defined on this table, where
	// i < UniqueCount.
	Unique(i UniqueOrdinal) UniqueConstraint

	// Zone returns a table's zone.
	Zone() Zone

	// IsPartitionAllBy returns true if this is a PARTITION ALL BY table. This
	// includes REGIONAL BY ROW tables.
	IsPartitionAllBy() bool

	// IsRefreshViewRequired returns true if the table is a materialized view
	// created with the NO DATA option and is yet to be refreshed. Accessing
	// such a view prior to running refresh returns an error.
	IsRefreshViewRequired() bool

	// HomeRegion returns the home region of the table, if any, for example if
	// a table is defined with LOCALITY REGIONAL BY TABLE.
	HomeRegion() (region string, ok bool)

	// IsGlobalTable returns true if the table is defined with LOCALITY GLOBAL.
	IsGlobalTable() bool

	// IsRegionalByRow returns true if the table is defined with LOCALITY REGIONAL
	// BY ROW.
	IsRegionalByRow() bool

	// IsMultiregion returns true if the table is a Multiregion table, defined
	// with one of the LOCALITY clauses.
	IsMultiregion() bool

	// HomeRegionColName returns the name of the crdb_internal_region column name
	// specifying the home region of each row in the table, if this table is a
	// REGIONAL BY ROW TABLE, otherwise "", false is returned.
	// This column is name `crdb_region` by default, but may be overridden with a
	// different name in a `REGIONAL BY ROW AS` DDL clause.
	HomeRegionColName() (colName string, ok bool)

	// RegionalByRowUsingConstraint returns the foreign-key constraint that is
	// used to look up the region for each row in a REGIONAL BY ROW table.
	// This is only set if the infer_rbr_region_col_using_constraint storage param
	// is set. If the storage param is not set, or if the table is not
	// REGIONAL BY ROW, RegionalByRowUsingConstraint returns nil.
	RegionalByRowUsingConstraint() ForeignKeyConstraint

	// GetDatabaseID returns the owning database id of the table, or zero, if the
	// owning database could not be determined.
	GetDatabaseID() descpb.ID

	// GetSchemaID returns the owning schema id of the table, or zero, if the
	// owning schema could not be determined.
	GetSchemaID() descpb.ID

	// IsHypothetical returns true if this is a hypothetical table (used when
	// searching for index recommendations).
	IsHypothetical() bool

	// TriggerCount returns the number of triggers present on the table.
	TriggerCount() int

	// Trigger returns the ith trigger, where i < TriggerCount.
	Trigger(i int) Trigger

	// IsRowLevelSecurityEnabled is true if policies should be applied during the query.
	IsRowLevelSecurityEnabled() bool

	// IsRowLevelSecurityForced is true if row-level security policies should be
	// applied to the table owner.
	IsRowLevelSecurityForced() bool

	// Owner returns the role that owns the table.
	Owner() username.SQLUsername

	// Policies returns all the policies defined for this table.
	Policies() *Policies

	// CanaryAndStableStatsDiffer returns true when the canary (newest) and
	// stable (second-newest) statistics for this table genuinely differ
	// within the canary window. This is used solely to gate canary/stable
	// experiment metric recording.
	CanaryAndStableStatsDiffer() bool

	// StatsCanaryWindow returns the configured canary window duration for
	// this table. A non-zero value means the table participates in canary
	// statistics rollout.
	StatsCanaryWindow() time.Duration

	// CanaryExpiration returns the timestamp at which this table's canary
	// window expires. Returns the empty timestamp if there is no active
	// canary window or canary and stable stats are already identical.
	CanaryExpiration() hlc.Timestamp
}

// CheckConstraint represents a check constraint on a table. Check constraints
// are user-defined restrictions on the content of each row in a table. For
// example, this check constraint ensures that only values greater than zero can
// be inserted into the table:
//
//	CREATE TABLE a (a INT CHECK (a > 0))
type CheckConstraint interface {
	// Constraint contains the SQL text of this check constraint.
	Constraint() string

	// Validated returns true if this check constraint has been validated.
	Validated() bool

	// ColumnCount returns the number of columns in this constraint.
	ColumnCount() int

	// ColumnOrdinal returns the table column ordinal of the ith column in this
	// constraint.
	ColumnOrdinal(i int) int

	// IsRLSConstraint is true if this is a constraint used to enforce
	// row-level security policies.
	IsRLSConstraint() bool
}

// TableStatistic is an interface to a table statistic. Each statistic is
// associated with a set of columns.
type TableStatistic interface {
	// CreatedAt indicates when the statistic was generated.
	CreatedAt() time.Time

	// ColumnCount is the number of columns the statistic pertains to.
	ColumnCount() int

	// ColumnOrdinal returns the column ordinal (see Table.Column) of the ith
	// column in this statistic, with 0 <= i < ColumnCount.
	ColumnOrdinal(i int) int

	// RowCount returns the estimated number of rows in the table.
	RowCount() uint64

	// DistinctCount returns the estimated number of distinct values on the
	// columns of the statistic. If there are multiple columns, each "value" is a
	// tuple with the values on each column.
	DistinctCount() uint64

	// NullCount returns the estimated number of rows which have a NULL value on
	// any column in the statistic.
	NullCount() uint64

	// AvgSize returns the estimated average number of bytes in all columns of
	// the statistic.
	AvgSize() uint64

	// Histogram returns a slice of histogram buckets, sorted by UpperBound.
	// It is only used for single-column stats (i.e., when ColumnCount() = 1),
	// and it represents the distribution of values for that column.
	// See HistogramBucket for more details.
	Histogram() []HistogramBucket

	// HistogramType returns the type that the histogram was created on. For
	// inverted index histograms, this will always return types.Bytes.
	HistogramType() *types.T

	// IsPartial returns true if this statistic was collected with USING EXTREMES
	// or with a WHERE clause.
	IsPartial() bool

	// IsMerged returns true if this statistic was created by merging a partial
	// and a full statistic.
	IsMerged() bool

	// IsForecast returns true if this statistic was created by forecasting.
	IsForecast() bool

	// IsAuto returns true if this statistic was collected automatically.
	IsAuto() bool
}

// HistogramBucket contains the data for a single histogram bucket. Note
// that NumEq, NumRange, and DistinctRange are floats so the statisticsBuilder
// can apply filters to the histogram.
type HistogramBucket struct {
	// NumEq is the estimated number of values equal to UpperBound.
	NumEq float64

	// NumRange is the estimated number of values between the upper bound of the
	// previous bucket and UpperBound (both boundaries are exclusive).
	// The first bucket should always have NumRange=0.
	NumRange float64

	// DistinctRange is the estimated number of distinct values between the upper
	// bound of the previous bucket and UpperBound (both boundaries are
	// exclusive). The first bucket should always have DistinctRange=0.
	DistinctRange float64

	// UpperBound is the upper bound of the bucket.
	UpperBound tree.Datum
}

// IsOuterBucket reports whether b is a sentinel bucket added by stats collection
// (see addOuterBuckets in pkg/sql/stats) to account for distinct values beyond
// the observed minimum and maximum: its upper bound is the column type's min or
// max and it holds no equal rows.
func (b *HistogramBucket) IsOuterBucket(
	ctx context.Context, cmpCtx tree.CompareContext, colType *types.T,
) bool {
	if b.NumEq != 0 {
		return false
	}
	// Use inequalities to be conservative, as addOuterBuckets does.
	if minVal, ok := MinValForHistogram(ctx, cmpCtx, colType, b.UpperBound); ok {
		if cmp, err := b.UpperBound.Compare(ctx, cmpCtx, minVal); err == nil && cmp <= 0 {
			return true
		}
	}
	if maxVal, ok := MaxValForHistogram(ctx, cmpCtx, colType, b.UpperBound); ok {
		if cmp, err := b.UpperBound.Compare(ctx, cmpCtx, maxVal); err == nil && cmp >= 0 {
			return true
		}
	}
	return false
}

// MinValForHistogram returns the minimum value of colType as used for histogram
// outer buckets: the INT2 or INT4 minimum for those widths, and otherwise the
// Min of d, a datum of that type. ok is false if the type has no minimum.
func MinValForHistogram(
	ctx context.Context, cmpCtx tree.CompareContext, colType *types.T, d tree.Datum,
) (tree.Datum, bool) {
	if colType.Family() == types.IntFamily {
		// TODO(yuzefovich): other types might need special handling too, but
		// it's less pressing to fix that.
		switch colType.Width() {
		case 16:
			return tree.NewDInt(tree.DInt(math.MinInt16)), true
		case 32:
			return tree.NewDInt(tree.DInt(math.MinInt32)), true
		}
	}
	return d.Min(ctx, cmpCtx)
}

// MaxValForHistogram is the counterpart of MinValForHistogram for the maximum.
func MaxValForHistogram(
	ctx context.Context, cmpCtx tree.CompareContext, colType *types.T, d tree.Datum,
) (tree.Datum, bool) {
	if colType.Family() == types.IntFamily {
		switch colType.Width() {
		case 16:
			return tree.NewDInt(tree.DInt(math.MaxInt16)), true
		case 32:
			return tree.NewDInt(tree.DInt(math.MaxInt32)), true
		}
	}
	return d.Max(ctx, cmpCtx)
}

// ForeignKeyConstraint represents a foreign key constraint. A foreign key
// constraint has an origin (or referencing) side and a referenced side. For
// example:
//
//	ALTER TABLE o ADD CONSTRAINT fk FOREIGN KEY (a,b) REFERENCES r(a,b)
//
// Here o is the origin table, r is the referenced table, and we have two pairs
// of columns: (o.a,r.a) and (o.b,r.b).
type ForeignKeyConstraint interface {
	// Name of the foreign key constraint.
	Name() string

	// OriginTableID returns the referencing table's stable identifier.
	OriginTableID() StableID

	// ReferencedTableID returns the referenced table's stable identifier.
	ReferencedTableID() StableID

	// ColumnCount returns the number of column pairs in this FK reference.
	ColumnCount() int

	// OriginColumnOrdinal returns the ith column ordinal (see Table.Column) in
	// the origin (referencing) table. The ID() of originTable must equal
	// OriginTable().
	OriginColumnOrdinal(originTable Table, i int) int

	// ReferencedColumnOrdinal returns the ith column ordinal (see Table.Column)
	// in the referenced table. The ID() of referencedTable must equal
	// ReferencedTable().
	ReferencedColumnOrdinal(referencedTable Table, i int) int

	// Validated is true if the reference is validated (i.e. we know that the
	// existing data satisfies the constraint). It is possible to set up a foreign
	// key constraint on existing tables without validating it, in which case we
	// cannot make any assumptions about the data. An unvalidated constraint still
	// needs to be enforced on new mutations.
	Validated() bool

	// MatchMethod returns the method used for comparing composite foreign keys.
	MatchMethod() tree.CompositeKeyMatchMethod

	// DeleteReferenceAction returns the action to be performed if the foreign key
	// constraint would be violated by a delete.
	DeleteReferenceAction() tree.ReferenceAction

	// UpdateReferenceAction returns the action to be performed if the foreign key
	// constraint would be violated by an update.
	UpdateReferenceAction() tree.ReferenceAction
}

// UniqueConstraint represents a uniqueness constraint. UniqueConstraints may
// or may not be enforced with a unique index. For example, the following
// statement creates a unique constraint on column a without a unique index:
//
//	ALTER TABLE t ADD CONSTRAINT u UNIQUE WITHOUT INDEX (a);
//
// In order to enforce this uniqueness constraint, the optimizer must add
// a uniqueness check as a postquery to any query that inserts into or updates
// column a.
type UniqueConstraint interface {
	// Name of the unique constraint.
	Name() string

	// TableID returns the stable identifier of the table on which this unique
	// constraint is defined.
	TableID() StableID

	// ColumnCount returns the number of columns in this constraint.
	ColumnCount() int

	// ColumnOrdinal returns the table column ordinal of the ith column in this
	// constraint.
	ColumnOrdinal(tab Table, i int) int

	// Predicate returns the partial predicate expression and true if the
	// constraint is a partial unique constraint. If it is not, the empty string
	// and false are returned.
	Predicate() (string, bool)

	// WithoutIndex is true if this unique constraint is not enforced by an index.
	WithoutIndex() bool

	// TombstoneIndexOrdinal returns the index ordinal of the index into which to write
	// tombstones for the enforcement of this uniqueness constraint, or -1 if this
	// constraint is not enforceable with tombstones. 'ok' is true if this constraint is
	// enforceable with tombstones, false otherwise.
	TombstoneIndexOrdinal() (_ IndexOrdinal, ok bool)

	// Validated is true if the constraint is validated (i.e. we know that the
	// existing data satisfies the constraint). It is possible to set up a unique
	// constraint on existing tables without validating it, in which case we
	// cannot make any assumptions about the data. An unvalidated constraint still
	// needs to be enforced on new mutations.
	Validated() bool

	// CanElideUniqueCheck returns true when WithoutIndex() returns
	// true and the uniqueness check for the constraint can be elided. This can
	// happen when the uniqueness is guaranteed by another index, or when the
	// skip_unique_checks storage parameter is set on the index. When true, the
	// optimizer will not plan uniqueness checks for mutations, and will assume
	// the unique constraint is satisfied when calculating functional
	// dependencies.
	CanElideUniqueCheck() bool
}

// UniqueOrdinal identifies a unique constraint (in the context of a Table).
type UniqueOrdinal = int

// UniqueOrdinals identifies a list of unique constraints (in the context of
// a Table).
type UniqueOrdinals = []UniqueOrdinal
