// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package copysegment

import (
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// registerRestoreSegments resumes registration from the durable Job, before
// dispatching any copy tasks. AddSegment preserves already-registered records.
func (c *Checker) registerRestoreSegments(job CopySegmentJob) error {
	snapshot, err := loadCopySnapshot(c.Ctx, job, c.SnapshotSource, c.Meta.ReadManifestIndexesWithIO)
	if err != nil {
		return err
	}
	sources := make(map[int64]*datapb.SegmentDescription, len(snapshot.Segments))
	for _, segment := range snapshot.Segments {
		sources[segment.GetSegmentId()] = segment
	}
	var sourceSchema *schemapb.CollectionSchema
	if snapshot.Collection != nil {
		sourceSchema = snapshot.Collection.GetSchema()
	}
	recipe := job.(*Job)
	for _, mapping := range job.GetIdMappings() {
		source := sources[mapping.GetSourceSegmentId()]
		if source == nil {
			return merr.WrapErrDataIntegrityMsg("restore source segment %d is absent from snapshot", mapping.GetSourceSegmentId())
		}
		channel, ok := recipe.GetChannelMapping()[source.GetChannelName()]
		if !ok {
			return merr.WrapErrDataIntegrityMsg("restore job has no mapping for source channel %s", source.GetChannelName())
		}
		var localSource *meta.SegmentInfo
		if !job.GetExternal() && c.Meta != nil && c.Meta.Segments != nil {
			localSource = c.Meta.GetSegment(c.Ctx, source.GetSegmentId())
		}
		resolvedStats := ResolveRestoreSegmentStats(source, localSource, sourceSchema)
		segment := RestoredSegmentInfo(
			source,
			job.GetCollectionId(),
			mapping.GetPartitionId(),
			mapping.GetTargetSegmentId(),
			channel,
			recipe.GetTransformStartAfterTimeticks()[channel],
			resolvedStats,
		)
		if err := c.Meta.AddSegment(c.Ctx, segment); err != nil {
			return err
		}
	}
	return nil
}

func RestoredSegmentInfo(source *datapb.SegmentDescription, collectionID, partitionID, segmentID int64, channel string, start uint64, stats *datapb.Statistics) *meta.SegmentInfo {
	startPos := proto.Clone(source.GetStartPosition()).(*msgpb.MsgPosition)
	dmlPos := proto.Clone(source.GetDmlPosition()).(*msgpb.MsgPosition)
	if startPos != nil {
		startPos.ChannelName = channel
	}
	if dmlPos != nil {
		dmlPos.ChannelName = channel
	}
	return meta.NewSegmentInfo(&datapb.SegmentInfo{
		ID: segmentID, CollectionID: collectionID, PartitionID: partitionID,
		InsertChannel: channel, NumOfRows: source.GetNumOfRows(),
		State: commonpb.SegmentState_Importing, IsImporting: true,
		MaxRowNum: Params.DataCoordCfg.SegmentMaxSize.GetAsInt64(),
		Level:     source.GetSegmentLevel(), LastExpireTime: math.MaxUint64,
		StartPosition: startPos, DmlPosition: dmlPos,
		StorageVersion: source.GetStorageVersion(), IsSorted: source.GetIsSorted(),
		CommitTimestamp: source.GetCommitTimestamp(), TransformStartAfterTimetick: start,
		Stats: clonePortableStats(stats),
	})
}

func clonePortableStats(stats *datapb.Statistics) *datapb.Statistics {
	if stats == nil {
		return nil
	}
	cloned := proto.Clone(stats).(*datapb.Statistics)
	cloned.FieldLogicalSizes = nil
	return cloned
}

// RequiresRestoreInsertStats reports whether a restored segment needs
// insert-byte statistics preserved or reconstructed beyond FieldBinlog arrays.
func RequiresRestoreInsertStats(storageVersion int64, level datapb.SegmentLevel, numOfRows int64) bool {
	return storageVersion >= storage.StorageV3 && level != datapb.SegmentLevel_L0 && numOfRows > 0
}

// ResolveAuthoritativeSegmentStats returns real Statistics for a snapshot
// segment from either SegmentDescription.Stats or a same-cluster local source
// at the exact same pinned manifest revision. It never fabricates estimates.
func ResolveAuthoritativeSegmentStats(
	source *datapb.SegmentDescription,
	localSource *meta.SegmentInfo,
) *datapb.Statistics {
	requiresInsert := RequiresRestoreInsertStats(source.GetStorageVersion(), source.GetSegmentLevel(), source.GetNumOfRows())
	requiresL0Delta := source.GetStorageVersion() >= storage.StorageV3 &&
		source.GetSegmentLevel() == datapb.SegmentLevel_L0 &&
		len(source.GetDeltalogs()) == 0

	if srcStats := source.GetStats(); srcStats != nil {
		if (!requiresInsert && !requiresL0Delta) ||
			(requiresInsert && srcStats.GetInsertBinlogSize() > 0) ||
			(requiresL0Delta && hasDeltaStats(srcStats)) {
			return clonePortableStats(srcStats)
		}
	}

	if (requiresInsert || requiresL0Delta) &&
		localSource != nil &&
		source.GetManifestPath() != "" &&
		packed.SameManifestPath(localSource.GetManifestPath(), source.GetManifestPath()) {
		localStats := localSource.EnsureStats()
		if (requiresInsert && localStats.GetInsertBinlogSize() > 0) ||
			(requiresL0Delta && hasDeltaStats(localStats)) {
			return clonePortableStats(localStats)
		}
	}

	return nil
}

// ResolveRestoreSegmentStats resolves authoritative Statistics first and falls
// back to a schema-based insert-size estimate for legacy manifest-only V3
// snapshots that predate SegmentDescription.Stats.
func ResolveRestoreSegmentStats(
	source *datapb.SegmentDescription,
	localSource *meta.SegmentInfo,
	schema *schemapb.CollectionSchema,
) *datapb.Statistics {
	if stats := ResolveAuthoritativeSegmentStats(source, localSource); stats != nil {
		return stats
	}
	if !RequiresRestoreInsertStats(source.GetStorageVersion(), source.GetSegmentLevel(), source.GetNumOfRows()) {
		return nil
	}
	estimatedInsertSize := estimateRestoreInsertSize(schema, source.GetNumOfRows())
	if estimatedInsertSize <= 0 {
		return nil
	}
	reconstructed := storage.BuildStatsFromFieldBinlogs(
		nil,
		source.GetStatslogs(),
		source.GetBm25Statslogs(),
		source.GetDeltalogs(),
	)
	reconstructed.InsertBinlogSize = estimatedInsertSize
	return reconstructed
}

func estimateRestoreInsertSize(schema *schemapb.CollectionSchema, numOfRows int64) int64 {
	if schema == nil || numOfRows <= 0 {
		return 0
	}
	bytesPerRow, err := typeutil.EstimateSizePerRecord(schema)
	if err != nil || bytesPerRow <= 0 {
		return 0
	}
	perRow := int64(bytesPerRow)
	if numOfRows > math.MaxInt64/perRow {
		return math.MaxInt64
	}
	return perRow * numOfRows
}

func hasDeltaStats(stats *datapb.Statistics) bool {
	return stats.GetDeltaBinlogSize() > 0 || stats.GetDeleteNumRows() > 0 || stats.GetDeltaBinlogCount() > 0
}

// MergeRestoreDeltaStats incrementally folds added deltalogs into stats without
// resetting previously accumulated manifest-owned delta counters.
func MergeRestoreDeltaStats(stats *datapb.Statistics, addedDeltalogs []*datapb.FieldBinlog) {
	if stats == nil || len(addedDeltalogs) == 0 {
		return
	}
	deltaInc := storage.BuildStatsFromFieldBinlogs(nil, nil, nil, addedDeltalogs)
	stats.DeltaBinlogSize += deltaInc.GetDeltaBinlogSize()
	stats.DeltaBinlogCount += deltaInc.GetDeltaBinlogCount()
	stats.DeleteNumRows += deltaInc.GetDeleteNumRows()
	if tsFrom := deltaInc.GetDeltaTimestampFrom(); tsFrom != 0 && (stats.DeltaTimestampFrom == 0 || tsFrom < stats.DeltaTimestampFrom) {
		stats.DeltaTimestampFrom = tsFrom
	}
	if tsTo := deltaInc.GetDeltaTimestampTo(); tsTo > stats.DeltaTimestampTo {
		stats.DeltaTimestampTo = tsTo
	}
}
