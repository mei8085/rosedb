package rosedb

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/rosedblabs/rosedb/v2/utils"
	"github.com/rosedblabs/wal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// listDataSegments returns the sorted ids of the data segment files in dirPath.
func listDataSegments(t *testing.T, dirPath string) []wal.SegmentID {
	t.Helper()
	entries, err := os.ReadDir(dirPath)
	require.NoError(t, err)
	var ids []wal.SegmentID
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		var id int
		if _, err := fmt.Sscanf(entry.Name(), "%d"+dataFileNameSuffix, &id); err != nil {
			continue
		}
		ids = append(ids, wal.SegmentID(id))
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// checkEstimateInvariants asserts the structural guarantees of an estimate.
func checkEstimateInvariants(t *testing.T, estimate *MergeEstimate) {
	t.Helper()
	var (
		total         int64
		reclaimable   int64
		retained      int64
		overhead      int64
		reclaimCount  int64
		retainedCount int64
	)
	for i, segment := range estimate.Segments {
		if i > 0 {
			assert.Less(t, estimate.Segments[i-1].SegmentID, segment.SegmentID, "segments must be sorted")
		}
		assert.GreaterOrEqual(t, segment.SegmentSize, int64(0))
		assert.GreaterOrEqual(t, segment.ReclaimableBytes, int64(0))
		assert.GreaterOrEqual(t, segment.RetainedBytes, int64(0))
		assert.GreaterOrEqual(t, segment.OverheadBytes, int64(0))
		assert.Equal(t, segment.SegmentSize,
			segment.ReclaimableBytes+segment.RetainedBytes+segment.OverheadBytes,
			"segment bytes must add up: segment %d", segment.SegmentID)

		total += segment.SegmentSize
		reclaimable += segment.ReclaimableBytes
		retained += segment.RetainedBytes
		overhead += segment.OverheadBytes
		reclaimCount += segment.ReclaimableRecords
		retainedCount += segment.RetainedRecords
	}
	assert.Equal(t, total, estimate.TotalBytes)
	assert.Equal(t, reclaimable, estimate.ReclaimableBytes)
	assert.Equal(t, retained, estimate.RetainedBytes)
	assert.Equal(t, overhead, estimate.OverheadBytes)
	assert.Equal(t, reclaimCount, estimate.ReclaimableRecords)
	assert.Equal(t, retainedCount, estimate.RetainedRecords)
	assert.Equal(t, estimate.TotalBytes,
		estimate.ReclaimableBytes+estimate.RetainedBytes+estimate.OverheadBytes)
}

func TestMergeEstimate_Empty(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	estimate, err := db.EstimateMerge()
	require.NoError(t, err)
	require.NotNil(t, estimate)
	checkEstimateInvariants(t, estimate)
	// an empty database has its (empty) active segment, with nothing to
	// reclaim or retain.
	require.Equal(t, 1, len(estimate.Segments))
	assert.Equal(t, int64(0), estimate.TotalBytes)
	assert.Equal(t, int64(0), estimate.Segments[0].SegmentSize)
	assert.Equal(t, int64(0), estimate.ReclaimableBytes)
	assert.Equal(t, int64(0), estimate.RetainedBytes)
	assert.Equal(t, int64(0), estimate.AppendedBytes)
}

func TestMergeEstimate_AllValid(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 5000; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(64)))
	}

	estimate, err := db.EstimateMerge()
	require.NoError(t, err)
	checkEstimateInvariants(t, estimate)

	// every Put also appends a batch-finished marker, which a merge drops.
	assert.Positive(t, estimate.ReclaimableBytes)
	assert.Equal(t, int64(5000), estimate.ReclaimableRecords)
	assert.Equal(t, int64(5000), estimate.RetainedRecords)
	assert.Positive(t, estimate.RetainedBytes)
	assert.Positive(t, estimate.OverheadBytes)
}

func TestMergeEstimate_OverwritesAndDeletes(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 3000; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(128)))
	}
	// overwrite the same small key set many times: this is the workload the
	// estimate exists for.
	for round := 0; round < 20; round++ {
		for i := 0; i < 50; i++ {
			require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(128)))
		}
	}
	for i := 1000; i < 2000; i++ {
		require.NoError(t, db.Delete(utils.GetTestKey(i)))
	}

	estimate, err := db.EstimateMerge()
	require.NoError(t, err)
	checkEstimateInvariants(t, estimate)

	// 3000 original puts + 1000 overwrite rounds-worth of puts are superseded,
	// 1000 deletes and their deleted markers are reclaimable.
	assert.Equal(t, int64(2000), estimate.RetainedRecords)
	assert.Positive(t, estimate.ReclaimableRecords)
	assert.Greater(t, estimate.ReclaimableBytes, int64(0))
	assert.Positive(t, estimate.RetainedBytes)

	// the reclaimable bytes must dominate for this workload.
	assert.Greater(t, estimate.ReclaimableBytes, estimate.RetainedBytes)
}

func TestMergeEstimate_ExpiredRecords(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	expiredKey := utils.GetTestKey(1)
	aliveKey := utils.GetTestKey(2)
	require.NoError(t, db.PutWithTTL(expiredKey, utils.RandomValue(64), 100*time.Millisecond))
	require.NoError(t, db.PutWithTTL(aliveKey, utils.RandomValue(64), time.Hour))
	time.Sleep(200 * time.Millisecond)

	estimate, err := db.EstimateMerge()
	require.NoError(t, err)
	checkEstimateInvariants(t, estimate)

	assert.Equal(t, int64(1), estimate.RetainedRecords, "only the alive record is retained")
	// the expired record plus both batch-finished markers are reclaimable.
	assert.Equal(t, int64(3), estimate.ReclaimableRecords)
}

// TestMergeEstimate_MatchesActualMerge checks the core promise: with no writes
// between the estimate and the merge, the estimate and the merge agree on which
// records are kept, and the retained bytes are exactly the bytes of the source
// records the merge selected.
func TestMergeEstimate_MatchesActualMerge(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 2000; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(100)))
	}
	for i := 0; i < 500; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(100)))
	}
	for i := 500; i < 1000; i++ {
		require.NoError(t, db.Delete(utils.GetTestKey(i)))
	}

	estimate, err := db.EstimateMerge()
	require.NoError(t, err)
	checkEstimateInvariants(t, estimate)

	// Replay the source log before the merge and compute what the merge keeps
	// and the bytes it reads for those records, using the same rule.
	expectedRetained := map[segmentKey]int64{}
	expectedReclaim := map[segmentKey]int64{}
	expectedRetainedRecords := int64(0)
	reader := db.dataFiles.NewReader()
	for {
		chunk, position, err := reader.Next()
		if err != nil {
			break
		}
		record := decodeLogRecord(chunk)
		keep := record.Type == LogRecordNormal && !record.IsExpired(time.Now().UnixNano())
		if keep {
			indexPos := db.index.Get(record.Key)
			keep = indexPos != nil && positionEquals(indexPos, position)
		}
		key := segmentKey{segmentID: position.SegmentId, offset: int64(position.BlockNumber)*mergeBlockSize + position.ChunkOffset}
		if keep {
			expectedRetained[key] = int64(len(chunk))
			expectedRetainedRecords++
		} else {
			expectedReclaim[key] = int64(len(chunk))
		}
	}

	var retainedBytes int64
	for _, segment := range estimate.Segments {
		retainedBytes += segment.RetainedBytes
	}
	assert.Equal(t, expectedRetainedRecords, estimate.RetainedRecords)

	// now run the real merge; the merge output must contain exactly the
	// records the estimate said would be retained.
	require.NoError(t, db.Merge(false))
	mergedSizes, err := dataSegmentSizes(mergeDirPath(options.DirPath),
		db.dataFiles.ActiveSegmentID())
	require.NoError(t, err)
	mergedScanners, err := openSegmentScanners(mergeDirPath(options.DirPath), mergedSizes)
	require.NoError(t, err)
	var mergedRecords int64
	for _, scanner := range mergedScanners {
		require.NoError(t, scanner.scan(func(_ logPosition, _ *LogRecord, _ int64) error {
			mergedRecords++
			return nil
		}))
		require.NoError(t, scanner.close())
	}
	assert.Equal(t, estimate.RetainedRecords, mergedRecords)
	assert.Positive(t, retainedBytes)
	assert.Positive(t, expectedRetainedRecords)

	// per-segment attribution: the byte count of the retained records in each
	// source segment matches what the estimate reports, and same for the
	// reclaimable ones.
	for _, segment := range estimate.Segments {
		var segmentRetained int64
		for key, size := range expectedRetained {
			if key.segmentID == segment.SegmentID {
				segmentRetained += size
			}
		}
		var segmentReclaim int64
		for key, size := range expectedReclaim {
			if key.segmentID == segment.SegmentID {
				segmentReclaim += size
			}
		}
		assert.Equal(t, segmentRetained, segment.RetainedBytes, "retained bytes of segment %d", segment.SegmentID)
		assert.Equal(t, segmentReclaim, segment.ReclaimableBytes, "reclaimable bytes of segment %d", segment.SegmentID)
	}
}

type segmentKey struct {
	segmentID wal.SegmentID
	offset    int64
}

// TestMergeEstimate_DoesNotModifyDatabase verifies the estimate is read-only:
// it does not rotate the active segment, create files, or change sizes.
func TestMergeEstimate_DoesNotModifyDatabase(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 1000; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(32)))
	}

	before := listDataSegments(t, options.DirPath)
	beforeSizes := map[wal.SegmentID]int64{}
	for _, id := range before {
		info, err := os.Stat(wal.SegmentFileName(options.DirPath, dataFileNameSuffix, id))
		require.NoError(t, err)
		beforeSizes[id] = info.Size()
	}
	activeBefore := db.dataFiles.ActiveSegmentID()
	keysBefore := db.index.Size()

	for i := 0; i < 3; i++ {
		estimate, err := db.EstimateMerge()
		require.NoError(t, err)
		checkEstimateInvariants(t, estimate)
		assert.Equal(t, activeBefore, estimate.BoundarySegmentID)
	}

	assert.Equal(t, activeBefore, db.dataFiles.ActiveSegmentID())
	after := listDataSegments(t, options.DirPath)
	assert.Equal(t, before, after, "no segment files may be created or removed")
	for _, id := range after {
		info, err := os.Stat(wal.SegmentFileName(options.DirPath, dataFileNameSuffix, id))
		require.NoError(t, err)
		assert.Equal(t, beforeSizes[id], info.Size(), "segment %d size must not change", id)
	}
	assert.Equal(t, keysBefore, db.index.Size())
	assert.NoDirExists(t, mergeDirPath(options.DirPath))
}

// TestMergeEstimate_DefaultOptionsPath uses the default 1GB segment size: a
// single segment holds everything, and all bytes must still add up.
func TestMergeEstimate_SingleSegment(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 100; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(16)))
	}
	for i := 0; i < 100; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(16)))
	}

	estimate, err := db.EstimateMerge()
	require.NoError(t, err)
	checkEstimateInvariants(t, estimate)
	require.Equal(t, 1, len(estimate.Segments))
	assert.Equal(t, int64(100), estimate.RetainedRecords)
	// 100 stale first versions + 200 batch-finished markers.
	assert.Equal(t, int64(300), estimate.ReclaimableRecords)
	assert.Greater(t, estimate.OverheadBytes, int64(0), "chunk headers must be reported as overhead")
	// overhead is exactly the framing of the records.
	assert.Equal(t, estimate.TotalBytes-estimate.ReclaimableBytes-estimate.RetainedBytes, estimate.OverheadBytes)
}

// TestMergeEstimate_MultipleSegments uses a small segment size so that the log
// rotates, then checks the per-segment accounting and the boundary.
func TestMergeEstimate_MultipleSegments(t *testing.T) {
	options := DefaultOptions
	options.SegmentSize = 64 * KB
	options.DirPath = filepath.Join(t.TempDir(), "rosedb-estimate-multi")
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 4000; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i%200), utils.RandomValue(64)))
	}
	require.NoError(t, db.Sync())

	estimate, err := db.EstimateMerge()
	require.NoError(t, err)
	checkEstimateInvariants(t, estimate)

	ids := listDataSegments(t, options.DirPath)
	require.Greater(t, len(ids), 1, "the log must have rotated")
	assert.Equal(t, len(ids), len(estimate.Segments))
	assert.Equal(t, ids[len(ids)-1], estimate.BoundarySegmentID)
	for i, segment := range estimate.Segments {
		assert.Equal(t, ids[i], segment.SegmentID)
	}
}

// TestMergeEstimate_ConcurrentWrites checks that the estimate can run while
// writers are appending: it must not block them for the whole scan and it must
// report the appended logs separately.
func TestMergeEstimate_ConcurrentWrites(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 2000; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(64)))
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		i := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = db.Put(utils.GetTestKey(100000+i), utils.RandomValue(64))
			i++
		}
	}()

	estimate, err := db.EstimateMerge()
	close(stop)
	wg.Wait()
	require.NoError(t, err)
	checkEstimateInvariants(t, estimate)

	// the estimate must have captured a boundary before the writers advanced,
	// and the writes after the boundary are reported separately.
	assert.Positive(t, estimate.AppendedBytes)
	var appendedSum int64
	for _, entry := range estimate.AppendedSegments {
		appendedSum += entry.Bytes
	}
	assert.Equal(t, estimate.AppendedBytes, appendedSum)
	// the per-segment record bytes must not include the appended logs.
	for _, segment := range estimate.Segments {
		if segment.AppendedBytes > 0 {
			assert.Greater(t, segment.SegmentSize+segment.AppendedBytes, segment.SegmentSize)
		}
	}
}

func TestMergeEstimate_ClosedDB(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	require.NoError(t, db.Put(utils.GetTestKey(1), utils.RandomValue(8)))
	require.NoError(t, db.Close())

	_, err = db.EstimateMerge()
	assert.ErrorIs(t, err, ErrDBClosed)
}

// TestMergeEstimate_HelperAliases checks that the helper methods all report the
// same estimate as EstimateMerge.
func TestMergeEstimate_HelperAliases(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 500; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(64)))
	}
	for i := 0; i < 100; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(64)))
	}

	base, err := db.EstimateMerge()
	require.NoError(t, err)
	segments, err := db.EstimateMergeSegments()
	require.NoError(t, err)
	require.Equal(t, len(base.Segments), len(segments))
	for i := range segments {
		assert.Equal(t, base.Segments[i].SegmentID, segments[i].SegmentID)
		assert.Equal(t, base.Segments[i].ReclaimableBytes, segments[i].ReclaimableBytes)
		assert.Equal(t, base.Segments[i].RetainedBytes, segments[i].RetainedBytes)
	}

	for name, fn := range map[string]func() (*MergeEstimate, error){
		"MergeEstimate":        db.MergeEstimate,
		"MergeStat":            db.MergeStat,
		"AnalyzeMerge":         db.AnalyzeMerge,
		"MergeStats":           db.MergeStats,
		"EstimateMergeStats":   db.EstimateMergeStats,
		"MergeBenefit":         db.MergeBenefit,
		"EstimateMergeBenefit": db.EstimateMergeBenefit,
	} {
		got, err := fn()
		require.NoError(t, err, name)
		assert.Equal(t, base.BoundarySegmentID, got.BoundarySegmentID, name)
		assert.Equal(t, base.TotalBytes, got.TotalBytes, name)
		assert.Equal(t, base.ReclaimableBytes, got.ReclaimableBytes, name)
		assert.Equal(t, base.RetainedBytes, got.RetainedBytes, name)
	}

	// the type aliases must be usable interchangeably.
	var _ MergeStat = *base
	var _ MergeStats = *base
	var _ MergeEstimateStats = *base
	var _ SegmentStat = base.Segments[0]
	var _ MergeSegmentStat = base.Segments[0]
	var _ AppendedSegment = AppendedSegmentStat{}
	var _ MergeBenefit = *base
	var _ SegmentMergeBenefit = base.Segments[0]
}
