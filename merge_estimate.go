package rosedb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"time"

	"github.com/rosedblabs/rosedb/v2/index"
	"github.com/rosedblabs/wal"
)

// The WAL stores records inside fixed size blocks. A record may span several
// blocks and every piece is preceded by a chunk header. These constants mirror
// the on-disk layout of the wal package; the merge estimate parses the log
// itself so that it can read a frozen prefix of a segment while writers keep
// appending to it.
const (
	// mergeChunkHeaderSize is the size of the header preceding every chunk:
	// 4 bytes checksum, 2 bytes payload length and 1 byte chunk type.
	mergeChunkHeaderSize = 7
	// mergeBlockSize is the fixed block size of the segment files.
	mergeBlockSize = 32 * KB

	// mergeChunkTypeFull and mergeChunkTypeLast are the chunk types that end a
	// record; first and middle chunks are continued by the next block.
	mergeChunkTypeFull = 0
	mergeChunkTypeLast = 3
)

// SegmentMergeStat describes how a single log segment would be treated by a
// merge, at the merge boundary the estimate was computed for.
//
// The bytes of the segment are split into the bytes of the records a merge
// would drop (ReclaimableBytes) and the bytes of the records it would keep
// (RetainedBytes), both measured as the record bytes are stored in this
// segment. Every other byte of the segment - chunk headers, block padding and
// any framing the WAL adds around records - is reported separately in
// OverheadBytes, so that:
//
//	SegmentSize == ReclaimableBytes + RetainedBytes + OverheadBytes
//
// Logs appended after the boundary snapshot are not part of any of those three
// fields; they are measured separately in AppendedBytes.
type SegmentMergeStat struct {
	// SegmentID is the id of the log segment.
	SegmentID wal.SegmentID
	// SegmentSize is the size of the segment file at the merge boundary.
	SegmentSize int64

	// ReclaimableBytes is the number of record bytes a merge would drop from
	// this segment: stale records superseded by a newer write, deleted
	// records, expired records and batch-finished markers.
	ReclaimableBytes int64
	// RetainedBytes is the number of record bytes a merge would keep and
	// rewrite: records that are still the latest version of their key and
	// have not expired.
	RetainedBytes int64
	// OverheadBytes is the segment framing overhead: chunk headers, block
	// padding and any trailing bytes that do not belong to a record. It is
	// reported separately from the record bytes.
	OverheadBytes int64

	// ReclaimableRecords is the number of records backing ReclaimableBytes.
	ReclaimableRecords int64

	// RetainedRecords is the number of records backing RetainedBytes.
	RetainedRecords int64

	// AppendedBytes is the number of bytes appended to this segment after the
	// boundary snapshot. It is only non-zero for the segment that was active
	// when the estimate started.
	AppendedBytes int64
}

// MergeSegmentStat is an alias of SegmentMergeStat.
type MergeSegmentStat = SegmentMergeStat

// SegmentMergeBenefit is an alias of SegmentMergeStat.
type SegmentMergeBenefit = SegmentMergeStat

// SegmentStat is an alias of SegmentMergeStat.
type SegmentStat = SegmentMergeStat

// AppendedSegmentStat reports the log bytes that were appended after the merge
// boundary snapshot. Appended logs are measured separately from the estimated
// reclaimable and retained bytes.
type AppendedSegmentStat struct {
	// SegmentID is the id of the log segment.
	SegmentID wal.SegmentID

	// Bytes is the number of bytes appended to the segment after the boundary
	// snapshot. For a segment created after the estimate started this is the
	// whole segment size.
	Bytes int64
}

// AppendedSegment is an alias of AppendedSegmentStat.
type AppendedSegment = AppendedSegmentStat

// MergeEstimate is the result of EstimateMerge.
//
// It is a point-in-time, read-only estimate of what a merge would do to the
// log segments that exist when the estimate starts (the merge boundary).
// Nothing is rewritten, rotated or persisted by computing it.
type MergeEstimate struct {
	// BoundarySegmentID is the highest segment id included in the estimate,
	// i.e. the active segment at the time the estimate started. A merge
	// started at that moment would rotate the log and merge exactly this set
	// of segments.
	BoundarySegmentID wal.SegmentID

	// Segments contains one entry per segment inside the boundary, sorted by
	// segment id in ascending order.
	Segments []SegmentMergeStat

	// ReclaimableBytes is the total number of record bytes a merge would drop.
	ReclaimableBytes int64

	// RetainedBytes is the total number of record bytes a merge would keep.
	RetainedBytes int64

	// OverheadBytes is the total segment framing overhead.
	OverheadBytes int64

	// TotalBytes is the total size of the segments inside the boundary:
	// TotalBytes == ReclaimableBytes + RetainedBytes + OverheadBytes.
	TotalBytes int64

	// ReclaimableRecords is the total number of records a merge would drop.
	ReclaimableRecords int64

	// RetainedRecords is the total number of records a merge would keep.
	RetainedRecords int64

	// AppendedBytes is the total number of log bytes appended after the
	// boundary snapshot. Those writes are not part of the fields above.
	AppendedBytes int64

	// AppendedSegments reports the appended bytes per segment. It contains the
	// boundary's active segment when it grew, plus every segment created after
	// the estimate started.
	AppendedSegments []AppendedSegmentStat
}

// MergeStat is an alias of MergeEstimate.
type MergeStat = MergeEstimate

// MergeStats is an alias of MergeEstimate.
type MergeStats = MergeEstimate

// MergeEstimateStats is an alias of MergeEstimate.
type MergeEstimateStats = MergeEstimate

// MergeBenefit is an alias of MergeEstimate: the estimate is the benefit a
// merge is expected to bring, per log segment.
type MergeBenefit = MergeEstimate

// EstimateMerge returns an estimate of the benefit of merging the database,
// per log segment: how many record bytes a merge would reclaim and how many it
// would have to retain.
//
// The estimate follows the same boundary as a merge started at the same
// moment: it covers all the segments up to the current active segment id, and
// it decides which records are retained with the same rule as doMerge - a
// record is kept only if it is a normal record, has not expired at the
// boundary, and the index still points at that very record. Every other record
// (stale overwrites, deletes, expired entries, batch-finished markers) is
// counted as reclaimable. Consequently, when no writes happen between this
// call and a subsequent Merge, the two agree on which records are kept and how
// many record bytes are attributed to every source segment, and the segment
// framing overhead is reported separately.
//
// Writes appended after the estimate starts are not mixed into the per-segment
// numbers: they are reported separately in AppendedBytes and
// AppendedSegments. Computing the estimate does not rotate the active segment,
// does not create or modify any file, and does not touch the index. The
// database lock is only held long enough to capture the merge boundary, the
// segment sizes and to open read-only descriptors on the segments; walking the
// index and scanning the segments happen without it, so other writers do not
// wait for the statistics.
//
// Because writers keep going while the index is walked, a key rewritten after
// the boundary may have its older version counted as reclaimable instead of
// retained; the newer version belongs to the appended logs, which are reported
// separately. With no concurrent writes the attribution is exact.
func (db *DB) EstimateMerge() (*MergeEstimate, error) {
	// Capture the merge boundary, the segment sizes and the index reference
	// under the read lock: writers cannot append while the lock is held, so the
	// boundary and every size describe one consistent point in time. Opening
	// the descriptors here also means a concurrent merge that later replaces or
	// removes a segment cannot invalidate the scan: the open descriptor keeps
	// reading the frozen content.
	db.mu.RLock()
	if db.closed {
		db.mu.RUnlock()
		return nil, ErrDBClosed
	}
	boundary := db.dataFiles.ActiveSegmentID()
	dirPath := db.options.DirPath
	sizes, err := dataSegmentSizes(dirPath, boundary)
	if err != nil {
		db.mu.RUnlock()
		return nil, err
	}
	// keep a reference to the indexer: a merge/reopen may swap db.index later,
	// but this one keeps describing the segments being scanned.
	idx := db.index
	// The descriptors are opened while the lock is held: a merge that replaces
	// the data files takes the write lock, so the files cannot disappear
	// between listing them and opening them. From here on the scan is fully
	// decoupled from the live files and needs no lock.
	scanners, err := openSegmentScanners(dirPath, sizes)
	db.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, scanner := range scanners {
			_ = scanner.close()
		}
	}()
	now := time.Now().UnixNano()

	estimate, err := estimateMergeSegments(boundary, now, idx, scanners)
	if err != nil {
		return nil, err
	}

	// measure the logs appended after the boundary snapshot, per segment.
	appended, appendedBytes, err := measureAppendedSegments(dirPath, sizes)
	if err != nil {
		return nil, err
	}
	estimate.AppendedSegments = appended
	estimate.AppendedBytes = appendedBytes
	for _, entry := range appended {
		for i := range estimate.Segments {
			if estimate.Segments[i].SegmentID == entry.SegmentID {
				estimate.Segments[i].AppendedBytes = entry.Bytes
				break
			}
		}
	}

	return estimate, nil
}

// MergeEstimate is an alias of EstimateMerge.
func (db *DB) MergeEstimate() (*MergeEstimate, error) {
	return db.EstimateMerge()
}

// MergeStat is an alias of EstimateMerge.
func (db *DB) MergeStat() (*MergeEstimate, error) {
	return db.EstimateMerge()
}

// AnalyzeMerge is an alias of EstimateMerge.
func (db *DB) AnalyzeMerge() (*MergeEstimate, error) {
	return db.EstimateMerge()
}

// MergeStats is an alias of EstimateMerge.
func (db *DB) MergeStats() (*MergeEstimate, error) {
	return db.EstimateMerge()
}

// EstimateMergeStats is an alias of EstimateMerge.
func (db *DB) EstimateMergeStats() (*MergeEstimate, error) {
	return db.EstimateMerge()
}

// MergeBenefit is an alias of EstimateMerge.
func (db *DB) MergeBenefit() (*MergeEstimate, error) {
	return db.EstimateMerge()
}

// EstimateMergeBenefit is an alias of EstimateMerge.
func (db *DB) EstimateMergeBenefit() (*MergeEstimate, error) {
	return db.EstimateMerge()
}

// EstimateMergeSegments returns only the per-segment part of EstimateMerge.
func (db *DB) EstimateMergeSegments() ([]SegmentMergeStat, error) {
	estimate, err := db.EstimateMerge()
	if err != nil {
		return nil, err
	}
	return estimate.Segments, nil
}

// logPosition identifies the start of a record inside the log.
type logPosition struct {
	segmentID wal.SegmentID
	offset    int64
}

// estimateMergeSegments reads the frozen prefix of every segment inside the
// boundary and attributes the bytes of every record to the segment that stores
// it. It applies the same retention rule as doMerge: a record is retained when
// it is the normal, unexpired record the index currently points at.
func estimateMergeSegments(
	boundary wal.SegmentID,
	now int64,
	idx index.Indexer,
	scanners []*segmentScanner,
) (*MergeEstimate, error) {
	estimate := &MergeEstimate{BoundarySegmentID: boundary}
	for _, scanner := range scanners {
		stat := SegmentMergeStat{SegmentID: scanner.id, SegmentSize: scanner.size}
		err := scanner.scan(func(ref logPosition, meta *LogRecord, recordSize int64) error {
			if mergeEstimateRetains(idx, meta, ref, now) {
				stat.RetainedBytes += recordSize
				stat.RetainedRecords++
			} else {
				stat.ReclaimableBytes += recordSize
				stat.ReclaimableRecords++
			}
			return nil
		})
		if err != nil {
			return nil, err
		}

		stat.OverheadBytes = stat.SegmentSize - stat.RetainedBytes - stat.ReclaimableBytes
		if stat.OverheadBytes < 0 {
			// the segment grew while it was being read; keep the invariant.
			stat.OverheadBytes = 0
		}
		estimate.Segments = append(estimate.Segments, stat)
		estimate.ReclaimableBytes += stat.ReclaimableBytes
		estimate.RetainedBytes += stat.RetainedBytes
		estimate.OverheadBytes += stat.OverheadBytes
		estimate.TotalBytes += stat.SegmentSize
		estimate.ReclaimableRecords += stat.ReclaimableRecords
		estimate.RetainedRecords += stat.RetainedRecords
	}
	return estimate, nil
}

// mergeEstimateRetains mirrors the retention rule of doMerge for one record at
// one log position.
func mergeEstimateRetains(idx index.Indexer, meta *LogRecord, ref logPosition, now int64) bool {
	if meta.Type != LogRecordNormal {
		return false
	}
	if meta.Expire != 0 && meta.Expire <= now {
		return false
	}
	indexPos := idx.Get(meta.Key)
	return indexPos != nil &&
		indexPos.SegmentId == ref.segmentID &&
		int64(indexPos.BlockNumber)*mergeBlockSize+indexPos.ChunkOffset == ref.offset
}

// segmentScanner reads the records of a single segment file up to a frozen
// size. It opens its own read-only descriptor, so appends performed by the WAL
// after the size was captured are invisible and cannot interfere with the scan.
type segmentScanner struct {
	id        wal.SegmentID
	file      *os.File
	size      int64 // frozen size of the segment file
	block     []byte
	loaded    int64 // block number currently held in block, -1 if none
	blockSize int64 // bytes of the cached block that are inside the frozen size
}

func openSegmentScanners(dirPath string, sizes map[wal.SegmentID]int64) ([]*segmentScanner, error) {
	ids := make([]wal.SegmentID, 0, len(sizes))
	for id := range sizes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	scanners := make([]*segmentScanner, 0, len(ids))
	for _, id := range ids {
		file, err := os.Open(wal.SegmentFileName(dirPath, dataFileNameSuffix, id))
		if err != nil {
			for _, scanner := range scanners {
				_ = scanner.close()
			}
			return nil, err
		}
		scanners = append(scanners, &segmentScanner{
			id:     id,
			file:   file,
			size:   sizes[id],
			block:  make([]byte, mergeBlockSize),
			loaded: -1,
		})
	}
	return scanners, nil
}

func (s *segmentScanner) close() error {
	return s.file.Close()
}

// loadBlock reads the block at the given number into the cache. Only the bytes
// inside the frozen segment size are read.
func (s *segmentScanner) loadBlock(blockNumber int64) error {
	if s.loaded == blockNumber {
		return nil
	}
	blockStart := blockNumber * mergeBlockSize
	blockSize := int64(mergeBlockSize)
	if blockStart+blockSize > s.size {
		blockSize = s.size - blockStart
	}
	if _, err := s.file.ReadAt(s.block[:blockSize], blockStart); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	s.loaded = blockNumber
	s.blockSize = blockSize
	return nil
}

// scan calls fn for every complete record in the frozen prefix of the segment.
// The callback receives the start position of the record, its decoded header
// and the number of bytes the record occupies (its payload, without the chunk
// headers or block padding).
func (s *segmentScanner) scan(fn func(ref logPosition, meta *LogRecord, recordSize int64) error) error {
	var (
		blockNumber int64
		offset      int64
		record      []byte
		recordStart logPosition
	)
	for {
		blockStart := blockNumber * mergeBlockSize
		if blockStart >= s.size {
			return nil
		}
		// a chunk header never crosses a block boundary; the writer pads the
		// remainder of the block in that case.
		if offset+mergeChunkHeaderSize >= mergeBlockSize {
			blockNumber++
			offset = 0
			continue
		}
		headerPos := blockStart + offset
		if headerPos+mergeChunkHeaderSize > s.size {
			// trailing bytes that do not hold a complete chunk header.
			return nil
		}
		if err := s.loadBlock(blockNumber); err != nil {
			return err
		}
		length := int64(binary.LittleEndian.Uint16(s.block[offset+4 : offset+6]))
		chunkType := s.block[offset+6]
		dataStart := offset + mergeChunkHeaderSize
		if dataStart+length > s.blockSize {
			// the record continues past the frozen size: it was not complete
			// at the merge boundary and is not part of the estimate.
			return nil
		}
		if len(record) == 0 {
			recordStart = logPosition{segmentID: s.id, offset: headerPos}
		}
		record = append(record, s.block[dataStart:dataStart+length]...)
		offset = dataStart + length

		if chunkType == mergeChunkTypeFull || chunkType == mergeChunkTypeLast {
			meta, ok := decodeLogRecordMeta(record)
			if !ok {
				// a malformed trailing record; it cannot be attributed and is
				// counted as framing overhead.
				return nil
			}
			if err := fn(recordStart, meta, int64(len(record))); err != nil {
				return err
			}
			record = record[:0]
			// if the chunk ends too close to the block end for another header,
			// the writer pads the remainder of the block.
			if offset+mergeChunkHeaderSize >= mergeBlockSize {
				blockNumber++
				offset = 0
			}
			continue
		}
		// first and middle chunks continue in the next block.
		blockNumber++
		offset = 0
	}
}

// decodeLogRecordMeta decodes the fields of a log record that the merge
// estimate needs, without copying the key or the value. It reports false when
// the buffer does not hold a well-formed record header, so a torn or corrupt
// tail can never crash the estimate. It mirrors decodeLogRecord.
func decodeLogRecordMeta(buf []byte) (*LogRecord, bool) {
	if len(buf) < 1 {
		return nil, false
	}
	recordType := buf[0]

	var index uint32 = 1
	batchId, n := binary.Uvarint(buf[index:])
	if n <= 0 {
		return nil, false
	}
	index += uint32(n)

	keySize, n := binary.Varint(buf[index:])
	if n <= 0 || keySize < 0 {
		return nil, false
	}
	index += uint32(n)

	valueSize, n := binary.Varint(buf[index:])
	if n <= 0 || valueSize < 0 {
		return nil, false
	}
	index += uint32(n)

	expire, n := binary.Varint(buf[index:])
	if n <= 0 {
		return nil, false
	}
	index += uint32(n)
	keyStart := index

	// the key and the value must fit in the record.
	if uint64(keyStart)+uint64(keySize)+uint64(valueSize) > uint64(len(buf)) {
		return nil, false
	}

	return &LogRecord{
		// the key aliases the scan buffer: only used for one index lookup and
		// never retained or mutated.
		Key:     buf[keyStart : keyStart+uint32(keySize) : keyStart+uint32(keySize)],
		Type:    recordType,
		BatchId: batchId,
		Expire:  expire,
	}, true
}

// dataSegmentSizes returns the size of every data segment whose id is at most
// maxID. It only reads the directory, it never modifies the log.
func dataSegmentSizes(dirPath string, maxID wal.SegmentID) (map[wal.SegmentID]int64, error) {
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		return nil, err
	}
	sizes := make(map[wal.SegmentID]int64, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		var id int
		if _, err := fmt.Sscanf(entry.Name(), "%d"+dataFileNameSuffix, &id); err != nil {
			continue
		}
		if id <= 0 || wal.SegmentID(id) > maxID {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		sizes[wal.SegmentID(id)] = info.Size()
	}
	return sizes, nil
}

// measureAppendedSegments compares the current segment sizes with the sizes
// captured at the merge boundary and reports how many bytes were appended after
// the snapshot, per segment. Segments created after the snapshot are reported
// with their whole size.
func measureAppendedSegments(dirPath string, snapshot map[wal.SegmentID]int64) ([]AppendedSegmentStat, int64, error) {
	entries, err := os.ReadDir(dirPath)
	if err != nil {
		return nil, 0, err
	}
	var appended []AppendedSegmentStat
	var total int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		var id int
		if _, err := fmt.Sscanf(entry.Name(), "%d"+dataFileNameSuffix, &id); err != nil {
			continue
		}
		if id <= 0 {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, 0, err
		}
		delta := info.Size() - snapshot[wal.SegmentID(id)]
		if delta <= 0 {
			continue
		}
		appended = append(appended, AppendedSegmentStat{
			SegmentID: wal.SegmentID(id),
			Bytes:     delta,
		})
		total += delta
	}
	sort.Slice(appended, func(i, j int) bool {
		return appended[i].SegmentID < appended[j].SegmentID
	})
	return appended, total, nil
}
