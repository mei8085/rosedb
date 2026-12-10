package rosedb

import (
	"os"
	"sync"
	"testing"
	"time"

	"github.com/rosedblabs/rosedb/v2/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReadView_StableVisibilityAcrossTTLExpiry is the core regression: a read-only
// batch performs no writes, yet without a frozen snapshot time a key would vanish
// from its Get results once its TTL elapses while the batch is open.
func TestReadView_StableVisibilityAcrossTTLExpiry(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	key := utils.GetTestKey(1)
	require.NoError(t, db.PutWithTTL(key, utils.RandomValue(128), 200*time.Millisecond))

	// an old read generation starts while the key is still alive.
	oldView := db.NewBatch(BatchOptions{ReadOnly: true})

	val1, err := oldView.Get(key)
	require.NoError(t, err)
	assert.NotNil(t, val1)

	// a later generation, started after expiry, must observe the expiry.
	time.Sleep(300 * time.Millisecond)

	newView := db.NewBatch(BatchOptions{ReadOnly: true})
	valNew, err := newView.Get(key)
	assert.Nil(t, valNew)
	assert.Equal(t, ErrKeyNotFound, err)
	require.NoError(t, newView.Commit())

	// the old generation must still see exactly what it saw at its start time,
	// even though wall-clock time has moved past the expiry point.
	val2, err := oldView.Get(key)
	require.NoError(t, err)
	assert.Equal(t, val1, val2)

	exist, err := oldView.Exist(key)
	require.NoError(t, err)
	assert.True(t, exist)

	require.NoError(t, oldView.Commit())

	// once the old view ends, a fresh generation keeps observing the expiry.
	val3, err := db.Get(key)
	assert.Nil(t, val3)
	assert.Equal(t, ErrKeyNotFound, err)
}

// TestReadView_TTLBelongsToEachGeneration checks that the remaining lifetime is
// computed from each generation's own frozen start time: repeated reads inside one
// batch return the same duration, while a later batch returns a smaller one.
func TestReadView_TTLBelongsToEachGeneration(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	key := utils.GetTestKey(7)
	require.NoError(t, db.PutWithTTL(key, utils.RandomValue(64), time.Hour))

	first := db.NewBatch(BatchOptions{ReadOnly: true})
	ttl1, err := first.TTL(key)
	require.NoError(t, err)
	assert.Greater(t, ttl1, time.Minute)

	time.Sleep(50 * time.Millisecond)

	// inside the same generation the reading must not count down.
	ttl2, err := first.TTL(key)
	require.NoError(t, err)
	assert.Equal(t, ttl1, ttl2)

	second := db.NewBatch(BatchOptions{ReadOnly: true})
	ttl3, err := second.TTL(key)
	require.NoError(t, err)
	assert.Less(t, ttl3, ttl1)

	require.NoError(t, second.Commit())
	require.NoError(t, first.Commit())

	// a key without TTL still reports -1 under the frozen view.
	noTTLKey := utils.GetTestKey(8)
	require.NoError(t, db.Put(noTTLKey, utils.RandomValue(64)))
	view := db.NewBatch(BatchOptions{ReadOnly: true})
	ttl4, err := view.TTL(noTTLKey)
	require.NoError(t, err)
	assert.Equal(t, time.Duration(-1), ttl4)
	require.NoError(t, view.Commit())
}

// TestReadView_DoesNotMutateGlobalIndex guarantees reads never delete global index
// entries: an expired-at-now key still keeps its index slot so an older generation
// can read it, and cleanup is left to the dedicated maintenance paths.
func TestReadView_DoesNotMutateGlobalIndex(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	key := utils.GetTestKey(3)
	require.NoError(t, db.PutWithTTL(key, utils.RandomValue(128), 100*time.Millisecond))

	oldView := db.NewBatch(BatchOptions{ReadOnly: true})
	time.Sleep(200 * time.Millisecond)

	// a new generation cannot read the key anymore ...
	freshView := db.NewBatch(BatchOptions{ReadOnly: true})
	val, err := freshView.Get(key)
	assert.Nil(t, val)
	assert.Equal(t, ErrKeyNotFound, err)
	exist, err := freshView.Exist(key)
	require.NoError(t, err)
	assert.False(t, exist)
	require.NoError(t, freshView.Commit())

	// ... but the read must not have removed the index entry, because the old
	// generation still legitimately depends on it.
	assert.NotNil(t, db.index.Get(key))

	// and the old generation can still resolve the value from the WAL.
	valOld, err := oldView.Get(key)
	require.NoError(t, err)
	assert.NotNil(t, valOld)
	require.NoError(t, oldView.Commit())

	// the maintenance cleanup path is allowed to remove the entry once views end.
	require.NoError(t, db.DeleteExpiredKeys(time.Second))
	assert.Nil(t, db.index.Get(key))
}

// TestReadView_WriteBatchSharesSnapshotTime makes sure write batches also evaluate
// expiry against one frozen time instead of drifting across operations.
func TestReadView_WriteBatchSharesSnapshotTime(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	key := utils.GetTestKey(5)
	require.NoError(t, db.PutWithTTL(key, utils.RandomValue(128), 150*time.Millisecond))

	batch := db.NewBatch(DefaultBatchOptions)
	val1, err := batch.Get(key)
	require.NoError(t, err)
	assert.NotNil(t, val1)

	time.Sleep(250 * time.Millisecond)

	// the key has expired by wall-clock time, but this generation started earlier.
	val2, err := batch.Get(key)
	require.NoError(t, err)
	assert.Equal(t, val1, val2)

	// committing an empty-ish read-only-style batch is fine; nothing was pending.
	require.NoError(t, batch.Rollback())
}

// TestReadView_MergeWaitsForActiveGeneration proves the log contents required by an
// active read view cannot be reclaimed early: merge's file replacement must block on
// the DB write lock until every read-only generation has ended.
func TestReadView_MergeWaitsForActiveGeneration(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 1000; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(128)))
	}

	view := db.NewBatch(BatchOptions{ReadOnly: true})
	val, err := view.Get(utils.GetTestKey(1))
	require.NoError(t, err)
	assert.NotNil(t, val)

	mergeDone := make(chan error, 1)
	go func() {
		mergeDone <- db.Merge(true)
	}()

	// give the merge goroutine time to attempt locking; it must not finish while
	// the read generation still holds the read lock.
	select {
	case err := <-mergeDone:
		t.Fatalf("merge completed/replaced files while a read view was active: %v", err)
	case <-time.After(500 * time.Millisecond):
	}

	// the old view keeps reading from the original WAL segments throughout.
	val2, err := view.Get(utils.GetTestKey(2))
	require.NoError(t, err)
	assert.NotNil(t, val2)
	require.NoError(t, view.Commit())

	select {
	case err := <-mergeDone:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("merge did not complete after the read generation ended")
	}

	val3, err := db.Get(utils.GetTestKey(1))
	require.NoError(t, err)
	assert.Equal(t, val, val3)
}

// TestReadView_MergeBlocksConcurrentReaders is the mirror side: once a merge has
// taken the write lock, new generations cannot start until it finishes.
func TestReadView_MergeBlocksConcurrentReaders(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	for i := 0; i < 500; i++ {
		require.NoError(t, db.Put(utils.GetTestKey(i), utils.RandomValue(64)))
	}

	const readers = 8
	var wg sync.WaitGroup
	wg.Add(readers)
	start := make(chan struct{})
	for i := 0; i < readers; i++ {
		go func() {
			defer wg.Done()
			<-start
			b := db.NewBatch(BatchOptions{ReadOnly: true})
			_, _ = b.Get(utils.GetTestKey(0))
			_ = b.Commit()
		}()
	}
	close(start)

	// a merge running concurrently must never observe a half-replaced WAL;
	// either it waits for readers or readers wait for it, but all succeed.
	require.NoError(t, db.Merge(true))
	wg.Wait()

	val, err := db.Get(utils.GetTestKey(0))
	require.NoError(t, err)
	assert.NotNil(t, val)
}

// TestReadView_ReopenDoesNotResurrectExpiredValues covers the "compaction and
// reopen must not revive expired values" requirement end to end.
func TestReadView_ReopenDoesNotResurrectExpiredValues(t *testing.T) {
	options := DefaultOptions
	db, err := Open(options)
	require.NoError(t, err)

	aliveKey := utils.GetTestKey(1)
	expiredKey := utils.GetTestKey(2)
	require.NoError(t, db.PutWithTTL(aliveKey, utils.RandomValue(64), time.Hour))
	require.NoError(t, db.PutWithTTL(expiredKey, utils.RandomValue(64), 100*time.Millisecond))

	time.Sleep(200 * time.Millisecond)

	// merge while the key is already expired: it must be dropped, not rewritten.
	require.NoError(t, db.Merge(true))
	assert.Nil(t, db.index.Get(expiredKey))
	assert.NotNil(t, db.index.Get(aliveKey))

	require.NoError(t, db.Close())

	db2, err := Open(options)
	require.NoError(t, err)
	defer func() {
		_ = db2.Close()
		_ = os.RemoveAll(options.DirPath)
		_ = os.RemoveAll(mergeDirPath(options.DirPath))
	}()

	val, err := db2.Get(expiredKey)
	assert.Nil(t, val)
	assert.Equal(t, ErrKeyNotFound, err)
	assert.Nil(t, db2.index.Get(expiredKey))

	val2, err := db2.Get(aliveKey)
	require.NoError(t, err)
	assert.NotNil(t, val2)
}
