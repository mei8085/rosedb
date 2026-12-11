package main

import (
	"runtime"

	"github.com/rosedblabs/rosedb/v2"
	"github.com/rosedblabs/rosedb/v2/utils"
)

// this file shows how to use the Merge feature of rosedb.
// Merge is used to merge the data files in the database.
// It is recommended to use it when the database is not busy.

func main() {
	// specify the options
	options := rosedb.DefaultOptions
	sysType := runtime.GOOS
	if sysType == "windows" {
		options.DirPath = "C:\\rosedb_merge"
	} else {
		options.DirPath = "/tmp/rosedb_merge"
	}

	// open a database
	db, err := rosedb.Open(options)
	if err != nil {
		panic(err)
	}
	defer func() {
		_ = db.Close()
	}()

	// write some data
	for i := 0; i < 100000; i++ {
		_ = db.Put(utils.GetTestKey(i), utils.RandomValue(128))
	}
	// delete some data
	for i := 0; i < 100000/2; i++ {
		_ = db.Delete(utils.GetTestKey(i))
	}

	// estimate the benefit of the merge before running it:
	// how many record bytes can be reclaimed per log segment, and how many
	// have to be retained.
	estimate, err := db.EstimateMerge()
	if err != nil {
		panic(err)
	}
	for _, segment := range estimate.Segments {
		println("segment", segment.SegmentID,
			"reclaim bytes:", segment.ReclaimableBytes,
			"retain bytes:", segment.RetainedBytes)
	}
	println("total reclaim bytes:", estimate.ReclaimableBytes,
		"total retain bytes:", estimate.RetainedBytes)

	// then merge the data files
	// all the invalid data will be removed, and the valid data will be merged into the new data files.
	_ = db.Merge(true)
}
