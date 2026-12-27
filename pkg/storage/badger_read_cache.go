package storage

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

// Every engine, including isolated databases and Qdrant collections, borrows
// one pool. The first engine selects its capacities and the last releases it.
var processBadgerReadCache badger.ReadCache

func configuredBadgerReadCacheBytes() (int64, error) {
	const setting = "NORNICDB_BADGER_READ_CACHE_BYTES"
	raw := strings.TrimSpace(os.Getenv(setting))
	if raw == "" {
		return 0, nil
	}
	size, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || size < 3 {
		return 0, fmt.Errorf("%s must be an integer number of bytes of at least 3: %w", setting, ErrInvalidData)
	}
	return size, nil
}

// withProcessBadgerReadCache binds every managed native open, including
// serializer tools and migration reopens, to the process owner.
func withProcessBadgerReadCache(options badger.Options) (badger.Options, error) {
	budget, err := configuredBadgerReadCacheBytes()
	if err != nil {
		return options, err
	}
	if budget > 0 {
		// Preserve the Badger profiles' 2:1 block-to-index budget split.
		indexBytes := budget / 3
		options = options.WithBlockCacheSize(budget - indexBytes).WithIndexCacheSize(indexBytes)
	} else {
		// Native tools can use unprofiled Badger options. Give these opens
		// the default cache capacities so an encrypted peer can join later.
		if options.BlockCacheSize <= 0 {
			options = options.WithBlockCacheSize(badger.DefaultOptions("").BlockCacheSize)
		}
		if options.IndexCacheSize <= 0 {
			options = options.WithIndexCacheSize(max(1, options.BlockCacheSize/2))
		}
	}
	return options.WithSharedReadCache(&processBadgerReadCache), nil
}
