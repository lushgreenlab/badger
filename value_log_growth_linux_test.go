package badger

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dgraph-io/ristretto/v2/z"
	"github.com/stretchr/testify/require"
)

func TestFailedValueLogGrowthKeepsPublishedSize(t *testing.T) {
	// Linux rejects ftruncate on a read-only descriptor before attempting mremap.
	path := filepath.Join(t.TempDir(), "value.log")
	initial := os.Getpagesize()
	require.NoError(t, os.WriteFile(path, make([]byte, initial), 0600))
	mapping, err := z.OpenMmapFile(path, os.O_RDONLY, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, mapping.Close(-1)) }()
	lf := &logFile{MmapFile: mapping}
	lf.size.Store(uint32(initial))
	require.Error(t, lf.Truncate(int64(2*initial)))
	require.Equal(t, uint32(initial), lf.size.Load())
	require.Len(t, lf.Data, initial)
	require.True(t, lf.lock.TryLock())
	lf.lock.Unlock()
}
