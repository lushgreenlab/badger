package badger

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGrowingValueLogWaitsForReader(t *testing.T) {
	const fileSize = 1 << 20
	db, err := Open(DefaultOptions(t.TempDir()).WithLogger(nil).
		WithValueThreshold(128).WithValueLogFileSize(fileSize))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	key := []byte("seed")
	seed := bytes.Repeat([]byte("seed value"), 2048)
	require.NoError(t, db.Update(func(tx *Txn) error { return tx.Set(key, seed) }))
	lf := db.vlog.filesMap[db.vlog.maxFid]
	before, err := lf.Fd.Stat()
	require.NoError(t, err)
	pending := make(chan error, 1)
	large := bytes.Repeat([]byte("x"), fileSize/2)
	require.NoError(t, db.View(func(tx *Txn) error {
		item, err := tx.Get(key)
		if err != nil {
			return err
		}
		return item.Value(func(value []byte) error {
			require.Equal(t, seed, value)
			go func() {
				// This single transaction must grow the active mapping before rotating it.
				pending <- db.Update(func(tx *Txn) error {
					for n := range 5 {
						if err := tx.Set([]byte{byte(n)}, large); err != nil {
							return err
						}
					}
					return nil
				})
			}()
			// The only read lease is held by Item.Value on behalf of the caller.
			require.Eventually(t, func() bool {
				if !lf.lock.TryRLock() {
					return true
				}
				lf.lock.RUnlock()
				return false
			}, 5*time.Second, time.Millisecond)
			current, err := lf.Fd.Stat()
			require.NoError(t, err)
			require.Equal(t, before.Size(), current.Size())
			require.Equal(t, seed, value)
			return nil
		})
	}))
	require.NoError(t, <-pending)
	after, err := lf.Fd.Stat()
	require.NoError(t, err)
	require.Greater(t, after.Size(), before.Size(), "the transaction must grow the file the reader held")
	require.NoError(t, db.View(func(tx *Txn) error {
		for n := range 6 {
			k, want := key, seed
			if n < 5 {
				k, want = []byte{byte(n)}, large
			}
			item, err := tx.Get(k)
			if err != nil {
				return err
			}
			got, err := item.ValueCopy(nil)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
		return nil
	}))
}
