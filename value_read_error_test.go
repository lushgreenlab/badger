package badger

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"testing"
	"time"

	"github.com/dgraph-io/ristretto/v2/z"
	"github.com/lushgreenlab/badger/v4/pb"
	"github.com/lushgreenlab/badger/v4/y"
	"github.com/stretchr/testify/require"
)

func TestValueRecordErrorsReleaseReader(t *testing.T) {
	var record bytes.Buffer
	n, err := new(logFile).encodeEntry(&record, NewEntry([]byte("key"), []byte("value")), 0)
	require.NoError(t, err)
	ptr := valuePointer{Fid: 1, Len: uint32(n)}
	for _, tc := range []struct {
		name   string
		length uint32
		check  bool
	}{
		{"complete", ptr.Len, true},
		{"missing suffix", ptr.Len - 1, false},
		{"truncated value", ptr.Len - 5, false},
		{"checksum mismatch", ptr.Len - 1, true},
		{"short record", 1, true},
		{"end of file", ptr.Len + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lf := &logFile{MmapFile: &z.MmapFile{Data: record.Bytes()}}
			lf.size.Store(uint32(n))
			lf.opt.VerifyValueChecksum = tc.check
			log := valueLog{db: &DB{}, filesMap: map[uint32]*logFile{1: lf},
				opt: Options{ReadOnly: true, VerifyValueChecksum: tc.check}}
			p := ptr
			p.Len = tc.length
			entry, decodeErr := lf.decodeEntry(record.Bytes()[:min(int(p.Len), record.Len())], p.Offset)
			if tc.length == ptr.Len || tc.length > ptr.Len {
				require.NoError(t, decodeErr)
				require.Equal(t, []byte("key"), entry.Key)
				require.Equal(t, []byte("value"), entry.Value)
				require.Equal(t, len(entry.Key), cap(entry.Key))
			} else {
				require.Error(t, decodeErr)
				require.Nil(t, entry)
			}
			got, release, err := log.Read(p, nil)
			if tc.name == "complete" {
				require.NoError(t, err)
				require.Equal(t, []byte("value"), got)
				require.NotNil(t, release)
				release()
			} else {
				require.Error(t, err)
				require.Nil(t, got)
				require.Nil(t, release)
				if tc.name == "checksum mismatch" {
					require.ErrorIs(t, err, y.ErrChecksumMismatch)
				}
			}
			require.True(t, lf.lock.TryLock(), "a finished read must release its file")
			lf.lock.Unlock()
		})
	}
}

func TestValueReadErrorsReachConsumers(t *testing.T) {
	db, err := Open(DefaultOptions(t.TempDir()).WithLogger(nil).WithValueThreshold(32))
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	key := []byte("external")
	want := bytes.Repeat([]byte("value"), 256)
	require.NoError(t, db.Update(func(tx *Txn) error { return tx.Set(key, want) }))
	lf := db.vlog.filesMap[db.vlog.maxFid]
	// Model a short storage read without changing any persisted bytes.
	size := lf.size.Swap(0)
	defer lf.size.Store(size)
	check := func(t *testing.T, item *Item) {
		t.Helper()
		called := false
		err := item.Value(func([]byte) error { called = true; return nil })
		require.ErrorIs(t, err, y.ErrEOF)
		require.False(t, called)
		dst := []byte("keep")
		got, err := item.ValueCopy(dst)
		require.Equal(t, []byte("keep"), dst)
		require.ErrorIs(t, err, y.ErrEOF)
		require.Nil(t, got)
	}
	t.Run("point and iterator", func(t *testing.T) {
		require.NoError(t, db.View(func(tx *Txn) error {
			item, err := tx.Get(key)
			require.NoError(t, err)
			check(t, item)
			for _, prefetch := range []bool{false, true} {
				opts := DefaultIteratorOptions
				opts.PrefetchValues = prefetch
				it := tx.NewIterator(opts)
				func() {
					defer it.Close()
					it.Seek(key)
					require.True(t, it.ValidForPrefix(key))
					check(t, it.Item())
				}()
			}
			return nil
		}))
	})
	t.Run("backup", func(t *testing.T) {
		checkpoint, err := db.Backup(io.Discard, 0)
		require.ErrorIs(t, err, y.ErrEOF)
		require.Zero(t, checkpoint)
	})
	require.True(t, lf.lock.TryLock())
	lf.size.Store(size)
	lf.lock.Unlock()
	checkpoint, err := db.Backup(io.Discard, 0)
	require.NoError(t, err)
	require.NotZero(t, checkpoint)
}

func TestStreamReturnsCallbackErrors(t *testing.T) {
	db, err := Open(DefaultOptions("").WithInMemory(true).WithLogger(nil))
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.Update(func(tx *Txn) error { return tx.Set([]byte("key"), []byte("value")) }))
	sentinel := errors.New("callback failed")
	st := db.NewStream()
	st.Send = func(*z.Buffer) error { return nil }
	st.KeyToList = func([]byte, *Iterator) (*pb.KVList, error) { return nil, sentinel }
	require.ErrorIs(t, st.Orchestrate(context.Background()), sentinel)
	st.UseKeyToListWithThreadId = true
	st.KeyToListWithThreadId = func([]byte, *Iterator, int) (*pb.KVList, error) { return nil, sentinel }
	st.FinishThread = func(int) (*pb.KVList, error) { return &pb.KVList{}, nil }
	require.ErrorIs(t, st.Orchestrate(context.Background()), sentinel)
	st.KeyToListWithThreadId = func(key []byte, it *Iterator, _ int) (*pb.KVList, error) {
		return st.ToList(key, it)
	}
	st.FinishThread = func(int) (*pb.KVList, error) { return nil, sentinel }
	require.ErrorIs(t, st.Orchestrate(context.Background()), sentinel)
	st.UseKeyToListWithThreadId = false
	st.KeyToList = nil
	st.Send = func(*z.Buffer) error { return sentinel }
	require.ErrorIs(t, st.Orchestrate(context.Background()), sentinel)
	st.Send = func(*z.Buffer) error { return nil }
	require.NoError(t, st.Orchestrate(context.Background()))
}

func TestStreamBackupSinceKeepsNewerVersions(t *testing.T) {
	opts := DefaultOptions("").WithInMemory(true).WithLogger(nil).WithNumVersionsToKeep(10)
	db, err := Open(opts)
	require.NoError(t, err)
	defer db.Close()
	key := []byte("key")
	var since uint64
	for _, v := range []string{"first", "second", "third"} {
		require.NoError(t, db.Update(func(tx *Txn) error { return tx.Set(key, []byte(v)) }))
		if v == "second" {
			require.NoError(t, db.View(func(tx *Txn) error {
				item, err := tx.Get(key)
				if err == nil {
					since = item.Version()
				}
				return err
			}))
		}
	}
	var output bytes.Buffer
	version, err := db.NewStream().Backup(&output, since)
	require.NoError(t, err)
	require.Greater(t, version, since)
	restored, err := Open(opts)
	require.NoError(t, err)
	defer restored.Close()
	require.NoError(t, restored.Load(&output, 1))
	var values []string
	require.NoError(t, restored.View(func(tx *Txn) error {
		it := tx.NewKeyIterator(key, DefaultIteratorOptions)
		defer it.Close()
		for it.Seek(key); it.Valid(); it.Next() {
			raw, err := it.Item().ValueCopy(nil)
			if err != nil {
				return err
			}
			values = append(values, string(raw))
		}
		return nil
	}))
	require.Equal(t, []string{"third", "second"}, values)
}

func TestValueRecordHeaderBoundaries(t *testing.T) {
	want := header{klen: math.MaxUint32, vlen: math.MaxUint32, expiresAt: math.MaxUint64, meta: 3, userMeta: 9}
	var encoded [maxHeaderSize]byte
	n := want.Encode(encoded[:])
	for i := range n {
		var h header
		require.Zero(t, h.Decode(encoded[:i]), "truncated at %d", i)
	}
	var got header
	require.Equal(t, n, got.Decode(encoded[:n]))
	require.Equal(t, want, got)
	for _, lengths := range [][2]uint64{{1 << 32, 1}, {1, 1 << 32}} {
		buf := binary.AppendUvarint([]byte{0, 0}, lengths[0])
		buf = binary.AppendUvarint(buf, lengths[1])
		require.Zero(t, got.Decode(append(buf, 0)))
	}
}

func TestValuePointerReadBoundaries(t *testing.T) {
	lf := &logFile{MmapFile: &z.MmapFile{Data: []byte("abcd")}}
	lf.size.Store(3)
	got, err := lf.read(valuePointer{Offset: 1, Len: 2})
	require.NoError(t, err)
	require.Equal(t, []byte("bc"), got)
	require.Equal(t, len(got), cap(got), "a reader cannot append into the next record")
	for _, p := range []valuePointer{{Offset: 2, Len: 2}, {Offset: 1, Len: math.MaxUint32}, {Offset: 4, Len: 1}} {
		got, err := lf.read(p)
		require.ErrorIs(t, err, y.ErrEOF)
		require.Nil(t, got)
	}
	for _, n := range []int{0, int(vptrSize) - 1, int(vptrSize) + 1} {
		item := &Item{meta: bitValuePointer, vptr: make([]byte, n)}
		got, err := item.ValueCopy(nil)
		require.Error(t, err)
		require.Nil(t, got)
	}
}

func TestEncryptedValueReadReleasesLockOnError(t *testing.T) {
	lf := &logFile{dataKey: &pb.DataKey{Data: make([]byte, 32)}, baseIV: make([]byte, 12)}
	var record bytes.Buffer
	n, err := lf.encodeEntry(&record, NewEntry([]byte("k"), []byte("value")), 0)
	require.NoError(t, err)
	lf.MmapFile = &z.MmapFile{Data: record.Bytes()}
	lf.size.Store(uint32(n))
	vlog := valueLog{db: &DB{}, filesMap: map[uint32]*logFile{1: lf}, opt: Options{ReadOnly: true, VerifyValueChecksum: true}}
	ptr := valuePointer{Fid: 1, Len: uint32(n)}
	got, release, err := vlog.Read(ptr, nil)
	require.NoError(t, err)
	require.Equal(t, []byte("value"), got)
	release()
	lf.dataKey.Data = []byte{1, 2, 3}
	got, release, err = vlog.Read(ptr, nil)
	require.Error(t, err)
	require.Nil(t, got)
	require.Nil(t, release)
	require.True(t, lf.lock.TryLock())
	lf.lock.Unlock()
}

func TestStreamCancellationDuringSend(t *testing.T) {
	db, err := Open(DefaultOptions("").WithInMemory(true).WithLogger(nil))
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.Update(func(tx *Txn) error { return tx.Set([]byte("k"), []byte("v")) }))
	st := db.NewStream()
	st.NumGo = 0
	require.Error(t, st.Orchestrate(t.Context()))
	st.NumGo = 1
	// No consumer is available for rangeCh. Cancellation must close it before
	// the stream can be reused; a blocked range producer would outlive its run.
	st.rangeCh = make(chan keyRange)
	rangesDone := make(chan struct{})
	rangeCtx, stopRanges := context.WithCancel(t.Context())
	go func() { st.produceRanges(rangeCtx); close(rangesDone) }()
	stopRanges()
	select {
	case <-rangesDone:
		_, open := <-st.rangeCh
		require.False(t, open)
	case <-time.After(5 * time.Second):
		t.Fatal("range producer did not stop")
	}
	entered, release := make(chan struct{}), make(chan struct{})
	st.Send = func(*z.Buffer) error {
		close(entered)
		<-release
		return nil
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	done := make(chan error, 1)
	go func() { done <- st.Orchestrate(ctx) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		cancel(context.Canceled)
		t.Fatal("sender never entered callback")
	}
	sentinel := errors.New("export canceled by caller")
	cancel(sentinel)
	select {
	case err := <-done:
		close(release)
		t.Fatalf("stream returned with a send in flight: %v", err)
	default:
	}
	close(release)
	select {
	case err := <-done:
		require.ErrorIs(t, err, sentinel)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled stream did not finish")
	}
	var sent bool
	st.Send = func(*z.Buffer) error { sent = true; return nil }
	require.NoError(t, st.Orchestrate(t.Context()))
	require.True(t, sent)
}
