package chotki

import (
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/drpcorg/chotki/classes"
	"github.com/drpcorg/chotki/protocol"
	"github.com/drpcorg/chotki/rdx"
	"github.com/stretchr/testify/require"
)

// A checkpoint is a backup: it must hold every write acknowledged before it
// was taken. With Sync: false (dproxy's setting) the last writes are still in
// Pebble's in-memory WAL block, and counter increments wait in the counter
// manager for its next flush; neither is in the files a plain checkpoint
// copies.
func TestCheckpointHoldsUnflushedWrites(t *testing.T) {
	ctx := context.Background()
	dirs, clear := testdirs(0x7c, 0x7d)
	defer clear()
	src, checkpoint := dirs[0], dirs[1]

	opts := Options{
		Src:                0x7c,
		Name:               "A",
		PebbleWriteOptions: &pebble.WriteOptions{Sync: false},
		CounterSyncPeriod:  time.Hour, // no background counter flush
	}
	a, err := Open(src, opts)
	require.NoError(t, err)
	defer a.Close()

	cid, err := a.NewClass(ctx, rdx.ID0, classes.Field{Name: "n", RdxType: rdx.Natural})
	require.NoError(t, err)
	oid, err := a.NewObjectTLV(ctx, cid, protocol.Records{
		protocol.Record(rdx.Natural, rdx.Ntlvt(0, a.Source())),
	})
	require.NoError(t, err)
	_, err = a.Counter(oid, 1).Increment(ctx, 5)
	require.NoError(t, err)

	require.NoError(t, a.Checkpoint(ctx, checkpoint))

	opts.Name = "A restored"
	b, err := Open(checkpoint, opts)
	require.NoError(t, err)
	defer b.Close()

	_, _, err = b.ObjectFieldTLV(oid.ToOff(1))
	require.NoError(t, err, "the object written before the checkpoint is missing from it")
	got, err := b.Counter(oid, 1).Get(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(5), got, "the counter increment made before the checkpoint is missing from it")
}
