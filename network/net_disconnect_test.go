package network

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/drpcorg/chotki/protocol"
	"github.com/drpcorg/chotki/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Disconnect must end the session Connect started and stop its redial loop.
// ConnectPool keeps the live peer under "connect:<name>", not under the name
// itself, and KeepConnecting redials whenever a session ends.
func TestNet_Disconnect(t *testing.T) {
	// a raw listener, so the test sees every dial the client makes
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	// the sends below never block: a client stuck redialing must fail
	// the test, not hang it
	accepted := make(chan net.Conn, 16)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				close(accepted)
				return
			}
			select {
			case accepted <- conn:
			default:
				conn.Close()
			}
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		for conn := range accepted {
			conn.Close()
		}
	})
	var dialed []net.Conn
	waitDial := func(within time.Duration) net.Conn {
		select {
		case conn := <-accepted:
			dialed = append(dialed, conn)
			return conn
		case <-time.After(within):
			return nil
		}
	}
	t.Cleanup(func() {
		for _, conn := range dialed {
			conn.Close()
		}
	})

	log := &warnRecorder{Logger: utils.NewDefaultLogger(slog.LevelDebug)}
	destroyed := make(chan string, 16)
	c := NewNet(log,
		func(string) protocol.FeedDrainCloserTraced {
			return &TracedQueue[protocol.Records]{utils.NewFDQueue[protocol.Records](1000, time.Minute, 1)}
		},
		func(name string, _ protocol.Traced) {
			select {
			case destroyed <- name:
			default:
			}
		},
	)
	t.Cleanup(func() { c.Close() })

	addr := "tcp://" + ln.Addr().String()
	peerName := "connect:" + addr
	live := func() bool {
		_, ok := c.GetStats().ReadBuffers[peerName]
		return ok
	}

	require.NoError(t, c.Connect(addr))
	server := waitDial(5 * time.Second)
	require.NotNil(t, server, "the client never dialed")
	require.Eventually(t, live, 5*time.Second, 10*time.Millisecond, "the peer never started")

	assert.NoError(t, disconnectWithin(c, addr, 10*time.Second))

	// the session is closed: the server reads EOF, the peer is destroyed
	server.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, err = io.Copy(io.Discard, server)
	assert.NoError(t, err, "the session is still open")
	select {
	case name := <-destroyed:
		assert.Equal(t, peerName, name)
	case <-time.After(3 * time.Second):
		t.Error("the peer was never destroyed")
	}
	assert.False(t, live(), "the peer is still listed")

	// no redial: KeepConnecting stopped for this name
	assert.Nil(t, waitDial(2*time.Second), "the client redialed after Disconnect")
	log.mu.Lock()
	for _, msg := range log.warns {
		assert.NotContains(t, msg, "session ended early")
	}
	log.mu.Unlock()

	// the name is free again
	assert.ErrorIs(t, disconnectWithin(c, addr, time.Second), ErrAddressUnknown)
	require.NoError(t, c.Connect(addr))
	assert.NotNil(t, waitDial(5*time.Second), "the client never dialed again")
	assert.NoError(t, disconnectWithin(c, addr, 10*time.Second))
}

// A cancelled ctx ends an idle session, but a write stalled on a dead peer
// only ends when the reader next sees the ctx, at its read deadline
// (ReadAccumTimeLimit, 5 s by default in Chotki). Disconnect must close the
// conn at once, as Net.Close does.
func TestNet_DisconnectWithStalledWriter(t *testing.T) {
	const writeTimeout = 20 * time.Second
	const readTimeLimit = 5 * time.Second

	// the remote accepts and never reads
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	held := make(chan net.Conn, 4)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			select {
			case held <- conn:
			default:
				conn.Close()
			}
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		for len(held) > 0 {
			(<-held).Close()
		}
	})

	inout := &fakeInout{feed: busyFeed}
	c := NewNet(utils.NewDefaultLogger(slog.LevelWarn),
		func(string) protocol.FeedDrainCloserTraced { return inout },
		func(string, protocol.Traced) {},
		&NetReadBatchOpt{ReadAccumTimeLimit: readTimeLimit, BufferMaxSize: 1 << 20, BufferMinToProcess: 1 << 10},
		&NetWriteTimeoutOpt{Timeout: writeTimeout},
	)
	t.Cleanup(func() { c.Close() })

	addr := "tcp://" + ln.Addr().String()
	require.NoError(t, c.Connect(addr))
	waitStalled(t, inout)

	start := time.Now()
	assert.NoError(t, disconnectWithin(c, addr, 2*time.Second),
		"write deadline %s, read deadline %s", writeTimeout, readTimeLimit)
	t.Logf("Disconnect returned in %s", time.Since(start))
}

// disconnectWithin fails if Disconnect blocks, instead of hanging the test.
func disconnectWithin(c *Net, name string, within time.Duration) error {
	done := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				done <- fmt.Errorf("Disconnect panicked: %v", r)
			}
		}()
		done <- c.Disconnect(name)
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(within):
		return fmt.Errorf("Disconnect(%q) did not return within %v", name, within)
	}
}

// signalDrainInout is slowDrainInout that reports when a Drain starts.
type signalDrainInout struct {
	slowDrainInout
	started chan struct{}
}

func (f *signalDrainInout) Drain(ctx context.Context, recs protocol.Records) error {
	select {
	case f.started <- struct{}{}:
	default:
	}
	return f.slowDrainInout.Drain(ctx, recs)
}

// Disconnecting one peer must not cancel the ctx of a Drain in flight:
// Drain relays to the other sessions' queues with it, and a cancelled ctx
// latches ErrCanceledDuringDrain there, so Broadcast drops those sessions.
func TestNet_DisconnectKeepsDrainContextLive(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	held := make(chan net.Conn, 4)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conn.Write(protocol.Record('L', []byte("hello")))
			select {
			case held <- conn:
			default:
				conn.Close()
			}
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		for len(held) > 0 {
			(<-held).Close()
		}
	})

	inout := &signalDrainInout{
		slowDrainInout: slowDrainInout{fakeInout: fakeInout{feed: idleFeed}, delay: 500 * time.Millisecond},
		started:        make(chan struct{}, 1),
	}
	c := NewNet(utils.NewDefaultLogger(slog.LevelError),
		func(string) protocol.FeedDrainCloserTraced { return inout },
		func(string, protocol.Traced) {},
		&NetReadBatchOpt{ReadAccumTimeLimit: 100 * time.Millisecond, BufferMaxSize: 1 << 20, BufferMinToProcess: 1 << 10},
	)
	t.Cleanup(func() { c.Close() })

	addr := "tcp://" + ln.Addr().String()
	require.NoError(t, c.Connect(addr))
	select {
	case <-inout.started:
	case <-time.After(5 * time.Second):
		t.Fatal("no Drain started")
	}

	require.NoError(t, disconnectWithin(c, addr, 5*time.Second))
	seen := inout.ctxErr.Load()
	require.NotNil(t, seen, "Disconnect returned before the Drain in flight finished")
	assert.NoError(t, *seen, "the Drain in flight ran with a cancelled ctx")
}

// Net.Close can find a peer in conns before its Keep has started.
// Peer.Close's wg.Wait must not race Keep's first wg.Add: -race reports it.
func TestNetCloseRightAfterConnect(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
		}
	}()

	for i := 0; i < 400; i++ {
		installed := make(chan struct{}, 1)
		c := NewNet(utils.NewDefaultLogger(slog.LevelError),
			func(string) protocol.FeedDrainCloserTraced {
				installed <- struct{}{}
				return &fakeInout{feed: idleFeed}
			},
			func(string, protocol.Traced) {},
		)
		require.NoError(t, c.Connect("tcp://"+ln.Addr().String()))
		select {
		case <-installed:
		case <-time.After(5 * time.Second):
			t.Fatal("never connected")
		}
		c.Close()
	}
}
