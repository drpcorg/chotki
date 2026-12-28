package network

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/drpcorg/chotki/protocol"
	"github.com/drpcorg/chotki/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeInout is a minimal protocol.FeedDrainCloserTraced for peer tests.
// feed decides what keepWrite gets; every drained record is kept, and
// Drain returns drainErr.
type fakeInout struct {
	feed     func(ctx context.Context) (protocol.Records, error)
	drainErr error
	mu       sync.Mutex
	drained  protocol.Records
	fed      atomic.Int64
	closed   atomic.Bool
}

func (f *fakeInout) Feed(ctx context.Context) (protocol.Records, error) {
	f.fed.Add(1)
	return f.feed(ctx)
}

func (f *fakeInout) Drain(ctx context.Context, recs protocol.Records) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.drained = append(f.drained, recs...)
	return f.drainErr
}

func (f *fakeInout) drainedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.drained)
}

func (f *fakeInout) Close() error       { f.closed.Store(true); return nil }
func (f *fakeInout) GetTraceId() string { return "test" }

// idleFeed mimics FDQueue.Feed on an empty queue: it returns nothing after
// the queue time limit, or when ctx is done.
func idleFeed(ctx context.Context) (protocol.Records, error) {
	select {
	case <-ctx.Done():
	case <-time.After(100 * time.Millisecond):
	}
	return nil, nil
}

// busyFeed mimics a hub relaying a steady stream of writes to the peer.
func busyFeed(ctx context.Context) (protocol.Records, error) {
	return protocol.Records{protocol.Record('L', make([]byte, 256<<10))}, nil
}

// waitStalled waits until Feed stops being called, i.e. keepWrite is stuck
// in conn.Write because the remote side does not read.
func waitStalled(t *testing.T, f *fakeInout) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	prev := int64(-1)
	for time.Now().Before(deadline) {
		cur := f.fed.Load()
		if cur == prev && cur > 0 {
			return
		}
		prev = cur
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatal("writer never stalled")
}

// Reproduces the hub shutdown hang: the remote stops reading (a deleted pod
// whose packets are dropped looks the same from here: the send buffer fills
// and writev blocks). Net.Close must still return promptly.
//
// In prod WriteTimeout is 5 min and terminationGracePeriodSeconds is 30 s.
func TestNetCloseWithStalledWriter(t *testing.T) {
	const writeTimeout = 20 * time.Second

	inout := &fakeInout{feed: busyFeed}
	n := NewNet(utils.NewDefaultLogger(slog.LevelWarn),
		func(name string) protocol.FeedDrainCloserTraced { return inout },
		func(name string, p protocol.Traced) {},
		&NetReadBatchOpt{ReadAccumTimeLimit: 200 * time.Millisecond, BufferMaxSize: 1 << 20, BufferMinToProcess: 1 << 10},
		&NetWriteTimeoutOpt{Timeout: writeTimeout},
	)
	const addr = "tcp://127.0.0.1:0"
	require.NoError(t, n.Listen(addr))
	l, ok := n.listens.Load(addr)
	require.True(t, ok)

	// the "sibling": connects and never reads
	remote, err := net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	defer remote.Close()

	waitStalled(t, inout)

	start := time.Now()
	done := make(chan struct{})
	go func() { n.Close(); close(done) }()

	select {
	case <-done:
		t.Logf("Net.Close returned in %s", time.Since(start))
	case <-time.After(3 * time.Second):
		<-done
		t.Fatalf("Net.Close blocked for %s (write deadline %s) while a writer was stalled", time.Since(start).Round(time.Second), writeTimeout)
	}
}

// tcpPair returns both ends of a localhost TCP connection. The remote end
// consumes whatever the local end sends, so local writes never fail or
// block: only the local read side can notice that the peer is gone.
func tcpPair(t *testing.T) (local, remote net.Conn) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	local, err = net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	remote, err = l.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { local.Close(); remote.Close() })
	go func() {
		buf := make([]byte, 64<<10)
		for {
			if _, err := remote.Read(buf); err != nil {
				return
			}
		}
	}()
	return local, remote
}

func testPeer(conn net.Conn, inout *fakeInout) *Peer {
	return &Peer{
		inout:               inout,
		conn:                conn,
		writeTimeout:        time.Minute,
		readAccumtTimeLimit: 500 * time.Millisecond,
		bufferMaxSize:       1 << 20,
		bufferMinToProcess:  1 << 20, // only the time limit triggers processing
		writeBatchSize:      &utils.AvgVal{},
	}
}

// Reproduces the stale session: the remote sends some records and closes
// its side (FIN), as a sibling does on graceful shutdown. The session must
// end, and the records sent before the FIN must still be drained.
func TestKeepEndsOnPeerEOF(t *testing.T) {
	local, remote := tcpPair(t)
	inout := &fakeInout{feed: idleFeed}
	p := testPeer(local, inout)

	keepDone := make(chan struct{})
	go func() {
		p.Keep(context.Background())
		close(keepDone)
	}()

	const sent = 10
	for i := 0; i < sent; i++ {
		_, err := remote.Write(protocol.Record('L', []byte("hello")))
		require.NoError(t, err)
	}
	require.NoError(t, remote.(*net.TCPConn).CloseWrite()) // FIN

	select {
	case <-keepDone:
	case <-time.After(5 * time.Second):
		p.Close()
		<-keepDone
		t.Fatal("Keep did not return 5s after the peer closed its side (io.EOF is retried forever)")
	}
	assert.Equal(t, sent, inout.drainedCount(), "records received before the FIN were not drained")
}

// A failed Drain applied nothing, so the session must end: the next session's
// handshake and diff sync re-deliver what is missing. Before, the error was
// dropped and the session stayed half-open (still sending, no longer
// applying) until the ping noticed, 5.5 min with dproxy's settings.
func TestKeepEndsOnDrainError(t *testing.T) {
	local, remote := tcpPair(t)
	drainErr := errors.New("apply failed")
	inout := &fakeInout{feed: idleFeed, drainErr: drainErr}
	p := testPeer(local, inout)

	type result struct{ rerr, werr, cerr error }
	keepDone := make(chan result, 1)
	go func() {
		rerr, werr, cerr := p.Keep(context.Background())
		keepDone <- result{rerr, werr, cerr}
	}()

	_, err := remote.Write(protocol.Record('L', []byte("hello")))
	require.NoError(t, err)

	select {
	case res := <-keepDone:
		assert.ErrorIs(t, res.rerr, drainErr)
		assert.NoError(t, res.werr)
	case <-time.After(5 * time.Second):
		p.Close()
		<-keepDone
		t.Fatal("Keep did not return after Drain failed")
	}
}

// A peer that ends every session at once (a deterministic Drain error on
// either side, a bad handshake) must not make KeepConnecting redial in a
// tight loop: every redial costs a handshake and a full diff sync.
func TestKeepConnectingBacksOffAfterShortSessions(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()

	var accepted atomic.Int64
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			c.Close()
		}
	}()

	n := NewNet(utils.NewDefaultLogger(slog.LevelError),
		func(name string) protocol.FeedDrainCloserTraced { return &fakeInout{feed: idleFeed} },
		func(name string, p protocol.Traced) {},
		&NetReadBatchOpt{ReadAccumTimeLimit: 100 * time.Millisecond, BufferMaxSize: 1 << 20, BufferMinToProcess: 1 << 10},
	)
	require.NoError(t, n.Connect("tcp://"+l.Addr().String()))

	// 0.5 + 1 + 2 s of backoff: at most 4 sessions in 3.2 s
	time.Sleep(3200 * time.Millisecond)
	n.Close()
	got := accepted.Load()
	assert.LessOrEqual(t, got, int64(4), "redialed %d times in 3.2s", got)
	assert.GreaterOrEqual(t, got, int64(2), "did not redial at all")
}

// keepResult runs p.Keep and delivers its result.
func keepResult(p *Peer) <-chan [3]error {
	done := make(chan [3]error, 1)
	go func() {
		rerr, werr, cerr := p.Keep(context.Background())
		done <- [3]error{rerr, werr, cerr}
	}()
	return done
}

// slowDrainInout drains after a delay, recording the ctx state it saw.
type slowDrainInout struct {
	fakeInout
	delay  time.Duration
	ctxErr atomic.Pointer[error]
}

func (f *slowDrainInout) Drain(ctx context.Context, recs protocol.Records) error {
	time.Sleep(f.delay)
	err := ctx.Err()
	f.ctxErr.Store(&err)
	return f.fakeInout.Drain(ctx, recs)
}

// A Drain fails, then the peer sends more and closes. The drain goroutine is
// gone, so the EOF flush must not wait for it to take the rest of the buffer.
func TestKeepEndsOnEOFAfterDrainError(t *testing.T) {
	local, remote := tcpPair(t)
	inout := &slowDrainInout{fakeInout: fakeInout{feed: idleFeed, drainErr: errors.New("apply failed")}, delay: 300 * time.Millisecond}
	p := testPeer(local, &inout.fakeInout)
	p.inout = inout
	done := keepResult(p)

	_, err := remote.Write(protocol.Record('L', []byte("hello")))
	require.NoError(t, err)
	time.Sleep(600 * time.Millisecond) // batch 1 is in the slow, failing Drain
	_, err = remote.Write(protocol.Record('L', []byte("again")))
	require.NoError(t, err)
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, remote.(*net.TCPConn).CloseWrite())

	select {
	case <-done:
	case <-time.After(8 * time.Second):
		p.Close()
		t.Fatal("Keep hung: the EOF flush waited for a drain goroutine that had exited")
	}
}

// The last batch is still draining when the peer's FIN ends the session.
// Drain relays with its ctx to the other sessions' queues, where a cancelled
// ctx latches ErrCanceledDuringDrain, so it must not be cancelled under it.
func TestLastDrainKeepsLiveContext(t *testing.T) {
	local, remote := tcpPair(t)
	inout := &slowDrainInout{fakeInout: fakeInout{feed: idleFeed}, delay: 500 * time.Millisecond}
	p := testPeer(local, &inout.fakeInout)
	p.inout = inout
	done := keepResult(p)

	_, err := remote.Write(protocol.Record('L', []byte("hello")))
	require.NoError(t, err)
	require.NoError(t, remote.(*net.TCPConn).CloseWrite())

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		p.Close()
		t.Fatal("Keep did not return after the peer closed its side")
	}
	seen := inout.ctxErr.Load()
	require.NotNil(t, seen, "Keep returned before the last batch finished draining")
	assert.NoError(t, *seen, "the last Drain ran with a cancelled ctx")
}

// The writer can sit in Feed for a long time: Syncer.Feed waits up to
// PingWait (30 s in dproxy) for the peer's handshake. When the reader sees
// the peer go, that wait must not hold the session open.
func TestKeepEndsOnEOFWhileFeedWaits(t *testing.T) {
	local, remote := tcpPair(t)
	inout := &fakeInout{feed: func(ctx context.Context) (protocol.Records, error) {
		select {
		case <-ctx.Done():
		case <-time.After(30 * time.Second):
		}
		return nil, nil
	}}
	p := testPeer(local, inout)
	done := keepResult(p)

	time.Sleep(100 * time.Millisecond) // the writer is inside Feed
	require.NoError(t, remote.(*net.TCPConn).CloseWrite())

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		p.Close()
		<-done
		t.Fatal("Keep waited for Feed after the peer closed its side")
	}
}

// tlsPair is tcpPair over TLS, with the test certificates in testdata.
func tlsPair(t *testing.T) (local, remote *tls.Conn, rawRemote net.Conn) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := l.Accept()
		accepted <- c
	}()
	rawLocal, err := net.Dial("tcp", l.Addr().String())
	require.NoError(t, err)
	rawRemote = <-accepted
	require.NotNil(t, rawRemote)
	remote = tls.Server(rawRemote, tlsConfig("a.chotki.local"))
	local = tls.Client(rawLocal, tlsConfig("b.chotki.local"))
	go remote.Handshake()
	require.NoError(t, local.Handshake())
	t.Cleanup(func() { rawLocal.Close(); rawRemote.Close() })
	return local, remote, rawRemote
}

// tls.Conn.Close with a Write in flight closes the raw conn without trying
// to send close_notify, so a stalled TLS writer must not hold Close either.
func TestPeerCloseWithStalledTLSWriter(t *testing.T) {
	local, _, _ := tlsPair(t) // the remote never reads
	inout := &fakeInout{feed: busyFeed}
	p := testPeer(local, inout)
	p.writeTimeout = 30 * time.Second
	done := keepResult(p)
	waitStalled(t, inout)

	start := time.Now()
	p.Close()
	assert.Less(t, time.Since(start), 3*time.Second)
	<-done
}

// Over TLS the peer's close comes as close_notify, or as a bare FIN when the
// process dies. Both must end the session with every record drained.
func TestKeepEndsOnTLSClose(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(remote *tls.Conn, raw net.Conn) error
	}{
		{"close_notify", func(remote *tls.Conn, raw net.Conn) error { return remote.CloseWrite() }},
		{"bare FIN", func(remote *tls.Conn, raw net.Conn) error { return raw.(*net.TCPConn).CloseWrite() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			local, remote, raw := tlsPair(t)
			go func() {
				b := make([]byte, 64<<10)
				for {
					if _, err := remote.Read(b); err != nil {
						return
					}
				}
			}()
			inout := &fakeInout{feed: idleFeed}
			p := testPeer(local, inout)
			done := keepResult(p)

			const sent = 10
			for i := 0; i < sent; i++ {
				_, err := remote.Write(protocol.Record('L', []byte("hello")))
				require.NoError(t, err)
			}
			time.Sleep(100 * time.Millisecond)
			require.NoError(t, tc.close(remote, raw))

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				p.Close()
				t.Fatal("Keep did not return after the TLS peer closed")
			}
			assert.Equal(t, sent, inout.drainedCount())
		})
	}
}

// warnRecorder keeps the messages of Warn calls.
type warnRecorder struct {
	utils.Logger
	mu    sync.Mutex
	warns []string
}

func (w *warnRecorder) Warn(msg string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.warns = append(w.warns, msg)
}

// Closing the Net ends its outbound sessions; that is not a session that
// ended early and must not log the backoff warning.
func TestNetCloseLogsNoEarlySessionWarning(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	held := make(chan net.Conn, 4)
	defer func() {
		for len(held) > 0 {
			(<-held).Close()
		}
	}()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			held <- c // keep the session open
		}
	}()

	log := &warnRecorder{Logger: utils.NewDefaultLogger(slog.LevelError)}
	installed := make(chan struct{}, 1)
	n := NewNet(log,
		func(name string) protocol.FeedDrainCloserTraced {
			installed <- struct{}{}
			return &fakeInout{feed: idleFeed}
		},
		func(name string, p protocol.Traced) {},
		&NetReadBatchOpt{ReadAccumTimeLimit: 100 * time.Millisecond, BufferMaxSize: 1 << 20, BufferMinToProcess: 1 << 10},
	)
	require.NoError(t, n.Connect("tcp://"+l.Addr().String()))
	select {
	case <-installed:
	case <-time.After(5 * time.Second):
		t.Fatal("never connected")
	}

	n.Close() // waits for KeepConnecting to return
	log.mu.Lock()
	defer log.mu.Unlock()
	for _, msg := range log.warns {
		assert.NotContains(t, msg, "session ended early")
	}
}
