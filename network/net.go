// Package network provides high-performance TCP/TLS transport for the Chotki protocol.
package network

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/drpcorg/chotki/protocol"
	"github.com/drpcorg/chotki/utils"
	"github.com/google/uuid"
	"github.com/puzpuzpuz/xsync/v3"
)

// ConnType represents the type of network connection
type ConnType = uint

var (
	// ErrAddressInvalid is returned when the provided address format is invalid
	ErrAddressInvalid = errors.New("the address invalid")
	// ErrAddressDuplicated is returned when attempting to use an address that's already in use
	ErrAddressDuplicated = errors.New("the address already used")
	// ErrAddressUnknown is returned when trying to disconnect from an unknown address
	ErrAddressUnknown = errors.New("address unknown")
	// ErrDisconnected is returned when a connection is closed by the user
	ErrDisconnected = errors.New("disconnected by user")
)

const (
	TCP ConnType = iota + 1
	TLS
	QUIC
)

const (
	// TYPICAL_MTU is the typical Maximum Transmission Unit size
	TYPICAL_MTU = 1500
	// MAX_OUT_QUEUE_LEN is the maximum length of the output queue (16MB of pointers)
	MAX_OUT_QUEUE_LEN = 1 << 20

	// MAX_RETRY_PERIOD is the maximum time to wait between connection retry attempts
	MAX_RETRY_PERIOD = time.Minute
	// MIN_RETRY_PERIOD is the minimum time to wait between connection retry attempts
	MIN_RETRY_PERIOD = time.Second / 2
	// MIN_HEALTHY_SESSION is how long a session must last for KeepConnecting
	// to redial at once after it ends. A shorter one means the session is
	// being ended right away (a deterministic drain error on either side, a
	// bad handshake), so the redial backs off like a failed connect: every
	// redial costs a handshake and a full diff sync.
	MIN_HEALTHY_SESSION = 5 * time.Minute
)

// InstallCallback creates protocol handlers for new connections.
// Called once per connection with the connection name for identification.
type InstallCallback func(name string) protocol.FeedDrainCloserTraced

// DestroyCallback handles protocol handler cleanup when connections terminate.
// Receives the connection name and traced handler for resource deallocation.
type DestroyCallback func(name string, p protocol.Traced)

// Net manages TCP/TLS connection pools with automatic reconnection and load balancing.
// Optimized for high-frequency message streaming where connection resilience and
// batching efficiency are critical for performance.
type Net struct {
	wg        sync.WaitGroup
	log       utils.Logger
	onInstall InstallCallback
	onDestroy DestroyCallback

	conns     *xsync.MapOf[string, *Peer]
	dials     *xsync.MapOf[string, *dial]
	listens   *xsync.MapOf[string, net.Listener]
	ctx       context.Context
	cancelCtx context.CancelFunc

	tlsConfig          *tls.Config
	readBufferTcpSize  int
	writeBufferTcpSize int
	readAccumTimeLimit time.Duration
	writeTimeout       time.Duration
	bufferMaxSize      int
	bufferMinToProcess int
}

// dial is the redial loop ConnectPool runs for a name.
type dial struct {
	peer   string // the name of its sessions in conns
	cancel context.CancelFunc
	done   chan struct{} // closed once the loop and its session have ended
}

type NetOpt interface {
	Apply(*Net)
}

type NetWriteTimeoutOpt struct {
	Timeout time.Duration
}

func (opt *NetWriteTimeoutOpt) Apply(n *Net) {
	n.writeTimeout = opt.Timeout
}

type NetTlsConfigOpt struct {
	Config *tls.Config
}

func (opt *NetTlsConfigOpt) Apply(n *Net) {
	n.tlsConfig = opt.Config
}

type NetReadBatchOpt struct {
	ReadAccumTimeLimit time.Duration
	BufferMaxSize      int
	BufferMinToProcess int
}

func (opt *NetReadBatchOpt) Apply(n *Net) {
	n.readAccumTimeLimit = opt.ReadAccumTimeLimit
	n.bufferMaxSize = opt.BufferMaxSize
	n.bufferMinToProcess = opt.BufferMinToProcess
}

type TcpBufferSizeOpt struct {
	Read  int
	Write int
}

func (opt *TcpBufferSizeOpt) Apply(n *Net) {
	n.readBufferTcpSize = opt.Read
	n.writeBufferTcpSize = opt.Write
}

// NewNet creates a configured network manager with callback-based protocol handlers.
//
// Parameters:
//   - log: Logger for connection events and debugging
//   - install: Creates protocol handlers for new connections
//   - destroy: Cleans up protocol handlers on connection termination
//   - opts: Configuration options for performance tuning
//
// Example with TLS and custom buffering:
//
//	net := NewNet(logger, installHandler, destroyHandler,
//		&NetTlsConfigOpt{Config: tlsConfig},
//		&NetReadBatchOpt{BufferMaxSize: 64*1024, BufferMinToProcess: 4*1024},
//	)
func NewNet(log utils.Logger, install InstallCallback, destroy DestroyCallback, opts ...NetOpt) *Net {
	ctx, cancel := context.WithCancel(context.Background())
	net := &Net{
		log:       log,
		cancelCtx: cancel,
		ctx:       ctx,
		conns:     xsync.NewMapOf[string, *Peer](),
		dials:     xsync.NewMapOf[string, *dial](),
		listens:   xsync.NewMapOf[string, net.Listener](),
		onInstall: install,
		onDestroy: destroy,
	}
	for _, o := range opts {
		o.Apply(net)
	}
	return net
}

type NetStats struct {
	ReadBuffers  map[string]int32
	WriteBatches map[string]int32
}

func (n *Net) GetStats() NetStats {
	stats := NetStats{
		ReadBuffers:  make(map[string]int32),
		WriteBatches: make(map[string]int32),
	}
	n.conns.Range(func(name string, peer *Peer) bool {
		if peer != nil {
			stats.ReadBuffers[name] = peer.GetIncomingPacketBufferSize()
			stats.WriteBatches[name] = int32(peer.writeBatchSize.Val())
		}
		return true
	})
	return stats
}

func (n *Net) Close() error {
	n.cancelCtx()

	n.listens.Range(func(_ string, v net.Listener) bool {
		v.Close()
		return true
	})
	n.listens.Clear()

	n.conns.Range(func(_ string, p *Peer) bool {
		p.Close()
		return true
	})
	n.conns.Clear()

	n.wg.Wait()
	return nil
}

func (n *Net) Connect(addr string) (err error) {
	return n.ConnectPool(addr, []string{addr})
}

// ConnectPool establishes connections to multiple addresses with automatic failover.
// The connection will attempt to connect to each address in the provided list,
// and will retry with exponential backoff if all addresses fail.
//
// The name parameter is used to identify this connection pool in logs and callbacks.
func (n *Net) ConnectPool(name string, addrs []string) (err error) {
	ctx, cancel := context.WithCancel(n.ctx)
	d := &dial{peer: fmt.Sprintf("connect:%s", name), cancel: cancel, done: make(chan struct{})}
	// the entry stays until the loop has exited,
	// so a name can't be reused while its old loop still runs
	if _, ok := n.dials.LoadOrStore(name, d); ok {
		cancel()
		return ErrAddressDuplicated
	}

	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		defer close(d.done)
		defer n.dials.Delete(name)
		n.keepConnecting(ctx, d.peer, addrs)
	}()

	return nil
}

// Disconnect stops the ConnectPool loop for name and ends its session.
// It returns once both are gone, so name can be connected again at once.
func (de *Net) Disconnect(name string) (err error) {
	d, ok := de.dials.Load(name)
	if !ok {
		return ErrAddressUnknown
	}

	d.cancel()
	// That stops the loop. The session runs on the network ctx, so end it by
	// closing its conn, as Peer.Close does. If keepPeer stores the peer after
	// this Load, it sees the cancelled ctx and closes the conn itself.
	if p, ok := de.conns.Load(d.peer); ok {
		p.closeConn()
	}
	<-d.done
	return nil
}

// Listen starts listening for incoming connections on the specified address.
// The address should be in the format "tcp://:port", "tls://:port", or "quic://:port".
// Returns ErrAddressDuplicated if already listening on this address.
func (n *Net) Listen(addr string) error {
	// nil is needed so that Listen cannot be called
	// while creating listener
	if _, ok := n.listens.LoadOrStore(addr, nil); ok {
		return ErrAddressDuplicated
	}

	listener, err := n.createListener(addr)
	if err != nil {
		n.listens.Delete(addr)
		return err
	}
	n.listens.Store(addr, listener)

	n.log.Info("net: listening", "addr", addr)

	n.wg.Add(1)
	go func() {
		n.KeepListening(addr)
		n.wg.Done()
	}()

	return nil
}

func (de *Net) Unlisten(addr string) error {
	listener, ok := de.listens.LoadAndDelete(addr)
	if !ok {
		return ErrAddressUnknown
	}

	return listener.Close()
}

// KeepConnecting continuously attempts to maintain a connection to the provided addresses.
// It implements exponential backoff retry logic and will attempt to connect to each
// address in the list until a successful connection is established.
func (n *Net) KeepConnecting(name string, addrs []string) {
	n.keepConnecting(n.ctx, name, addrs)
}

// keepConnecting is KeepConnecting until ctx is done.
func (n *Net) keepConnecting(ctx context.Context, name string, addrs []string) {
	connBackoff, sessBackoff := MIN_RETRY_PERIOD, MIN_RETRY_PERIOD
	for ctx.Err() == nil {
		var err error
		var conn net.Conn
		for _, addr := range addrs {
			conn, err = n.createConn(ctx, addr)
			if err == nil {
				break
			}
		}

		if err != nil {
			n.log.Error("net: couldn't connect", "name", name, "err", err)

			select {
			case <-time.After(connBackoff):
			case <-ctx.Done():
				break
			}
			connBackoff = min(MAX_RETRY_PERIOD, connBackoff*2)

			continue
		}
		n.setTCPBuffersSize(n.log.WithDefaultArgs(context.Background(), "name", name), conn)
		n.log.Info("net: connected", "name", name)

		// the dial worked: dial failures start from the minimum again
		connBackoff = MIN_RETRY_PERIOD
		start := time.Now()
		n.keepPeer(ctx, name, conn)
		if ctx.Err() != nil {
			// the Net is closing or Disconnect stopped this loop:
			// not a session that ended early
			return
		}
		lasted := time.Since(start)
		if lasted >= MIN_HEALTHY_SESSION {
			// a healthy session ended, e.g. the peer restarted: redial at once
			sessBackoff = MIN_RETRY_PERIOD
			continue
		}

		n.log.Warn("net: session ended early, backing off", "name", name, "lasted", lasted, "backoff", sessBackoff)
		select {
		case <-time.After(sessBackoff):
		case <-ctx.Done():
		}
		sessBackoff = min(MAX_RETRY_PERIOD, sessBackoff*2)
	}
}

// setTCPBuffersSize configures TCP buffer sizes for the given connection.
// It handles both plain TCP connections and TLS-wrapped connections.
func (n *Net) setTCPBuffersSize(ctx context.Context, conn net.Conn) {
	var tconn *net.TCPConn
	switch res := conn.(type) {
	case *tls.Conn:
		nconn, ok := res.NetConn().(*net.TCPConn)
		if !ok {
			n.log.WarnCtx(ctx, "net: unable to set buffers, because tls conn is strange")
			return
		}
		tconn = nconn
	case *net.TCPConn:
		tconn = res
	default:
		n.log.WarnCtx(ctx, "net: unable to set buffers, because unknown connection type")
		return
	}
	if n.readBufferTcpSize > 0 {
		tconn.SetReadBuffer(n.readBufferTcpSize)
	}
	if n.writeBufferTcpSize > 0 {
		tconn.SetWriteBuffer(n.writeBufferTcpSize)
	}
}

// KeepListening continuously accepts incoming connections on the specified address.
// For each accepted connection, it spawns a goroutine to handle the peer communication.
func (n *Net) KeepListening(addr string) {
	for n.ctx.Err() == nil {
		listener, ok := n.listens.Load(addr)
		if !ok {
			break
		}

		conn, err := listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				break
			}

			// reconnects are the client's problem, just continue
			n.log.Error("net: couldn't accept request", "addr", addr, "err", err)
			continue
		}

		remoteAddr := conn.RemoteAddr().String()
		n.log.Info("net: accept connection", "addr", addr, "remoteAddr", remoteAddr)
		n.setTCPBuffersSize(n.log.WithDefaultArgs(context.Background(), "addr", addr, "remoteAdds", remoteAddr), conn)
		n.wg.Add(1)
		go func() {
			n.keepPeer(n.ctx, fmt.Sprintf("listen:%s:%s", uuid.Must(uuid.NewV7()).String(), remoteAddr), conn)
			defer n.wg.Done()
		}()
	}

	if l, ok := n.listens.LoadAndDelete(addr); ok {
		if err := l.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			n.log.Error("net: couldn't correct close listener", "addr", addr, "err", err)
		}
	}

	n.log.Info("net: listener closed", "addr", addr)
}

// keepPeer manages a single peer connection, handling read/write operations
// and cleanup when the connection is closed.
//
// ARCHITECTURE ROLE:
//   - Core peer lifecycle management function
//   - Creates and configures Peer instances with protocol handlers
//   - Manages peer connection lifecycle and error handling
//   - Integrates with the protocol layer via install/destroy callbacks
func (n *Net) keepPeer(ctx context.Context, name string, conn net.Conn) {
	peer := &Peer{
		inout:               n.onInstall(name),
		conn:                conn,
		writeTimeout:        n.writeTimeout,
		readAccumtTimeLimit: n.readAccumTimeLimit,
		bufferMaxSize:       n.bufferMaxSize,
		bufferMinToProcess:  n.bufferMinToProcess,
		writeBatchSize:      &utils.AvgVal{},
	}
	// Take a wg slot before the peer can be found in conns: Peer.Close's
	// wg.Wait must not race Keep's first wg.Add, and a Net.Close that finds
	// the peer waits for Keep. Released before keepPeer's own peer.Close.
	peer.wg.Add(1)
	n.conns.Store(name, peer)
	if ctx.Err() != nil {
		// Disconnect looked for the peer before it was stored: end it here
		peer.closed.Store(true)
		peer.closeConn()
	}

	// Keep runs on the network ctx, not on ctx: cancelling ctx would cancel
	// the ctx of a Drain in flight (see keepRead). Disconnect ends the
	// session by closing its conn instead.
	readErr, writeErr, closeErr := peer.Keep(n.ctx)
	peer.wg.Done()
	if readErr != nil {
		n.log.Error("net: couldn't read from peer", "name", name, "err", readErr, "trace_id", peer.GetTraceId())
	}
	if writeErr != nil {
		n.log.Error("net: couldn't write to peer", "name", name, "err", writeErr, "trace_id", peer.GetTraceId())
	}
	if closeErr != nil {
		n.log.Error("net: couldn't correct close peer", "name", name, "err", closeErr, "trace_id", peer.GetTraceId())
	}

	n.conns.Delete(name)
	peer.Close()
	n.onDestroy(name, peer)
}

// createListener creates a network listener based on the address scheme.
// Supports TCP, TLS, and QUIC (unimplemented) protocols.
func (n *Net) createListener(addr string) (net.Listener, error) {
	connType, address, err := parseAddr(addr)
	if err != nil {
		return nil, err
	}

	var listener net.Listener
	switch connType {
	case TCP:
		config := net.ListenConfig{}
		if listener, err = config.Listen(n.ctx, "tcp", address); err != nil {
			return nil, err
		}

	case TLS:
		config := net.ListenConfig{}
		if listener, err = config.Listen(n.ctx, "tcp", address); err != nil {
			return nil, err
		}

		listener = tls.NewListener(listener, n.tlsConfig)

	case QUIC:
		return nil, errors.New("QUIC unimplemented")
	}

	return listener, nil
}

// createConn creates a network connection based on the address scheme.
// Supports TCP, TLS, and QUIC (unimplemented) protocols.
func (n *Net) createConn(ctx context.Context, addr string) (net.Conn, error) {
	connType, address, err := parseAddr(addr)
	if err != nil {
		return nil, err
	}

	var conn net.Conn
	switch connType {
	case TCP:
		d := net.Dialer{Timeout: time.Minute}
		if conn, err = d.DialContext(ctx, "tcp", address); err != nil {
			return nil, err
		}

	case TLS:
		d := tls.Dialer{Config: n.tlsConfig}

		if conn, err = d.DialContext(ctx, "tcp", address); err != nil {
			return nil, err
		}

	case QUIC:
		return nil, errors.New("QUIC unimplemented")
	}

	return conn, err
}

// parseAddr parses a network address string and returns the connection type
// and address components. Supports URLs with schemes like "tcp://", "tls://", etc.
//
// Examples:
//   - "tcp://localhost:8080" -> TCP, "localhost:8080"
//   - "tls://example.com:443" -> TLS, "example.com:443"
//   - "localhost:8080" -> TCP, "localhost:8080"
func parseAddr(addr string) (ConnType, string, error) {
	u, err := url.Parse(addr)
	if err != nil {
		return TCP, "", err
	}

	var conn ConnType

	switch u.Scheme {
	case "", "tcp", "tcp4", "tcp6":
		conn = TCP
	case "tls":
		conn = TLS
	case "quic":
		conn = QUIC
	default:
		return conn, addr, ErrAddressInvalid
	}

	u.Scheme = ""
	address := strings.TrimPrefix(u.String(), "//")

	return conn, address, nil
}
