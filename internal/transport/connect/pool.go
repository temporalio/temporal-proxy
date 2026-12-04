package connect

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
)

const (
	// defaultIdleTimeout is how long a transient connection may go unused before
	// it is closed. Temporal long polls last about a minute and are reissued at
	// once, so a target with active Workers never gets near it, while a target
	// left alone for this long costs one reconnect when it is next used.
	defaultIdleTimeout = 5 * time.Minute

	// defaultTransientLimit is how many transient connections the pool keeps
	// before it closes idle ones to make room. At the default of 32 connections
	// per templated target it holds 128 targets.
	defaultTransientLimit = 4096
)

var (
	// ErrDuplicateKey is returned by Pool.Set when a connection is already
	// registered for the given key.
	ErrDuplicateKey = errors.New("key already defined")

	// ErrKeyNotFound is returned by Pool.Conn when no connection is registered
	// for the given key.
	ErrKeyNotFound = errors.New("no connection for key")
)

type (
	// Pool is a concurrency-safe set of gRPC client connections keyed by a
	// caller-supplied logical key, which is distinct from the dial target.
	// Callers that need two connections to the same dial target (e.g. the same
	// host:port with different TLS server names) must use different keys, or
	// they will collapse onto whichever connection was dialed first. Owners that
	// dial with their own options share a Pool through [Pool.Scoped] or
	// [Pool.Transient], so no key one chooses can reach another's connection.
	// The zero value is not usable; create one with NewPool.
	Pool struct {
		mu          sync.RWMutex
		conns       map[string]*entry
		transient   int
		nextSweep   time.Time
		idleTimeout time.Duration
		limit       int
		closeOnce   sync.Once
		closeErr    error
	}

	// PoolOption configures a Pool at construction.
	PoolOption func(*Pool)

	// entry is one pooled connection. A transient entry counts its leases and
	// when it was last used, so the pool can tell when it is idle.
	entry struct {
		cc        *grpc.ClientConn
		transient bool
		leases    int
		used      time.Time
	}
)

// NewPool returns an empty Pool ready for use, with transient connections
// closed after five idle minutes and capped at 4096 unless opts say otherwise.
func NewPool(opts ...PoolOption) *Pool {
	p := &Pool{
		conns: make(map[string]*entry),
	}

	for _, opt := range opts {
		opt(p)
	}

	p.idleTimeout = cmp.Or(max(p.idleTimeout, 0), defaultIdleTimeout)
	p.limit = cmp.Or(max(p.limit, 0), defaultTransientLimit)

	return p
}

// WithIdleTimeout sets how long a transient connection may go unused before it
// is closed. A non-positive d keeps the default.
func WithIdleTimeout(d time.Duration) PoolOption {
	return func(p *Pool) { p.idleTimeout = d }
}

// WithTransientLimit sets how many transient connections the pool keeps before
// it closes idle ones to make room. A non-positive n keeps the default.
func WithTransientLimit(n int) PoolOption {
	return func(p *Pool) { p.limit = n }
}

// Conn returns the connection registered for key. It returns ErrKeyNotFound
// if no connection is registered for that key.
func (p *Pool) Conn(key string) (*grpc.ClientConn, error) {
	p.mu.RLock()
	e, ok := p.conns[key]
	p.mu.RUnlock()

	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrKeyNotFound, key)
	}

	return e.cc, nil
}

// ConnOrCreate returns the connection registered for key, creating and
// registering one with grpc.NewClient(target, opts...) when none exists yet.
// key is the logical cache key and target is the dial address; callers that
// need distinct connections to the same target (e.g. identical host:port with
// different TLS server names) must pass distinct keys. If callers race to
// create the same key, each constructs a client but only one connection is
// kept; the losers are closed and every caller receives the same
// *grpc.ClientConn. A connection created here is never evicted.
func (p *Pool) ConnOrCreate(key, target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	if conn, _ := p.Conn(key); conn != nil {
		return conn, nil
	}

	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to %s, %w", target, err)
	}

	if err := p.Set(key, conn); err != nil {
		if errors.Is(err, ErrDuplicateKey) {
			_ = conn.Close()   // lost the race; don't leak our dial
			return p.Conn(key) // return the connection that won
		}

		return nil, err
	}

	return conn, nil
}

// Scoped returns a [ConnFactory] whose keys are confined to scope, so two
// owners whose resolvers produce the same key still get separate connections,
// each dialed with its own options. Distinct owners must use distinct scopes.
// Its connections are never evicted.
func (p *Pool) Scoped(scope string) ConnFactory {
	return func(key, target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
		return p.ConnOrCreate(scope+"\x00"+key, target, opts...)
	}
}

// Transient returns a [LeaseFactory] whose keys are confined to scope, for
// targets rendered per request. Its connections are closed once unleased for
// the idle timeout, or sooner when the pool is over its transient limit, but
// never while leased; with every one leased the pool exceeds the limit rather
// than fail the call. Expiry is checked on transient lookups, so the pool runs
// no goroutine of its own. A scope must not also be used with [Pool.Scoped].
func (p *Pool) Transient(scope string) LeaseFactory {
	return func(key, target string, opts ...grpc.DialOption) (*grpc.ClientConn, func(), error) {
		return p.lease(scope+"\x00"+key, target, opts...)
	}
}

// Set registers conn for key. It returns ErrDuplicateKey if a connection is
// already registered for that key, leaving the existing connection untouched.
// A connection registered here is never evicted.
func (p *Pool) Set(key string, conn *grpc.ClientConn) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if _, ok := p.conns[key]; ok {
		return fmt.Errorf("%w: %s", ErrDuplicateKey, key)
	}

	p.conns[key] = &entry{cc: conn}
	return nil
}

// Close shuts down every connection in the pool, joining any errors. It runs
// at most once; subsequent calls return the same result without re-closing.
func (p *Pool) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		errs := make([]error, 0, len(p.conns))
		for _, e := range p.conns {
			if err := e.cc.Close(); err != nil {
				errs = append(errs, err)
			}
		}

		p.mu.Unlock()
		p.closeErr = errors.Join(errs...)
	})

	return p.closeErr
}

// lease returns the connection for key, creating a transient one when none
// exists, along with the func that releases the lease. Connections evicted
// along the way are closed after the lock is dropped.
func (p *Pool) lease(key, target string, opts ...grpc.DialOption) (*grpc.ClientConn, func(), error) {
	p.mu.Lock()
	if e, ok := p.conns[key]; ok {
		release := p.acquire(e)
		evicted := p.sweep()
		p.mu.Unlock()

		closeAll(evicted)
		return e.cc, release, nil
	}
	p.mu.Unlock()

	cc, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to connect to %s, %w", target, err)
	}

	p.mu.Lock()
	e, ok := p.conns[key]
	if ok {
		closeAll([]*grpc.ClientConn{cc}) // lost the race; don't leak our dial
	} else {
		e = &entry{cc: cc, transient: true}
		p.conns[key] = e
		p.transient++
	}

	release := p.acquire(e)
	evicted := append(p.sweep(), p.shrink()...)
	p.mu.Unlock()

	closeAll(evicted)
	return e.cc, release, nil
}

// acquire takes a lease on e and returns the func that gives it back, which
// is safe to call more than once. The caller holds p.mu.
func (p *Pool) acquire(e *entry) func() {
	e.leases++
	e.used = time.Now()

	return sync.OnceFunc(func() {
		p.mu.Lock()
		e.leases--
		e.used = time.Now()
		p.mu.Unlock()
	})
}

// sweep removes the transient entries that have been idle for the timeout,
// at most every half timeout, and returns their connections for the caller to
// close. The caller holds p.mu.
func (p *Pool) sweep() []*grpc.ClientConn {
	now := time.Now()
	if now.Before(p.nextSweep) {
		return nil
	}

	p.nextSweep = now.Add(p.idleTimeout / 2)

	var evicted []*grpc.ClientConn
	for key, e := range p.conns {
		if e.transient && e.leases == 0 && now.Sub(e.used) >= p.idleTimeout {
			delete(p.conns, key)
			p.transient--
			evicted = append(evicted, e.cc)
		}
	}

	return evicted
}

// shrink removes the least recently used idle transient entries until the pool
// is within its limit, or none is idle, and returns their connections for the
// caller to close. The caller holds p.mu.
func (p *Pool) shrink() []*grpc.ClientConn {
	excess := p.transient - p.limit
	if excess <= 0 {
		return nil
	}

	var idle []string
	for key, e := range p.conns {
		if e.transient && e.leases == 0 {
			idle = append(idle, key)
		}
	}

	slices.SortFunc(idle, func(a, b string) int { return p.conns[a].used.Compare(p.conns[b].used) })

	evicted := make([]*grpc.ClientConn, 0, min(excess, len(idle)))
	for _, key := range idle[:min(excess, len(idle))] {
		evicted = append(evicted, p.conns[key].cc)
		delete(p.conns, key)
		p.transient--
	}

	return evicted
}

// closeAll closes conns, ignoring errors: a connection being evicted has
// nothing in flight, and one the pool already closed reports only that.
func closeAll(conns []*grpc.ClientConn) {
	for _, cc := range conns {
		_ = cc.Close()
	}
}
