package network

import (
	"context"
	"net"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// meteredConn paces one accepted or dialed connection against the composed
// per-peer / per-transfer / per-plane / global limits.
//
// anacrolix/torrent v1.63.0 only exposes client-wide token buckets
// (config.go:130-138, peerconn.go:1373), so the daemon-owned connection is the
// only place where a per-peer or per-transfer byte rate can be enforced. The
// global governor bucket still applies in series inside the client, which is
// why "the stricter wins" is structural rather than arithmetic.
type meteredConn struct {
	net.Conn
	up   *rate.Limiter
	down *rate.Limiter

	ctx    context.Context
	cancel context.CancelFunc
	pacer  *ConnPacer

	closeOnce sync.Once
}

// Read reads from the peer and then waits for download tokens, applying
// backpressure to the sender through the normal TCP window.
func (c *meteredConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && c.down != nil && c.down.Limit() != rate.Inf {
		if werr := waitRate(c.ctx, c.down, n); werr != nil && err == nil {
			return n, werr
		}
	}
	return n, err
}

// Write waits for upload tokens before handing bytes to the socket.
func (c *meteredConn) Write(p []byte) (int, error) {
	if len(p) > 0 && c.up != nil && c.up.Limit() != rate.Inf {
		if werr := waitRate(c.ctx, c.up, len(p)); werr != nil {
			return 0, werr
		}
	}
	return c.Conn.Write(p)
}

// Close cancels any in-flight pacing wait, closes the socket and releases the
// pacer registration.
func (c *meteredConn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		if c.cancel != nil {
			c.cancel()
		}
		err = c.Conn.Close()
		if c.pacer != nil {
			c.pacer.Close()
		}
	})
	return err
}

// waitRate consumes n tokens from l, splitting large reads/writes into burst
// sized chunks so a dynamic policy change and connection close are observed
// within roughly one burst.
func waitRate(ctx context.Context, l *rate.Limiter, n int) error {
	if l == nil || n <= 0 || l.Limit() == rate.Inf {
		return nil
	}
	burst := l.Burst()
	if burst <= 0 {
		burst = 16 * 1024
	}
	for n > 0 {
		chunk := n
		if chunk > burst {
			chunk = burst
		}
		res := l.ReserveN(time.Now(), chunk)
		if !res.OK() {
			return nil
		}
		delay := res.Delay()
		if delay <= 0 {
			n -= chunk
			continue
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
			n -= chunk
		case <-ctx.Done():
			timer.Stop()
			res.Cancel()
			return ctx.Err()
		}
	}
	return nil
}
