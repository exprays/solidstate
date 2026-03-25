// Package rackc is the official Go client library for SolidState.
//
// It provides a high-level, thread-safe Client that manages a single TCP connection
// to a SolidState server, encodes commands using the RACK protocol, and decodes
// responses into typed Go values.
//
// # Basic Usage
//
//	c, err := rackc.Dial("127.0.0.1:6379")
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer c.Close()
//
//	if err := c.Set(ctx, "greeting", []byte("hello")); err != nil {
//	    log.Fatal(err)
//	}
//	val, err := c.Get(ctx, "greeting")
package rackc

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/solidstate-db/solidstate/internal/rack"
)

// Options configures the Dial behaviour.
type Options struct {
	// DialTimeout is the timeout for establishing the TCP connection.
	// Default: 5s.
	DialTimeout time.Duration

	// ReadTimeout is the per-operation read deadline. 0 means no timeout.
	ReadTimeout time.Duration

	// WriteTimeout is the per-operation write deadline. 0 means no timeout.
	WriteTimeout time.Duration
}

func (o *Options) dialTimeout() time.Duration {
	if o.DialTimeout <= 0 {
		return 5 * time.Second
	}
	return o.DialTimeout
}

// Client is a single-connection SolidState client.
// All methods are safe for concurrent use from multiple goroutines.
type Client struct {
	mu   sync.Mutex
	conn net.Conn
	r    *rack.Reader
	w    *rack.Writer
	opts Options
}

// Dial connects to the SolidState server at addr and returns a ready Client.
func Dial(addr string, opts ...Options) (*Client, error) {
	o := Options{}
	if len(opts) > 0 {
		o = opts[0]
	}
	conn, err := net.DialTimeout("tcp", addr, o.dialTimeout())
	if err != nil {
		return nil, fmt.Errorf("rackc: dial %s: %w", addr, err)
	}
	return newClient(conn, o), nil
}

// DialContext is like Dial but respects ctx for the dial phase.
func DialContext(ctx context.Context, addr string, opts ...Options) (*Client, error) {
	o := Options{}
	if len(opts) > 0 {
		o = opts[0]
	}
	d := net.Dialer{Timeout: o.dialTimeout()}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("rackc: dial %s: %w", addr, err)
	}
	return newClient(conn, o), nil
}

func newClient(conn net.Conn, opts Options) *Client {
	return &Client{
		conn: conn,
		r:    rack.NewReader(conn, 0),
		w:    rack.NewWriter(conn, 0),
		opts: opts,
	}
}

// Close closes the underlying TCP connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

// Ping sends PING and expects PONG. Returns nil on success.
func (c *Client) Ping(ctx context.Context) error {
	resp, err := c.do(ctx, "PING")
	if err != nil {
		return err
	}
	if resp.IsError() {
		return fmt.Errorf("rackc: PING error: %s", resp.String())
	}
	return nil
}

// Set stores value under key with optional TTL (0 = no expiry).
func (c *Client) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	args := []string{"SET", key, string(value)}
	if ttl > 0 {
		args = append(args, "PX", fmt.Sprintf("%d", ttl.Milliseconds()))
	}
	resp, err := c.doStrings(ctx, args...)
	if err != nil {
		return err
	}
	if resp.IsError() {
		return fmt.Errorf("rackc: SET: %s", resp.String())
	}
	return nil
}

// Get returns the value stored at key. Returns (nil, nil) when the key is absent.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	resp, err := c.do(ctx, "GET", key)
	if err != nil {
		return nil, err
	}
	if resp.IsError() {
		return nil, fmt.Errorf("rackc: GET: %s", resp.String())
	}
	if resp.IsNullValue() {
		return nil, nil
	}
	return resp.Str, nil
}

// Del deletes one or more keys. Returns the number of keys actually deleted.
func (c *Client) Del(ctx context.Context, keys ...string) (int64, error) {
	args := append([]string{"DEL"}, keys...)
	resp, err := c.doStrings(ctx, args...)
	if err != nil {
		return 0, err
	}
	if resp.IsError() {
		return 0, fmt.Errorf("rackc: DEL: %s", resp.String())
	}
	return resp.Integer, nil
}

// Exists returns the number of the provided keys that exist.
func (c *Client) Exists(ctx context.Context, keys ...string) (int64, error) {
	args := append([]string{"EXISTS"}, keys...)
	resp, err := c.doStrings(ctx, args...)
	if err != nil {
		return 0, err
	}
	if resp.IsError() {
		return 0, fmt.Errorf("rackc: EXISTS: %s", resp.String())
	}
	return resp.Integer, nil
}

// Expire sets a TTL on key. Returns true if the key exists and the TTL was applied.
func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	secs := int64(ttl.Seconds())
	resp, err := c.do(ctx, "EXPIRE", key, fmt.Sprintf("%d", secs))
	if err != nil {
		return false, err
	}
	if resp.IsError() {
		return false, fmt.Errorf("rackc: EXPIRE: %s", resp.String())
	}
	return resp.Integer == 1, nil
}

// TTL returns the remaining TTL for key.
// Returns -1 if no expiry, -2 if key does not exist.
func (c *Client) TTL(ctx context.Context, key string) (time.Duration, error) {
	resp, err := c.do(ctx, "TTL", key)
	if err != nil {
		return 0, err
	}
	if resp.IsError() {
		return 0, fmt.Errorf("rackc: TTL: %s", resp.String())
	}
	switch resp.Integer {
	case -1:
		return -1, nil
	case -2:
		return -2, nil
	default:
		return time.Duration(resp.Integer) * time.Second, nil
	}
}

// DBSize returns the number of keys in the store.
func (c *Client) DBSize(ctx context.Context) (int64, error) {
	resp, err := c.do(ctx, "DBSIZE")
	if err != nil {
		return 0, err
	}
	if resp.IsError() {
		return 0, fmt.Errorf("rackc: DBSIZE: %s", resp.String())
	}
	return resp.Integer, nil
}

// FlushAll removes all keys from the store.
func (c *Client) FlushAll(ctx context.Context) error {
	resp, err := c.do(ctx, "FLUSHALL")
	if err != nil {
		return err
	}
	if resp.IsError() {
		return fmt.Errorf("rackc: FLUSHALL: %s", resp.String())
	}
	return nil
}

// Do sends a raw RACK array command and returns the response Value.
// This is the escape hatch for commands not yet wrapped in typed methods.
func (c *Client) Do(ctx context.Context, args ...string) (rack.Value, error) {
	return c.doStrings(ctx, args...)
}

// ---- internal helpers ----------------------------------------------------- //

func (c *Client) do(ctx context.Context, args ...string) (rack.Value, error) {
	return c.doStrings(ctx, args...)
}

func (c *Client) doStrings(ctx context.Context, args ...string) (rack.Value, error) {
	elems := make([]rack.Value, len(args))
	for i, a := range args {
		elems[i] = rack.BulkStringStr(a)
	}
	cmd := rack.ArrayValue(elems...)

	c.mu.Lock()
	defer c.mu.Unlock()

	// Apply deadlines derived from ctx or opts.
	if deadline, ok := ctx.Deadline(); ok {
		_ = c.conn.SetDeadline(deadline)
		defer c.conn.SetDeadline(time.Time{}) //nolint:errcheck
	} else {
		if c.opts.WriteTimeout > 0 {
			_ = c.conn.SetWriteDeadline(time.Now().Add(c.opts.WriteTimeout))
		}
		if c.opts.ReadTimeout > 0 {
			_ = c.conn.SetReadDeadline(time.Now().Add(c.opts.ReadTimeout))
		}
	}

	if err := c.w.WriteAndFlush(cmd); err != nil {
		return rack.Value{}, fmt.Errorf("rackc: write: %w", err)
	}
	resp, err := c.r.Read()
	if err != nil {
		return rack.Value{}, fmt.Errorf("rackc: read: %w", err)
	}
	return resp, nil
}
