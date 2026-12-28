package fastdialer

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCachedDialIsValidated(t *testing.T) {
	resolver, _, shutdown := startMockDNSServer(t, map[string]string{
		"cached.test": "127.0.0.1",
	})
	defer shutdown()

	port := listenBanner(t, "127.0.0.1", "0", "one")
	target := net.JoinHostPort("cached.test", port)

	var block atomic.Bool
	fd := newPinTestDialer(t, resolver, func(opts *Options) {
		opts.OnValidateTarget = func(hostname, ip, port string) error {
			if block.Load() {
				return errors.New("blocked")
			}
			return nil
		}
	})

	conn, err := fd.Dial(context.Background(), "tcp", target)
	require.NoError(t, err)
	require.Equal(t, "one", readBanner(t, conn))
	require.True(t, fd.dialCache.Has("tcp-"+target), "first dial is cached")

	block.Store(true)
	_, err = fd.Dial(context.Background(), "tcp", target)
	require.ErrorIs(t, err, NoAddressAllowedError)

	block.Store(false)
	conn, err = fd.Dial(context.Background(), "tcp", target)
	require.NoError(t, err)
	require.Equal(t, "one", readBanner(t, conn))
}

// TestDialCacheExpiresWithDNSAnswer ensures dials of an address stop using
// the ips of an answer once it is older than DNSCacheTTL, so a name that moved
// is dialed at its new ip.
func TestDialCacheExpiresWithDNSAnswer(t *testing.T) {
	const ttl = 300 * time.Millisecond
	port := listenBanner(t, "127.0.0.1", "0", "one")
	listenBanner(t, "127.0.0.2", port, "two")

	base := startZone(t, map[string][]string{"moved.test": {"127.0.0.1"}})
	d := newDNSTestDialer(t, nil, base, func(o *Options) { o.DNSCacheTTL = ttl })
	target := net.JoinHostPort("moved.test", port)

	conn, err := d.Dial(context.Background(), "tcp", target)
	require.NoError(t, err)
	require.Equal(t, "one", readBanner(t, conn))

	base.set("moved.test", []string{"127.0.0.2"})
	conn, err = d.Dial(context.Background(), "tcp", target)
	require.NoError(t, err)
	require.Equal(t, "one", readBanner(t, conn), "dialed from the cache within the ttl")

	time.Sleep(ttl + 50*time.Millisecond)
	conn, err = d.Dial(context.Background(), "tcp", target)
	require.NoError(t, err)
	require.Equal(t, "two", readBanner(t, conn))
}
