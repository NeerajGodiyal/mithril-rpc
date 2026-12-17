package feed

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestPrometheusCollectorRegistersAndGathers(t *testing.T) {
	hub := NewHub(DefaultConfig())
	defer hub.Close()

	reg := prometheus.NewRegistry()
	c := NewPrometheusCollector(hub)
	require.NoError(t, reg.Register(c))

	mfs, err := reg.Gather()
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(mfs), 19)

	found := make(map[string]bool, len(mfs))
	for _, mf := range mfs {
		found[mf.GetName()] = true
	}
	require.True(t, found["mithril_feed_active_subscribers"])
	require.True(t, found["mithril_feed_union_keys"])
	require.True(t, found["mithril_feed_wire_cache_hits_total"])
	require.True(t, found["mithril_feed_filter_updates_coalesced_total"])
	require.True(t, found["mithril_feed_last_dispatch_lag_nanoseconds"])
}
