package feed

import "github.com/prometheus/client_golang/prometheus"

// PrometheusCollector exports Hub feed metrics to a Prometheus registry
// without acquiring any Hub dispatcher locks.
type PrometheusCollector struct {
	hub *Hub

	capturesAccepted       *prometheus.Desc
	capturesDropped        *prometheus.Desc
	controlEvents          *prometheus.Desc
	activeSubscribers      *prometheus.Desc
	unionKeys              *prometheus.Desc
	slowDisconnects        *prometheus.Desc
	gapDisconnects         *prometheus.Desc
	outOfRangeRejects      *prometheus.Desc
	resets                 *prometheus.Desc
	filterUpdates          *prometheus.Desc
	filterUpdatesCoalesced *prometheus.Desc
	wireCacheHits          *prometheus.Desc
	wireCacheMisses        *prometheus.Desc
	retainedBanks          *prometheus.Desc
	retainedBytes          *prometheus.Desc
	lastProcessedSlot      *prometheus.Desc
	lastFinalizedSlot      *prometheus.Desc
	lastDurableSlot        *prometheus.Desc
	lastDispatchLagNanos   *prometheus.Desc
}

// NewPrometheusCollector creates a prometheus.Collector backed by hub.Metrics().
func NewPrometheusCollector(hub *Hub) *PrometheusCollector {
	return &PrometheusCollector{
		hub:                    hub,
		capturesAccepted:       prometheus.NewDesc("mithril_feed_captures_accepted_total", "Total captured banks accepted by feed hub", nil, nil),
		capturesDropped:        prometheus.NewDesc("mithril_feed_captures_dropped_total", "Total captured banks dropped due to full capture queue", nil, nil),
		controlEvents:          prometheus.NewDesc("mithril_feed_control_events_total", "Total commitment/lifecycle control events processed by feed hub", nil, nil),
		activeSubscribers:      prometheus.NewDesc("mithril_feed_active_subscribers", "Current active feed subscribers", nil, nil),
		unionKeys:              prometheus.NewDesc("mithril_feed_union_keys", "Current distinct keys/signatures in the active union filter", nil, nil),
		slowDisconnects:        prometheus.NewDesc("mithril_feed_slow_disconnects_total", "Total subscribers disconnected for falling behind queue bounds", nil, nil),
		gapDisconnects:         prometheus.NewDesc("mithril_feed_gap_disconnects_total", "Total subscribers disconnected due to a capture gap", nil, nil),
		outOfRangeRejects:      prometheus.NewDesc("mithril_feed_out_of_range_rejects_total", "Total from_slot subscriptions rejected as out of range", nil, nil),
		resets:                 prometheus.NewDesc("mithril_feed_resets_total", "Total feed hub rewind/reset events", nil, nil),
		filterUpdates:          prometheus.NewDesc("mithril_feed_filter_updates_total", "Total dynamic filter updates applied", nil, nil),
		filterUpdatesCoalesced: prometheus.NewDesc("mithril_feed_filter_updates_coalesced_total", "Total rapid dynamic filter updates coalesced by FilterApplyInterval", nil, nil),
		wireCacheHits:          prometheus.NewDesc("mithril_feed_wire_cache_hits_total", "Total multi-subscriber lock-free wire cache hits", nil, nil),
		wireCacheMisses:        prometheus.NewDesc("mithril_feed_wire_cache_misses_total", "Total multi-subscriber lock-free wire cache misses", nil, nil),
		retainedBanks:          prometheus.NewDesc("mithril_feed_retained_banks", "Current banks retained in the in-memory from_slot resume window", nil, nil),
		retainedBytes:          prometheus.NewDesc("mithril_feed_retained_bytes", "Approximate bytes retained in the in-memory resume window", nil, nil),
		lastProcessedSlot:      prometheus.NewDesc("mithril_feed_last_processed_slot", "Last processed slot published through the feed hub", nil, nil),
		lastFinalizedSlot:      prometheus.NewDesc("mithril_feed_last_finalized_slot", "Last finalized slot published through the feed hub", nil, nil),
		lastDurableSlot:        prometheus.NewDesc("mithril_feed_last_durable_slot", "Last durable folded slot published through the feed hub", nil, nil),
		lastDispatchLagNanos:   prometheus.NewDesc("mithril_feed_last_dispatch_lag_nanoseconds", "Duration in nanoseconds of the most recent bank dispatch pass", nil, nil),
	}
}

func (c *PrometheusCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.capturesAccepted
	ch <- c.capturesDropped
	ch <- c.controlEvents
	ch <- c.activeSubscribers
	ch <- c.unionKeys
	ch <- c.slowDisconnects
	ch <- c.gapDisconnects
	ch <- c.outOfRangeRejects
	ch <- c.resets
	ch <- c.filterUpdates
	ch <- c.filterUpdatesCoalesced
	ch <- c.wireCacheHits
	ch <- c.wireCacheMisses
	ch <- c.retainedBanks
	ch <- c.retainedBytes
	ch <- c.lastProcessedSlot
	ch <- c.lastFinalizedSlot
	ch <- c.lastDurableSlot
	ch <- c.lastDispatchLagNanos
}

func (c *PrometheusCollector) Collect(ch chan<- prometheus.Metric) {
	if c == nil || c.hub == nil {
		return
	}
	s := c.hub.Metrics().Snapshot()
	ch <- prometheus.MustNewConstMetric(c.capturesAccepted, prometheus.CounterValue, float64(s.CapturesAccepted))
	ch <- prometheus.MustNewConstMetric(c.capturesDropped, prometheus.CounterValue, float64(s.CapturesDropped))
	ch <- prometheus.MustNewConstMetric(c.controlEvents, prometheus.CounterValue, float64(s.ControlEvents))
	ch <- prometheus.MustNewConstMetric(c.activeSubscribers, prometheus.GaugeValue, float64(s.ActiveSubscribers))
	ch <- prometheus.MustNewConstMetric(c.unionKeys, prometheus.GaugeValue, float64(s.UnionKeys))
	ch <- prometheus.MustNewConstMetric(c.slowDisconnects, prometheus.CounterValue, float64(s.SlowDisconnects))
	ch <- prometheus.MustNewConstMetric(c.gapDisconnects, prometheus.CounterValue, float64(s.GapDisconnects))
	ch <- prometheus.MustNewConstMetric(c.outOfRangeRejects, prometheus.CounterValue, float64(s.OutOfRangeRejects))
	ch <- prometheus.MustNewConstMetric(c.resets, prometheus.CounterValue, float64(s.Resets))
	ch <- prometheus.MustNewConstMetric(c.filterUpdates, prometheus.CounterValue, float64(s.FilterUpdates))
	ch <- prometheus.MustNewConstMetric(c.filterUpdatesCoalesced, prometheus.CounterValue, float64(s.FilterUpdatesCoalesced))
	ch <- prometheus.MustNewConstMetric(c.wireCacheHits, prometheus.CounterValue, float64(s.WireCacheHits))
	ch <- prometheus.MustNewConstMetric(c.wireCacheMisses, prometheus.CounterValue, float64(s.WireCacheMisses))
	ch <- prometheus.MustNewConstMetric(c.retainedBanks, prometheus.GaugeValue, float64(s.RetainedBanks))
	ch <- prometheus.MustNewConstMetric(c.retainedBytes, prometheus.GaugeValue, float64(s.RetainedBytes))
	ch <- prometheus.MustNewConstMetric(c.lastProcessedSlot, prometheus.GaugeValue, float64(s.LastProcessedSlot))
	ch <- prometheus.MustNewConstMetric(c.lastFinalizedSlot, prometheus.GaugeValue, float64(s.LastFinalizedSlot))
	ch <- prometheus.MustNewConstMetric(c.lastDurableSlot, prometheus.GaugeValue, float64(s.LastDurableSlot))
	ch <- prometheus.MustNewConstMetric(c.lastDispatchLagNanos, prometheus.GaugeValue, float64(s.LastDispatchLagNanos))
}
