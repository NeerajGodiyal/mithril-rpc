package bankview

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/stretchr/testify/require"
)

func TestFeedListenerCoexistsWithPubSubListener(t *testing.T) {
	ta := newTestAccounts()
	var p Publisher

	var pubEvents []Level
	p.SetListener(func(level Level, _ *View) {
		pubEvents = append(pubEvents, level)
	})

	var feedLevels []Level
	var abandons []uint64
	var resets int
	p.SetFeedListener(&FeedListener{
		OnLevel:   func(level Level, _ *View) { feedLevels = append(feedLevels, level) },
		OnAbandon: func(fromSlot uint64) { abandons = append(abandons, fromSlot) },
		OnReset:   func() { resets++ },
	})

	p.Reset(ta)
	require.Equal(t, 1, resets)

	pk := key(1)
	ta.ws.Add(10, []*accounts.Account{acct(pk, 100)})
	p.PublishProcessed(view(10))
	ta.ws.Add(11, []*accounts.Account{acct(pk, 200)})
	p.PublishProcessed(view(11))

	p.MarkNotarized(10, view(10).BlockID)
	p.MarkFinalized(10)
	p.MarkDurable(10)
	p.Abandon(11)

	require.Equal(t, []Level{Processed, Processed, Notarized, Finalized, Durable, Processed}, pubEvents)
	require.Equal(t, []Level{Processed, Processed, Notarized, Finalized, Durable, Processed}, feedLevels)
	require.Equal(t, []uint64{11}, abandons)

	p.Reset(nil)
	require.Equal(t, 2, resets)
}

func TestFeedListenerEmitsOnlyExplicitPromotionLevel(t *testing.T) {
	ta := newTestAccounts()
	var p Publisher

	var pubEvents []Level
	p.SetListener(func(level Level, _ *View) {
		pubEvents = append(pubEvents, level)
	})

	var feedEvents []Level
	p.SetFeedListener(&FeedListener{
		OnLevel: func(level Level, _ *View) { feedEvents = append(feedEvents, level) },
	})

	p.Reset(ta)
	pk := key(2)
	ta.ws.Add(10, []*accounts.Account{acct(pk, 100)})
	p.PublishProcessed(view(10))
	ta.ws.Add(11, []*accounts.Account{acct(pk, 200)})
	p.PublishProcessed(view(11))

	pubEvents = nil
	feedEvents = nil

	// Jumping directly to Finalized at 11 must promote Notarized+Finalized for PubSub
	// (unchanged), while emitting ONLY Finalized to feedListener.
	p.MarkFinalized(11)
	require.Equal(t, []Level{Notarized, Finalized}, pubEvents)
	require.Equal(t, []Level{Finalized}, feedEvents)
}
