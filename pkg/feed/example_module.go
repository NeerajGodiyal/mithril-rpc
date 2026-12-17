//go:build modules

package feed

import (
	"context"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/gagliardetto/solana-go"
)

// PoolAccountLogger is an example in-process feed module that logs matched
// account updates with their write versions.
type PoolAccountLogger struct {
	Accounts []solana.PublicKey
	Owners   []solana.PublicKey
	Level    bankview.Level
}

func init() {
	Register(&PoolAccountLogger{
		Level: bankview.Processed,
		Owners: []solana.PublicKey{
			solana.MustPublicKeyFromBase58("675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"),
		},
	})
}

func (m *PoolAccountLogger) Name() string { return "pool_logger" }

func (m *PoolAccountLogger) Options() Options {
	return Options{Level: m.Level}
}

func (m *PoolAccountLogger) Filters() map[string]Filter {
	return map[string]Filter{
		"pools": {
			Accounts: m.Accounts,
			Owners:   m.Owners,
			Slots:    true,
		},
	}
}

func (m *PoolAccountLogger) OnBatch(_ context.Context, b *Batch) error {
	for _, a := range b.Accounts {
		mlog.Log.Infof("feed[pool_logger] slot=%d gen=%d acct=%s owner=%s lamports=%d wv=%d tx=%d",
			b.Bank.Slot, b.Bank.Gen, a.Pubkey, a.Owner, a.Lamports, a.WriteVersion, a.TxIndex)
	}
	return nil
}
