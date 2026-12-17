// Package feed implements Mithril's bounded in-node update feed, exact
// per-subscriber filtering, commitment/fork lifecycle hub, and module API.
package feed

import (
	"context"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/gagliardetto/solana-go"
)

// BankID names one execution of a slot. Gen comes from a node-wide counter
// taken when the bank's capture opens, so a re-executed slot gets a new Gen.
type BankID struct {
	Slot uint64
	Gen  uint64
}

// SlotStatus represents the lifecycle state of a replayed or produced bank.
type SlotStatus uint8

const (
	SlotCreated            SlotStatus = iota // bank opened (streaming or whole block)
	SlotProcessed                            // block executed and its view published
	SlotNotarized                            // verified notarization certificate
	SlotFinalized                            // finalized and passed the fold gate
	SlotDurable                              // folded into the on-disk store
	SlotDead                                 // abandoned; every earlier event of this bank is void
	SlotFirstShredReceived                   // first shred arrived over UDP/turbine
	SlotCompleted                            // all shreds assembled over UDP/turbine (before replay)
)

func (s SlotStatus) String() string {
	switch s {
	case SlotCreated:
		return "created"
	case SlotProcessed:
		return "processed"
	case SlotNotarized:
		return "notarized"
	case SlotFinalized:
		return "finalized"
	case SlotDurable:
		return "durable"
	case SlotDead:
		return "dead"
	case SlotFirstShredReceived:
		return "first_shred_received"
	case SlotCompleted:
		return "completed"
	default:
		return "unknown"
	}
}

// SlotEvent describes a slot lifecycle transition for a specific BankID.
type SlotEvent struct {
	Bank       BankID
	Parent     uint64
	BlockID    solana.Hash // zero until known
	Status     SlotStatus
	DeadReason string // populated only for SlotDead
}

// LoadedAddresses holds address lookup table keys resolved for a transaction.
type LoadedAddresses struct {
	Writable []solana.PublicKey
	Readonly []solana.PublicKey
}

// InnerInstruction captures one CPI invocation executed inside a top-level
// instruction.
type InnerInstruction struct {
	ProgramIDIndex uint8
	Accounts       []uint8
	Data           []byte
	StackHeight    uint32
}

// InnerInstructionGroup groups inner instructions under one top-level
// instruction index.
type InnerInstructionGroup struct {
	Index        uint8
	Instructions []InnerInstruction
}

// TokenBalance captures raw pre- or post-execution token balance state for an
// account key.
type TokenBalance struct {
	AccountIndex uint16
	Mint         solana.PublicKey
	Owner        solana.PublicKey
	ProgramID    solana.PublicKey
	Amount       uint64
	Decimals     uint8
}

// ReturnData captures program return data set during transaction execution.
type ReturnData struct {
	ProgramID solana.PublicKey
	Data      []byte
}

// TxEvent captures a committed transaction's core and optional full-metadata feed fields.
type TxEvent struct {
	Bank              BankID
	Index             uint32 // position in the block
	Signature         solana.Signature
	Tx                *solana.Transaction // as executed; shared, never mutated
	Loaded            LoadedAddresses     // keys from address lookup tables
	IsVote            bool
	Err               []byte // nil on success; Solana bincode TransactionError encoding
	Fee               uint64
	ComputeUnits      uint64
	CostUnits         uint64
	HasCostUnits      bool
	PreBalances       []uint64 // lamports, in account-key order
	PostBalances      []uint64 // lamports, in account-key order
	HasFullMetadata   bool     // true when full transaction metadata was captured
	LogMessages       []string
	InnerInstructions []InnerInstructionGroup
	PreTokenBalances  []TokenBalance
	PostTokenBalances []TokenBalance
	ReturnData        *ReturnData
}

// AccountEvent captures a single committed account write or bank-end update.
type AccountEvent struct {
	Bank         BankID
	Pubkey       solana.PublicKey
	Lamports     uint64
	Owner        solana.PublicKey
	Executable   bool
	RentEpoch    uint64
	Data         []byte // owned copy; nil when the subscriber asked for no data
	WriteVersion uint64 // node-wide, increasing per account in write order
	TxIndex      int32  // -1 for a write outside any transaction
	Signature    solana.Signature
}

// Reward captures one block-level reward entry.
type Reward struct {
	Pubkey      solana.PublicKey
	Lamports    int64
	PostBalance uint64
	RewardType  string
	Commission  string
}

// BlockMeta captures block-level metadata for a completed bank.
type BlockMeta struct {
	Bank                BankID
	Parent              uint64
	Blockhash           solana.Hash
	ParentBlockhash     solana.Hash
	BlockHeight         uint64
	BlockTime           int64
	TxCount             uint64
	EntriesCount        uint64
	UpdatedAccountCount uint64 // total modified accounts in block (independent of UnionFilter)
	Rewards             []Reward
	NumRewardPartitions *uint64
}

// EntryEvent captures one PoH entry within a completed bank.
type EntryEvent struct {
	Bank                     BankID
	Index                    uint64
	NumHashes                uint64
	Hash                     solana.Hash
	ExecutedTransactionCount uint64
	StartingTransactionIndex uint64
}

// SlotPartMeta describes one named slot filter part on a subscription.
type SlotPartMeta struct {
	Name               string
	FilterByCommitment bool
	SuppressInterslot  bool
}

// BlockUpdate captures one matched Yellowstone SubscribeUpdateBlock payload
// produced by a blocks subscription part.
type BlockUpdate struct {
	PartNames           []string
	Meta                *BlockMeta
	Txs                 []TxEvent
	Accounts            []AccountEvent
	Entries             []EntryEvent
	ExecutedTxCount     uint64
	UpdatedAccountCount uint64
	EntriesCount        uint64
	// CacheKey is 1..8 when this BlockUpdate contains unfiltered bank slices
	// (bitmask of includeTx|includeAcct|includeEntries + 1), allowing shared
	// multi-subscriber wire caching; 0 when filtered by account_include.
	CacheKey uint8
}

// Batch is one bank's events, released at one commitment level (or a
// subsequent status-only transition / SlotDead). Subscribers must treat every
// slice and referenced object in Batch as immutable.
type Batch struct {
	Bank                 BankID
	Level                bankview.Level
	Slot                 SlotEvent
	Meta                 *BlockMeta     // nil unless requested and this is the initial delivery
	Entries              []EntryEvent   // bank entries, in slot order
	Txs                  []TxEvent      // block order
	Accounts             []AccountEvent // write-version order
	BlockUpdates         []BlockUpdate  // matched SubscribeUpdateBlock deliveries
	TxParts              []PartMask     // per tx: which named filter parts matched (nil when UniformTxMask != 0)
	AccountParts         []PartMask     // per account: which named filter parts matched (nil when UniformAccountMask != 0)
	UniformTxMask        PartMask       // non-zero when every entry in Txs shares this exact PartMask
	UniformAccountMask   PartMask       // non-zero when every entry in Accounts shares this exact PartMask
	View                 *bankview.View // read other accounts as of this bank
	PartNames            []string       // sorted part names indexed by PartMask bits
	MetaPartNames        []string       // sorted BlockMeta part names (with filter prefix)
	EntryPartNames       []string       // sorted Entry part names (with filter prefix)
	SlotParts            []SlotPartMeta // sorted slot filter parts active for this batch
	ApproxBytes          uint64         // precomputed byte estimate when available (0 = compute on demand)
	AccountsDataSliced   bool           // true if any account part on subscription used slicing/no-data
	StatusOnly           bool           // true for post-delivery commitment / SlotDead batches
	Streaming            bool           // true for intra-slot deltas before bank seal
	ImpliedConfirmed     bool           // emit SLOT_CONFIRMED before SLOT_FINALIZED for Processed gRPC slot streams
	CompletedAlreadySent bool           // true if early SlotCompleted was already emitted at shred completion
}

// TxPartMask returns the PartMask for Txs[i], honoring UniformTxMask without
// requiring a per-transaction PartMask slice allocation.
func (b *Batch) TxPartMask(i int) PartMask {
	if b.UniformTxMask != 0 {
		return b.UniformTxMask
	}
	return b.TxParts[i]
}

// AccountPartMask returns the PartMask for Accounts[i], honoring
// UniformAccountMask without requiring a per-account PartMask slice allocation.
func (b *Batch) AccountPartMask(i int) PartMask {
	if b.UniformAccountMask != 0 {
		return b.UniformAccountMask
	}
	return b.AccountParts[i]
}

// PartMask has bit i set when the subscription's i-th part (in sorted name
// order) matched the event.
type PartMask uint64

// Options configures a single hub subscription.
type Options struct {
	Level    bankview.Level
	FromSlot *uint64
}

// Config configures the feed Hub and its bounds.
type Config struct {
	Enabled              bool
	GRPCListen           string
	TokenFile            string
	Modules              []string
	MaxSubscribers       int
	MaxKeysPerSubscriber int
	MaxUnionKeys         int
	AllowAllTransactions bool
	AllowAllAccounts     bool
	CaptureQueueBlocks   int
	SubscriberQueueMB    int
	ResumeSlots          int
	ResumeMB             int
	ResumeGrace          time.Duration
	MaxBankCaptureMB     int  // per-bank safety cap on captured account bytes; 0 uses default
	FullTxMetadata       bool // capture logs, inner instructions, token balances, return data
	StreamIntraSlot      bool // emit matched writes/txs during streaming execution
	HistoryResume        bool // allow durable resume older than in-memory ring via kept blocks/history
}

// DefaultConfig returns the default [feed] configuration.
func DefaultConfig() Config {
	return Config{
		Enabled:              false,
		GRPCListen:           "127.0.0.1:10000",
		MaxSubscribers:       16,
		MaxKeysPerSubscriber: 10_000,
		MaxUnionKeys:         100_000,
		AllowAllTransactions: false,
		AllowAllAccounts:     false,
		CaptureQueueBlocks:   64,
		SubscriberQueueMB:    64,
		ResumeSlots:          512,
		ResumeMB:             1024,
		ResumeGrace:          2 * time.Minute,
		MaxBankCaptureMB:     128,
		FullTxMetadata:       true,
		StreamIntraSlot:      false,
		HistoryResume:        true,
	}
}

func (c Config) normalized() Config {
	d := DefaultConfig()
	if c.MaxSubscribers <= 0 {
		c.MaxSubscribers = d.MaxSubscribers
	}
	if c.MaxKeysPerSubscriber <= 0 {
		c.MaxKeysPerSubscriber = d.MaxKeysPerSubscriber
	}
	if c.MaxUnionKeys <= 0 {
		c.MaxUnionKeys = d.MaxUnionKeys
	}
	if c.CaptureQueueBlocks <= 0 {
		c.CaptureQueueBlocks = d.CaptureQueueBlocks
	}
	if c.SubscriberQueueMB <= 0 {
		c.SubscriberQueueMB = d.SubscriberQueueMB
	}
	if c.ResumeSlots <= 0 {
		c.ResumeSlots = d.ResumeSlots
	}
	if c.ResumeMB <= 0 {
		c.ResumeMB = d.ResumeMB
	}
	if c.ResumeGrace < 0 {
		c.ResumeGrace = 0
	} else if c.ResumeGrace == 0 {
		c.ResumeGrace = d.ResumeGrace
	}
	if c.MaxBankCaptureMB <= 0 {
		c.MaxBankCaptureMB = d.MaxBankCaptureMB
	}
	return c
}

// CapturedBank is the immutable per-bank capture handed from replay to the hub
// after execution and consensus acceptance.
type CapturedBank struct {
	Bank               BankID
	Parent             uint64
	Blockhash          solana.Hash
	ParentBlockhash    solana.Hash
	BlockID            solana.Hash
	HasBlockID         bool
	ParentBlockID      solana.Hash
	HasParentBlockID   bool
	Meta               *BlockMeta
	Entries            []EntryEvent
	Txs                []TxEvent
	Accounts           []AccountEvent
	View               *bankview.View
	Union              *UnionFilter
	ApproxBytes        uint64
	AccountApproxBytes uint64 // optional precomputed account payload bytes (0 => scan)
	Incomplete         bool
	IncompleteReason   string
}

func (cb *CapturedBank) blockhash() solana.Hash {
	if cb == nil {
		return solana.Hash{}
	}
	if cb.Blockhash != (solana.Hash{}) {
		return cb.Blockhash
	}
	if cb.Meta != nil && cb.Meta.Blockhash != (solana.Hash{}) {
		return cb.Meta.Blockhash
	}
	if cb.View != nil && cb.View.Blockhash != (solana.Hash{}) {
		return cb.View.Blockhash
	}
	return solana.Hash{}
}

// CapturedDelta carries one committed execution group emitted intra-slot
// during streaming execution.
type CapturedDelta struct {
	Bank             BankID
	Parent           uint64
	Txs              []TxEvent
	Accounts         []AccountEvent
	Union            *UnionFilter
	ApproxBytes      uint64
	Incomplete       bool
	IncompleteReason string
}

// HistoryProvider supplies historical sealed banks from persisted storage
// (kept blocks + account history) for durable FromSlot resume across restarts.
type HistoryProvider interface {
	Range(ctx context.Context) (firstSlot, lastSlot uint64, ok bool, err error)
	Slots(ctx context.Context, from, to uint64) ([]uint64, error)
	ReplayBank(ctx context.Context, slot uint64, filter *UnionFilter, fullTxMeta bool) (*CapturedBank, error)
}
