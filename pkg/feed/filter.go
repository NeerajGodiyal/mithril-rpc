package feed

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sort"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/gagliardetto/solana-go"
)

const (
	maxSlicesPerFilter   = 16
	maxSliceOutputBytes  = 16 << 20 // 16 MiB cap per account event
	maxFilterPartNameLen = 128
	maxMemcmpPerFilter   = 16
	maxMemcmpBytes       = 128
	maxLamportsPerFilter = 16
)

var pubkeyHashSeeds = func() [4]uint64 {
	seeds := [4]uint64{
		0x9e3779b97f4a7c15,
		0xbf58476d1ce4e5b9,
		0x94d049bb133111eb,
		0xd6e8feb86659fd93,
	}
	var b [32]byte
	if _, err := rand.Read(b[:]); err == nil {
		for i := range seeds {
			if v := binary.LittleEndian.Uint64(b[i*8 : i*8+8]); v != 0 {
				seeds[i] = v | 1
			}
		}
	}
	return seeds
}()

// Memcmp matches account data bytes starting at Offset.
type Memcmp struct {
	Offset uint64
	Bytes  []byte
}

// DataSlice restricts delivered account data to [Offset, Offset+Length).
type DataSlice struct {
	Offset uint64
	Length uint64
}

// LamportsOp selects a comparison against account lamports.
type LamportsOp uint8

const (
	LamportsEq LamportsOp = iota
	LamportsNe
	LamportsLt
	LamportsGt
)

// LamportsCmp matches account lamports against Value.
type LamportsCmp struct {
	Op    LamportsOp
	Value uint64
}

// Filter defines one named part of a subscription.
type Filter struct {
	// Account updates: by key or by owner; at least one list unless no account
	// filtering is requested.
	Accounts             []solana.PublicKey
	Owners               []solana.PublicKey
	DataSize             *uint64
	Memcmp               []Memcmp
	TokenAccountState    *bool
	Lamports             []LamportsCmp
	NonemptyTxnSignature *bool
	Slices               []DataSlice
	NoData               bool
	AllAccounts          bool // every account write; requires cfg.AllowAllAccounts

	// Transactions: any of TxInclude, all of TxRequired, none of TxExclude.
	TxInclude           []solana.PublicKey
	TxRequired          []solana.PublicKey
	TxExclude           []solana.PublicKey
	TxSignature         *solana.Signature
	Votes               *bool // nil = both
	Failed              *bool // nil = both
	AllTransactions     bool  // every non-vote transaction; requires cfg.AllowAllTransactions
	AllVoteTransactions bool  // every vote transaction; requires cfg.AllowAllTransactions

	Slots                   bool
	SlotsFilterByCommitment bool
	SlotsInterslotUpdates   bool
	SlotsSuppressInterslot  bool
	BlockMeta               bool
	Entries                 bool

	// Blocks: Yellowstone SubscribeRequestFilterBlocks.
	Blocks                    bool
	BlocksAccountInclude      []solana.PublicKey
	BlocksIncludeTransactions bool
	BlocksIncludeAccounts     bool
	BlocksIncludeEntries      bool
}

func (f Filter) wantsAccounts() bool {
	return f.AllAccounts ||
		len(f.Accounts) > 0 ||
		len(f.Owners) > 0 ||
		f.DataSize != nil ||
		len(f.Memcmp) > 0 ||
		f.TokenAccountState != nil ||
		len(f.Lamports) > 0 ||
		f.NonemptyTxnSignature != nil ||
		len(f.Slices) > 0 ||
		f.NoData
}

func (f Filter) hasAccountSelector() bool {
	return f.AllAccounts || len(f.Accounts) > 0 || len(f.Owners) > 0
}

func (f Filter) wantsTxs() bool {
	return f.AllTransactions ||
		f.AllVoteTransactions ||
		f.TxSignature != nil ||
		len(f.TxInclude) > 0 ||
		len(f.TxRequired) > 0 ||
		len(f.TxExclude) > 0 ||
		f.Votes != nil ||
		f.Failed != nil
}

func (f Filter) hasTxSelector() bool {
	return f.AllTransactions ||
		f.AllVoteTransactions ||
		f.TxSignature != nil ||
		len(f.TxInclude) > 0 ||
		len(f.TxRequired) > 0
}

func addUint64Overflow(a, b uint64) (uint64, bool) {
	if a > math.MaxUint64-b {
		return 0, true
	}
	return a + b, false
}

// ValidateParts validates a subscription's filter parts against Config bounds.
func ValidateParts(parts map[string]Filter, cfg Config) error {
	cfg = cfg.normalized()
	if len(parts) == 0 {
		return fmt.Errorf("%w: subscription must specify at least one filter part", ErrInvalidFilter)
	}
	if len(parts) > 64 {
		return fmt.Errorf("%w: at most 64 filter parts supported per subscription (got %d)", ErrFilterLimit, len(parts))
	}
	totalKeys := 0
	for name, f := range parts {
		if len(name) > maxFilterPartNameLen {
			return fmt.Errorf("%w: filter part name length %d exceeds %d", ErrFilterLimit, len(name), maxFilterPartNameLen)
		}
		if !f.wantsAccounts() && !f.wantsTxs() && !f.Slots && !f.BlockMeta && !f.Entries && !f.Blocks {
			return fmt.Errorf("%w: filter part %q selects nothing", ErrInvalidFilter, name)
		}
		if f.Blocks {
			if len(f.BlocksAccountInclude) == 0 {
				if f.BlocksIncludeTransactions && !cfg.AllowAllTransactions {
					return fmt.Errorf("%w: blocks filter %q with include_transactions and empty account_include requires allow_all_transactions", ErrFilterLimit, name)
				}
				if f.BlocksIncludeAccounts && !cfg.AllowAllAccounts {
					return fmt.Errorf("%w: blocks filter %q with include_accounts and empty account_include requires allow_all_accounts", ErrFilterLimit, name)
				}
			}
		}
		if f.wantsAccounts() && !f.hasAccountSelector() {
			return fmt.Errorf("%w: account filter %q must name at least one account or owner", ErrInvalidFilter, name)
		}
		if f.AllAccounts && !cfg.AllowAllAccounts {
			return fmt.Errorf("%w: all_accounts is disabled by node config", ErrFilterLimit)
		}
		if f.wantsTxs() && !f.hasTxSelector() {
			return fmt.Errorf("%w: transaction filter %q must name account_include, account_required, signature, or all_transactions", ErrInvalidFilter, name)
		}
		if (f.AllTransactions || f.AllVoteTransactions) && !cfg.AllowAllTransactions {
			return fmt.Errorf("%w: all_transactions is disabled by node config", ErrFilterLimit)
		}
		if len(f.Memcmp) > maxMemcmpPerFilter {
			return fmt.Errorf("%w: account filter %q has %d memcmp predicates, limit is %d", ErrFilterLimit, name, len(f.Memcmp), maxMemcmpPerFilter)
		}
		for i, m := range f.Memcmp {
			if len(m.Bytes) > maxMemcmpBytes {
				return fmt.Errorf("%w: account filter %q memcmp[%d] length %d exceeds %d", ErrFilterLimit, name, i, len(m.Bytes), maxMemcmpBytes)
			}
			if _, overflow := addUint64Overflow(m.Offset, uint64(len(m.Bytes))); overflow {
				return fmt.Errorf("%w: account filter %q memcmp[%d] offset+length overflows uint64", ErrInvalidFilter, name, i)
			}
		}
		if len(f.Slices) > maxSlicesPerFilter {
			return fmt.Errorf("%w: account filter %q has %d slices, limit is %d", ErrFilterLimit, name, len(f.Slices), maxSlicesPerFilter)
		}
		if len(f.Lamports) > maxLamportsPerFilter {
			return fmt.Errorf("%w: account filter %q has %d lamports predicates, limit is %d", ErrFilterLimit, name, len(f.Lamports), maxLamportsPerFilter)
		}
		for i, l := range f.Lamports {
			if l.Op > LamportsGt {
				return fmt.Errorf("%w: account filter %q lamports[%d] has invalid op %d", ErrInvalidFilter, name, i, l.Op)
			}
		}
		for i, s := range f.Slices {
			if _, overflow := addUint64Overflow(s.Offset, s.Length); overflow {
				return fmt.Errorf("%w: account filter %q slice[%d] offset+length overflows uint64", ErrInvalidFilter, name, i)
			}
		}
		totalKeys += len(f.Accounts) + len(f.Owners) + len(f.TxInclude) + len(f.TxRequired) + len(f.TxExclude) + len(f.BlocksAccountInclude)
		if f.TxSignature != nil {
			totalKeys++
		}
	}
	if totalKeys > cfg.MaxKeysPerSubscriber {
		return fmt.Errorf("%w: subscription uses %d keys, limit is %d", ErrFilterLimit, totalKeys, cfg.MaxKeysPerSubscriber)
	}
	return nil
}

const (
	pubkeyShardCount     = 8
	pubkeyShardThreshold = 16384
)

// pubkeySet is an immutable Swiss-tag flat open-addressed hash table over
// 32-byte public keys. Separating 1-byte H2 tags from tightly packed 32-byte
// keys keeps tags L2-resident so miss probes avoid touching the 32-byte key
// array. Sets at or above pubkeyShardThreshold partition across 8 hash shards
// (bits 53..55 of pubkeyHash) so construction parallelizes 8x across cores
// while lookup remains a single pubkeyHash + 1-shift Swiss probe.
type pubkeySet struct {
	tags   []uint8                      // flat mode (shards == nil); 0 = empty; 1..255 = H2 ((h>>56)|1)
	keys   []solana.PublicKey           // flat mode (shards == nil); 32B aligned
	shards *[pubkeyShardCount]pubkeySet // sharded mode (non-nil for large sets)
	mask   uint64
	count  int
}

func pubkeyShardIdx(h uint64) int {
	return int((h >> 53) & (pubkeyShardCount - 1))
}

func pubkeyHash(k solana.PublicKey) uint64 {
	w0 := binary.LittleEndian.Uint64(k[0:8]) ^ pubkeyHashSeeds[0]
	w1 := binary.LittleEndian.Uint64(k[8:16]) ^ pubkeyHashSeeds[1]
	w2 := binary.LittleEndian.Uint64(k[16:24]) ^ pubkeyHashSeeds[2]
	w3 := binary.LittleEndian.Uint64(k[24:32]) ^ pubkeyHashSeeds[3]
	hi0, lo0 := bits.Mul64(w0, w1)
	hi1, lo1 := bits.Mul64(w2, w3)
	hi2, lo2 := bits.Mul64(lo0^hi1^0x9e3779b97f4a7c15, hi0^lo1^0xbf58476d1ce4e5b9)
	return hi2 ^ lo2
}

func pubkeyCapFor(n int) int {
	capPow2 := 8
	// Keep load factor <= 0.625 (capPow2*5 >= n*8) for short probe chains
	// while avoiding 4x bloat right above power-of-2 boundaries.
	for capPow2*5 < n*8 {
		capPow2 <<= 1
	}
	return capPow2
}

func newPubkeySetWithCap(capHint int) pubkeySet {
	if capHint <= 0 {
		return pubkeySet{}
	}
	capPow2 := pubkeyCapFor(capHint)
	return pubkeySet{
		tags: make([]uint8, capPow2),
		keys: make([]solana.PublicKey, capPow2),
		mask: uint64(capPow2 - 1),
	}
}

func (s *pubkeySet) add(k solana.PublicKey) bool {
	return s.addWithHash(k, pubkeyHash(k))
}

func (s *pubkeySet) addWithHash(k solana.PublicKey, h uint64) bool {
	if len(s.tags) == 0 {
		*s = newPubkeySetWithCap(8)
	} else if (s.count+1)*8 > len(s.tags)*5 {
		s.grow()
	}
	tag := uint8(h>>56) | 1
	idx := h & s.mask
	for {
		t := s.tags[idx]
		if t == 0 {
			s.tags[idx] = tag
			s.keys[idx] = k
			s.count++
			return true
		}
		if t == tag && s.keys[idx] == k {
			return false
		}
		idx = (idx + 1) & s.mask
	}
}

func (s *pubkeySet) grow() {
	newCap := len(s.tags) << 1
	if newCap < 8 {
		newCap = 8
	}
	newTags := make([]uint8, newCap)
	newKeys := make([]solana.PublicKey, newCap)
	mask := uint64(newCap - 1)
	for i, t := range s.tags {
		if t == 0 {
			continue
		}
		k := s.keys[i]
		idx := pubkeyHash(k) & mask
		for newTags[idx] != 0 {
			idx = (idx + 1) & mask
		}
		newTags[idx] = t
		newKeys[idx] = k
	}
	s.tags = newTags
	s.keys = newKeys
	s.mask = mask
}

func (s *pubkeySet) forEach(fn func(solana.PublicKey)) {
	if s == nil || s.count == 0 {
		return
	}
	if s.shards != nil {
		for sid := 0; sid < pubkeyShardCount; sid++ {
			s.shards[sid].forEach(fn)
		}
		return
	}
	for i, t := range s.tags {
		if t != 0 {
			fn(s.keys[i])
		}
	}
}

func (s *pubkeySet) forEachInShard(sid int, fn func(solana.PublicKey, uint64)) {
	if s == nil || s.count == 0 {
		return
	}
	if s.shards != nil {
		sh := &s.shards[sid]
		if sh.count == 0 {
			return
		}
		for i, t := range sh.tags {
			if t != 0 {
				k := sh.keys[i]
				fn(k, pubkeyHash(k))
			}
		}
		return
	}
	for i, t := range s.tags {
		if t != 0 {
			k := s.keys[i]
			h := pubkeyHash(k)
			if pubkeyShardIdx(h) == sid {
				fn(k, h)
			}
		}
	}
}

func newPubkeySet(keys []solana.PublicKey) pubkeySet {
	if len(keys) == 0 {
		return pubkeySet{}
	}
	if len(keys) < pubkeyShardThreshold {
		s := newPubkeySetWithCap(len(keys))
		for _, k := range keys {
			s.addWithHash(k, pubkeyHash(k))
		}
		return s
	}
	return newShardedPubkeySetFromSets(nil, [][]solana.PublicKey{keys}, len(keys))
}

func newShardedPubkeySetFromSets(sets []*pubkeySet, extraSlices [][]solana.PublicKey, capHint int) pubkeySet {
	if len(sets) == 0 && len(extraSlices) == 0 {
		return pubkeySet{}
	}
	shards := new([pubkeyShardCount]pubkeySet)
	perShard := capHint/pubkeyShardCount + 64
	if perShard < 8 {
		perShard = 8
	}
	var wg sync.WaitGroup
	wg.Add(pubkeyShardCount)
	for sid := 0; sid < pubkeyShardCount; sid++ {
		go func(sid int) {
			defer wg.Done()
			sh := newPubkeySetWithCap(perShard)
			for _, src := range sets {
				src.forEachInShard(sid, func(k solana.PublicKey, h uint64) {
					sh.addWithHash(k, h)
				})
			}
			for _, sl := range extraSlices {
				for _, k := range sl {
					h := pubkeyHash(k)
					if pubkeyShardIdx(h) == sid {
						sh.addWithHash(k, h)
					}
				}
			}
			shards[sid] = sh
		}(sid)
	}
	wg.Wait()
	total := 0
	for sid := 0; sid < pubkeyShardCount; sid++ {
		total += shards[sid].count
	}
	return pubkeySet{shards: shards, count: total}
}

func (s *pubkeySet) len() int {
	if s == nil {
		return 0
	}
	return s.count
}

func (s *pubkeySet) hasWithHash(k solana.PublicKey, h uint64) bool {
	if s.count == 0 {
		return false
	}
	tag := uint8(h>>56) | 1
	idx := h & s.mask
	for {
		t := s.tags[idx]
		if t == 0 {
			return false
		}
		if t == tag && s.keys[idx] == k {
			return true
		}
		idx = (idx + 1) & s.mask
	}
}

func (s *pubkeySet) has(k solana.PublicKey) bool {
	if s == nil || s.count == 0 {
		return false
	}
	h := pubkeyHash(k)
	if s.shards != nil {
		return s.shards[pubkeyShardIdx(h)].hasWithHash(k, h)
	}
	return s.hasWithHash(k, h)
}

// UnionFilter is the coarse union of all active subscribers' (and grace-held)
// interests. Replay reads a single *UnionFilter atomically once per bank.
type UnionFilter struct {
	gen           uint64
	accounts      pubkeySet
	owners        pubkeySet
	txAccounts    pubkeySet
	signatures    map[solana.Signature]struct{}
	allTx         bool
	allVoteTx     bool
	allAccounts   bool
	wantSlots     bool
	wantBlockMeta bool
	wantEntries   bool
}

// Gen returns the monotonic generation of this compiled union.
func (u *UnionFilter) Gen() uint64 {
	if u == nil {
		return 0
	}
	return u.gen
}

// TotalKeys returns the total number of distinct keys and signatures in the union.
func (u *UnionFilter) TotalKeys() int {
	if u == nil {
		return 0
	}
	return u.accounts.len() + u.owners.len() + u.txAccounts.len() + len(u.signatures)
}

// HasAccountInterest reports whether any subscriber asks for account updates.
func (u *UnionFilter) HasAccountInterest() bool {
	return u != nil && (u.allAccounts || u.accounts.len() > 0 || u.owners.len() > 0)
}

// HasTxInterest reports whether any subscriber asks for transaction updates.
func (u *UnionFilter) HasTxInterest() bool {
	return u != nil && (u.allTx || u.allVoteTx || u.txAccounts.len() > 0 || len(u.signatures) > 0)
}

// HasBlockMetaInterest reports whether any subscriber asks for block meta.
func (u *UnionFilter) HasBlockMetaInterest() bool {
	return u != nil && u.wantBlockMeta
}

// HasEntryInterest reports whether any subscriber asks for PoH entry updates.
func (u *UnionFilter) HasEntryInterest() bool {
	return u != nil && u.wantEntries
}

// MatchAccount reports whether an account write may be needed by any subscriber.
func (u *UnionFilter) MatchAccount(pubkey, owner solana.PublicKey) bool {
	if u == nil {
		return false
	}
	if u.allAccounts {
		return true
	}
	if u.accounts.has(pubkey) {
		return true
	}
	if u.owners.has(owner) {
		return true
	}
	return false
}

// MatchTx reports whether a transaction may be needed by any subscriber.
// Votes never match allTx; a vote matches allVoteTx or explicit key/signature targets.
func (u *UnionFilter) MatchTx(keys []solana.PublicKey, sig solana.Signature, hasSig bool, isVote bool) bool {
	if u == nil {
		return false
	}
	if u.allTx && !isVote {
		return true
	}
	if u.allVoteTx && isVote {
		return true
	}
	if hasSig && len(u.signatures) > 0 {
		if _, ok := u.signatures[sig]; ok {
			return true
		}
	}
	if u.txAccounts.len() > 0 {
		for _, k := range keys {
			if u.txAccounts.has(k) {
				return true
			}
		}
	}
	return false
}

// Covers reports whether this union captured all interests required by parts.
func (u *UnionFilter) Covers(parts map[string]Filter) bool {
	if u == nil || len(parts) == 0 {
		return false
	}
	for _, f := range parts {
		if f.AllAccounts && !u.allAccounts {
			return false
		}
		if !u.allAccounts {
			for _, k := range f.Accounts {
				if !u.accounts.has(k) {
					return false
				}
			}
			for _, k := range f.Owners {
				if !u.owners.has(k) {
					return false
				}
			}
		}
		if f.AllTransactions && !u.allTx {
			return false
		}
		if f.AllVoteTransactions && !u.allVoteTx {
			return false
		}
		txCoveredByAll := (u.allTx && u.allVoteTx) ||
			(f.Votes != nil && !*f.Votes && u.allTx) ||
			(f.Votes != nil && *f.Votes && u.allVoteTx)
		if !txCoveredByAll {
			if f.TxSignature != nil {
				if _, ok := u.signatures[*f.TxSignature]; !ok {
					return false
				}
			}
			for _, k := range f.TxInclude {
				if !u.txAccounts.has(k) {
					return false
				}
			}
			for _, k := range f.TxRequired {
				if !u.txAccounts.has(k) {
					return false
				}
			}
		}
		if f.BlockMeta && !u.wantBlockMeta {
			return false
		}
		if f.Entries && !u.wantEntries {
			return false
		}
		if f.Blocks {
			if !u.wantBlockMeta {
				return false
			}
			if f.BlocksIncludeEntries && !u.wantEntries {
				return false
			}
			if len(f.BlocksAccountInclude) == 0 {
				if f.BlocksIncludeTransactions && !(u.allTx && u.allVoteTx) {
					return false
				}
				if f.BlocksIncludeAccounts && !u.allAccounts {
					return false
				}
			} else {
				for _, k := range f.BlocksAccountInclude {
					if f.BlocksIncludeTransactions && !(u.allTx && u.allVoteTx) && !u.txAccounts.has(k) {
						return false
					}
					if f.BlocksIncludeAccounts && !u.allAccounts && (!u.accounts.has(k) || !u.owners.has(k)) {
						return false
					}
				}
			}
		}
	}
	return true
}

func CompilePartsUnion(parts map[string]Filter, maxUnionKeys int) (*UnionFilter, error) {
	return compileUnionFromCompiled(0, nil, []map[string]Filter{parts}, maxUnionKeys)
}

func compileUnion(gen uint64, partSets []map[string]Filter, maxUnionKeys int) (*UnionFilter, error) {
	return compileUnionFromCompiled(gen, nil, partSets, maxUnionKeys)
}

// compileUnionFromCompiled builds a UnionFilter directly from subscribers'
// already-compiled immutable pubkeySets plus any ResumeGrace part maps.
// For a single subscriber with no grace leases, it shares the subscriber's
// immutable pubkeySets zero-copy (O(1)). For large multi-subscriber unions
// (>= pubkeyShardThreshold keys), it builds 8-sharded pubkeySets in parallel.
func compileUnionFromCompiled(gen uint64, compiledSubs []*compiledSub, graceParts []map[string]Filter, maxUnionKeys int) (*UnionFilter, error) {
	if len(compiledSubs) == 0 && len(graceParts) == 0 {
		return nil, nil
	}

	u := &UnionFilter{gen: gen}
	hasAny := false
	var (
		acctSets     []*pubkeySet
		ownerSets    []*pubkeySet
		txSets       []*pubkeySet
		acctSlices   [][]solana.PublicKey
		ownerSlices  [][]solana.PublicKey
		txSlices     [][]solana.PublicKey
		acctEst      int
		ownerEst     int
		txEst        int
		maxSingleAct int
		maxSingleOwn int
		maxSingleTx  int
		sigEst       int
	)

	for _, cs := range compiledSubs {
		if cs == nil {
			continue
		}
		var subAcct, subOwn, subTx int
		if cs.wantSlots {
			u.wantSlots = true
			hasAny = true
		}
		if cs.wantBlockMeta {
			u.wantBlockMeta = true
			hasAny = true
		}
		if cs.wantEntries {
			u.wantEntries = true
			hasAny = true
		}
		for i := range cs.acctParts {
			ap := &cs.acctParts[i]
			if ap.allAccounts {
				u.allAccounts = true
				hasAny = true
			}
			if n := ap.accounts.len(); n > 0 {
				acctSets = append(acctSets, &ap.accounts)
				subAcct += n
				hasAny = true
			}
			if n := ap.owners.len(); n > 0 {
				ownerSets = append(ownerSets, &ap.owners)
				subOwn += n
				hasAny = true
			}
		}
		for i := range cs.txParts {
			tp := &cs.txParts[i]
			if tp.allNonVote {
				u.allTx = true
				hasAny = true
			}
			if tp.allVote {
				u.allVoteTx = true
				hasAny = true
			}
			if tp.sig != nil {
				sigEst++
				hasAny = true
			}
			if n := tp.include.len(); n > 0 {
				txSets = append(txSets, &tp.include)
				subTx += n
				hasAny = true
			}
			if n := len(tp.required); n > 0 {
				txSlices = append(txSlices, tp.required)
				subTx += n
				hasAny = true
			}
		}
		for i := range cs.blockParts {
			bp := &cs.blockParts[i]
			u.wantBlockMeta = true
			hasAny = true
			if bp.includeEntries {
				u.wantEntries = true
			}
			if bp.include.len() == 0 {
				if bp.includeTransactions {
					u.allTx = true
					u.allVoteTx = true
				}
				if bp.includeAccounts {
					u.allAccounts = true
				}
			} else {
				if bp.includeTransactions {
					txSets = append(txSets, &bp.include)
					subTx += bp.include.len()
				}
				if bp.includeAccounts {
					acctSets = append(acctSets, &bp.include)
					ownerSets = append(ownerSets, &bp.include)
					subAcct += bp.include.len()
					subOwn += bp.include.len()
				}
			}
		}
		acctEst += subAcct
		ownerEst += subOwn
		txEst += subTx
		if subAcct > maxSingleAct {
			maxSingleAct = subAcct
		}
		if subOwn > maxSingleOwn {
			maxSingleOwn = subOwn
		}
		if subTx > maxSingleTx {
			maxSingleTx = subTx
		}
	}

	for _, parts := range graceParts {
		var subAcct, subOwn, subTx int
		for _, f := range parts {
			if f.Slots {
				u.wantSlots = true
				hasAny = true
			}
			if f.BlockMeta {
				u.wantBlockMeta = true
				hasAny = true
			}
			if f.Entries {
				u.wantEntries = true
				hasAny = true
			}
			if f.Blocks {
				u.wantBlockMeta = true
				hasAny = true
				if f.BlocksIncludeEntries {
					u.wantEntries = true
				}
				if len(f.BlocksAccountInclude) == 0 {
					if f.BlocksIncludeTransactions {
						u.allTx = true
						u.allVoteTx = true
					}
					if f.BlocksIncludeAccounts {
						u.allAccounts = true
					}
				} else {
					if f.BlocksIncludeTransactions {
						txSlices = append(txSlices, f.BlocksAccountInclude)
						subTx += len(f.BlocksAccountInclude)
					}
					if f.BlocksIncludeAccounts {
						acctSlices = append(acctSlices, f.BlocksAccountInclude)
						ownerSlices = append(ownerSlices, f.BlocksAccountInclude)
						subAcct += len(f.BlocksAccountInclude)
						subOwn += len(f.BlocksAccountInclude)
					}
				}
			}
			if f.AllAccounts {
				u.allAccounts = true
				hasAny = true
			}
			if len(f.Accounts) > 0 {
				acctSlices = append(acctSlices, f.Accounts)
				subAcct += len(f.Accounts)
				hasAny = true
			}
			if len(f.Owners) > 0 {
				ownerSlices = append(ownerSlices, f.Owners)
				subOwn += len(f.Owners)
				hasAny = true
			}
			if f.AllTransactions {
				u.allTx = true
				hasAny = true
			}
			if f.AllVoteTransactions {
				u.allVoteTx = true
				hasAny = true
			}
			if f.TxSignature != nil {
				sigEst++
				hasAny = true
			}
			if len(f.TxInclude) > 0 {
				txSlices = append(txSlices, f.TxInclude)
				subTx += len(f.TxInclude)
				hasAny = true
			}
			if len(f.TxRequired) > 0 {
				txSlices = append(txSlices, f.TxRequired)
				subTx += len(f.TxRequired)
				hasAny = true
			}
		}
		acctEst += subAcct
		ownerEst += subOwn
		txEst += subTx
		if subAcct > maxSingleAct {
			maxSingleAct = subAcct
		}
		if subOwn > maxSingleOwn {
			maxSingleOwn = subOwn
		}
		if subTx > maxSingleTx {
			maxSingleTx = subTx
		}
	}

	if !hasAny {
		return nil, nil
	}

	if sigEst > 0 {
		u.signatures = make(map[solana.Signature]struct{}, sigEst)
		for _, cs := range compiledSubs {
			if cs == nil {
				continue
			}
			for i := range cs.txParts {
				if cs.txParts[i].sig != nil {
					u.signatures[*cs.txParts[i].sig] = struct{}{}
				}
			}
		}
		for _, parts := range graceParts {
			for _, f := range parts {
				if f.TxSignature != nil {
					u.signatures[*f.TxSignature] = struct{}{}
				}
			}
		}
	}

	hintFor := func(total, maxSingle int) int {
		if total == 0 {
			return 0
		}
		if len(compiledSubs)+len(graceParts) == 1 || total <= 4096 {
			return total
		}
		if maxUnionKeys > 0 {
			return min(total, maxUnionKeys)
		}
		return max(maxSingle, min(total, 262144))
	}

	buildUnionSet := func(sets []*pubkeySet, slicesIn [][]solana.PublicKey, total, maxSingle int) pubkeySet {
		if total == 0 {
			return pubkeySet{}
		}
		// Zero-copy share when a single immutable compiled pubkeySet supplies all keys.
		if len(sets) == 1 && len(slicesIn) == 0 {
			return *sets[0]
		}
		capHint := hintFor(total, maxSingle)
		if total >= pubkeyShardThreshold {
			return newShardedPubkeySetFromSets(sets, slicesIn, capHint)
		}
		out := newPubkeySetWithCap(capHint)
		for _, src := range sets {
			src.forEach(func(k solana.PublicKey) {
				out.add(k)
			})
		}
		for _, sl := range slicesIn {
			for _, k := range sl {
				out.add(k)
			}
		}
		return out
	}

	u.accounts = buildUnionSet(acctSets, acctSlices, acctEst, maxSingleAct)
	u.owners = buildUnionSet(ownerSets, ownerSlices, ownerEst, maxSingleOwn)
	u.txAccounts = buildUnionSet(txSets, txSlices, txEst, maxSingleTx)

	if maxUnionKeys > 0 && u.TotalKeys() > maxUnionKeys {
		return nil, fmt.Errorf("%w: union filter uses %d keys, limit is %d", ErrFilterLimit, u.TotalKeys(), maxUnionKeys)
	}
	return u, nil
}

type compiledAccountPart struct {
	bit                  PartMask
	allAccounts          bool
	accounts             pubkeySet
	owners               pubkeySet
	dataSize             *uint64
	memcmp               []Memcmp
	tokenAccountState    *bool
	lamports             []LamportsCmp
	nonemptyTxnSignature *bool
	slices               []DataSlice
	noData               bool
}

type compiledTxPart struct {
	bit        PartMask
	include    pubkeySet
	required   []solana.PublicKey
	exclude    pubkeySet
	sig        *solana.Signature
	votes      *bool
	failed     *bool
	allNonVote bool
	allVote    bool
}

type compiledBlockPart struct {
	name                string
	include             pubkeySet
	includeTransactions bool
	includeAccounts     bool
	includeEntries      bool
}

type compiledSub struct {
	parts                  map[string]Filter
	partNames              []string
	acctParts              []compiledAccountPart
	txParts                []compiledTxPart
	blockParts             []compiledBlockPart
	simpleAllAcctsMask     PartMask
	simpleAllNonVoteTxMask PartMask
	simpleAllTxMask        PartMask
	simpleDirectAcctMask   PartMask // non-zero when single pure key/owner acctPart needs no rematch/slicing
	simpleDirectTxMask     PartMask // non-zero when single pure include/sig/1-req txPart needs no rematch
	accountsDataSliced     bool
	wantSlots              bool
	wantPreSlotSignals     bool
	slotParts              []SlotPartMeta
	wantBlockMeta          bool
	metaPartNames          []string
	wantEntries            bool
	entryPartNames         []string
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneParts(parts map[string]Filter) map[string]Filter {
	out := make(map[string]Filter, len(parts))
	for name, f := range parts {
		cp := f
		cp.Accounts = slices.Clone(f.Accounts)
		cp.Owners = slices.Clone(f.Owners)
		cp.DataSize = clonePtr(f.DataSize)
		if len(f.Memcmp) > 0 {
			cp.Memcmp = make([]Memcmp, len(f.Memcmp))
			for i, m := range f.Memcmp {
				cp.Memcmp[i] = Memcmp{Offset: m.Offset, Bytes: slices.Clone(m.Bytes)}
			}
		}
		cp.TokenAccountState = clonePtr(f.TokenAccountState)
		cp.Lamports = slices.Clone(f.Lamports)
		cp.NonemptyTxnSignature = clonePtr(f.NonemptyTxnSignature)
		cp.Slices = slices.Clone(f.Slices)
		cp.TxInclude = slices.Clone(f.TxInclude)
		cp.TxRequired = slices.Clone(f.TxRequired)
		cp.TxExclude = slices.Clone(f.TxExclude)
		cp.BlocksAccountInclude = slices.Clone(f.BlocksAccountInclude)
		cp.TxSignature = clonePtr(f.TxSignature)
		cp.Votes = clonePtr(f.Votes)
		cp.Failed = clonePtr(f.Failed)
		out[name] = cp
	}
	return out
}

func compileSubscription(parts map[string]Filter) *compiledSub {
	cloned := cloneParts(parts)
	names := make([]string, 0, len(cloned))
	for name := range cloned {
		names = append(names, name)
	}
	sort.Strings(names)
	cs := &compiledSub{
		parts:     cloned,
		partNames: names,
	}
	for i, name := range names {
		f := cloned[name]
		bit := PartMask(1) << uint(i)
		if f.Slots {
			cs.wantSlots = true
			if !f.SlotsFilterByCommitment && !f.SlotsSuppressInterslot {
				cs.wantPreSlotSignals = true
			}
			cs.slotParts = append(cs.slotParts, SlotPartMeta{
				Name:               name,
				FilterByCommitment: f.SlotsFilterByCommitment,
				SuppressInterslot:  f.SlotsSuppressInterslot,
			})
		}
		if f.BlockMeta {
			cs.wantBlockMeta = true
			cs.metaPartNames = append(cs.metaPartNames, name)
		}
		if f.Entries {
			cs.wantEntries = true
			cs.entryPartNames = append(cs.entryPartNames, name)
		}
		if f.Blocks {
			cs.blockParts = append(cs.blockParts, compiledBlockPart{
				name:                name,
				include:             newPubkeySet(f.BlocksAccountInclude),
				includeTransactions: f.BlocksIncludeTransactions,
				includeAccounts:     f.BlocksIncludeAccounts,
				includeEntries:      f.BlocksIncludeEntries,
			})
		}
		if f.hasAccountSelector() {
			if f.NoData || len(f.Slices) > 0 {
				cs.accountsDataSliced = true
			}
			ap := compiledAccountPart{
				bit:                  bit,
				allAccounts:          f.AllAccounts,
				accounts:             newPubkeySet(f.Accounts),
				owners:               newPubkeySet(f.Owners),
				dataSize:             f.DataSize,
				memcmp:               f.Memcmp,
				tokenAccountState:    f.TokenAccountState,
				lamports:             f.Lamports,
				nonemptyTxnSignature: f.NonemptyTxnSignature,
				slices:               f.Slices,
				noData:               f.NoData,
			}
			cs.acctParts = append(cs.acctParts, ap)
		}
		if f.hasTxSelector() {
			tp := compiledTxPart{
				bit:        bit,
				include:    newPubkeySet(f.TxInclude),
				required:   f.TxRequired,
				exclude:    newPubkeySet(f.TxExclude),
				sig:        f.TxSignature,
				votes:      f.Votes,
				failed:     f.Failed,
				allNonVote: f.AllTransactions,
				allVote:    f.AllVoteTransactions,
			}
			cs.txParts = append(cs.txParts, tp)
		}
	}
	if len(cs.acctParts) > 0 {
		var mask PartMask
		allSimple := true
		for i := range cs.acctParts {
			ap := &cs.acctParts[i]
			if !ap.allAccounts || ap.dataSize != nil || len(ap.memcmp) > 0 ||
				ap.tokenAccountState != nil || len(ap.lamports) > 0 ||
				ap.nonemptyTxnSignature != nil || len(ap.slices) > 0 || ap.noData {
				allSimple = false
				break
			}
			mask |= ap.bit
		}
		if allSimple {
			cs.simpleAllAcctsMask = mask
		} else if len(cs.acctParts) == 1 {
			ap := &cs.acctParts[0]
			if !ap.allAccounts && (ap.accounts.len() > 0 || ap.owners.len() > 0) &&
				ap.dataSize == nil && len(ap.memcmp) == 0 &&
				ap.tokenAccountState == nil && len(ap.lamports) == 0 &&
				ap.nonemptyTxnSignature == nil && len(ap.slices) == 0 && !ap.noData {
				cs.simpleDirectAcctMask = ap.bit
			}
		}
	}
	if len(cs.txParts) > 0 {
		var nvMask, allMask PartMask
		allNV := true
		allAny := true
		for i := range cs.txParts {
			tp := &cs.txParts[i]
			if tp.sig != nil || tp.failed != nil || tp.exclude.len() > 0 || len(tp.required) > 0 {
				allNV = false
				allAny = false
				break
			}
			if tp.allNonVote && !tp.allVote && (tp.votes == nil || !*tp.votes) {
				nvMask |= tp.bit
				allAny = false
			} else if tp.allNonVote && tp.allVote && tp.votes == nil {
				allMask |= tp.bit
				allNV = false
			} else {
				allNV = false
				allAny = false
				break
			}
		}
		if allNV {
			cs.simpleAllNonVoteTxMask = nvMask
		} else if allAny {
			cs.simpleAllTxMask = allMask
		} else if len(cs.txParts) == 1 {
			tp := &cs.txParts[0]
			if !tp.allNonVote && !tp.allVote && tp.votes == nil && tp.failed == nil && tp.exclude.len() == 0 {
				hasSig := tp.sig != nil
				hasInc := tp.include.len() > 0
				hasReq := len(tp.required) > 0
				// Exactly one selector kind (and for required, exactly 1 key)
				// guarantees every hubRouter match is an exact match.
				if (hasSig && !hasInc && !hasReq) ||
					(!hasSig && hasInc && !hasReq) ||
					(!hasSig && !hasInc && len(tp.required) == 1) {
					cs.simpleDirectTxMask = tp.bit
				}
			}
		}
	}
	return cs
}

func (ap *compiledAccountPart) matches(ev *AccountEvent) bool {
	matchedSelector := ap.allAccounts
	if !matchedSelector && ap.accounts.len() > 0 && ap.accounts.has(ev.Pubkey) {
		matchedSelector = true
	}
	if !matchedSelector && ap.owners.len() > 0 && ap.owners.has(ev.Owner) {
		matchedSelector = true
	}
	if !matchedSelector {
		return false
	}
	if ap.nonemptyTxnSignature != nil {
		hasSig := ev.TxIndex >= 0 && ev.Signature != (solana.Signature{})
		if hasSig != *ap.nonemptyTxnSignature {
			return false
		}
	}
	if ap.dataSize != nil && uint64(len(ev.Data)) != *ap.dataSize {
		return false
	}
	for _, m := range ap.memcmp {
		end, overflow := addUint64Overflow(m.Offset, uint64(len(m.Bytes)))
		if overflow || end > uint64(len(ev.Data)) {
			return false
		}
		if !bytes.Equal(ev.Data[m.Offset:end], m.Bytes) {
			return false
		}
	}
	for _, l := range ap.lamports {
		switch l.Op {
		case LamportsEq:
			if ev.Lamports != l.Value {
				return false
			}
		case LamportsNe:
			if ev.Lamports == l.Value {
				return false
			}
		case LamportsLt:
			if ev.Lamports >= l.Value {
				return false
			}
		case LamportsGt:
			if ev.Lamports <= l.Value {
				return false
			}
		default:
			return false
		}
	}
	if ap.tokenAccountState != nil {
		valid := isValidTokenAccountState(ev.Owner, ev.Lamports, ev.Data)
		if valid != *ap.tokenAccountState {
			return false
		}
	}
	return true
}

func isValidTokenAccountState(owner solana.PublicKey, lamports uint64, data []byte) bool {
	if _, _, _, ok := rpcindex.TokenAccountFields(owner, lamports, data); !ok {
		return false
	}
	// rpcindex.TokenAccountFields checks length >= 165, owner, extension byte 165==2,
	// and data[108] != 0. AccountState only has 0=Uninitialized, 1=Initialized, 2=Frozen.
	return data[108] == 1 || data[108] == 2
}

// ApplySlices extracts requested byte ranges from data without panicking on
// short data. If slices is empty, data is returned unchanged.
func ApplySlices(data []byte, slicesSpec []DataSlice) []byte {
	if len(slicesSpec) == 0 {
		return data
	}
	var total uint64
	for _, s := range slicesSpec {
		if s.Offset >= uint64(len(data)) || s.Length == 0 {
			continue
		}
		avail := uint64(len(data)) - s.Offset
		take := min(avail, s.Length)
		if rem := maxSliceOutputBytes - total; take > rem {
			take = rem
		}
		total += take
		if total >= maxSliceOutputBytes {
			break
		}
	}
	if total == 0 {
		return nil
	}
	out := make([]byte, 0, int(total))
	var rem uint64 = maxSliceOutputBytes
	for _, s := range slicesSpec {
		if rem == 0 {
			break
		}
		if s.Offset >= uint64(len(data)) || s.Length == 0 {
			continue
		}
		avail := uint64(len(data)) - s.Offset
		take := min(avail, s.Length)
		if take > rem {
			take = rem
		}
		out = append(out, data[s.Offset:s.Offset+take]...)
		rem -= take
	}
	return out
}

// loadedAliasedInKeys reports whether loaded.Writable and loaded.Readonly are
// already direct sub-slices of keys (as produced by extractLoadedAddresses for
// resolved V0 transactions), letting filters skip scanning ALT keys twice.
func loadedAliasedInKeys(keys []solana.PublicKey, loaded LoadedAddresses) bool {
	nw, nr := len(loaded.Writable), len(loaded.Readonly)
	if nw+nr == 0 {
		return true
	}
	if len(keys) < nw+nr {
		return false
	}
	base := len(keys) - nw - nr
	if nw > 0 && &loaded.Writable[0] != &keys[base] {
		return false
	}
	if nr > 0 && &loaded.Readonly[0] != &keys[base+nw] {
		return false
	}
	return true
}

func (tp *compiledTxPart) matches(ev *TxEvent) bool {
	if tp.votes != nil && ev.IsVote != *tp.votes {
		return false
	}
	failed := len(ev.Err) > 0
	if tp.failed != nil && failed != *tp.failed {
		return false
	}
	if tp.sig != nil && ev.Signature != *tp.sig {
		return false
	}
	var keys []solana.PublicKey
	if ev.Tx != nil {
		keys = ev.Tx.Message.AccountKeys
	}
	aliasedLoaded := loadedAliasedInKeys(keys, ev.Loaded)
	if tp.exclude.len() > 0 && txHasAnyInSet(keys, ev.Loaded, aliasedLoaded, &tp.exclude) {
		return false
	}
	for _, req := range tp.required {
		if !txContainsKey(keys, ev.Loaded, req) {
			return false
		}
	}
	if tp.allNonVote && tp.allVote {
		return true
	}
	if tp.allNonVote {
		return !ev.IsVote
	}
	if tp.allVote {
		return ev.IsVote
	}
	if tp.include.len() > 0 && !txHasAnyInSet(keys, ev.Loaded, aliasedLoaded, &tp.include) {
		return false
	}
	return true
}

func txHasAnyInSet(keys []solana.PublicKey, loaded LoadedAddresses, aliasedLoaded bool, set *pubkeySet) bool {
	for _, k := range keys {
		if set.has(k) {
			return true
		}
	}
	if !aliasedLoaded {
		for _, k := range loaded.Writable {
			if set.has(k) {
				return true
			}
		}
		for _, k := range loaded.Readonly {
			if set.has(k) {
				return true
			}
		}
	}
	return false
}

func txContainsKey(static []solana.PublicKey, loaded LoadedAddresses, target solana.PublicKey) bool {
	for _, k := range static {
		if k == target {
			return true
		}
	}
	for _, k := range loaded.Writable {
		if k == target {
			return true
		}
	}
	for _, k := range loaded.Readonly {
		if k == target {
			return true
		}
	}
	return false
}

func (cs *compiledSub) buildBatch(cb *CapturedBank, level bankview.Level, status SlotStatus, deadReason string) *Batch {
	return cs.buildBatchWithBlockSource(cb, cb, level, status, deadReason)
}

// buildBatchWithBlockSource builds Txs/Accounts from cb (e.g. an intra-slot
// seal tail to avoid duplicating already-streamed events) while building
// BlockUpdates from blockCB (the complete merged bank so SubscribeUpdateBlock
// and shared block wire/PreparedMsg caches are never truncated).
func (cs *compiledSub) buildBatchWithBlockSource(cb, blockCB *CapturedBank, level bankview.Level, status SlotStatus, deadReason string) *Batch {
	b := &Batch{
		Bank:  cb.Bank,
		Level: level,
		Slot: SlotEvent{
			Bank:       cb.Bank,
			Parent:     cb.Parent,
			BlockID:    cb.BlockID,
			Status:     status,
			DeadReason: deadReason,
		},
		View:               cb.View,
		PartNames:          cs.partNames,
		SlotParts:          cs.slotParts,
		AccountsDataSliced: cs.accountsDataSliced,
	}
	if cs.wantBlockMeta && blockCB.Meta != nil {
		b.Meta = blockCB.Meta
		b.MetaPartNames = cs.metaPartNames
	}
	if cs.wantEntries && len(blockCB.Entries) > 0 {
		b.Entries = blockCB.Entries
		b.EntryPartNames = cs.entryPartNames
	}
	if len(cs.txParts) > 0 && len(cb.Txs) > 0 {
		fillUnroutedTxs(b, cs, cb)
	}
	if len(cs.acctParts) > 0 && len(cb.Accounts) > 0 {
		if cs.simpleAllAcctsMask != 0 {
			b.Accounts = cb.Accounts
			b.UniformAccountMask = cs.simpleAllAcctsMask
		} else {
			fillUnroutedAccts(b, cs, cb)
		}
	}
	if len(cs.blockParts) > 0 && blockCB.Meta != nil {
		b.BlockUpdates = buildBlockUpdates(cs.blockParts, blockCB)
	}
	if !cs.accountsDataSliced && len(b.BlockUpdates) == 0 && len(b.Txs) == len(cb.Txs) && len(b.Accounts) == len(cb.Accounts) && cb.ApproxBytes > 0 {
		b.ApproxBytes = cb.ApproxBytes
	}
	return b
}

func buildBlockUpdates(parts []compiledBlockPart, cb *CapturedBank) []BlockUpdate {
	out := make([]BlockUpdate, 0, len(parts))
	for i := range parts {
		bp := &parts[i]
		bu := BlockUpdate{
			PartNames:       []string{bp.name},
			Meta:            cb.Meta,
			ExecutedTxCount: cb.Meta.TxCount,
			EntriesCount:    cb.Meta.EntriesCount,
		}
		if bp.includeTransactions && len(cb.Txs) > 0 {
			if bp.include.len() == 0 {
				bu.Txs = cb.Txs
			} else {
				for j := range cb.Txs {
					if txMatchesPubkeySet(&cb.Txs[j], &bp.include) {
						bu.Txs = append(bu.Txs, cb.Txs[j])
					}
				}
			}
		}
		if bp.includeAccounts && len(cb.Accounts) > 0 {
			if bp.include.len() == 0 {
				bu.Accounts = cb.Accounts
			} else {
				for j := range cb.Accounts {
					a := &cb.Accounts[j]
					if bp.include.has(a.Pubkey) || bp.include.has(a.Owner) {
						bu.Accounts = append(bu.Accounts, *a)
					}
				}
			}
		}
		if cb.Meta.UpdatedAccountCount > 0 {
			bu.UpdatedAccountCount = cb.Meta.UpdatedAccountCount
		} else {
			bu.UpdatedAccountCount = uint64(len(cb.Accounts))
		}
		if bp.includeEntries && len(cb.Entries) > 0 {
			bu.Entries = cb.Entries
		}
		if bp.include.len() == 0 {
			var mask uint8
			if bp.includeTransactions {
				mask |= 1
			}
			if bp.includeAccounts {
				mask |= 2
			}
			if bp.includeEntries {
				mask |= 4
			}
			bu.CacheKey = mask + 1
		}
		out = append(out, bu)
	}
	return out
}

func filterNonVoteTxs(txs []TxEvent) []TxEvent {
	hasVote := false
	for i := range txs {
		if txs[i].IsVote {
			hasVote = true
			break
		}
	}
	if !hasVote {
		return txs
	}
	out := make([]TxEvent, 0, len(txs))
	for i := range txs {
		if !txs[i].IsVote {
			out = append(out, txs[i])
		}
	}
	return out
}

func txMatchesPubkeySet(ev *TxEvent, set *pubkeySet) bool {
	var keys []solana.PublicKey
	if ev.Tx != nil {
		keys = ev.Tx.Message.AccountKeys
	}
	return txHasAnyInSet(keys, ev.Loaded, loadedAliasedInKeys(keys, ev.Loaded), set)
}

func (cs *compiledSub) buildStreamingBatch(delta *CapturedDelta) *Batch {
	if delta == nil {
		return nil
	}
	b := cs.buildBatch(&CapturedBank{
		Bank:     delta.Bank,
		Parent:   delta.Parent,
		Txs:      delta.Txs,
		Accounts: delta.Accounts,
	}, bankview.Processed, SlotCreated, "")
	b.Streaming = true
	return b
}

func (cs *compiledSub) buildStatusBatch(cb *CapturedBank, level bankview.Level, status SlotStatus, deadReason string) *Batch {
	return &Batch{
		Bank:  cb.Bank,
		Level: level,
		Slot: SlotEvent{
			Bank:       cb.Bank,
			Parent:     cb.Parent,
			BlockID:    cb.BlockID,
			Status:     status,
			DeadReason: deadReason,
		},
		View:       cb.View,
		PartNames:  cs.partNames,
		SlotParts:  cs.slotParts,
		StatusOnly: true,
	}
}

// PartNamesForMask expands a PartMask into sorted filter part names.
func PartNamesForMask(names []string, mask PartMask) []string {
	if mask == 0 || len(names) == 0 {
		return nil
	}
	var out []string
	for i, name := range names {
		if i >= 64 {
			break
		}
		if mask&(PartMask(1)<<uint(i)) != 0 {
			out = append(out, name)
		}
	}
	return out
}
