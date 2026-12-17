package feed

import (
	"encoding/binary"
	"math/bits"
	"slices"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/gagliardetto/solana-go"
)

// subMask holds a 256-subscriber bitmask so hubRouter scales seamlessly up to
// 256 concurrent selective subscribers without falling back to quadratic scans.
type subMask [4]uint64

func (m *subMask) set(idx int) {
	m[idx>>6] |= uint64(1) << uint(idx&63)
}

func (m subMask) has(idx int) bool {
	return (m[idx>>6] & (uint64(1) << uint(idx&63))) != 0
}

func (m subMask) isZero() bool {
	return (m[0] | m[1] | m[2] | m[3]) == 0
}

func (m *subMask) orIn(o subMask) {
	m[0] |= o[0]
	m[1] |= o[1]
	m[2] |= o[2]
	m[3] |= o[3]
}

func (m subMask) and(o subMask) subMask {
	return subMask{m[0] & o[0], m[1] & o[1], m[2] & o[2], m[3] & o[3]}
}

type ownerMemcmpKey struct {
	owner  solana.PublicKey
	offset uint16
	width  uint8 // 4 or 8
	val    uint64
}

type memcmpProbe struct {
	offset uint16
	width  uint8
}

type ownerDataSizeKey struct {
	owner solana.PublicKey
	size  uint64
}

const (
	maxIndexedMemcmpOffsetsPerOwner = 4
	routerMaskShardThreshold        = 4096
)

// pubkeyMaskShard is a flat Swiss-tag open-addressed table mapping 32-byte
// public keys to 256-subscriber subMasks with zero Go-map rehashing overhead.
type pubkeyMaskShard struct {
	tags  []uint8
	keys  []solana.PublicKey
	masks []subMask
	mask  uint64
	count int
}

func newPubkeyMaskShardWithCap(capHint int) pubkeyMaskShard {
	if capHint <= 0 {
		return pubkeyMaskShard{}
	}
	capPow2 := pubkeyCapFor(capHint)
	return pubkeyMaskShard{
		tags:  make([]uint8, capPow2),
		keys:  make([]solana.PublicKey, capPow2),
		masks: make([]subMask, capPow2),
		mask:  uint64(capPow2 - 1),
	}
}

func (s *pubkeyMaskShard) grow() {
	newCap := len(s.tags) << 1
	if newCap < 8 {
		newCap = 8
	}
	newTags := make([]uint8, newCap)
	newKeys := make([]solana.PublicKey, newCap)
	newMasks := make([]subMask, newCap)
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
		newMasks[idx] = s.masks[i]
	}
	s.tags = newTags
	s.keys = newKeys
	s.masks = newMasks
	s.mask = mask
}

func (s *pubkeyMaskShard) orBitWithHash(k solana.PublicKey, h uint64, subIdx int) {
	if len(s.tags) == 0 {
		*s = newPubkeyMaskShardWithCap(8)
	} else if (s.count+1)*8 > len(s.tags)*5 {
		s.grow()
	}
	tag := uint8(h>>56) | 1
	pos := h & s.mask
	for {
		t := s.tags[pos]
		if t == 0 {
			s.tags[pos] = tag
			s.keys[pos] = k
			s.masks[pos].set(subIdx)
			s.count++
			return
		}
		if t == tag && s.keys[pos] == k {
			s.masks[pos].set(subIdx)
			return
		}
		pos = (pos + 1) & s.mask
	}
}

func (s *pubkeyMaskShard) getWithHash(k solana.PublicKey, h uint64) (subMask, bool) {
	if s.count == 0 {
		return subMask{}, false
	}
	tag := uint8(h>>56) | 1
	pos := h & s.mask
	for {
		t := s.tags[pos]
		if t == 0 {
			return subMask{}, false
		}
		if t == tag && s.keys[pos] == k {
			return s.masks[pos], true
		}
		pos = (pos + 1) & s.mask
	}
}

// pubkeyMaskTable maps public keys to subscriber bitmasks. Small tables run flat
// without goroutines; large tables (>= routerMaskShardThreshold) partition
// across 8 hash shards built in parallel across cores.
type pubkeyMaskTable struct {
	flat   pubkeyMaskShard
	shards *[pubkeyShardCount]pubkeyMaskShard
	count  int
}

func (t *pubkeyMaskTable) len() int {
	return t.count
}

func (t *pubkeyMaskTable) get(k solana.PublicKey) (subMask, bool) {
	if t.count == 0 {
		return subMask{}, false
	}
	h := pubkeyHash(k)
	if t.shards != nil {
		return t.shards[pubkeyShardIdx(h)].getWithHash(k, h)
	}
	return t.flat.getWithHash(k, h)
}

type routerKeySource struct {
	subIdx int
	set    *pubkeySet
	single solana.PublicKey
	hasOne bool
}

func buildPubkeyMaskTable(sources []routerKeySource, totalEst, uniqueCap int) pubkeyMaskTable {
	if totalEst <= 0 || len(sources) == 0 {
		return pubkeyMaskTable{}
	}
	capHint := totalEst
	if uniqueCap > 0 && capHint > uniqueCap {
		capHint = uniqueCap
	}
	if capHint < routerMaskShardThreshold {
		flat := newPubkeyMaskShardWithCap(capHint)
		for _, src := range sources {
			if src.set != nil {
				src.set.forEach(func(k solana.PublicKey) {
					flat.orBitWithHash(k, pubkeyHash(k), src.subIdx)
				})
			} else if src.hasOne {
				flat.orBitWithHash(src.single, pubkeyHash(src.single), src.subIdx)
			}
		}
		return pubkeyMaskTable{flat: flat, count: flat.count}
	}
	shards := new([pubkeyShardCount]pubkeyMaskShard)
	perShard := capHint/pubkeyShardCount + 64
	var wg sync.WaitGroup
	wg.Add(pubkeyShardCount)
	for sid := 0; sid < pubkeyShardCount; sid++ {
		go func(sid int) {
			defer wg.Done()
			sh := newPubkeyMaskShardWithCap(perShard)
			for _, src := range sources {
				if src.set != nil {
					src.set.forEachInShard(sid, func(k solana.PublicKey, h uint64) {
						sh.orBitWithHash(k, h, src.subIdx)
					})
				} else if src.hasOne {
					h := pubkeyHash(src.single)
					if pubkeyShardIdx(h) == sid {
						sh.orBitWithHash(src.single, h, src.subIdx)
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
	return pubkeyMaskTable{shards: shards, count: total}
}

// hubRouter is an immutable inverted pubkey/owner/memcmp/datasize/signature ->
// subscriber bitmask index built alongside UnionFilter whenever multiple
// selective subscribers are active. It lets Hub dispatch a bank in
// O(events + matches) instead of O(subscribers * events) for up to 256
// subscribers, including bots watching the same hot program owner with
// distinct 8B/4B Anchor discriminators or DataSize predicates.
type hubRouter struct {
	subs              []*subscriberEntry
	selectiveAccts    subMask
	selectiveTxs      subMask
	acctKeyMask       pubkeyMaskTable
	acctOwnerMask     map[solana.PublicKey]subMask
	ownerMemcmpProbes map[solana.PublicKey][]memcmpProbe
	ownerMemcmpMask   map[ownerMemcmpKey]subMask
	ownerHasDataSize  map[solana.PublicKey]struct{}
	ownerDataSizeMask map[ownerDataSizeKey]subMask
	txKeyMask         pubkeyMaskTable
	txSigMask         map[solana.Signature]subMask
}

const (
	invertedRouterMinSubs = 4
	invertedRouterMaxSubs = 256
)

func setMaskEntry[K comparable](m *map[K]subMask, key K, idx, capHint int) {
	if *m == nil {
		*m = make(map[K]subMask, capHint)
	}
	mask := (*m)[key]
	mask.set(idx)
	(*m)[key] = mask
}

func addOwnerMemcmpProbe(m *map[solana.PublicKey][]memcmpProbe, owner solana.PublicKey, p memcmpProbe) bool {
	if *m == nil {
		*m = make(map[solana.PublicKey][]memcmpProbe, 16)
	}
	probes := (*m)[owner]
	sameWidth := 0
	for _, existing := range probes {
		if existing == p {
			return true
		}
		if existing.width == p.width {
			sameWidth++
		}
	}
	if sameWidth >= maxIndexedMemcmpOffsetsPerOwner {
		return false
	}
	(*m)[owner] = append(probes, p)
	return true
}

func buildHubRouter(subs map[*Subscription]*subscriberEntry, union *UnionFilter) *hubRouter {
	if len(subs) < invertedRouterMinSubs || len(subs) > invertedRouterMaxSubs {
		return nil
	}
	r := &hubRouter{
		subs: make([]*subscriberEntry, 0, len(subs)),
	}
	var (
		acctKeySources []routerKeySource
		totalAcctKeys  int
		txKeySources   []routerKeySource
		totalTxKeys    int
	)
	for _, entry := range subs {
		idx := len(r.subs)
		r.subs = append(r.subs, entry)
		cs := entry.compiled
		if cs == nil {
			continue
		}

		// Index selective account subscribers (those without any AllAccounts part).
		if len(cs.acctParts) > 0 && cs.simpleAllAcctsMask == 0 {
			hasWildcard := false
			for i := range cs.acctParts {
				if cs.acctParts[i].allAccounts {
					hasWildcard = true
					break
				}
			}
			if !hasWildcard {
				r.selectiveAccts.set(idx)
				for i := range cs.acctParts {
					ap := &cs.acctParts[i]
					if n := ap.accounts.len(); n > 0 {
						acctKeySources = append(acctKeySources, routerKeySource{subIdx: idx, set: &ap.accounts})
						totalAcctKeys += n
					}
					if ap.owners.len() > 0 {
						// Pick the most selective secondary predicate for this account part
						// so multiple subscribers watching the same hot program owner
						// (e.g. SPL Token / Pump.fun / Raydium) fan out only on matching
						// Anchor discriminators or DataSize rather than every write.
						var probe memcmpProbe
						var val uint64
						for _, mc := range ap.memcmp {
							if mc.Offset > 0xffff {
								continue
							}
							if len(mc.Bytes) >= 8 {
								probe = memcmpProbe{offset: uint16(mc.Offset), width: 8}
								val = binary.LittleEndian.Uint64(mc.Bytes[:8])
								break
							}
							if probe.width == 0 && len(mc.Bytes) >= 4 {
								probe = memcmpProbe{offset: uint16(mc.Offset), width: 4}
								val = uint64(binary.LittleEndian.Uint32(mc.Bytes[:4]))
							}
						}
						ap.owners.forEach(func(o solana.PublicKey) {
							if probe.width != 0 && addOwnerMemcmpProbe(&r.ownerMemcmpProbes, o, probe) {
								setMaskEntry(&r.ownerMemcmpMask, ownerMemcmpKey{owner: o, offset: probe.offset, width: probe.width, val: val}, idx, 32)
								return
							}
							if ap.dataSize != nil {
								if r.ownerHasDataSize == nil {
									r.ownerHasDataSize = make(map[solana.PublicKey]struct{}, 16)
								}
								r.ownerHasDataSize[o] = struct{}{}
								setMaskEntry(&r.ownerDataSizeMask, ownerDataSizeKey{owner: o, size: *ap.dataSize}, idx, 32)
								return
							}
							setMaskEntry(&r.acctOwnerMask, o, idx, 32)
						})
					}
				}
			}
		}

		// Index selective transaction subscribers (those without any AllTransactions/AllVoteTransactions/wildcard part).
		if len(cs.txParts) > 0 && cs.simpleAllTxMask == 0 && cs.simpleAllNonVoteTxMask == 0 {
			hasWildcard := false
			for i := range cs.txParts {
				tp := &cs.txParts[i]
				if tp.allNonVote || tp.allVote || (tp.include.len() == 0 && tp.sig == nil && len(tp.required) == 0) {
					hasWildcard = true
					break
				}
			}
			if !hasWildcard {
				r.selectiveTxs.set(idx)
				for i := range cs.txParts {
					tp := &cs.txParts[i]
					if tp.sig != nil {
						setMaskEntry(&r.txSigMask, *tp.sig, idx, 16)
					}
					if n := tp.include.len(); n > 0 {
						txKeySources = append(txKeySources, routerKeySource{subIdx: idx, set: &tp.include})
						totalTxKeys += n
					} else if len(tp.required) > 0 {
						txKeySources = append(txKeySources, routerKeySource{subIdx: idx, single: tp.required[0], hasOne: true})
						totalTxKeys++
					}
				}
			}
		}
	}
	if r.selectiveAccts.isZero() && r.selectiveTxs.isZero() {
		return nil
	}
	if totalAcctKeys > 0 {
		uniqueCap := 0
		if union != nil {
			uniqueCap = union.accounts.len()
		}
		r.acctKeyMask = buildPubkeyMaskTable(acctKeySources, totalAcctKeys, uniqueCap)
	}
	if totalTxKeys > 0 {
		uniqueCap := 0
		if union != nil {
			uniqueCap = union.txAccounts.len()
		}
		r.txKeyMask = buildPubkeyMaskTable(txKeySources, totalTxKeys, uniqueCap)
	}
	return r
}

type routerScratch struct {
	acctIndices [][]int
	txIndices   [][]int
	compiled    []*compiledSub
}

const maxRouterScratchInnerCap = 4096

func resetRouterIndices(dst *[][]int, n int) {
	if cap(*dst) < n {
		*dst = make([][]int, n)
		return
	}
	s := *dst
	for i := n; i < len(s); i++ {
		s[i] = nil
	}
	s = s[:n]
	for i := range s {
		if cap(s[i]) > maxRouterScratchInnerCap {
			s[i] = nil
		} else {
			s[i] = s[i][:0]
		}
	}
	*dst = s
}

func (s *routerScratch) prepare(n int) {
	if cap(s.compiled) < n {
		s.compiled = make([]*compiledSub, n)
	} else {
		clear(s.compiled)
		s.compiled = s.compiled[:n]
	}
	resetRouterIndices(&s.acctIndices, n)
	resetRouterIndices(&s.txIndices, n)
}

func (r *hubRouter) hasAcctIndex() bool {
	return r.acctKeyMask.len() > 0 ||
		len(r.acctOwnerMask) > 0 ||
		len(r.ownerMemcmpMask) > 0 ||
		len(r.ownerDataSizeMask) > 0
}

func drainMaskIndices(m, filter subMask, words int, dst [][]int, itemIdx int) {
	for w := 0; w < words; w++ {
		word := m[w] & filter[w]
		base := w << 6
		for word != 0 {
			idx := base + bits.TrailingZeros64(word)
			dst[idx] = append(dst[idx], itemIdx)
			word &= word - 1
		}
	}
}

func (r *hubRouter) routeBank(cb *CapturedBank, activeAcctMask, activeTxMask subMask, scratch *routerScratch) (hasAccts, hasTxs bool) {
	words := (len(r.subs) + 63) >> 6
	acctMask := r.selectiveAccts.and(activeAcctMask)
	if !acctMask.isZero() && len(cb.Accounts) > 0 && r.hasAcctIndex() {
		hasAccts = true
		hasKey := r.acctKeyMask.len() > 0
		hasOwner := len(r.acctOwnerMask) > 0
		hasMemcmp := len(r.ownerMemcmpProbes) > 0
		hasDS := len(r.ownerHasDataSize) > 0
		for i := range cb.Accounts {
			a := &cb.Accounts[i]
			var m subMask
			if hasKey {
				if km, ok := r.acctKeyMask.get(a.Pubkey); ok {
					m.orIn(km)
				}
			}
			if hasOwner {
				if om, ok := r.acctOwnerMask[a.Owner]; ok {
					m.orIn(om)
				}
			}
			if hasMemcmp {
				if probes, ok := r.ownerMemcmpProbes[a.Owner]; ok {
					dlen := len(a.Data)
					for _, p := range probes {
						end := int(p.offset) + int(p.width)
						if end > dlen {
							continue
						}
						var val uint64
						if p.width == 8 {
							val = binary.LittleEndian.Uint64(a.Data[p.offset:end])
						} else {
							val = uint64(binary.LittleEndian.Uint32(a.Data[p.offset:end]))
						}
						if mm, ok := r.ownerMemcmpMask[ownerMemcmpKey{owner: a.Owner, offset: p.offset, width: p.width, val: val}]; ok {
							m.orIn(mm)
						}
					}
				}
			}
			if hasDS {
				if _, ok := r.ownerHasDataSize[a.Owner]; ok {
					if dm, ok := r.ownerDataSizeMask[ownerDataSizeKey{owner: a.Owner, size: uint64(len(a.Data))}]; ok {
						m.orIn(dm)
					}
				}
			}
			drainMaskIndices(m, acctMask, words, scratch.acctIndices, i)
		}
	}
	txMask := r.selectiveTxs.and(activeTxMask)
	if !txMask.isZero() && len(cb.Txs) > 0 && (r.txKeyMask.len() > 0 || len(r.txSigMask) > 0) {
		hasTxs = true
		orKeySlice := func(m *subMask, keys []solana.PublicKey) {
			for _, k := range keys {
				if km, ok := r.txKeyMask.get(k); ok {
					m.orIn(km)
				}
			}
		}
		for i := range cb.Txs {
			tx := &cb.Txs[i]
			var m subMask
			if len(r.txSigMask) > 0 {
				if sm, ok := r.txSigMask[tx.Signature]; ok {
					m.orIn(sm)
				}
			}
			if r.txKeyMask.len() > 0 {
				var keys solana.PublicKeySlice
				if tx.Tx != nil {
					keys = tx.Tx.Message.AccountKeys
					orKeySlice(&m, keys)
				}
				if !loadedAliasedInKeys(keys, tx.Loaded) {
					orKeySlice(&m, tx.Loaded.Writable)
					orKeySlice(&m, tx.Loaded.Readonly)
				}
			}
			drainMaskIndices(m, txMask, words, scratch.txIndices, i)
		}
	}
	return hasAccts, hasTxs
}

// routedBatchPlan holds one subscriber's slab-allocated Batch built by
// buildRoutedBatches so delivery never re-touches h.routerScratch even if a
// slow-consumer disconnect triggers rebuildUnion mid-loop.
type routedBatchPlan struct {
	entry *subscriberEntry
	batch *Batch
}

// buildRoutedBatches allocates ONE []Batch slab, ONE []AccountEvent slab, and
// ONE []TxEvent slab across all active routed subscribers for a bank or
// streaming delta, eliminating O(subscribers) per-bank heap allocations.
func (r *hubRouter) buildRoutedBatches(
	cb *CapturedBank,
	level bankview.Level,
	status SlotStatus,
	deadReason string,
	streaming bool,
	hasAccts bool,
	hasTxs bool,
	compiledForIdx []*compiledSub,
	acctIndices [][]int,
	txIndices [][]int,
	checkCompleted bool,
) []routedBatchPlan {
	var (
		activeSubs     int
		totalAccts     int
		totalTxs       int
		totalAcctMasks int
		totalTxMasks   int
	)
	for idx, entry := range r.subs {
		cs := compiledForIdx[idx]
		if cs == nil {
			continue
		}
		activeSubs++
		if cs == entry.compiled && r.selectiveAccts.has(idx) && hasAccts && len(cs.acctParts) > 0 && len(cb.Accounts) > 0 {
			n := len(acctIndices[idx])
			totalAccts += n
			if cs.simpleDirectAcctMask == 0 {
				totalAcctMasks += n
			}
		}
		if cs == entry.compiled && r.selectiveTxs.has(idx) && hasTxs && len(cs.txParts) > 0 && len(cb.Txs) > 0 {
			n := len(txIndices[idx])
			totalTxs += n
			if cs.simpleDirectTxMask == 0 {
				totalTxMasks += n
			}
		}
	}
	if activeSubs == 0 {
		return nil
	}

	plans := make([]routedBatchPlan, 0, activeSubs)
	batchSlab := make([]Batch, activeSubs)
	var acctSlab []AccountEvent
	if totalAccts > 0 {
		acctSlab = make([]AccountEvent, 0, totalAccts)
	}
	var acctMaskSlab []PartMask
	if totalAcctMasks > 0 {
		acctMaskSlab = make([]PartMask, 0, totalAcctMasks)
	}
	var txSlab []TxEvent
	if totalTxs > 0 {
		txSlab = make([]TxEvent, 0, totalTxs)
	}
	var txMaskSlab []PartMask
	if totalTxMasks > 0 {
		txMaskSlab = make([]PartMask, 0, totalTxMasks)
	}

	slotEv := SlotEvent{
		Bank:       cb.Bank,
		Parent:     cb.Parent,
		BlockID:    cb.BlockID,
		Status:     status,
		DeadReason: deadReason,
	}
	bPos := 0
	for idx, entry := range r.subs {
		cs := compiledForIdx[idx]
		if cs == nil {
			continue
		}
		useAcct := cs == entry.compiled && r.selectiveAccts.has(idx) && hasAccts
		useTx := cs == entry.compiled && r.selectiveTxs.has(idx) && hasTxs
		b := &batchSlab[bPos]
		bPos++
		*b = Batch{
			Bank:               cb.Bank,
			Level:              level,
			Slot:               slotEv,
			View:               cb.View,
			PartNames:          cs.partNames,
			SlotParts:          cs.slotParts,
			AccountsDataSliced: cs.accountsDataSliced,
			Streaming:          streaming,
		}
		if checkCompleted {
			b.CompletedAlreadySent = entry.hasCompletedSlot(cb.Bank.Slot)
		}
		approx := uint64(256)
		if cs.wantBlockMeta && cb.Meta != nil {
			b.Meta = cb.Meta
			b.MetaPartNames = cs.metaPartNames
			approx += 256 + uint64(len(cb.Meta.Rewards))*64
		}
		if cs.wantEntries && len(cb.Entries) > 0 {
			b.Entries = cb.Entries
			b.EntryPartNames = cs.entryPartNames
			approx += uint64(len(cb.Entries)) * 80
		}
		if len(cs.txParts) > 0 && len(cb.Txs) > 0 {
			if useTx {
				tIdx := txIndices[idx]
				if len(tIdx) > 0 {
					tStart := len(txSlab)
					if cs.simpleDirectTxMask != 0 {
						for _, i := range tIdx {
							tx := &cb.Txs[i]
							txSlab = append(txSlab, *tx)
							approx += estimateTxEventBytes(tx)
						}
						tEnd := len(txSlab)
						b.Txs = txSlab[tStart:tEnd:tEnd]
						b.UniformTxMask = cs.simpleDirectTxMask
					} else {
						mStart := len(txMaskSlab)
						for _, i := range tIdx {
							tx := &cb.Txs[i]
							var mask PartMask
							for j := range cs.txParts {
								if cs.txParts[j].matches(tx) {
									mask |= cs.txParts[j].bit
								}
							}
							if mask != 0 {
								txSlab = append(txSlab, *tx)
								txMaskSlab = append(txMaskSlab, mask)
								approx += estimateTxEventBytes(tx)
							}
						}
						if tEnd := len(txSlab); tEnd > tStart {
							mEnd := len(txMaskSlab)
							b.Txs = txSlab[tStart:tEnd:tEnd]
							b.TxParts = txMaskSlab[mStart:mEnd:mEnd]
						}
					}
				}
			} else {
				fillUnroutedTxs(b, cs, cb)
				for i := range b.Txs {
					approx += estimateTxEventBytes(&b.Txs[i])
				}
			}
		}
		if len(cs.acctParts) > 0 && len(cb.Accounts) > 0 {
			if useAcct {
				aIdx := acctIndices[idx]
				if len(aIdx) > 0 {
					aStart := len(acctSlab)
					if cs.simpleDirectAcctMask != 0 {
						for _, i := range aIdx {
							acct := &cb.Accounts[i]
							acctSlab = append(acctSlab, *acct)
							approx += 160 + uint64(len(acct.Data))
						}
						aEnd := len(acctSlab)
						b.Accounts = acctSlab[aStart:aEnd:aEnd]
						b.UniformAccountMask = cs.simpleDirectAcctMask
					} else {
						mStart := len(acctMaskSlab)
						for _, i := range aIdx {
							acct := &cb.Accounts[i]
							ev, mask, ok := matchAccountParts(cs.acctParts, acct)
							if !ok {
								continue
							}
							acctSlab = append(acctSlab, ev)
							acctMaskSlab = append(acctMaskSlab, mask)
							approx += 160 + uint64(len(ev.Data))
						}
						if aEnd := len(acctSlab); aEnd > aStart {
							mEnd := len(acctMaskSlab)
							b.Accounts = acctSlab[aStart:aEnd:aEnd]
							b.AccountParts = acctMaskSlab[mStart:mEnd:mEnd]
						}
					}
				}
			} else if cs.simpleAllAcctsMask != 0 {
				b.Accounts = cb.Accounts
				b.UniformAccountMask = cs.simpleAllAcctsMask
				if cb.AccountApproxBytes > 0 {
					approx += cb.AccountApproxBytes
				} else {
					for i := range b.Accounts {
						approx += 160 + uint64(len(b.Accounts[i].Data))
					}
				}
			} else {
				fillUnroutedAccts(b, cs, cb)
				for i := range b.Accounts {
					approx += 160 + uint64(len(b.Accounts[i].Data))
				}
			}
		}
		if len(cs.blockParts) > 0 && cb.Meta != nil {
			b.BlockUpdates = buildBlockUpdates(cs.blockParts, cb)
			// Leave b.ApproxBytes == 0 when BlockUpdates is present so estimateBatchBytes
			// computes full nested block update bytes if queued.
			approx = 0
		}
		if approx > 0 {
			b.ApproxBytes = approx
		}
		plans = append(plans, routedBatchPlan{entry: entry, batch: b})
	}
	return plans
}

func fillUnroutedTxs(b *Batch, cs *compiledSub, cb *CapturedBank) {
	switch {
	case cs.simpleAllTxMask != 0:
		b.Txs = cb.Txs
		b.UniformTxMask = cs.simpleAllTxMask
	case cs.simpleAllNonVoteTxMask != 0:
		b.Txs = filterNonVoteTxs(cb.Txs)
		if len(b.Txs) > 0 {
			b.UniformTxMask = cs.simpleAllNonVoteTxMask
		}
	default:
		for i := range cb.Txs {
			tx := &cb.Txs[i]
			var mask PartMask
			for j := range cs.txParts {
				if cs.txParts[j].matches(tx) {
					mask |= cs.txParts[j].bit
				}
			}
			if mask != 0 {
				b.Txs = append(b.Txs, *tx)
				b.TxParts = append(b.TxParts, mask)
			}
		}
	}
}

func matchAccountParts(parts []compiledAccountPart, acct *AccountEvent) (AccountEvent, PartMask, bool) {
	var mask PartMask
	wantWhole := false
	allNoData := true
	var firstSlices []DataSlice
	haveSlices := false
	sameSlices := true
	for j := range parts {
		ap := &parts[j]
		if !ap.matches(acct) {
			continue
		}
		mask |= ap.bit
		if !ap.noData {
			allNoData = false
			if len(ap.slices) == 0 {
				wantWhole = true
			} else if !haveSlices {
				firstSlices = ap.slices
				haveSlices = true
			} else if !slices.Equal(firstSlices, ap.slices) {
				sameSlices = false
			}
		}
	}
	if mask == 0 {
		return AccountEvent{}, 0, false
	}
	ev := *acct
	switch {
	case allNoData:
		ev.Data = nil
	case wantWhole || !sameSlices:
	case haveSlices:
		ev.Data = ApplySlices(acct.Data, firstSlices)
	}
	return ev, mask, true
}

func fillUnroutedAccts(b *Batch, cs *compiledSub, cb *CapturedBank) {
	for i := range cb.Accounts {
		ev, mask, ok := matchAccountParts(cs.acctParts, &cb.Accounts[i])
		if !ok {
			continue
		}
		b.Accounts = append(b.Accounts, ev)
		b.AccountParts = append(b.AccountParts, mask)
	}
}
