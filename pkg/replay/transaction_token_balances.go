package replay

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/gagliardetto/solana-go"
)

type transactionTokenFact struct {
	AccountIndex uint16
	Mint         solana.PublicKey
	Owner        solana.PublicKey
	ProgramID    solana.PublicKey
	Amount       uint64
}

// transactionTokenBalance retains raw units and mint classification. Historical
// RPC balances use raw decimals even when Token-2022 extensions are present.
type transactionTokenBalance struct {
	transactionTokenFact
	Decimals      uint8
	HasExtensions bool
}

type tokenMintState struct {
	ProgramID     solana.PublicKey
	Decimals      uint8
	HasExtensions bool
	Valid         bool
}

// transactionTokenSnapshot owns scalar observations, never account data. Mints
// includes every message-writable key, including non-mints and tombstones, so a
// committed owner change or closure cannot leave an old mint generation alive.
type transactionTokenSnapshot struct {
	Balances []transactionTokenFact
	Mints    map[solana.PublicKey]tokenMintState
	// Read holds the mints of Balances as they stood for the transaction
	// (readMints). Only a partial group's snapshots have them.
	Read map[solana.PublicKey]tokenMintState
}

// transactionTokenGroup is hydrated while execution is quiescent. Workers do not
// access it; after they join, resolve consumes their snapshots in transaction
// order. A new group reads the current overlay, including earlier group commits.
type transactionTokenGroup struct {
	mints map[solana.PublicKey]tokenMintState
	// partial: transactions of the group that are not captured also run, so
	// mints can change, and token accounts appear, without a snapshot saying
	// so. Each snapshot then speaks for itself.
	partial bool
}

// readMints adds to snapshot the mints its token accounts name, as they stand
// on this worker. While an account holds a balance its mint cannot be closed,
// so that read is exact. A Token-2022 mint with no supply can be closed and
// opened again with other decimals, and a transaction that does not name the
// mint is not ordered against that: for an empty account the read can then see
// the mint on either side of the change. Only a partial group needs it.
func (snapshot *transactionTokenSnapshot) readMints(slotCtx *sealevel.SlotCtx) error {
	return snapshot.readMintsCached(slotCtx, nil)
}

// readMintsCached resolves mint decimals for each token balance in snapshot.
// It checks slotCtx.GetAccountShared first so any mint mutated in the current
// block is always observed live; only unmodified read-only mints (absent from
// slotCtx.Accounts) consult the block-wide mintCache before falling back to
// UnrootedRead / AccountsDb.
func (snapshot *transactionTokenSnapshot) readMintsCached(slotCtx *sealevel.SlotCtx, mintCache *sync.Map) error {
	for _, fact := range snapshot.Balances {
		if _, ok := snapshot.Read[fact.Mint]; ok {
			continue
		}
		var state tokenMintState
		if slotCtx != nil && slotCtx.Accounts != nil {
			if acct, err := slotCtx.GetAccountShared(fact.Mint); err == nil {
				state = decodeTokenMint(acct)
				if snapshot.Read == nil {
					snapshot.Read = make(map[solana.PublicKey]tokenMintState, len(snapshot.Balances))
				}
				snapshot.Read[fact.Mint] = state
				continue
			} else if !errors.Is(err, accounts.ErrAccountNotFound) {
				return fmt.Errorf("read token mint %s: %w", fact.Mint, err)
			}
		}
		if mintCache != nil {
			if cached, ok := mintCache.Load(fact.Mint); ok {
				state = cached.(tokenMintState)
				if snapshot.Read == nil {
					snapshot.Read = make(map[solana.PublicKey]tokenMintState, len(snapshot.Balances))
				}
				snapshot.Read[fact.Mint] = state
				continue
			}
		}
		account, err := transactionMetadataAccount(slotCtx, fact.Mint, nil)
		if err != nil {
			return fmt.Errorf("read token mint %s: %w", fact.Mint, err)
		}
		state = decodeTokenMint(account)
		if mintCache != nil {
			mintCache.Store(fact.Mint, state)
		}
		if snapshot.Read == nil {
			snapshot.Read = make(map[solana.PublicKey]tokenMintState, len(snapshot.Balances))
		}
		snapshot.Read[fact.Mint] = state
	}
	return nil
}

func txHasTokenProgram(tx *solana.Transaction) bool {
	if tx == nil {
		return false
	}
	for _, key := range tx.Message.AccountKeys {
		if isTokenProgram(key) {
			return true
		}
	}
	return false
}

func prepareTransactionTokenGroup(slotCtx *sealevel.SlotCtx, txs []*solana.Transaction) (*transactionTokenGroup, error) {
	return prepareTransactionTokenGroupMode(slotCtx, txs, false)
}

func prepareTransactionTokenGroupMode(slotCtx *sealevel.SlotCtx, txs []*solana.Transaction, skipNonToken bool) (*transactionTokenGroup, error) {
	group := &transactionTokenGroup{mints: make(map[solana.PublicKey]tokenMintState)}
	remaining := uint64(metadataHydrationLimit)
	referencedMints := make(map[solana.PublicKey]struct{})
	for _, tx := range txs {
		if err := validateTransactionTokenCapture(tx); err != nil {
			return nil, err
		}
		if skipNonToken && !txHasTokenProgram(tx) {
			continue
		}
		for _, key := range tx.Message.AccountKeys {
			if _, seen := group.mints[key]; seen {
				continue
			}
			account, err := transactionMetadataAccount(slotCtx, key, &remaining)
			if err != nil {
				return nil, fmt.Errorf("read token group account %s: %w", key, err)
			}
			group.mints[key] = decodeTokenMint(account)
			if fact, ok := decodeTokenAccount(account); ok {
				referencedMints[fact.Mint] = struct{}{}
			}
		}
	}
	for key := range referencedMints {
		if _, seen := group.mints[key]; seen {
			continue
		}
		account, err := transactionMetadataAccount(slotCtx, key, &remaining)
		if err != nil {
			return nil, fmt.Errorf("read token group mint %s: %w", key, err)
		}
		group.mints[key] = decodeTokenMint(account)
	}
	return group, nil
}

func captureTransactionTokenSnapshot(slotCtx *sealevel.SlotCtx, tx *solana.Transaction) (transactionTokenSnapshot, error) {
	return captureTransactionTokenSnapshotFast(slotCtx, tx, false, false)
}

func captureTransactionTokenSnapshotFast(slotCtx *sealevel.SlotCtx, tx *solana.Transaction, skipValidate, skipNonToken bool) (transactionTokenSnapshot, error) {
	if !skipValidate {
		if err := validateTransactionTokenCapture(tx); err != nil {
			return transactionTokenSnapshot{}, err
		}
	}
	hasTokenProgram := txHasTokenProgram(tx)
	if skipNonToken && !hasTokenProgram {
		return transactionTokenSnapshot{}, nil
	}
	snapshot := transactionTokenSnapshot{Mints: make(map[solana.PublicKey]tokenMintState, 8)}
	var invokedBuf [64]bool
	var invoked []bool
	if hasTokenProgram {
		nKeys := len(tx.Message.AccountKeys)
		if nKeys <= len(invokedBuf) {
			invoked = invokedBuf[:nKeys]
		} else {
			invoked = make([]bool, nKeys)
		}
		for _, instruction := range tx.Message.Instructions {
			invoked[instruction.ProgramIDIndex] = true
		}
	}
	static, writableLookups := messageAccountLayout(&tx.Message)
	for i, key := range tx.Message.AccountKeys {
		isW := messageAccountIsWritable(&tx.Message, i, static, writableLookups)
		needToken := hasTokenProgram && !invoked[i] && !isTokenProgram(key)
		if !isW && !needToken {
			continue
		}
		account, err := transactionMetadataAccount(slotCtx, key, nil)
		if err != nil {
			return transactionTokenSnapshot{}, fmt.Errorf("read token snapshot account %s: %w", key, err)
		}
		if isW {
			snapshot.Mints[key] = decodeTokenMint(account)
		}
		if needToken {
			if fact, ok := decodeTokenAccount(account); ok {
				fact.AccountIndex = uint16(i)
				snapshot.Balances = append(snapshot.Balances, fact)
			}
		}
	}
	return snapshot, nil
}

type feedInlineMint struct {
	key   solana.PublicKey
	state tokenMintState
}

// feedTokenSnapshot is a zero-map token snapshot for feed full-metadata capture.
// It records only initialized token accounts and any token-program mint accounts
// present in the transaction's own keys, avoiding per-tx map allocations.
type feedTokenSnapshot struct {
	Balances        []transactionTokenFact
	InlineMints     []feedInlineMint
	HasTokenProgram bool
}

// captureFeedTokenSnapshotFromExec extracts token accounts and in-tx mint states
// directly from TransactionAccounts with zero slotCtx/AccountsDb lookups and zero
// map allocations.
func captureFeedTokenSnapshotFromExec(tx *solana.Transaction, txAccts *sealevel.TransactionAccounts) feedTokenSnapshot {
	return captureFeedTokenSnapshotFromExecInto(tx, txAccts, nil, nil)
}

func captureFeedTokenSnapshotFromExecInto(tx *solana.Transaction, txAccts *sealevel.TransactionAccounts, balBuf []transactionTokenFact, mintBuf []feedInlineMint) feedTokenSnapshot {
	if !txHasTokenProgram(tx) {
		return feedTokenSnapshot{}
	}
	return captureFeedTokenSnapshotFromExecAssumedToken(tx, txAccts, balBuf, mintBuf)
}

func captureFeedTokenSnapshotFromExecAssumedToken(tx *solana.Transaction, txAccts *sealevel.TransactionAccounts, balBuf []transactionTokenFact, mintBuf []feedInlineMint) feedTokenSnapshot {
	if tx == nil || txAccts == nil || len(txAccts.Accounts) < len(tx.Message.AccountKeys) {
		return feedTokenSnapshot{}
	}
	var invokedBuf [64]bool
	var invoked []bool
	nKeys := len(tx.Message.AccountKeys)
	if nKeys <= len(invokedBuf) {
		invoked = invokedBuf[:nKeys]
	} else {
		invoked = make([]bool, nKeys)
	}
	for _, instruction := range tx.Message.Instructions {
		if int(instruction.ProgramIDIndex) < nKeys {
			invoked[instruction.ProgramIDIndex] = true
		}
	}
	snap := feedTokenSnapshot{
		Balances:        balBuf[:0],
		InlineMints:     mintBuf[:0],
		HasTokenProgram: true,
	}
	for i, key := range tx.Message.AccountKeys {
		if invoked[i] || isTokenProgram(key) {
			continue
		}
		acct := txAccts.Accounts[i]
		if acct == nil || acct.IsDummy || acct.Owner[0] != 0x06 || !isTokenProgram(acct.Owner) {
			continue
		}
		if acct.Lamports == 0 {
			snap.InlineMints = append(snap.InlineMints, feedInlineMint{key: key})
			continue
		}
		if fact, ok := decodeTokenAccount(acct); ok {
			fact.AccountIndex = uint16(i)
			if snap.Balances == nil {
				snap.Balances = make([]transactionTokenFact, 0, 4)
			}
			snap.Balances = append(snap.Balances, fact)
			continue
		}
		// Record both valid and uninitialized/invalid token-program accounts
		// so a pre-initialized mint in this tx never falls through to any cache.
		snap.InlineMints = append(snap.InlineMints, feedInlineMint{key: key, state: decodeTokenMint(acct)})
	}
	return snap
}

func captureFeedTokenSnapshotFromSlotCtx(slotCtx *sealevel.SlotCtx, tx *solana.Transaction) (feedTokenSnapshot, error) {
	if !txHasTokenProgram(tx) {
		return feedTokenSnapshot{}, nil
	}
	var invokedBuf [64]bool
	var invoked []bool
	nKeys := len(tx.Message.AccountKeys)
	if nKeys <= len(invokedBuf) {
		invoked = invokedBuf[:nKeys]
	} else {
		invoked = make([]bool, nKeys)
	}
	for _, instruction := range tx.Message.Instructions {
		if int(instruction.ProgramIDIndex) < nKeys {
			invoked[instruction.ProgramIDIndex] = true
		}
	}
	snap := feedTokenSnapshot{HasTokenProgram: true}
	for i, key := range tx.Message.AccountKeys {
		if invoked[i] || isTokenProgram(key) {
			continue
		}
		acct, err := transactionMetadataAccount(slotCtx, key, nil)
		if err != nil {
			return feedTokenSnapshot{}, fmt.Errorf("read token snapshot account %s: %w", key, err)
		}
		if acct == nil || !isTokenProgram(acct.Owner) {
			continue
		}
		if acct.Lamports == 0 {
			snap.InlineMints = append(snap.InlineMints, feedInlineMint{key: key})
			continue
		}
		if fact, ok := decodeTokenAccount(acct); ok {
			fact.AccountIndex = uint16(i)
			snap.Balances = append(snap.Balances, fact)
			continue
		}
		snap.InlineMints = append(snap.InlineMints, feedInlineMint{key: key, state: decodeTokenMint(acct)})
	}
	return snap, nil
}

// cachedFeedMint is a lock-free direct-mapped mint decimals cache entry.
type cachedFeedMint struct {
	key   solana.PublicKey
	state tokenMintState
}

type blockTokenMintCache [512]atomic.Pointer[cachedFeedMint]

// globalSPLTokenMintCache caches initialized classic SPL Token (Tokenkeg)
// mints across blocks. Classic SPL Token mints cannot be closed and their
// decimals never change after initialization, so valid entries are immutable.
var globalSPLTokenMintCache [4096]atomic.Pointer[cachedFeedMint]

func mintCacheSlot(pk solana.PublicKey, mask uint64) uint64 {
	h := binary.LittleEndian.Uint64(pk[0:8]) ^ binary.LittleEndian.Uint64(pk[24:32])
	return h & mask
}

// txTouchedTokenAccount reports whether execution touched any token-program
// owned account or any pre-existing token account in tx. Checking preBalances
// ensures a token account closed and re-funded in the same transaction still
// triggers a post-tx rescan.
func txTouchedTokenAccount(tx *solana.Transaction, txAccts *sealevel.TransactionAccounts, preBalances []transactionTokenFact) bool {
	if tx == nil || txAccts == nil {
		return true
	}
	for _, f := range preBalances {
		if int(f.AccountIndex) < len(txAccts.Touched) && txAccts.Touched[f.AccountIndex] {
			return true
		}
	}
	n := min(len(tx.Message.AccountKeys), min(len(txAccts.Accounts), len(txAccts.Touched)))
	for i := 0; i < n; i++ {
		if !txAccts.Touched[i] {
			continue
		}
		acct := txAccts.Accounts[i]
		if acct == nil {
			continue
		}
		if (acct.Owner[0] == 0x06 && isTokenProgram(acct.Owner)) || acct.Lamports == 0 {
			return true
		}
	}
	return false
}

func resolveSingleFeedMint(
	mintKey solana.PublicKey,
	programID solana.PublicKey,
	inlineMints []feedInlineMint,
	txMemo []feedInlineMint,
	slotCtx *sealevel.SlotCtx,
	blockCache *blockTokenMintCache,
	allowGlobalCache bool,
) (tokenMintState, []feedInlineMint, error) {
	for i := range inlineMints {
		if inlineMints[i].key == mintKey {
			return inlineMints[i].state, txMemo, nil
		}
	}
	for i := range txMemo {
		if txMemo[i].key == mintKey {
			return txMemo[i].state, txMemo, nil
		}
	}

	// Classic SPL Token (Tokenkeg) mints confirmed rooted in AccountsDb cannot
	// be closed and their decimals never change after initialization. Check the
	// lock-free global cache before taking OverlayAccounts shard RLocks (after
	// inlineMints/txMemo so any in-tx mint account always takes precedence, and
	// disabled in history/private/deferred replays via allowGlobalCache).
	if allowGlobalCache && programID == solana.TokenProgramID {
		gslot := mintCacheSlot(mintKey, uint64(len(globalSPLTokenMintCache)-1))
		if e := globalSPLTokenMintCache[gslot].Load(); e != nil && e.key == mintKey {
			txMemo = append(txMemo, feedInlineMint{key: mintKey, state: e.state})
			return e.state, txMemo, nil
		}
	}

	// Check the current block's live overlay before per-block cache or backing store.
	var mint tokenMintState
	found := false
	fromCurrentBlock := false
	if slotCtx != nil && slotCtx.Accounts != nil {
		if acct, err := slotCtx.GetAccountShared(mintKey); err == nil {
			mint = decodeTokenMint(acct)
			found = true
			fromCurrentBlock = true
		} else if !errors.Is(err, accounts.ErrAccountNotFound) {
			return tokenMintState{}, txMemo, fmt.Errorf("read token mint %s: %w", mintKey, err)
		}
	}
	if !found && blockCache != nil {
		bslot := mintCacheSlot(mintKey, uint64(len(*blockCache)-1))
		if e := blockCache[bslot].Load(); e != nil && e.key == mintKey {
			mint = e.state
			found = true
		}
	}
	if !found {
		acct, err := transactionMetadataAccount(slotCtx, mintKey, nil)
		if err != nil {
			return tokenMintState{}, txMemo, fmt.Errorf("read token mint %s: %w", mintKey, err)
		}
		mint = decodeTokenMint(acct)
		if blockCache != nil {
			bslot := mintCacheSlot(mintKey, uint64(len(*blockCache)-1))
			blockCache[bslot].Store(&cachedFeedMint{key: mintKey, state: mint})
		}
		// Only populate the global cross-block cache when the mint is confirmed
		// rooted in AccountsDb (never from an unrooted fork or current-block overlay).
		if allowGlobalCache && !fromCurrentBlock && mint.Valid && mint.ProgramID == solana.TokenProgramID &&
			slotCtx != nil && slotCtx.AccountsDb != nil && slotCtx.AccountsDb.Index != nil {
			rootedConfirmed := slotCtx.UnrootedRead == nil
			if !rootedConfirmed {
				if rootedAcct, rerr := slotCtx.AccountsDb.GetAccountWithDataLimit(slotCtx.Slot, mintKey, metadataAccountDataLimit); rerr == nil && rootedAcct != nil {
					rootedConfirmed = decodeTokenMint(rootedAcct) == mint
				}
			}
			if rootedConfirmed {
				gslot := mintCacheSlot(mintKey, uint64(len(globalSPLTokenMintCache)-1))
				globalSPLTokenMintCache[gslot].Store(&cachedFeedMint{key: mintKey, state: mint})
			}
		}
	}
	txMemo = append(txMemo, feedInlineMint{key: mintKey, state: mint})
	return mint, txMemo, nil
}

// resolveFeedTokenBalances resolves raw token facts directly into []feed.TokenBalance
// in parallel on the replay worker using lock-free mint caches and a stack tx memo
// with zero map allocations or interface boxing.
func resolveFeedTokenBalances(snap feedTokenSnapshot, slotCtx *sealevel.SlotCtx, blockCache *blockTokenMintCache, txMemo []feedInlineMint, allowGlobalCache bool) ([]feed.TokenBalance, []feedInlineMint, error) {
	if len(snap.Balances) == 0 {
		return nil, txMemo, nil
	}
	return resolveFeedTokenBalancesInto(snap, slotCtx, blockCache, txMemo, allowGlobalCache, make([]feed.TokenBalance, 0, len(snap.Balances)))
}

func resolveFeedTokenBalancesInto(snap feedTokenSnapshot, slotCtx *sealevel.SlotCtx, blockCache *blockTokenMintCache, txMemo []feedInlineMint, allowGlobalCache bool, out []feed.TokenBalance) ([]feed.TokenBalance, []feedInlineMint, error) {
	if len(snap.Balances) == 0 {
		return nil, txMemo, nil
	}
	out = out[:0]
	for _, fact := range snap.Balances {
		var mint tokenMintState
		var err error
		mint, txMemo, err = resolveSingleFeedMint(fact.Mint, fact.ProgramID, snap.InlineMints, txMemo, slotCtx, blockCache, allowGlobalCache)
		if err != nil {
			return nil, txMemo, err
		}
		if !mint.Valid || mint.ProgramID != fact.ProgramID {
			continue
		}
		out = append(out, feed.TokenBalance{
			AccountIndex: fact.AccountIndex,
			Mint:         fact.Mint,
			Owner:        fact.Owner,
			ProgramID:    fact.ProgramID,
			Amount:       fact.Amount,
			Decimals:     mint.Decimals,
		})
	}
	return out, txMemo, nil
}

// resolve applies only committed post-state mints in transaction order and
// leaves the group unchanged on error. The caller must discard incomplete group
// results rather than publish balances with unavailable mint data.
func (group *transactionTokenGroup) resolve(pre, post transactionTokenSnapshot) ([]transactionTokenBalance, []transactionTokenBalance, error) {
	if len(pre.Mints) != len(post.Mints) {
		return nil, nil, errors.New("token snapshots have different writable keys")
	}
	for key, state := range pre.Mints {
		if _, ok := post.Mints[key]; !ok {
			return nil, nil, errors.New("token snapshots have different writable keys")
		}
		if current, ok := group.mints[key]; !group.partial && (!ok || current != state) {
			return nil, nil, fmt.Errorf("token mint state is out of order for %s", key)
		}
	}
	// In a partial group the group's own view can be older than either side.
	var before, after []map[solana.PublicKey]tokenMintState
	if group.partial {
		before = append(before, pre.Mints, pre.Read)
	}
	after = append(after, post.Mints)
	if group.partial {
		after = append(after, post.Read)
	}
	preBalances, err := group.resolveBalances(pre.Balances, before...)
	if err != nil {
		return nil, nil, fmt.Errorf("resolve pre-token balances: %w", err)
	}
	postBalances, err := group.resolveBalances(post.Balances, after...)
	if err != nil {
		return nil, nil, fmt.Errorf("resolve post-token balances: %w", err)
	}
	for key, state := range post.Mints {
		group.mints[key] = state
	}
	return preBalances, postBalances, nil
}

// resolveBalances takes a mint from the first of known that has it, and from
// the group when none does.
func (group *transactionTokenGroup) resolveBalances(facts []transactionTokenFact, known ...map[solana.PublicKey]tokenMintState) ([]transactionTokenBalance, error) {
	balances := make([]transactionTokenBalance, 0, len(facts))
	for _, fact := range facts {
		var mint tokenMintState
		ok := false
		for _, mints := range known {
			if mint, ok = mints[fact.Mint]; ok {
				break
			}
		}
		if !ok {
			mint, ok = group.mints[fact.Mint]
		}
		// An account can carry the token layout and name a mint the block
		// never loaded. Like an invalid mint, it has no reportable balance.
		if !ok || !mint.Valid || mint.ProgramID != fact.ProgramID {
			continue
		}
		balances = append(balances, transactionTokenBalance{
			transactionTokenFact: fact,
			Decimals:             mint.Decimals,
			HasExtensions:        mint.HasExtensions,
		})
	}
	return balances, nil
}

func validateTransactionTokenCapture(tx *solana.Transaction) error {
	if err := txverify.SanitizeTransaction(tx); err != nil {
		return fmt.Errorf("validate token capture transaction: %w", err)
	}
	if tx.Message.NumLookups() > 0 && !tx.Message.IsResolved() {
		return errors.New("token capture requires resolved address lookups")
	}
	return nil
}

func isTokenProgram(key solana.PublicKey) bool {
	return key == solana.TokenProgramID || key == solana.Token2022ProgramID
}

// These base-layout checks match spl-generic-token 2.0.1, used by the pinned
// Agave balance collector. They classify initialized token accounts, not their
// extension payloads; UI conversion is deliberately outside this raw capture.
func decodeTokenAccount(account *accounts.Account) (transactionTokenFact, bool) {
	if !sealevel.IsInitializedTokenAccount(account) {
		return transactionTokenFact{}, false
	}
	data := account.Data
	return transactionTokenFact{
		Mint:      solana.PublicKey(data[:32]),
		Owner:     solana.PublicKey(data[32:64]),
		ProgramID: account.Owner,
		Amount:    binary.LittleEndian.Uint64(data[64:72]),
	}, true
}

func decodeTokenMint(account *accounts.Account) tokenMintState {
	if account == nil || account.Lamports == 0 || !isTokenProgram(account.Owner) {
		return tokenMintState{}
	}
	data := account.Data
	validSize := len(data) == 82 || (account.Owner == solana.Token2022ProgramID && len(data) > 165 && len(data) != 355 && data[165] == 1)
	if !validSize || data[45] == 0 {
		return tokenMintState{}
	}
	return tokenMintState{
		ProgramID:     account.Owner,
		Decimals:      data[44],
		HasExtensions: len(data) > 82,
		Valid:         true,
	}
}
