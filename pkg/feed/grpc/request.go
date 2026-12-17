package grpc

import (
	"encoding/base64"
	"math"
	"strings"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/gagliardetto/solana-go"
	"github.com/mr-tron/base58"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	prefixAcct                 = "a:"
	prefixSlot                 = "s:"
	prefixTx                   = "t:"
	prefixTxStatus             = "ts:"
	prefixMeta                 = "m:"
	prefixEntry                = "e:"
	prefixBlock                = "b:"
	maxAccountSliceCount       = 16
	maxAccountFilterPredicates = 16
	maxMemcmpDecodedLen        = 128
	maxFilterParts             = 64
	maxFilterPartNameLen       = 128
	maxBase58KeyLen            = 44
	minBase58KeyLen            = 32
	maxBase58SigLen            = 88
	minBase58SigLen            = 64
	maxMemcmpBase58Len         = 176
	maxMemcmpBase64Len         = 172
)

type parsedSubscription struct {
	parts      map[string]feed.Filter
	opts       feed.Options
	isPingOnly bool
	pingID     int32
	commitment bankview.Level
	hasCommit  bool
	fromSlot   *uint64
}

func hasUnknownProtoFields(msg proto.Message) bool {
	if msg == nil {
		return false
	}
	return checkUnknownReflect(msg.ProtoReflect())
}

func checkUnknownReflect(m protoreflect.Message) bool {
	if len(m.GetUnknown()) > 0 {
		return true
	}
	found := false
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			if fd.MapValue().Kind() == protoreflect.MessageKind {
				v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
					if checkUnknownReflect(mv.Message()) {
						found = true
						return false
					}
					return true
				})
			}
		case fd.IsList():
			if fd.Kind() == protoreflect.MessageKind {
				list := v.List()
				for i := 0; i < list.Len(); i++ {
					if checkUnknownReflect(list.Get(i).Message()) {
						found = true
						return false
					}
				}
			}
		case fd.Kind() == protoreflect.MessageKind:
			if checkUnknownReflect(v.Message()) {
				found = true
				return false
			}
		}
		return !found
	})
	return found
}

func parseCommitmentProto(c *geyserpb.CommitmentLevel) (bankview.Level, error) {
	if c == nil {
		return bankview.Processed, nil
	}
	switch *c {
	case geyserpb.CommitmentLevel_PROCESSED:
		return bankview.Processed, nil
	case geyserpb.CommitmentLevel_CONFIRMED, geyserpb.CommitmentLevel_FINALIZED:
		// On Alpenglow Mainnet, confirmed maps to Finalized rather than
		// pre-finality Notarized.
		return bankview.Finalized, nil
	default:
		return 0, status.Errorf(codes.InvalidArgument, "unsupported commitment level %d", *c)
	}
}

func parsePubkeyBase58(s string) (solana.PublicKey, error) {
	if len(s) < minBase58KeyLen || len(s) > maxBase58KeyLen {
		return solana.PublicKey{}, status.Errorf(codes.InvalidArgument, "invalid base58 pubkey length (%d)", len(s))
	}
	raw, err := decodeBase58_32(s)
	if err != nil {
		return solana.PublicKey{}, status.Errorf(codes.InvalidArgument, "invalid base58 pubkey %q: %v", s, err)
	}
	return solana.PublicKey(raw), nil
}

func parsePubkeyListBase58(list []string, maxKeys int) ([]solana.PublicKey, error) {
	n := len(list)
	if n == 0 {
		return nil, nil
	}
	if maxKeys > 0 && n > maxKeys {
		return nil, status.Errorf(codes.InvalidArgument, "subscription key list has %d keys, limit is %d", n, maxKeys)
	}
	// Pre-validate string lengths before allocating 32*n bytes so a malformed
	// payload of empty strings cannot trigger memory amplification.
	for _, s := range list {
		if len(s) < minBase58KeyLen || len(s) > maxBase58KeyLen {
			return nil, status.Errorf(codes.InvalidArgument, "invalid base58 pubkey length (%d)", len(s))
		}
	}
	out := make([]solana.PublicKey, n)
	for i, s := range list {
		pk, err := parsePubkeyBase58(s)
		if err != nil {
			return nil, err
		}
		out[i] = pk
	}
	return out, nil
}

func parseHashBase58(s string) (solana.Hash, error) {
	if len(s) < minBase58KeyLen || len(s) > maxBase58KeyLen {
		return solana.Hash{}, status.Errorf(codes.InvalidArgument, "invalid base58 blockhash length (%d)", len(s))
	}
	raw, err := decodeBase58_32(s)
	if err != nil {
		return solana.Hash{}, status.Errorf(codes.InvalidArgument, "invalid blockhash %q: %v", s, err)
	}
	return solana.Hash(raw), nil
}

func parseSignatureBase58(s string) (solana.Signature, error) {
	if len(s) < minBase58SigLen || len(s) > maxBase58SigLen {
		return solana.Signature{}, status.Errorf(codes.InvalidArgument, "invalid base58 signature length (%d)", len(s))
	}
	sig, err := solana.SignatureFromBase58(s)
	if err != nil {
		return solana.Signature{}, status.Errorf(codes.InvalidArgument, "invalid base58 signature %q: %v", s, err)
	}
	return sig, nil
}

func hasNoFilterMaps(req *geyserpb.SubscribeRequest) bool {
	return len(req.Accounts) == 0 &&
		len(req.Slots) == 0 &&
		len(req.Transactions) == 0 &&
		len(req.TransactionsStatus) == 0 &&
		len(req.Blocks) == 0 &&
		len(req.BlocksMeta) == 0 &&
		len(req.Entry) == 0 &&
		len(req.AccountsDataSlice) == 0
}

func parseSubscribeRequest(req *geyserpb.SubscribeRequest) (*parsedSubscription, error) {
	return parseSubscribeRequestWithLimit(req, 0)
}

func parseSubscribeRequestWithLimit(req *geyserpb.SubscribeRequest, maxKeys int) (*parsedSubscription, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty SubscribeRequest")
	}
	if hasUnknownProtoFields(req) {
		return nil, status.Error(codes.Unimplemented, "unsupported or unknown fields in SubscribeRequest (such as block_footer or cuckoo_accounts_filter)")
	}

	isPingOnly := req.Ping != nil &&
		hasNoFilterMaps(req) &&
		req.Commitment == nil &&
		req.FromSlot == nil
	if isPingOnly {
		return &parsedSubscription{isPingOnly: true, pingID: req.Ping.Id}, nil
	}

	level, err := parseCommitmentProto(req.Commitment)
	if err != nil {
		return nil, err
	}

	if len(req.AccountsDataSlice) > maxAccountSliceCount {
		return nil, status.Errorf(codes.InvalidArgument, "too many accounts_data_slice entries (%d > %d)", len(req.AccountsDataSlice), maxAccountSliceCount)
	}
	totalParts := len(req.Accounts) + len(req.Slots) + len(req.Transactions) + len(req.TransactionsStatus) + len(req.Blocks) + len(req.BlocksMeta) + len(req.Entry)
	if totalParts > maxFilterParts {
		return nil, status.Errorf(codes.InvalidArgument, "too many filter parts (%d > %d)", totalParts, maxFilterParts)
	}
	if err := firstErr(
		validatePartNames(req.Accounts),
		validatePartNames(req.Slots),
		validatePartNames(req.Transactions),
		validatePartNames(req.TransactionsStatus),
		validatePartNames(req.Blocks),
		validatePartNames(req.BlocksMeta),
		validatePartNames(req.Entry),
	); err != nil {
		return nil, err
	}
	slicesSpec := make([]feed.DataSlice, 0, len(req.AccountsDataSlice))
	for i, s := range req.AccountsDataSlice {
		if s == nil {
			continue
		}
		if s.Offset > math.MaxUint64-s.Length {
			return nil, status.Errorf(codes.InvalidArgument, "accounts_data_slice[%d] offset+length overflows uint64", i)
		}
		slicesSpec = append(slicesSpec, feed.DataSlice{Offset: s.Offset, Length: s.Length})
	}

	if maxKeys > 0 {
		rawKeyCount := 0
		for _, af := range req.Accounts {
			if af != nil {
				rawKeyCount += len(af.Account) + len(af.Owner)
			}
		}
		for _, tf := range req.Transactions {
			if tf != nil {
				rawKeyCount += len(tf.AccountInclude) + len(tf.AccountRequired) + len(tf.AccountExclude)
				if tf.Signature != nil {
					rawKeyCount++
				}
			}
		}
		for _, tf := range req.TransactionsStatus {
			if tf != nil {
				rawKeyCount += len(tf.AccountInclude) + len(tf.AccountRequired) + len(tf.AccountExclude)
				if tf.Signature != nil {
					rawKeyCount++
				}
			}
		}
		for _, bf := range req.Blocks {
			if bf != nil {
				rawKeyCount += len(bf.AccountInclude)
			}
		}
		if rawKeyCount > maxKeys {
			return nil, status.Errorf(codes.InvalidArgument, "subscription uses %d keys, limit is %d", rawKeyCount, maxKeys)
		}
	}

	parts := make(map[string]feed.Filter)

	for name, af := range req.Accounts {
		if af == nil {
			return nil, status.Errorf(codes.InvalidArgument, "accounts filter %q is nil", name)
		}
		f := feed.Filter{
			NonemptyTxnSignature: af.NonemptyTxnSignature,
			Slices:               slicesSpec,
		}
		accts, err := parsePubkeyListBase58(af.Account, maxKeys)
		if err != nil {
			return nil, err
		}
		f.Accounts = accts
		owners, err := parsePubkeyListBase58(af.Owner, maxKeys)
		if err != nil {
			return nil, err
		}
		f.Owners = owners
		if len(f.Accounts) == 0 && len(f.Owners) == 0 {
			// Empty accounts selector means subscribe to all accounts; node
			// config.AllowAllAccounts enforces operator policy in ValidateParts.
			f.AllAccounts = true
		}
		if len(af.Filters) > maxAccountFilterPredicates {
			return nil, status.Errorf(codes.InvalidArgument, "accounts filter %q has %d filters (limit %d)", name, len(af.Filters), maxAccountFilterPredicates)
		}
		for i, pred := range af.Filters {
			if pred == nil {
				continue
			}
			switch v := pred.Filter.(type) {
			case *geyserpb.SubscribeRequestFilterAccountsFilter_Memcmp:
				if v.Memcmp == nil {
					return nil, status.Errorf(codes.InvalidArgument, "accounts filter %q filters[%d] memcmp is nil", name, i)
				}
				var decoded []byte
				switch d := v.Memcmp.Data.(type) {
				case *geyserpb.SubscribeRequestFilterAccountsFilterMemcmp_Bytes:
					decoded = d.Bytes
				case *geyserpb.SubscribeRequestFilterAccountsFilterMemcmp_Base58:
					if len(d.Base58) > maxMemcmpBase58Len {
						return nil, status.Errorf(codes.InvalidArgument, "memcmp base58 exceeds max length (%d > %d)", len(d.Base58), maxMemcmpBase58Len)
					}
					b, err := base58.Decode(d.Base58)
					if err != nil {
						return nil, status.Errorf(codes.InvalidArgument, "invalid memcmp base58: %v", err)
					}
					decoded = b
				case *geyserpb.SubscribeRequestFilterAccountsFilterMemcmp_Base64:
					if len(d.Base64) > maxMemcmpBase64Len {
						return nil, status.Errorf(codes.InvalidArgument, "memcmp base64 exceeds max length (%d > %d)", len(d.Base64), maxMemcmpBase64Len)
					}
					b, err := base64.StdEncoding.DecodeString(d.Base64)
					if err != nil {
						return nil, status.Errorf(codes.InvalidArgument, "invalid memcmp base64: %v", err)
					}
					decoded = b
				default:
					return nil, status.Errorf(codes.InvalidArgument, "accounts filter %q filters[%d] memcmp data missing", name, i)
				}
				if len(decoded) > maxMemcmpDecodedLen {
					return nil, status.Errorf(codes.InvalidArgument, "accounts filter %q memcmp length %d exceeds %d", name, len(decoded), maxMemcmpDecodedLen)
				}
				if v.Memcmp.Offset > math.MaxUint64-uint64(len(decoded)) {
					return nil, status.Errorf(codes.InvalidArgument, "accounts filter %q memcmp offset+length overflows uint64", name)
				}
				f.Memcmp = append(f.Memcmp, feed.Memcmp{Offset: v.Memcmp.Offset, Bytes: decoded})
			case *geyserpb.SubscribeRequestFilterAccountsFilter_Datasize:
				if f.DataSize != nil {
					return nil, status.Errorf(codes.InvalidArgument, "accounts filter %q has duplicate datasize predicate", name)
				}
				ds := v.Datasize
				f.DataSize = &ds
			case *geyserpb.SubscribeRequestFilterAccountsFilter_TokenAccountState:
				if f.TokenAccountState != nil {
					return nil, status.Errorf(codes.InvalidArgument, "accounts filter %q has duplicate token_account_state predicate", name)
				}
				tas := v.TokenAccountState
				f.TokenAccountState = &tas
			case *geyserpb.SubscribeRequestFilterAccountsFilter_Lamports:
				if v.Lamports == nil {
					return nil, status.Errorf(codes.InvalidArgument, "accounts filter %q filters[%d] lamports is nil", name, i)
				}
				switch cmp := v.Lamports.Cmp.(type) {
				case *geyserpb.SubscribeRequestFilterAccountsFilterLamports_Eq:
					f.Lamports = append(f.Lamports, feed.LamportsCmp{Op: feed.LamportsEq, Value: cmp.Eq})
				case *geyserpb.SubscribeRequestFilterAccountsFilterLamports_Ne:
					f.Lamports = append(f.Lamports, feed.LamportsCmp{Op: feed.LamportsNe, Value: cmp.Ne})
				case *geyserpb.SubscribeRequestFilterAccountsFilterLamports_Lt:
					f.Lamports = append(f.Lamports, feed.LamportsCmp{Op: feed.LamportsLt, Value: cmp.Lt})
				case *geyserpb.SubscribeRequestFilterAccountsFilterLamports_Gt:
					f.Lamports = append(f.Lamports, feed.LamportsCmp{Op: feed.LamportsGt, Value: cmp.Gt})
				default:
					return nil, status.Errorf(codes.InvalidArgument, "accounts filter %q lamports cmp unset", name)
				}
			default:
				return nil, status.Errorf(codes.Unimplemented, "unsupported accounts filter predicate %T", pred.Filter)
			}
		}
		parts[prefixAcct+name] = f
	}

	for name, sf := range req.Slots {
		if sf == nil {
			sf = &geyserpb.SubscribeRequestFilterSlots{}
		}
		interslot := sf.InterslotUpdates != nil && *sf.InterslotUpdates
		suppressInterslot := sf.InterslotUpdates != nil && !*sf.InterslotUpdates
		fbc := sf.FilterByCommitment != nil && *sf.FilterByCommitment
		parts[prefixSlot+name] = feed.Filter{
			Slots:                   true,
			SlotsFilterByCommitment: fbc,
			SlotsInterslotUpdates:   interslot,
			SlotsSuppressInterslot:  suppressInterslot,
		}
	}

	for name, tf := range req.Transactions {
		f, err := translateTxFilter(name, tf, maxKeys)
		if err != nil {
			return nil, err
		}
		parts[prefixTx+name] = f
	}

	for name, tf := range req.TransactionsStatus {
		f, err := translateTxFilter(name, tf, maxKeys)
		if err != nil {
			return nil, err
		}
		parts[prefixTxStatus+name] = f
	}

	for name, bm := range req.BlocksMeta {
		if bm == nil {
			bm = &geyserpb.SubscribeRequestFilterBlocksMeta{}
		}
		parts[prefixMeta+name] = feed.Filter{BlockMeta: true}
	}

	for name, ef := range req.Entry {
		if ef == nil {
			ef = &geyserpb.SubscribeRequestFilterEntry{}
		}
		parts[prefixEntry+name] = feed.Filter{Entries: true}
	}

	for name, bf := range req.Blocks {
		if bf == nil {
			bf = &geyserpb.SubscribeRequestFilterBlocks{}
		}
		f := feed.Filter{
			Blocks:                    true,
			BlocksIncludeTransactions: bf.IncludeTransactions == nil || *bf.IncludeTransactions,
			BlocksIncludeAccounts:     bf.IncludeAccounts != nil && *bf.IncludeAccounts,
			BlocksIncludeEntries:      bf.IncludeEntries != nil && *bf.IncludeEntries,
		}
		inc, err := parsePubkeyListBase58(bf.AccountInclude, maxKeys)
		if err != nil {
			return nil, err
		}
		f.BlocksAccountInclude = inc
		parts[prefixBlock+name] = f
	}

	opts := feed.Options{Level: level}
	var fromCopy *uint64
	if req.FromSlot != nil {
		v := *req.FromSlot
		opts.FromSlot = &v
		fromCopy = &v
	}

	return &parsedSubscription{
		parts:      parts,
		opts:       opts,
		pingID:     pingIDOf(req),
		commitment: level,
		hasCommit:  req.Commitment != nil,
		fromSlot:   fromCopy,
	}, nil
}

func pingIDOf(req *geyserpb.SubscribeRequest) int32 {
	if req.Ping != nil {
		return req.Ping.Id
	}
	return 0
}

func translateTxFilter(name string, tf *geyserpb.SubscribeRequestFilterTransactions, maxKeys int) (feed.Filter, error) {
	if tf == nil {
		return feed.Filter{}, status.Errorf(codes.InvalidArgument, "transaction filter %q is nil", name)
	}
	f := feed.Filter{
		Votes:  tf.Vote,
		Failed: tf.Failed,
	}
	if tf.Signature != nil {
		sig, err := parseSignatureBase58(*tf.Signature)
		if err != nil {
			return feed.Filter{}, err
		}
		f.TxSignature = &sig
	}
	inc, err := parsePubkeyListBase58(tf.AccountInclude, maxKeys)
	if err != nil {
		return feed.Filter{}, err
	}
	f.TxInclude = inc
	reqKeys, err := parsePubkeyListBase58(tf.AccountRequired, maxKeys)
	if err != nil {
		return feed.Filter{}, err
	}
	f.TxRequired = reqKeys
	exc, err := parsePubkeyListBase58(tf.AccountExclude, maxKeys)
	if err != nil {
		return feed.Filter{}, err
	}
	f.TxExclude = exc
	if f.TxSignature == nil && len(f.TxInclude) == 0 && len(f.TxRequired) == 0 {
		// Yellowstone spec: vote==nil matches both vote and non-vote transactions;
		// vote==true matches votes only; vote==false matches non-votes only.
		// All three wildcard forms require hub Config.AllowAllTransactions.
		if f.Votes == nil {
			f.AllTransactions = true
			f.AllVoteTransactions = true
		} else if *f.Votes {
			f.AllVoteTransactions = true
		} else {
			f.AllTransactions = true
		}
	}
	return f, nil
}

func stripPartPrefix(partName string) (category, clientName string) {
	switch {
	case strings.HasPrefix(partName, prefixAcct):
		return prefixAcct, strings.TrimPrefix(partName, prefixAcct)
	case strings.HasPrefix(partName, prefixSlot):
		return prefixSlot, strings.TrimPrefix(partName, prefixSlot)
	case strings.HasPrefix(partName, prefixTx):
		return prefixTx, strings.TrimPrefix(partName, prefixTx)
	case strings.HasPrefix(partName, prefixTxStatus):
		return prefixTxStatus, strings.TrimPrefix(partName, prefixTxStatus)
	case strings.HasPrefix(partName, prefixMeta):
		return prefixMeta, strings.TrimPrefix(partName, prefixMeta)
	case strings.HasPrefix(partName, prefixEntry):
		return prefixEntry, strings.TrimPrefix(partName, prefixEntry)
	case strings.HasPrefix(partName, prefixBlock):
		return prefixBlock, strings.TrimPrefix(partName, prefixBlock)
	default:
		return "", partName
	}
}

func validatePartNames[V any](m map[string]V) error {
	for name := range m {
		if len(name) > maxFilterPartNameLen {
			return status.Errorf(codes.InvalidArgument, "filter part name length %d exceeds %d", len(name), maxFilterPartNameLen)
		}
	}
	return nil
}

func firstErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func filterNamesByPrefix(partNames []string, wantPrefix string) []string {
	if len(partNames) == 0 {
		return nil
	}
	out := make([]string, 0, len(partNames))
	for _, raw := range partNames {
		if cat, name := stripPartPrefix(raw); cat == wantPrefix {
			out = append(out, name)
		}
	}
	return out
}

func blockFilterNames(partNames []string) []string {
	return filterNamesByPrefix(partNames, prefixBlock)
}
func metaFilterNames(partNames []string) []string { return filterNamesByPrefix(partNames, prefixMeta) }
func entryFilterNames(partNames []string) []string {
	return filterNamesByPrefix(partNames, prefixEntry)
}

func splitTxFilterNames(partNames []string, mask feed.PartMask) (txFilters []string, txStatusFilters []string) {
	for i, raw := range partNames {
		if i >= 64 || mask&(feed.PartMask(1)<<uint(i)) == 0 {
			continue
		}
		cat, name := stripPartPrefix(raw)
		switch cat {
		case prefixTx:
			txFilters = append(txFilters, name)
		case prefixTxStatus:
			txStatusFilters = append(txStatusFilters, name)
		}
	}
	return txFilters, txStatusFilters
}

func acctFilterNames(partNames []string, mask feed.PartMask) []string {
	var out []string
	for i, raw := range partNames {
		if i >= 64 || mask&(feed.PartMask(1)<<uint(i)) == 0 {
			continue
		}
		cat, name := stripPartPrefix(raw)
		if cat == prefixAcct {
			out = append(out, name)
		}
	}
	return out
}

func slotFilterNamesForStatus(slotParts []feed.SlotPartMeta, commit bankview.Level, status geyserpb.SlotStatus) []string {
	if len(slotParts) == 0 {
		return nil
	}
	var out []string
	for _, sp := range slotParts {
		_, name := stripPartPrefix(sp.Name)
		if !sp.FilterByCommitment {
			if sp.SuppressInterslot && (status == geyserpb.SlotStatus_SLOT_CREATED_BANK || status == geyserpb.SlotStatus_SLOT_COMPLETED || status == geyserpb.SlotStatus_SLOT_FIRST_SHRED_RECEIVED) {
				continue
			}
			out = append(out, name)
			continue
		}
		if status == geyserpb.SlotStatus_SLOT_DEAD {
			out = append(out, name)
			continue
		}
		switch commit {
		case bankview.Processed:
			if status == geyserpb.SlotStatus_SLOT_PROCESSED {
				out = append(out, name)
			}
		case bankview.Notarized:
			if status == geyserpb.SlotStatus_SLOT_CONFIRMED {
				out = append(out, name)
			}
		case bankview.Finalized, bankview.Durable:
			if status == geyserpb.SlotStatus_SLOT_FINALIZED {
				out = append(out, name)
			}
		}
	}
	return out
}
