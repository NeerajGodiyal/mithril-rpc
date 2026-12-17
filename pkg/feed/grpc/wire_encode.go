package grpc

import (
	"bytes"
	"container/list"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/feed"
	"github.com/Overclock-Validator/mithril/pkg/yellowstone/geyserpb"
	"github.com/gagliardetto/solana-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	largeAccountZeroCopyThreshold = 1024
	maxCachedEncodedBanks         = 15
	maxDenseTxCacheSlots          = 65536
	maxDenseAcctCacheSlots        = 131072
	maxPreparedVariants           = 8
	preparedFreshTTL              = 2 * time.Second
)

func encodeSlotStatus(s feed.SlotStatus) geyserpb.SlotStatus {
	switch s {
	case feed.SlotCreated:
		return geyserpb.SlotStatus_SLOT_CREATED_BANK
	case feed.SlotProcessed:
		return geyserpb.SlotStatus_SLOT_PROCESSED
	case feed.SlotNotarized:
		return geyserpb.SlotStatus_SLOT_CONFIRMED
	case feed.SlotFinalized, feed.SlotDurable:
		return geyserpb.SlotStatus_SLOT_FINALIZED
	case feed.SlotDead:
		return geyserpb.SlotStatus_SLOT_DEAD
	case feed.SlotFirstShredReceived:
		return geyserpb.SlotStatus_SLOT_FIRST_SHRED_RECEIVED
	case feed.SlotCompleted:
		return geyserpb.SlotStatus_SLOT_COMPLETED
	default:
		return geyserpb.SlotStatus_SLOT_PROCESSED
	}
}

func encodeRewardType(rt string) geyserpb.RewardType {
	switch strings.ToLower(strings.TrimSpace(rt)) {
	case "fee":
		return geyserpb.RewardType_Fee
	case "rent":
		return geyserpb.RewardType_Rent
	case "staking":
		return geyserpb.RewardType_Staking
	case "voting":
		return geyserpb.RewardType_Voting
	default:
		return geyserpb.RewardType_Unspecified
	}
}

// rawProtoFrame carries pre-encoded immutable protobuf wire segments through
// gRPC's CodecV2 without reflection, struct allocation, or payload copying.
type rawProtoFrame struct {
	bufs mem.BufferSlice
}

// rawOrProtoCodec is a drop-in "proto" CodecV2 that passes *rawProtoFrame
// straight to HTTP/2 framing while delegating all standard proto.Message values
// (unary RPCs, SubscribeRequest) to gRPC's built-in proto CodecV2.
type rawOrProtoCodec struct {
	fallback encoding.CodecV2
}

func newRawOrProtoCodec() encoding.CodecV2 {
	return rawOrProtoCodec{fallback: encoding.GetCodecV2("proto")}
}

func (c rawOrProtoCodec) Name() string { return "proto" }

func (c rawOrProtoCodec) Marshal(v any) (mem.BufferSlice, error) {
	if rf, ok := v.(*rawProtoFrame); ok {
		return rf.bufs, nil
	}
	return c.fallback.Marshal(v)
}

func (c rawOrProtoCodec) Unmarshal(data mem.BufferSlice, v any) error {
	return c.fallback.Unmarshal(data, v)
}

// wireBuf appends protobuf wire bytes into a single pointer-free byte slice,
// supporting arbitrary submessage nesting via optimistic 1-, 2-, or 3-byte
// length reservations.
type wireBuf struct {
	b []byte
}

func (w *wireBuf) grow(extra int) {
	if cap(w.b)-len(w.b) >= extra {
		return
	}
	newCap := cap(w.b) * 2
	if need := len(w.b) + extra; newCap < need {
		newCap = need + 128
	}
	grown := make([]byte, len(w.b), newCap)
	copy(grown, w.b)
	w.b = grown
}

func appendVarintFast(b []byte, v uint64) []byte {
	if v < 0x80 {
		return append(b, byte(v))
	}
	if v < 0x4000 {
		return append(b, byte(v&0x7f)|0x80, byte(v>>7))
	}
	var tmp [10]byte
	i := 0
	for v >= 0x80 {
		tmp[i] = byte(v&0x7f) | 0x80
		v >>= 7
		i++
	}
	tmp[i] = byte(v)
	return append(b, tmp[:i+1]...)
}

func sizeVarintFast(v uint64) int {
	if v < 0x80 {
		return 1
	}
	if v < 0x4000 {
		return 2
	}
	return protowire.SizeVarint(v)
}

func appendTagFast(b []byte, num protowire.Number, typ protowire.Type) []byte {
	if num < 16 {
		return append(b, byte(uint64(num)<<3|uint64(typ)))
	}
	return protowire.AppendTag(b, num, typ)
}

func (w *wireBuf) beginMsgN(fieldNum protowire.Number, reserve int) int {
	w.b = appendTagFast(w.b, fieldNum, protowire.BytesType)
	pos := len(w.b)
	var zeros [3]byte
	w.b = append(w.b, zeros[:reserve]...)
	return pos
}

func (w *wireBuf) beginMsg(fieldNum protowire.Number) int  { return w.beginMsgN(fieldNum, 1) }
func (w *wireBuf) beginMsg2(fieldNum protowire.Number) int { return w.beginMsgN(fieldNum, 2) }
func (w *wireBuf) beginMsg3(fieldNum protowire.Number) int { return w.beginMsgN(fieldNum, 3) }

func (w *wireBuf) endMsgSlow(pos, reserved, bodyLen int) {
	var vbuf [10]byte
	v := protowire.AppendVarint(vbuf[:0], uint64(bodyLen))
	n := len(v)
	if n < reserved {
		copy(w.b[pos:], v)
		copy(w.b[pos+n:], w.b[pos+reserved:])
		w.b = w.b[:len(w.b)-(reserved-n)]
		return
	}
	extra := n - reserved
	var zeros [10]byte
	w.b = append(w.b, zeros[:extra]...)
	copy(w.b[pos+n:], w.b[pos+reserved:pos+reserved+bodyLen])
	copy(w.b[pos:], v)
}

func (w *wireBuf) endMsg(pos int) {
	bodyLen := len(w.b) - pos - 1
	if bodyLen < 0x80 {
		w.b[pos] = byte(bodyLen)
		return
	}
	w.endMsgSlow(pos, 1, bodyLen)
}

func (w *wireBuf) endMsg2(pos int) {
	bodyLen := len(w.b) - pos - 2
	if bodyLen >= 0x80 && bodyLen < 0x4000 {
		w.b[pos] = byte(bodyLen&0x7f) | 0x80
		w.b[pos+1] = byte(bodyLen >> 7)
		return
	}
	w.endMsgSlow(pos, 2, bodyLen)
}

func (w *wireBuf) endMsg3(pos int) {
	bodyLen := len(w.b) - pos - 3
	if bodyLen >= 0x4000 && bodyLen < 0x200000 {
		w.b[pos] = byte(bodyLen&0x7f) | 0x80
		w.b[pos+1] = byte((bodyLen>>7)&0x7f) | 0x80
		w.b[pos+2] = byte(bodyLen >> 14)
		return
	}
	w.endMsgSlow(pos, 3, bodyLen)
}

func (w *wireBuf) appendVarintField(num protowire.Number, v uint64) {
	if v == 0 {
		return
	}
	w.b = appendTagFast(w.b, num, protowire.VarintType)
	w.b = appendVarintFast(w.b, v)
}

func (w *wireBuf) appendVarintFieldAlways(num protowire.Number, v uint64) {
	w.b = appendTagFast(w.b, num, protowire.VarintType)
	w.b = appendVarintFast(w.b, v)
}

func (w *wireBuf) appendBoolField(num protowire.Number, v bool) {
	if !v {
		return
	}
	w.b = appendTagFast(w.b, num, protowire.VarintType)
	w.b = append(w.b, 1)
}

func (w *wireBuf) appendBytesField(num protowire.Number, v []byte) {
	if len(v) == 0 {
		return
	}
	w.b = appendTagFast(w.b, num, protowire.BytesType)
	w.b = appendVarintFast(w.b, uint64(len(v)))
	w.b = append(w.b, v...)
}

func (w *wireBuf) appendFixed32(num protowire.Number, p *[32]byte) {
	w.b = appendTagFast(w.b, num, protowire.BytesType)
	w.b = append(w.b, 32)
	w.b = append(w.b, p[:]...)
}

func (w *wireBuf) appendFixed64(num protowire.Number, p *[64]byte) {
	w.b = appendTagFast(w.b, num, protowire.BytesType)
	w.b = append(w.b, 64)
	w.b = append(w.b, p[:]...)
}

func (w *wireBuf) appendStringField(num protowire.Number, v string) {
	if len(v) == 0 {
		return
	}
	w.appendStringFieldAlways(num, v)
}

func (w *wireBuf) appendStringFieldAlways(num protowire.Number, v string) {
	w.b = appendTagFast(w.b, num, protowire.BytesType)
	w.b = appendVarintFast(w.b, uint64(len(v)))
	w.b = append(w.b, v...)
}

func (w *wireBuf) appendBase58_32Field(num protowire.Number, raw *[32]byte) {
	var buf [44]byte
	n := encodeBase58_32(&buf, raw)
	w.b = appendTagFast(w.b, num, protowire.BytesType)
	w.b = append(w.b, byte(n))
	w.b = append(w.b, buf[:n]...)
}

func (w *wireBuf) appendPackedUint64(num protowire.Number, vals []uint64) {
	if len(vals) == 0 {
		return
	}
	bodyLen := 0
	for _, v := range vals {
		bodyLen += 1 + (bits.Len64(v|1)-1)/7
	}
	w.grow(5 + sizeVarintFast(uint64(bodyLen)) + bodyLen)
	w.b = appendTagFast(w.b, num, protowire.BytesType)
	w.b = appendVarintFast(w.b, uint64(bodyLen))
	base := len(w.b)
	dst := w.b[:base+bodyLen]
	off := base
	for _, v := range vals {
		for v >= 0x80 {
			dst[off] = byte(v&0x7f) | 0x80
			v >>= 7
			off++
		}
		dst[off] = byte(v)
		off++
	}
	w.b = dst
}

// wireAccountParts holds the wire-encoded field 2 (SubscribeUpdate.account).
// For small accounts (len(Data) <= 1024), data and suffix are nil and prefix
// holds the full contiguous field. For large accounts, data aliases the
// immutable COW account payload with zero copying.
type wireAccountParts struct {
	prefix    []byte
	data      []byte
	suffix    []byte
	prefixBuf mem.Buffer
	dataBuf   mem.Buffer
	suffixBuf mem.Buffer
}

func (p *wireAccountParts) initBuffers() {
	if len(p.prefix) > 0 {
		p.prefixBuf = mem.SliceBuffer(p.prefix)
	}
	if len(p.data) > 0 {
		p.dataBuf = mem.SliceBuffer(p.data)
	}
	if len(p.suffix) > 0 {
		p.suffixBuf = mem.SliceBuffer(p.suffix)
	}
}

func appendCachedSliceBuf(dst mem.BufferSlice, raw []byte, cached mem.Buffer) mem.BufferSlice {
	if len(raw) == 0 {
		return dst
	}
	if cached != nil {
		return append(dst, cached)
	}
	return append(dst, mem.SliceBuffer(raw))
}

func (p wireAccountParts) appendBuffers(dst mem.BufferSlice) mem.BufferSlice {
	dst = appendCachedSliceBuf(dst, p.prefix, p.prefixBuf)
	dst = appendCachedSliceBuf(dst, p.data, p.dataBuf)
	return appendCachedSliceBuf(dst, p.suffix, p.suffixBuf)
}

var (
	usdcMintPubkey          = solana.MustPublicKeyFromBase58("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v")
	usdtMintPubkey          = solana.MustPublicKeyFromBase58("Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB")
	wsolMintField2Wire      = buildStringFieldWire(2, solana.WrappedSol.String())
	usdcMintField2Wire      = buildStringFieldWire(2, usdcMintPubkey.String())
	usdtMintField2Wire      = buildStringFieldWire(2, usdtMintPubkey.String())
	tokenProgField5Wire     = buildStringFieldWire(5, solana.TokenProgramID.String())
	token2022ProgField5Wire = buildStringFieldWire(5, solana.Token2022ProgramID.String())

	// serverPingWire is the pre-encoded SubscribeUpdate.ping (field 6, empty message).
	serverPingWire = []byte{byte(6<<3 | protowire.BytesType), 0}

	pow10Float64 = [23]float64{
		1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7,
		1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
		1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
	}
)

func buildStringFieldWire(fieldNum protowire.Number, s string) []byte {
	b := make([]byte, 0, 2+len(s))
	b = appendTagFast(b, fieldNum, protowire.BytesType)
	b = append(b, byte(len(s)))
	return append(b, s...)
}

func appendUiAmountStringFromDigits(dst, digits []byte, amount uint64, decimals uint8) []byte {
	if amount == 0 {
		return append(dst, '0')
	}
	if decimals == 0 {
		return append(dst, digits...)
	}
	d := int(decimals)
	if d >= len(digits) {
		end := len(digits)
		for end > 0 && digits[end-1] == '0' {
			end--
		}
		if end == 0 {
			return append(dst, '0')
		}
		zeros := d - len(digits)
		dst = append(dst, '0', '.')
		for i := 0; i < zeros; i++ {
			dst = append(dst, '0')
		}
		return append(dst, digits[:end]...)
	}
	split := len(digits) - d
	end := len(digits)
	for end > split && digits[end-1] == '0' {
		end--
	}
	if end == split {
		return append(dst, digits[:split]...)
	}
	dst = append(dst, digits[:split]...)
	dst = append(dst, '.')
	return append(dst, digits[split:end]...)
}

// encodeFilterPrefixWire encodes SubscribeUpdate.filters (field 1, repeated string).
func encodeFilterPrefixWire(filters []string) []byte {
	if len(filters) == 0 {
		return nil
	}
	est := 0
	for _, f := range filters {
		est += 2 + len(f)
	}
	w := wireBuf{b: make([]byte, 0, est)}
	for _, f := range filters {
		w.appendStringFieldAlways(1, f)
	}
	return w.b
}

// encodeCreatedAtSuffixWireInto encodes SubscribeUpdate.created_at (field 11)
// into a caller-provided [26]byte buffer with zero heap allocations.
func encodeCreatedAtSuffixWireInto(dst *[26]byte, t time.Time) []byte {
	sec := t.Unix()
	nanos := int32(t.Nanosecond())
	var bodyBuf [24]byte
	body := bodyBuf[:0]
	if sec != 0 {
		body = append(body, byte(1<<3|protowire.VarintType))
		body = appendVarintFast(body, uint64(sec))
	}
	if nanos != 0 {
		body = append(body, byte(2<<3|protowire.VarintType))
		body = appendVarintFast(body, uint64(int64(nanos)))
	}
	dst[0] = byte(11<<3 | protowire.BytesType)
	dst[1] = byte(len(body))
	copy(dst[2:], body)
	return dst[:2+len(body)]
}

func encodeCreatedAtSuffixWire(t time.Time) []byte {
	var buf [26]byte
	raw := encodeCreatedAtSuffixWireInto(&buf, t)
	out := make([]byte, len(raw))
	copy(out, raw)
	return out
}

func accountInfoWireSize(ev *feed.AccountEvent) (infoLen int, hasSig bool) {
	hasSig = ev.TxIndex >= 0 && ev.Signature != (solana.Signature{})
	infoLen = 34 + 34 // pubkey(1) + owner(3)
	if ev.Lamports != 0 {
		infoLen += 1 + sizeVarintFast(ev.Lamports)
	}
	if ev.Executable {
		infoLen += 2
	}
	if ev.RentEpoch != 0 {
		infoLen += 1 + sizeVarintFast(ev.RentEpoch)
	}
	if len(ev.Data) > 0 {
		infoLen += 1 + sizeVarintFast(uint64(len(ev.Data))) + len(ev.Data)
	}
	if ev.WriteVersion != 0 {
		infoLen += 1 + sizeVarintFast(ev.WriteVersion)
	}
	if hasSig {
		infoLen += 66
	}
	return infoLen, hasSig
}

func appendAccountInfoWire(w *wireBuf, fieldNum protowire.Number, ev *feed.AccountEvent) {
	infoLen, hasSig := accountInfoWireSize(ev)
	w.b = appendTagFast(w.b, fieldNum, protowire.BytesType)
	w.b = appendVarintFast(w.b, uint64(infoLen))
	w.appendFixed32(1, (*[32]byte)(&ev.Pubkey))
	w.appendVarintField(2, ev.Lamports)
	w.appendFixed32(3, (*[32]byte)(&ev.Owner))
	w.appendBoolField(4, ev.Executable)
	w.appendVarintField(5, ev.RentEpoch)
	w.appendBytesField(6, ev.Data)
	w.appendVarintField(7, ev.WriteVersion)
	if hasSig {
		w.appendFixed64(8, (*[64]byte)(&ev.Signature))
	}
}

func appendSmallAccountFieldWire(w *wireBuf, slot uint64, ev *feed.AccountEvent) {
	infoLen, _ := accountInfoWireSize(ev)
	outerLen := 1 + sizeVarintFast(uint64(infoLen)) + infoLen
	if slot != 0 {
		outerLen += 1 + sizeVarintFast(slot)
	}
	w.b = append(w.b, byte(2<<3|protowire.BytesType))
	w.b = appendVarintFast(w.b, uint64(outerLen))
	appendAccountInfoWire(w, 1, ev)
	w.appendVarintField(2, slot)
}

// encodeAccountFieldWire encodes SubscribeUpdate.account (field 2).
func encodeAccountFieldWire(slot uint64, ev *feed.AccountEvent) wireAccountParts {
	if len(ev.Data) <= largeAccountZeroCopyThreshold {
		infoLen, _ := accountInfoWireSize(ev)
		w := wireBuf{b: make([]byte, 0, infoLen+32)}
		appendSmallAccountFieldWire(&w, slot, ev)
		return wireAccountParts{prefix: w.b}
	}

	// Zero-copy split for large account payloads: ev.Data is never copied.
	hasSig := ev.TxIndex >= 0 && ev.Signature != (solana.Signature{})
	var beforeBuf [128]byte
	before := wireBuf{b: beforeBuf[:0]}
	before.appendFixed32(1, (*[32]byte)(&ev.Pubkey))
	before.appendVarintField(2, ev.Lamports)
	before.appendFixed32(3, (*[32]byte)(&ev.Owner))
	before.appendBoolField(4, ev.Executable)
	before.appendVarintField(5, ev.RentEpoch)
	before.b = append(before.b, byte(6<<3|protowire.BytesType))
	before.b = appendVarintFast(before.b, uint64(len(ev.Data)))

	var afterInfoBuf [96]byte
	afterInfo := wireBuf{b: afterInfoBuf[:0]}
	afterInfo.appendVarintField(7, ev.WriteVersion)
	if hasSig {
		afterInfo.appendFixed64(8, (*[64]byte)(&ev.Signature))
	}
	var afterOuterBuf [16]byte
	afterOuter := wireBuf{b: afterOuterBuf[:0]}
	afterOuter.appendVarintField(2, slot)

	infoLen := len(before.b) + len(ev.Data) + len(afterInfo.b)
	outerLen := 1 + sizeVarintFast(uint64(infoLen)) + infoLen + len(afterOuter.b)

	prefix := make([]byte, 0, 16+len(before.b))
	prefix = append(prefix, byte(2<<3|protowire.BytesType))
	prefix = appendVarintFast(prefix, uint64(outerLen))
	prefix = append(prefix, byte(1<<3|protowire.BytesType))
	prefix = appendVarintFast(prefix, uint64(infoLen))
	prefix = append(prefix, before.b...)

	var suffix []byte
	if sufLen := len(afterInfo.b) + len(afterOuter.b); sufLen > 0 {
		suffix = make([]byte, 0, sufLen)
		suffix = append(suffix, afterInfo.b...)
		suffix = append(suffix, afterOuter.b...)
	}
	return wireAccountParts{prefix: prefix, data: ev.Data, suffix: suffix}
}

func estimateTxWireSize(ev *feed.TxEvent) int {
	est := 128 + (len(ev.PreBalances)+len(ev.PostBalances))*8 +
		(len(ev.Loaded.Writable)+len(ev.Loaded.Readonly))*34 + len(ev.Err)
	if ev.Tx != nil {
		est += len(ev.Tx.Signatures)*66 + len(ev.Tx.Message.AccountKeys)*34
		for i := range ev.Tx.Message.Instructions {
			ix := &ev.Tx.Message.Instructions[i]
			est += 8 + len(ix.Accounts) + len(ix.Data)
		}
	}
	if ev.HasFullMetadata {
		for _, m := range ev.LogMessages {
			est += 2 + len(m)
		}
		est += (len(ev.PreTokenBalances) + len(ev.PostTokenBalances)) * 172
		for i := range ev.InnerInstructions {
			est += 6 + len(ev.InnerInstructions[i].Instructions)*40
		}
		if ev.ReturnData != nil {
			est += 38 + len(ev.ReturnData.Data)
		}
	}
	return est
}

// encodeTxFieldWire encodes SubscribeUpdate.transaction (field 4).
func encodeTxFieldWire(slot uint64, ev *feed.TxEvent) []byte {
	w := wireBuf{b: make([]byte, 0, estimateTxWireSize(ev))}
	outer := w.beginMsg2(4)
	appendTxInfoWire(&w, 1, ev)
	w.appendVarintField(2, slot)
	w.endMsg2(outer)
	return w.b
}

func appendTxInfoWire(w *wireBuf, fieldNum protowire.Number, ev *feed.TxEvent) {
	info := w.beginMsg2(fieldNum)
	w.appendFixed64(1, (*[64]byte)(&ev.Signature))
	w.appendBoolField(2, ev.IsVote)
	if ev.Tx != nil {
		txPos := w.beginMsg2(3)
		for i := range ev.Tx.Signatures {
			w.appendFixed64(1, (*[64]byte)(&ev.Tx.Signatures[i]))
		}
		appendMessageWire(w, 2, &ev.Tx.Message)
		w.endMsg2(txPos)
	}
	appendTxMetaWire(w, 4, ev)
	w.appendVarintField(5, uint64(ev.Index))
	w.endMsg2(info)
}

func appendPubkeyListWire(w *wireBuf, fieldNum protowire.Number, keys []solana.PublicKey) {
	if len(keys) == 0 {
		return
	}
	const recLen = 34
	need := len(keys) * recLen
	w.grow(need)
	base := len(w.b)
	dst := w.b[:base+need]
	off := base
	tag := byte(uint64(fieldNum)<<3 | uint64(protowire.BytesType))
	for i := range keys {
		dst[off] = tag
		dst[off+1] = 32
		copy(dst[off+2:off+34], keys[i][:])
		off += recLen
	}
	w.b = dst
}

func appendMessageWire(w *wireBuf, fieldNum protowire.Number, m *solana.Message) {
	msgPos := w.beginMsg2(fieldNum)

	hdrPos := w.beginMsg(1)
	w.appendVarintField(1, uint64(m.Header.NumRequiredSignatures))
	w.appendVarintField(2, uint64(m.Header.NumReadonlySignedAccounts))
	w.appendVarintField(3, uint64(m.Header.NumReadonlyUnsignedAccounts))
	w.endMsg(hdrPos)

	staticCount := len(m.AccountKeys)
	if m.IsResolved() {
		if nLookups := m.NumLookups(); nLookups <= staticCount {
			staticCount -= nLookups
		}
	}
	appendPubkeyListWire(w, 2, m.AccountKeys[:staticCount])
	w.appendFixed32(3, (*[32]byte)(&m.RecentBlockhash))

	for i := range m.Instructions {
		ix := &m.Instructions[i]
		ixPos := w.beginMsg(4)
		w.appendVarintField(1, uint64(ix.ProgramIDIndex))
		if nAccts := len(ix.Accounts); nAccts > 0 {
			w.b = append(w.b, byte(2<<3|protowire.BytesType))
			w.b = appendVarintFast(w.b, uint64(nAccts))
			w.grow(nAccts)
			base := len(w.b)
			w.b = w.b[:base+nAccts]
			dst := w.b[base:]
			for j, idx := range ix.Accounts {
				dst[j] = byte(idx)
			}
		}
		w.appendBytesField(3, ix.Data)
		w.endMsg(ixPos)
	}

	w.appendBoolField(5, m.GetVersion() != solana.MessageVersionLegacy)

	for i := range m.AddressTableLookups {
		l := &m.AddressTableLookups[i]
		lPos := w.beginMsg(6)
		w.appendFixed32(1, (*[32]byte)(&l.AccountKey))
		w.appendBytesField(2, l.WritableIndexes)
		w.appendBytesField(3, l.ReadonlyIndexes)
		w.endMsg(lPos)
	}
	w.endMsg2(msgPos)
}

func appendTxMetaWire(w *wireBuf, fieldNum protowire.Number, ev *feed.TxEvent) {
	metaPos := w.beginMsg2(fieldNum)

	if len(ev.Err) > 0 {
		errPos := w.beginMsg(1)
		w.appendBytesField(1, ev.Err)
		w.endMsg(errPos)
	}
	w.appendVarintField(2, ev.Fee)
	w.appendPackedUint64(3, ev.PreBalances)
	w.appendPackedUint64(4, ev.PostBalances)

	if ev.HasFullMetadata {
		for i := range ev.InnerInstructions {
			grp := &ev.InnerInstructions[i]
			gPos := w.beginMsg2(5)
			w.appendVarintField(1, uint64(grp.Index))
			for j := range grp.Instructions {
				ix := &grp.Instructions[j]
				ixPos := w.beginMsg(2)
				w.appendVarintField(1, uint64(ix.ProgramIDIndex))
				w.appendBytesField(2, ix.Accounts)
				w.appendBytesField(3, ix.Data)
				if ix.StackHeight != 0 {
					w.appendVarintFieldAlways(4, uint64(ix.StackHeight))
				}
				w.endMsg(ixPos)
			}
			w.endMsg2(gPos)
		}
		if len(ev.LogMessages) > 0 {
			totalLogBytes := 0
			for _, msg := range ev.LogMessages {
				totalLogBytes += 1 + sizeVarintFast(uint64(len(msg))) + len(msg)
			}
			w.grow(totalLogBytes)
			for _, msg := range ev.LogMessages {
				w.b = append(w.b, byte(6<<3|protowire.BytesType))
				w.b = appendVarintFast(w.b, uint64(len(msg)))
				w.b = append(w.b, msg...)
			}
		}
		for i := range ev.PreTokenBalances {
			appendTokenBalanceWire(w, 7, &ev.PreTokenBalances[i])
		}
		for i := range ev.PostTokenBalances {
			appendTokenBalanceWire(w, 8, &ev.PostTokenBalances[i])
		}
	} else {
		w.appendBoolField(10, true)
		w.appendBoolField(11, true)
	}

	appendPubkeyListWire(w, 12, ev.Loaded.Writable)
	appendPubkeyListWire(w, 13, ev.Loaded.Readonly)

	if ev.HasFullMetadata && ev.ReturnData != nil {
		rdPos := w.beginMsg(14)
		w.appendFixed32(1, (*[32]byte)(&ev.ReturnData.ProgramID))
		w.appendBytesField(2, ev.ReturnData.Data)
		w.endMsg(rdPos)
	} else {
		w.appendBoolField(15, true)
	}

	w.appendVarintFieldAlways(16, ev.ComputeUnits)
	if ev.HasCostUnits {
		w.appendVarintFieldAlways(17, ev.CostUnits)
	}
	w.endMsg2(metaPos)
}

func appendTokenBalanceWire(w *wireBuf, fieldNum protowire.Number, b *feed.TokenBalance) {
	tbPos := w.beginMsg2(fieldNum)
	w.appendVarintField(1, uint64(b.AccountIndex))
	switch b.Mint {
	case solana.WrappedSol:
		w.b = append(w.b, wsolMintField2Wire...)
	case usdcMintPubkey:
		w.b = append(w.b, usdcMintField2Wire...)
	case usdtMintPubkey:
		w.b = append(w.b, usdtMintField2Wire...)
	default:
		w.appendBase58_32Field(2, (*[32]byte)(&b.Mint))
	}

	uiPos := w.beginMsg(3)
	if b.Amount == 0 {
		w.appendVarintField(2, uint64(b.Decimals))
		w.b = append(w.b, byte(3<<3|protowire.BytesType), 1, '0', byte(4<<3|protowire.BytesType), 1, '0')
	} else {
		var amtBuf [24]byte
		amtBytes := strconv.AppendUint(amtBuf[:0], b.Amount, 10)
		var uiStrBuf [320]byte
		uiStrBytes := appendUiAmountStringFromDigits(uiStrBuf[:0], amtBytes, b.Amount, b.Decimals)
		var uiFloat float64
		if b.Amount < (uint64(1)<<53) && b.Decimals <= 22 {
			uiFloat = float64(b.Amount) / pow10Float64[b.Decimals]
		} else if f, err := strconv.ParseFloat(string(uiStrBytes), 64); err == nil {
			uiFloat = f
		}
		if uiFloat != 0 {
			w.b = append(w.b, byte(1<<3|protowire.Fixed64Type))
			w.b = protowire.AppendFixed64(w.b, math.Float64bits(uiFloat))
		}
		w.appendVarintField(2, uint64(b.Decimals))
		w.appendBytesField(3, amtBytes)
		w.appendBytesField(4, uiStrBytes)
	}
	w.endMsg(uiPos)

	// solana.PublicKey{} is SystemProgramID ("1111..."), a valid owner for
	// burned/locked SPL token accounts — never omit it.
	w.appendBase58_32Field(4, (*[32]byte)(&b.Owner))
	switch b.ProgramID {
	case solana.TokenProgramID:
		w.b = append(w.b, tokenProgField5Wire...)
	case solana.Token2022ProgramID:
		w.b = append(w.b, token2022ProgField5Wire...)
	default:
		w.appendBase58_32Field(5, (*[32]byte)(&b.ProgramID))
	}
	w.endMsg2(tbPos)
}

// encodeTxStatusFieldWire encodes SubscribeUpdate.transaction_status (field 10).
func encodeTxStatusFieldWire(ev *feed.TxEvent) []byte {
	w := wireBuf{b: make([]byte, 0, 104+len(ev.Err))}
	pos := w.beginMsg(10)
	w.appendVarintField(1, ev.Bank.Slot)
	w.appendFixed64(2, (*[64]byte)(&ev.Signature))
	w.appendBoolField(3, ev.IsVote)
	w.appendVarintField(4, uint64(ev.Index))
	if len(ev.Err) > 0 {
		errPos := w.beginMsg(5)
		w.appendBytesField(1, ev.Err)
		w.endMsg(errPos)
	}
	w.endMsg(pos)
	return w.b
}

func appendEntryWire(w *wireBuf, fieldNum protowire.Number, ev *feed.EntryEvent) {
	pos := w.beginMsg(fieldNum)
	w.appendVarintField(1, ev.Bank.Slot)
	w.appendVarintField(2, ev.Index)
	w.appendVarintField(3, ev.NumHashes)
	w.appendFixed32(4, (*[32]byte)(&ev.Hash))
	w.appendVarintField(5, ev.ExecutedTransactionCount)
	w.appendVarintField(6, ev.StartingTransactionIndex)
	w.endMsg(pos)
}

// encodeEntryFieldWire encodes SubscribeUpdate.entry (field 8).
func encodeEntryFieldWire(ev *feed.EntryEvent) []byte {
	w := wireBuf{b: make([]byte, 0, 88)}
	appendEntryWire(&w, 8, ev)
	return w.b
}

func appendBlockRewardsWire(w *wireBuf, fieldNum protowire.Number, m *feed.BlockMeta) {
	rewPos := w.beginMsg(fieldNum)
	for i := range m.Rewards {
		r := &m.Rewards[i]
		rPos := w.beginMsg(1)
		w.appendBase58_32Field(1, (*[32]byte)(&r.Pubkey))
		if r.Lamports != 0 {
			w.appendVarintFieldAlways(2, uint64(r.Lamports))
		}
		w.appendVarintField(3, r.PostBalance)
		if rt := encodeRewardType(r.RewardType); rt != 0 {
			w.appendVarintFieldAlways(4, uint64(int64(rt)))
		}
		w.appendStringField(5, r.Commission)
		w.endMsg(rPos)
	}
	if m.NumRewardPartitions != nil {
		npPos := w.beginMsg(2)
		w.appendVarintField(1, *m.NumRewardPartitions)
		w.endMsg(npPos)
	}
	w.endMsg(rewPos)
}

func appendBlockHeaderFields(w *wireBuf, m *feed.BlockMeta) {
	w.appendVarintField(1, m.Bank.Slot)
	w.appendBase58_32Field(2, (*[32]byte)(&m.Blockhash))
	appendBlockRewardsWire(w, 3, m)
	if m.BlockTime != 0 {
		btPos := w.beginMsg(4)
		w.appendVarintFieldAlways(1, uint64(m.BlockTime))
		w.endMsg(btPos)
	}
	if m.BlockHeight != 0 {
		bhPos := w.beginMsg(5)
		w.appendVarintField(1, m.BlockHeight)
		w.endMsg(bhPos)
	}
}

// encodeBlockMetaFieldWire encodes SubscribeUpdate.block_meta (field 7).
func encodeBlockMetaFieldWire(m *feed.BlockMeta) []byte {
	w := wireBuf{b: make([]byte, 0, 256+len(m.Rewards)*80)}
	pos := w.beginMsg(7)
	appendBlockHeaderFields(&w, m)
	w.appendVarintField(6, m.Parent)
	w.appendBase58_32Field(7, (*[32]byte)(&m.ParentBlockhash))
	w.appendVarintField(8, m.TxCount)
	w.appendVarintField(9, m.EntriesCount)
	w.endMsg(pos)
	return w.b
}

// encodeBlockFieldWire encodes SubscribeUpdate.block (field 5, SubscribeUpdateBlock).
func encodeBlockFieldWire(bu *feed.BlockUpdate) []byte {
	if bu == nil || bu.Meta == nil {
		return nil
	}
	m := bu.Meta
	est := 512 + len(m.Rewards)*80 + len(bu.Txs)*512 + len(bu.Accounts)*160 + len(bu.Entries)*88
	w := wireBuf{b: make([]byte, 0, est)}
	use3 := est >= 0x4000
	var pos int
	if use3 {
		pos = w.beginMsg3(5)
	} else {
		pos = w.beginMsg2(5)
	}
	appendBlockHeaderFields(&w, m)
	for i := range bu.Txs {
		appendTxInfoWire(&w, 6, &bu.Txs[i])
	}
	w.appendVarintField(7, m.Parent)
	w.appendBase58_32Field(8, (*[32]byte)(&m.ParentBlockhash))
	w.appendVarintField(9, bu.ExecutedTxCount)
	w.appendVarintField(10, bu.UpdatedAccountCount)
	for i := range bu.Accounts {
		appendAccountInfoWire(&w, 11, &bu.Accounts[i])
	}
	w.appendVarintField(12, bu.EntriesCount)
	for i := range bu.Entries {
		appendEntryWire(&w, 13, &bu.Entries[i])
	}
	if use3 {
		w.endMsg3(pos)
	} else {
		w.endMsg2(pos)
	}
	return w.b
}

// encodeSlotFieldWire encodes SubscribeUpdate.slot (field 3).
func encodeSlotFieldWire(ev feed.SlotEvent, status geyserpb.SlotStatus) []byte {
	w := wireBuf{b: make([]byte, 0, 48+len(ev.DeadReason))}
	pos := w.beginMsg(3)
	w.appendVarintField(1, ev.Bank.Slot)
	if status != geyserpb.SlotStatus_SLOT_FIRST_SHRED_RECEIVED {
		w.appendVarintFieldAlways(2, ev.Parent)
	}
	if status != 0 {
		w.appendVarintFieldAlways(3, uint64(int64(status)))
	}
	if status == geyserpb.SlotStatus_SLOT_DEAD && ev.DeadReason != "" {
		w.appendStringFieldAlways(4, ev.DeadReason)
	}
	w.endMsg(pos)
	return w.b
}

// encodePongFieldWire encodes SubscribeUpdate.pong (field 9).
func encodePongFieldWire(id int32) []byte {
	w := wireBuf{b: make([]byte, 0, 16)}
	pos := w.beginMsg(9)
	if id != 0 {
		w.appendVarintFieldAlways(1, uint64(int64(id)))
	}
	w.endMsg(pos)
	return w.b
}

// preparedGroup caches pre-framed & pre-compressed *grpc.PreparedMsg objects
// for one (compressor, filterPrefix) combination so N concurrent subscribers
// sharing identical filter names & compression encode+compress once instead of N times.
type preparedGroup struct {
	compName    string
	filterRaw   []byte
	filterWire  mem.Buffer
	txDense     []atomic.Pointer[grpc.PreparedMsg]
	acctBaseWV  uint64
	acctDense   []atomic.Pointer[grpc.PreparedMsg]
	blockMetaPM atomic.Pointer[grpc.PreparedMsg]
	blockUpdPMs [8]atomic.Pointer[grpc.PreparedMsg]

	mu       sync.RWMutex
	txs      map[uint32]*grpc.PreparedMsg
	accounts map[uint64]*grpc.PreparedMsg
}

func encodePreparedBuffers(stream grpc.ServerStream, bufs mem.BufferSlice) (*grpc.PreparedMsg, error) {
	pm := &grpc.PreparedMsg{}
	if err := pm.Encode(stream, &rawProtoFrame{bufs: bufs}); err != nil {
		return nil, err
	}
	return pm, nil
}

func getOrBuildPreparedSlot[K comparable](
	dense []atomic.Pointer[grpc.PreparedMsg],
	denseIdx int,
	mu *sync.RWMutex,
	m *map[K]*grpc.PreparedMsg,
	key K,
	build func() (*grpc.PreparedMsg, error),
) (*grpc.PreparedMsg, bool, error) {
	if denseIdx >= 0 && denseIdx < len(dense) {
		if pm := dense[denseIdx].Load(); pm != nil {
			return pm, true, nil
		}
		pm, err := build()
		if err != nil {
			return nil, false, err
		}
		if dense[denseIdx].CompareAndSwap(nil, pm) {
			return pm, false, nil
		}
		return dense[denseIdx].Load(), true, nil
	}
	mu.RLock()
	if pm, ok := (*m)[key]; ok {
		mu.RUnlock()
		return pm, true, nil
	}
	mu.RUnlock()
	pm, err := build()
	if err != nil {
		return nil, false, err
	}
	mu.Lock()
	if *m == nil {
		*m = make(map[K]*grpc.PreparedMsg, 64)
	}
	if existing, ok := (*m)[key]; ok {
		mu.Unlock()
		return existing, true, nil
	}
	(*m)[key] = pm
	mu.Unlock()
	return pm, false, nil
}

func (g *preparedGroup) getOrBuildTx(stream grpc.ServerStream, slot uint64, ev *feed.TxEvent, entry *bankWireEntry) (*grpc.PreparedMsg, bool, error) {
	return getOrBuildPreparedSlot(g.txDense, int(ev.Index), &g.mu, &g.txs, ev.Index, func() (*grpc.PreparedMsg, error) {
		cb, _ := entry.transactionBuf(slot, ev)
		return encodePreparedBuffers(stream, mem.BufferSlice{g.filterWire, cb.buf, entry.tsWire})
	})
}

func (g *preparedGroup) getOrBuildSmallAccount(stream grpc.ServerStream, slot uint64, ev *feed.AccountEvent, entry *bankWireEntry) (*grpc.PreparedMsg, bool, error) {
	if ev.WriteVersion == 0 || len(ev.Data) > largeAccountZeroCopyThreshold {
		return nil, false, nil
	}
	denseIdx := -1
	if len(g.acctDense) > 0 && ev.WriteVersion >= g.acctBaseWV {
		if idx := ev.WriteVersion - g.acctBaseWV; idx < uint64(len(g.acctDense)) {
			denseIdx = int(idx)
		}
	}
	return getOrBuildPreparedSlot(g.acctDense, denseIdx, &g.mu, &g.accounts, ev.WriteVersion, func() (*grpc.PreparedMsg, error) {
		parts, _ := entry.account(slot, ev, true)
		return encodePreparedBuffers(stream, mem.BufferSlice{g.filterWire, parts.prefixBuf, entry.tsWire})
	})
}

func (g *preparedGroup) getOrBuildAtomic(slot *atomic.Pointer[grpc.PreparedMsg], stream grpc.ServerStream, body []byte, entry *bankWireEntry) (*grpc.PreparedMsg, bool, error) {
	if pm := slot.Load(); pm != nil {
		return pm, true, nil
	}
	if len(body) == 0 {
		return nil, false, nil
	}
	pm, err := encodePreparedBuffers(stream, mem.BufferSlice{g.filterWire, mem.SliceBuffer(body), entry.tsWire})
	if err != nil {
		return nil, false, err
	}
	if slot.CompareAndSwap(nil, pm) {
		return pm, false, nil
	}
	return slot.Load(), true, nil
}

func (g *preparedGroup) getOrBuildBlockMeta(stream grpc.ServerStream, m *feed.BlockMeta, entry *bankWireEntry) (*grpc.PreparedMsg, bool, error) {
	if pm := g.blockMetaPM.Load(); pm != nil {
		return pm, true, nil
	}
	return g.getOrBuildAtomic(&g.blockMetaPM, stream, entry.blockMeta(m), entry)
}

func (g *preparedGroup) getOrBuildBlockUpdate(stream grpc.ServerStream, bu *feed.BlockUpdate, entry *bankWireEntry) (*grpc.PreparedMsg, bool, error) {
	if bu == nil || bu.CacheKey < 1 || bu.CacheKey > uint8(len(g.blockUpdPMs)) {
		return nil, false, nil
	}
	slot := &g.blockUpdPMs[bu.CacheKey-1]
	if pm := slot.Load(); pm != nil {
		return pm, true, nil
	}
	blkWire, _ := entry.blockUpdate(bu)
	return g.getOrBuildAtomic(slot, stream, blkWire, entry)
}

type cachedRawBuf struct {
	raw []byte
	buf mem.Buffer
}

type acctDenseTable struct {
	baseWV uint64
	slots  []atomic.Pointer[wireAccountParts]
}

// bankWireEntry caches pointer-free encoded wire fields per bank for zero-copy
// fanout across N concurrent subscribers via lock-free atomic dense slices
// (with mutex-backed map fallback for non-contiguous indices).
type bankWireEntry struct {
	bank      feed.BankID
	createdAt time.Time
	tsRaw     []byte
	tsWire    mem.Buffer

	txDensePtr   atomic.Pointer[[]atomic.Pointer[cachedRawBuf]]
	txStDensePtr atomic.Pointer[[]atomic.Pointer[cachedRawBuf]]
	acctDensePtr atomic.Pointer[acctDenseTable]
	blockWires   [8]atomic.Pointer[[]byte]

	prepMu    sync.Mutex
	prepCount atomic.Int32
	prepSlots [maxPreparedVariants]atomic.Pointer[preparedGroup]

	mu       sync.RWMutex
	meta     []byte
	entries  [][]byte
	accounts map[uint64]wireAccountParts
	txs      map[uint32]cachedRawBuf
	txStatus map[uint32]cachedRawBuf
}

func (e *bankWireEntry) ensureDenseCapacity(txMaxIdx int, acctBaseWV uint64, acctSpan int) {
	if txMaxIdx > 0 && txMaxIdx <= maxDenseTxCacheSlots && e.txDensePtr.Load() == nil {
		s := make([]atomic.Pointer[cachedRawBuf], txMaxIdx)
		e.txDensePtr.CompareAndSwap(nil, &s)
	}
	if acctBaseWV > 0 && acctSpan > 0 && acctSpan <= maxDenseAcctCacheSlots && e.acctDensePtr.Load() == nil {
		t := &acctDenseTable{
			baseWV: acctBaseWV,
			slots:  make([]atomic.Pointer[wireAccountParts], acctSpan),
		}
		e.acctDensePtr.CompareAndSwap(nil, t)
	}
}

func (e *bankWireEntry) preparedFresh() bool {
	return time.Since(e.createdAt) < preparedFreshTTL
}

func (e *bankWireEntry) pruneExpiredPrepared() {
	if e.preparedFresh() || e.prepCount.Load() == 0 {
		return
	}
	e.prepMu.Lock()
	n := int(e.prepCount.Load())
	for i := 0; i < n; i++ {
		e.prepSlots[i].Store(nil)
	}
	e.prepCount.Store(0)
	e.prepMu.Unlock()
}

func (e *bankWireEntry) preparedGroup(compName string, filterPrefix []byte) *preparedGroup {
	if !e.preparedFresh() {
		e.pruneExpiredPrepared()
		return nil
	}
	n := int(e.prepCount.Load())
	for i := 0; i < n; i++ {
		if g := e.prepSlots[i].Load(); g != nil && g.compName == compName && bytes.Equal(g.filterRaw, filterPrefix) {
			return g
		}
	}
	e.prepMu.Lock()
	defer e.prepMu.Unlock()
	n = int(e.prepCount.Load())
	for i := 0; i < n; i++ {
		if g := e.prepSlots[i].Load(); g != nil && g.compName == compName && bytes.Equal(g.filterRaw, filterPrefix) {
			return g
		}
	}
	if n >= maxPreparedVariants {
		return nil
	}
	filterCopy := append([]byte(nil), filterPrefix...)
	g := &preparedGroup{
		compName:   compName,
		filterRaw:  filterCopy,
		filterWire: mem.SliceBuffer(filterCopy),
	}
	if td := e.txDensePtr.Load(); td != nil {
		g.txDense = make([]atomic.Pointer[grpc.PreparedMsg], len(*td))
	}
	if ad := e.acctDensePtr.Load(); ad != nil {
		g.acctBaseWV = ad.baseWV
		g.acctDense = make([]atomic.Pointer[grpc.PreparedMsg], len(ad.slots))
	}
	e.prepSlots[n].Store(g)
	e.prepCount.Store(int32(n + 1))
	return g
}

type bankWireCache struct {
	latest atomic.Pointer[bankWireEntry]

	mu    sync.Mutex
	byID  map[feed.BankID]*list.Element
	order *list.List
}

func newBankWireCache() *bankWireCache {
	return &bankWireCache{
		byID:  make(map[feed.BankID]*list.Element, maxCachedEncodedBanks),
		order: list.New(),
	}
}

func (c *bankWireCache) getOrCreate(bank feed.BankID, txMaxIdx int, acctBaseWV uint64, acctSpan int) *bankWireEntry {
	if e := c.latest.Load(); e != nil && e.bank == bank {
		e.ensureDenseCapacity(txMaxIdx, acctBaseWV, acctSpan)
		return e
	}

	c.mu.Lock()
	if elem, ok := c.byID[bank]; ok {
		c.order.MoveToFront(elem)
		entry := elem.Value.(*bankWireEntry)
		c.latest.Store(entry)
		c.mu.Unlock()
		entry.ensureDenseCapacity(txMaxIdx, acctBaseWV, acctSpan)
		return entry
	}
	now := time.Now()
	tsRaw := encodeCreatedAtSuffixWire(now)
	entry := &bankWireEntry{
		bank:      bank,
		createdAt: now,
		tsRaw:     tsRaw,
		tsWire:    mem.SliceBuffer(tsRaw),
	}
	entry.ensureDenseCapacity(txMaxIdx, acctBaseWV, acctSpan)
	elem := c.order.PushFront(entry)
	c.byID[bank] = elem
	for c.order.Len() > maxCachedEncodedBanks {
		tail := c.order.Back()
		if tail == nil {
			break
		}
		delete(c.byID, tail.Value.(*bankWireEntry).bank)
		c.order.Remove(tail)
	}
	for el := elem.Next(); el != nil; el = el.Next() {
		el.Value.(*bankWireEntry).pruneExpiredPrepared()
	}
	c.latest.Store(entry)
	c.mu.Unlock()
	return entry
}

func getOrCacheDense[K comparable, V any](
	dense []atomic.Pointer[V],
	denseIdx int,
	mu *sync.RWMutex,
	m *map[K]V,
	key K,
	build func() V,
) (V, bool) {
	if denseIdx >= 0 && denseIdx < len(dense) {
		if p := dense[denseIdx].Load(); p != nil {
			return *p, true
		}
		val := build()
		if dense[denseIdx].CompareAndSwap(nil, &val) {
			return val, false
		}
		if p := dense[denseIdx].Load(); p != nil {
			return *p, true
		}
		return val, false
	}
	mu.RLock()
	if cached, ok := (*m)[key]; ok {
		mu.RUnlock()
		return cached, true
	}
	mu.RUnlock()

	val := build()
	mu.Lock()
	if *m == nil {
		*m = make(map[K]V, 64)
	}
	if cached, ok := (*m)[key]; ok {
		mu.Unlock()
		return cached, true
	}
	(*m)[key] = val
	mu.Unlock()
	return val, false
}

func (e *bankWireEntry) blockMeta(m *feed.BlockMeta) []byte {
	if m == nil {
		return nil
	}
	e.mu.RLock()
	if e.meta != nil {
		out := e.meta
		e.mu.RUnlock()
		return out
	}
	e.mu.RUnlock()

	encoded := encodeBlockMetaFieldWire(m)
	e.mu.Lock()
	if e.meta == nil {
		e.meta = encoded
	}
	out := e.meta
	e.mu.Unlock()
	return out
}

func (e *bankWireEntry) blockUpdate(bu *feed.BlockUpdate) ([]byte, bool) {
	if bu == nil {
		return nil, false
	}
	if bu.CacheKey >= 1 && bu.CacheKey <= uint8(len(e.blockWires)) {
		slot := &e.blockWires[bu.CacheKey-1]
		if p := slot.Load(); p != nil {
			return *p, true
		}
		encoded := encodeBlockFieldWire(bu)
		if slot.CompareAndSwap(nil, &encoded) {
			return encoded, false
		}
		return *slot.Load(), true
	}
	return encodeBlockFieldWire(bu), false
}

func (e *bankWireEntry) entryList(in []feed.EntryEvent) [][]byte {
	if len(in) == 0 {
		return nil
	}
	e.mu.RLock()
	if len(e.entries) == len(in) {
		out := e.entries
		e.mu.RUnlock()
		return out
	}
	e.mu.RUnlock()

	encoded := make([][]byte, len(in))
	for i := range in {
		encoded[i] = encodeEntryFieldWire(&in[i])
	}
	e.mu.Lock()
	if len(e.entries) != len(in) {
		e.entries = encoded
	}
	out := e.entries
	e.mu.Unlock()
	return out
}

func (e *bankWireEntry) account(slot uint64, ev *feed.AccountEvent, canShare bool) (wireAccountParts, bool) {
	if !canShare || ev.WriteVersion == 0 {
		return encodeAccountFieldWire(slot, ev), false
	}
	var dense []atomic.Pointer[wireAccountParts]
	denseIdx := -1
	if ad := e.acctDensePtr.Load(); ad != nil && ev.WriteVersion >= ad.baseWV {
		if idx := ev.WriteVersion - ad.baseWV; idx < uint64(len(ad.slots)) {
			dense = ad.slots
			denseIdx = int(idx)
		}
	}
	return getOrCacheDense(dense, denseIdx, &e.mu, &e.accounts, ev.WriteVersion, func() wireAccountParts {
		parts := encodeAccountFieldWire(slot, ev)
		parts.initBuffers()
		return parts
	})
}

func (e *bankWireEntry) transactionBuf(slot uint64, ev *feed.TxEvent) (cachedRawBuf, bool) {
	var dense []atomic.Pointer[cachedRawBuf]
	if td := e.txDensePtr.Load(); td != nil {
		dense = *td
	}
	return getOrCacheDense(dense, int(ev.Index), &e.mu, &e.txs, ev.Index, func() cachedRawBuf {
		raw := encodeTxFieldWire(slot, ev)
		return cachedRawBuf{raw: raw, buf: mem.SliceBuffer(raw)}
	})
}

func (e *bankWireEntry) transactionStatusBuf(ev *feed.TxEvent) (cachedRawBuf, bool) {
	var dense []atomic.Pointer[cachedRawBuf]
	if td := e.txDensePtr.Load(); td != nil {
		st := e.txStDensePtr.Load()
		if st == nil {
			ns := make([]atomic.Pointer[cachedRawBuf], len(*td))
			if e.txStDensePtr.CompareAndSwap(nil, &ns) {
				st = &ns
			} else {
				st = e.txStDensePtr.Load()
			}
		}
		if st != nil {
			dense = *st
		}
	}
	return getOrCacheDense(dense, int(ev.Index), &e.mu, &e.txStatus, ev.Index, func() cachedRawBuf {
		raw := encodeTxStatusFieldWire(ev)
		return cachedRawBuf{raw: raw, buf: mem.SliceBuffer(raw)}
	})
}
