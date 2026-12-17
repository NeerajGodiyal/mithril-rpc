package feed

import (
	"encoding/binary"
	"fmt"
	"math"
	"unsafe"

	"github.com/gagliardetto/solana-go"
	"github.com/klauspost/compress/s2"
)

const (
	coldAccountHeaderBytes  = 40 // magic(4) + count(4) + totalData(8) + bankSlot(8) + bankGen(8) + ownerCount(4) + metaLen(4)
	coldAccountMinMetaBytes = 67 // Pubkey(32) + OwnerIdx(2) + Lamports(8) + RentEpoch(8) + WriteVer(8) + TxIdx(4) + Flags(1) + DataLen(4)
	coldAccountChunkTarget  = 256 << 10
	coldChunkHeaderBytes    = 9 // rawLen(4) + payloadLen(4) + flags(1: 1=s2, 0=raw)
	coldMaxDecodedBytes     = 512 << 20
	coldMaxOwnerDict        = 65534 // 0xFFFF sentinel means inline 32B Owner
	coldAcctFlagExec        = 1 << 0
	coldAcctFlagHasSig      = 1 << 1
)

var (
	coldAcctMagicUniform = [4]byte{'M', 'F', 'A', '4'}
	coldAcctMagicMixed   = [4]byte{'M', 'F', 'A', '5'}
	coldTxMagicChunked   = [4]byte{'M', 'F', 'T', '2'}
)

// coldAccountScratch holds reusable buffers owned exclusively by the Hub's
// single background cold-compaction goroutine.
type coldAccountScratch struct {
	raw        []byte
	comp       []byte
	owners     []solana.PublicKey
	ownerIndex map[solana.PublicKey]uint16
}

func accountSliceApproxBytes(accts []AccountEvent) uint64 {
	var total uint64
	for i := range accts {
		total += 208 + uint64(len(accts[i].Data))
	}
	return total
}

// encode serializes accts into a pointer-free columnar blob (MFA4/MFA5):
//   - Owner dictionary deduplicates 32B owners into 2B indices with zero S2 CPU.
//   - Fixed metadata (random Pubkeys/Signatures/Lamports/WriteVersions) is stored
//     raw so S2 never wastes CPU hashing incompressible cryptographic bytes.
//   - Account Data payloads are S2-compressed in 256 KiB L2-resident chunks.
//
// Returns nil if dimensions exceed bounds.
func (sc *coldAccountScratch) encode(accts []AccountEvent) []byte {
	if len(accts) > math.MaxUint32 {
		return nil
	}
	var totalData uint64
	uniformBank := true
	var firstBank BankID
	if len(accts) > 0 {
		firstBank = accts[0].Bank
	}

	sc.owners = sc.owners[:0]
	if sc.ownerIndex == nil {
		sc.ownerIndex = make(map[solana.PublicKey]uint16, 64)
	} else {
		clear(sc.ownerIndex)
	}
	var metaBytes uint64
	bankExtra := uint64(0)
	for i := range accts {
		ev := &accts[i]
		if len(ev.Data) > math.MaxUint32 {
			return nil
		}
		totalData += uint64(len(ev.Data))
		if uniformBank && ev.Bank != firstBank {
			uniformBank = false
		}
		if _, ok := sc.ownerIndex[ev.Owner]; !ok {
			if len(sc.owners) < coldMaxOwnerDict {
				sc.ownerIndex[ev.Owner] = uint16(len(sc.owners))
				sc.owners = append(sc.owners, ev.Owner)
			} else {
				metaBytes += 32 // inline overflow owner
			}
		}
		metaBytes += coldAccountMinMetaBytes
		if ev.Signature != (solana.Signature{}) {
			metaBytes += 64
		}
	}
	if !uniformBank {
		bankExtra = uint64(len(accts)) * 16
		metaBytes += bankExtra
	}
	ownerDictBytes := uint64(len(sc.owners)) * 32
	if totalData > coldMaxDecodedBytes || metaBytes > coldMaxDecodedBytes || ownerDictBytes > coldMaxDecodedBytes ||
		metaBytes+totalData+ownerDictBytes > coldMaxDecodedBytes {
		return nil
	}

	// Pre-size output tightly: header + ownerDict + raw metadata + ~half of totalData.
	outCap := coldAccountHeaderBytes + int(ownerDictBytes) + int(metaBytes) + int(totalData/2) + 1024
	out := make([]byte, coldAccountHeaderBytes+int(ownerDictBytes)+int(metaBytes), outCap)
	if uniformBank {
		copy(out[0:4], coldAcctMagicUniform[:])
	} else {
		copy(out[0:4], coldAcctMagicMixed[:])
	}
	binary.LittleEndian.PutUint32(out[4:8], uint32(len(accts)))
	binary.LittleEndian.PutUint64(out[8:16], totalData)
	binary.LittleEndian.PutUint64(out[16:24], firstBank.Slot)
	binary.LittleEndian.PutUint64(out[24:32], firstBank.Gen)
	binary.LittleEndian.PutUint32(out[32:36], uint32(len(sc.owners)))
	binary.LittleEndian.PutUint32(out[36:40], uint32(metaBytes))

	// Write owner dictionary directly into out.
	pos := coldAccountHeaderBytes
	for i := range sc.owners {
		copy(out[pos:pos+32], sc.owners[i][:])
		pos += 32
	}

	// Write raw metadata section directly into out (zero S2 hashing on pubkeys/sigs).
	for i := range accts {
		ev := &accts[i]
		if !uniformBank {
			binary.LittleEndian.PutUint64(out[pos:pos+8], ev.Bank.Slot)
			binary.LittleEndian.PutUint64(out[pos+8:pos+16], ev.Bank.Gen)
			pos += 16
		}
		copy(out[pos:pos+32], ev.Pubkey[:])
		pos += 32
		if oidx, ok := sc.ownerIndex[ev.Owner]; ok {
			binary.LittleEndian.PutUint16(out[pos:pos+2], oidx)
			pos += 2
		} else {
			binary.LittleEndian.PutUint16(out[pos:pos+2], 0xFFFF)
			pos += 2
			copy(out[pos:pos+32], ev.Owner[:])
			pos += 32
		}
		binary.LittleEndian.PutUint64(out[pos:pos+8], ev.Lamports)
		binary.LittleEndian.PutUint64(out[pos+8:pos+16], ev.RentEpoch)
		binary.LittleEndian.PutUint64(out[pos+16:pos+24], ev.WriteVersion)
		binary.LittleEndian.PutUint32(out[pos+24:pos+28], uint32(ev.TxIndex))
		var flags uint8
		if ev.Executable {
			flags |= coldAcctFlagExec
		}
		hasSig := ev.Signature != (solana.Signature{})
		if hasSig {
			flags |= coldAcctFlagHasSig
		}
		out[pos+28] = flags
		binary.LittleEndian.PutUint32(out[pos+29:pos+33], uint32(len(ev.Data)))
		pos += 33
		if hasSig {
			copy(out[pos:pos+64], ev.Signature[:])
			pos += 64
		}
	}

	// Stream ONLY account Data payloads through 256 KiB L2-resident S2 chunks.
	if totalData > 0 {
		if cap(sc.raw) < coldAccountChunkTarget {
			sc.raw = make([]byte, 0, coldAccountChunkTarget)
		}
		raw := sc.raw[:0]

		flushDataChunk := func(chunk []byte) {
			if len(chunk) == 0 {
				return
			}
			out = appendColdS2Chunk(out, chunk, &sc.comp)
		}

		for i := range accts {
			d := accts[i].Data
			if len(d) == 0 {
				continue
			}
			// Large single account payload (>= 256 KiB): stream directly in
			// 256 KiB L2-resident slices without copying into sc.raw or blowing
			// up sc.comp past maxAcctScratchKeep.
			if len(d) >= coldAccountChunkTarget {
				if len(raw) > 0 {
					flushDataChunk(raw)
					raw = raw[:0]
				}
				for len(d) >= coldAccountChunkTarget {
					flushDataChunk(d[:coldAccountChunkTarget])
					d = d[coldAccountChunkTarget:]
				}
				if len(d) > 0 {
					raw = append(raw, d...)
				}
				continue
			}
			if len(raw)+len(d) > coldAccountChunkTarget {
				flushDataChunk(raw)
				raw = raw[:0]
			}
			raw = append(raw, d...)
		}
		if len(raw) > 0 {
			flushDataChunk(raw)
			raw = raw[:0]
		}
		sc.raw = resetColdScratch(raw, 512<<10)
		sc.comp = resetColdScratch(sc.comp, 512<<10)
	}
	return trimColdOutput(out)
}

func appendColdS2Chunk(out, chunk []byte, compBuf *[]byte) []byte {
	out = binary.LittleEndian.AppendUint32(out, uint32(len(chunk)))
	if len(chunk) >= 64 {
		maxComp := s2.MaxEncodedLen(len(chunk))
		if cap(*compBuf) < maxComp {
			*compBuf = make([]byte, maxComp)
		}
		encoded := s2.Encode((*compBuf)[:maxComp], chunk)
		if len(encoded) < len(chunk)-len(chunk)/16 {
			out = binary.LittleEndian.AppendUint32(out, uint32(len(encoded)))
			out = append(out, 1)
			return append(out, encoded...)
		}
	}
	out = binary.LittleEndian.AppendUint32(out, uint32(len(chunk)))
	out = append(out, 0)
	return append(out, chunk...)
}

func resetColdScratch(buf []byte, maxKeep int) []byte {
	if cap(buf) > maxKeep {
		return nil
	}
	return buf[:0]
}

func trimColdOutput(out []byte) []byte {
	if cap(out)-len(out) > len(out)/8 && cap(out)-len(out) > 4096 {
		tight := make([]byte, len(out))
		copy(tight, out)
		return tight
	}
	return out[:len(out):len(out)]
}

type coldChunkMeta struct {
	count   uint32
	rawLen  uint64
	payload []byte
	flags   byte
}

func parseColdChunks(blob []byte, start uint64, hasCount bool, maxCount, maxRaw uint64, label string) ([]coldChunkMeta, uint64, uint64, error) {
	hdrBytes := uint64(coldChunkHeaderBytes)
	if hasCount {
		hdrBytes = 13
	}
	blobLen := uint64(len(blob))
	var stackBuf [16]coldChunkMeta
	chunks := stackBuf[:0]
	var totalCount, totalRaw uint64
	for pos := start; pos < blobLen; {
		if blobLen-pos < hdrBytes {
			return nil, 0, 0, fmt.Errorf("feed: truncated %s chunk header", label)
		}
		var cCount uint64
		off := pos
		if hasCount {
			cCount = uint64(binary.LittleEndian.Uint32(blob[off : off+4]))
			off += 4
		}
		cRaw := uint64(binary.LittleEndian.Uint32(blob[off : off+4]))
		cPay := uint64(binary.LittleEndian.Uint32(blob[off+4 : off+8]))
		cFlags := blob[off+8]
		pos += hdrBytes
		if cPay > blobLen-pos {
			return nil, 0, 0, fmt.Errorf("feed: truncated %s chunk payload", label)
		}
		if cRaw == 0 || cRaw > maxRaw-totalRaw {
			return nil, 0, 0, fmt.Errorf("feed: %s chunk decoded size %d out of bounds", label, cRaw)
		}
		if hasCount && (cCount == 0 || cCount > maxCount-totalCount || cCount > cRaw/126) {
			return nil, 0, 0, fmt.Errorf("feed: %s chunk count %d out of bounds", label, cCount)
		}
		payload := blob[pos : pos+cPay]
		switch cFlags {
		case 0:
			if cPay != cRaw {
				return nil, 0, 0, fmt.Errorf("feed: %s raw chunk length mismatch (%d != %d)", label, cPay, cRaw)
			}
		case 1:
			decLen, err := s2.DecodedLen(payload)
			if err != nil {
				return nil, 0, 0, fmt.Errorf("feed: invalid %s s2 chunk header: %w", label, err)
			}
			if uint64(decLen) != cRaw {
				return nil, 0, 0, fmt.Errorf("feed: %s s2 chunk size mismatch (%d != %d)", label, decLen, cRaw)
			}
		default:
			return nil, 0, 0, fmt.Errorf("feed: invalid %s chunk flag %d", label, cFlags)
		}
		chunks = append(chunks, coldChunkMeta{count: uint32(cCount), rawLen: cRaw, payload: payload, flags: cFlags})
		totalCount += cCount
		totalRaw += cRaw
		pos += cPay
	}
	return chunks, totalCount, totalRaw, nil
}

// decodeColdAccounts validates header bounds against coldMaxDecodedBytes
// before allocating, streams compressed Data chunks directly into one contiguous
// pointer-free dataSlab, then linearly reconstructs AccountEvents from metadata.
func decodeColdAccounts(blob []byte) ([]AccountEvent, error) {
	if len(blob) == 0 {
		return nil, nil
	}
	if len(blob) < coldAccountHeaderBytes {
		return nil, fmt.Errorf("feed: truncated cold accounts header (%d bytes)", len(blob))
	}
	var uniformBank bool
	switch [4]byte(blob[0:4]) {
	case coldAcctMagicUniform:
		uniformBank = true
	case coldAcctMagicMixed:
		uniformBank = false
	default:
		return nil, fmt.Errorf("feed: invalid cold accounts magic %q", blob[0:4])
	}
	count := binary.LittleEndian.Uint32(blob[4:8])
	totalData := binary.LittleEndian.Uint64(blob[8:16])
	bank := BankID{
		Slot: binary.LittleEndian.Uint64(blob[16:24]),
		Gen:  binary.LittleEndian.Uint64(blob[24:32]),
	}
	ownerCount := uint64(binary.LittleEndian.Uint32(blob[32:36]))
	metaLen := uint64(binary.LittleEndian.Uint32(blob[36:40]))

	if ownerCount > coldMaxOwnerDict {
		return nil, fmt.Errorf("feed: cold accounts owner dict too large (%d)", ownerCount)
	}
	minEntry := uint64(coldAccountMinMetaBytes)
	if !uniformBank {
		minEntry += 16
	}
	if totalData > coldMaxDecodedBytes || metaLen > coldMaxDecodedBytes ||
		uint64(count) > coldMaxDecodedBytes/minEntry ||
		uint64(count)*minEntry > metaLen {
		return nil, fmt.Errorf("feed: cold accounts dimensions out of bounds (count=%d totalData=%d metaLen=%d)", count, totalData, metaLen)
	}
	ownerDictBytes := ownerCount * 32
	blobLen := uint64(len(blob))
	if ownerDictBytes > blobLen-coldAccountHeaderBytes || metaLen > blobLen-coldAccountHeaderBytes-ownerDictBytes {
		return nil, fmt.Errorf("feed: truncated cold accounts metadata section")
	}

	dictStart := uint64(coldAccountHeaderBytes)
	metaStart := dictStart + ownerDictBytes
	dataStart := metaStart + metaLen

	var owners []solana.PublicKey
	if ownerCount > 0 {
		owners = make([]solana.PublicKey, ownerCount)
		for i := uint64(0); i < ownerCount; i++ {
			off := dictStart + i*32
			copy(owners[i][:], blob[off:off+32])
		}
	}

	chunks, _, scanData, err := parseColdChunks(blob, dataStart, false, 0, totalData, "cold accounts")
	if err != nil {
		return nil, err
	}
	if scanData != totalData {
		return nil, fmt.Errorf("feed: cold accounts data incomplete (got %d/%d data bytes)", scanData, totalData)
	}

	var dataSlab []byte
	if totalData > 0 {
		dataSlab = make([]byte, totalData)
	}
	var dataPos uint64
	for _, ch := range chunks {
		dst := dataSlab[dataPos : dataPos+ch.rawLen]
		if ch.flags == 0 {
			copy(dst, ch.payload)
		} else if _, derr := s2.Decode(dst, ch.payload); derr != nil {
			return nil, fmt.Errorf("feed: decode cold accounts chunk: %w", derr)
		}
		dataPos += ch.rawLen
	}

	accts := make([]AccountEvent, count)
	pos := metaStart
	metaEnd := dataStart
	var slabOff uint64
	for i := uint32(0); i < count; i++ {
		if metaEnd-pos < minEntry {
			return nil, fmt.Errorf("feed: cold accounts entry %d truncated", i)
		}
		ev := &accts[i]
		if uniformBank {
			ev.Bank = bank
		} else {
			ev.Bank.Slot = binary.LittleEndian.Uint64(blob[pos : pos+8])
			ev.Bank.Gen = binary.LittleEndian.Uint64(blob[pos+8 : pos+16])
			pos += 16
		}
		copy(ev.Pubkey[:], blob[pos:pos+32])
		pos += 32
		oidx := binary.LittleEndian.Uint16(blob[pos : pos+2])
		pos += 2
		if oidx == 0xFFFF {
			if metaEnd-pos < 32+33 {
				return nil, fmt.Errorf("feed: cold accounts entry %d inline owner truncated", i)
			}
			copy(ev.Owner[:], blob[pos:pos+32])
			pos += 32
		} else if uint64(oidx) >= ownerCount {
			return nil, fmt.Errorf("feed: cold accounts entry %d owner index %d out of range (%d)", i, oidx, ownerCount)
		} else {
			ev.Owner = owners[oidx]
		}
		if metaEnd-pos < 33 {
			return nil, fmt.Errorf("feed: cold accounts entry %d fields truncated", i)
		}
		ev.Lamports = binary.LittleEndian.Uint64(blob[pos : pos+8])
		ev.RentEpoch = binary.LittleEndian.Uint64(blob[pos+8 : pos+16])
		ev.WriteVersion = binary.LittleEndian.Uint64(blob[pos+16 : pos+24])
		ev.TxIndex = int32(binary.LittleEndian.Uint32(blob[pos+24 : pos+28]))
		flags := blob[pos+28]
		ev.Executable = flags&coldAcctFlagExec != 0
		dlen := uint64(binary.LittleEndian.Uint32(blob[pos+29 : pos+33]))
		pos += 33
		if flags&coldAcctFlagHasSig != 0 {
			if metaEnd-pos < 64 {
				return nil, fmt.Errorf("feed: cold accounts entry %d signature truncated", i)
			}
			copy(ev.Signature[:], blob[pos:pos+64])
			pos += 64
		}
		if dlen > 0 {
			if dlen > totalData-slabOff {
				return nil, fmt.Errorf("feed: cold accounts entry %d data out of bounds", i)
			}
			ev.Data = dataSlab[slabOff : slabOff+dlen : slabOff+dlen]
			slabOff += dlen
		}
	}
	if pos != metaEnd || slabOff != totalData {
		return nil, fmt.Errorf("feed: cold accounts metadata trailing/data mismatch (meta=%d/%d data=%d/%d)", pos-metaStart, metaLen, slabOff, totalData)
	}
	return accts, nil
}

const (
	coldTxFlagVote     = 1 << 0
	coldTxFlagCost     = 1 << 1
	coldTxFlagFullMeta = 1 << 2
	coldTxFlagRetData  = 1 << 3
	coldTxFlagLogsNonN = 1 << 4
	coldTxFlagErrNonN  = 1 << 5
	coldTxFlagHasTx    = 1 << 6
)

const (
	coldTxModeNone   uint8 = 0
	coldTxModeDirect uint8 = 1
	coldTxModeWire   uint8 = 2
)

// appendColdSolanaTx appends a solana.Transaction directly into raw with zero
// heap allocations for Legacy and V0 messages (falling back to MarshalBinary
// only for V1/SIMD-0385 or malformed lookup counts).
func appendColdSolanaTx(raw []byte, tx *solana.Transaction) ([]byte, error) {
	if tx == nil {
		return append(raw, coldTxModeNone), nil
	}
	ver := tx.Message.GetVersion()
	if ver == solana.MessageVersionLegacy || ver == solana.MessageVersionV0 {
		staticLen := len(tx.Message.AccountKeys)
		if ver == solana.MessageVersionV0 && tx.Message.IsResolved() {
			nLookups := tx.Message.NumLookups()
			if nLookups >= 0 && nLookups <= staticLen {
				staticLen -= nLookups
			} else {
				staticLen = -1
			}
		}
		if staticLen >= 0 {
			raw = append(raw, coldTxModeDirect)
			if ver == solana.MessageVersionV0 {
				raw = append(raw, 1)
			} else {
				raw = append(raw, 0)
			}
			raw = append(raw,
				tx.Message.Header.NumRequiredSignatures,
				tx.Message.Header.NumReadonlySignedAccounts,
				tx.Message.Header.NumReadonlyUnsignedAccounts,
			)
			raw = append(raw, tx.Message.RecentBlockhash[:]...)
			raw = binary.LittleEndian.AppendUint32(raw, uint32(len(tx.Signatures)))
			for i := range tx.Signatures {
				raw = append(raw, tx.Signatures[i][:]...)
			}
			raw = binary.LittleEndian.AppendUint32(raw, uint32(staticLen))
			for i := 0; i < staticLen; i++ {
				raw = append(raw, tx.Message.AccountKeys[i][:]...)
			}
			raw = binary.LittleEndian.AppendUint32(raw, uint32(len(tx.Message.Instructions)))
			for i := range tx.Message.Instructions {
				ix := &tx.Message.Instructions[i]
				raw = binary.LittleEndian.AppendUint16(raw, ix.ProgramIDIndex)
				raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ix.Accounts)))
				for _, acc := range ix.Accounts {
					raw = binary.LittleEndian.AppendUint16(raw, acc)
				}
				raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ix.Data)))
				raw = append(raw, ix.Data...)
			}
			if ver == solana.MessageVersionV0 {
				raw = binary.LittleEndian.AppendUint32(raw, uint32(len(tx.Message.AddressTableLookups)))
				for i := range tx.Message.AddressTableLookups {
					l := &tx.Message.AddressTableLookups[i]
					raw = append(raw, l.AccountKey[:]...)
					raw = binary.LittleEndian.AppendUint32(raw, uint32(len(l.WritableIndexes)))
					raw = append(raw, l.WritableIndexes...)
					raw = binary.LittleEndian.AppendUint32(raw, uint32(len(l.ReadonlyIndexes)))
					raw = append(raw, l.ReadonlyIndexes...)
				}
			}
			return raw, nil
		}
	}
	wire, err := tx.MarshalBinary()
	if err != nil {
		return raw, err
	}
	raw = append(raw, coldTxModeWire)
	raw = binary.LittleEndian.AppendUint32(raw, uint32(len(wire)))
	raw = append(raw, wire...)
	return raw, nil
}

func readColdSolanaTx(rd *coldReader, copyToSlab func([]byte) []byte) (*solana.Transaction, error) {
	mode, err := rd.readU8()
	if err != nil {
		return nil, err
	}
	switch mode {
	case coldTxModeNone:
		return nil, nil
	case coldTxModeDirect:
		verByte, err := rd.readU8()
		if err != nil {
			return nil, err
		}
		hdr, err := rd.readBytes(35) // 3 header bytes + 32 recent blockhash
		if err != nil {
			return nil, err
		}
		tx := &solana.Transaction{}
		tx.Message.Header = solana.MessageHeader{
			NumRequiredSignatures:       hdr[0],
			NumReadonlySignedAccounts:   hdr[1],
			NumReadonlyUnsignedAccounts: hdr[2],
		}
		copy(tx.Message.RecentBlockhash[:], hdr[3:35])
		if verByte == 1 {
			if _, err := tx.Message.SetVersion(solana.MessageVersionV0); err != nil {
				return nil, err
			}
		} else if verByte != 0 {
			return nil, fmt.Errorf("feed: cold txs invalid direct message version %d", verByte)
		}

		nSigs, err := rd.readU32()
		if err != nil {
			return nil, err
		}
		if uint64(nSigs) > rd.rem()/64 {
			return nil, fmt.Errorf("feed: cold txs sig count %d out of bounds", nSigs)
		}
		if nSigs > 0 {
			tx.Signatures = make([]solana.Signature, nSigs)
			sb, err := rd.readBytes(uint64(nSigs) * 64)
			if err != nil {
				return nil, err
			}
			for j := range tx.Signatures {
				copy(tx.Signatures[j][:], sb[j*64:(j+1)*64])
			}
		}

		nKeys, err := rd.readU32()
		if err != nil {
			return nil, err
		}
		if uint64(nKeys) > rd.rem()/32 {
			return nil, fmt.Errorf("feed: cold txs account key count %d out of bounds", nKeys)
		}
		if nKeys > 0 {
			tx.Message.AccountKeys = make(solana.PublicKeySlice, nKeys)
			kb, err := rd.readBytes(uint64(nKeys) * 32)
			if err != nil {
				return nil, err
			}
			for j := range tx.Message.AccountKeys {
				copy(tx.Message.AccountKeys[j][:], kb[j*32:(j+1)*32])
			}
		}

		nIxs, err := rd.readU32()
		if err != nil {
			return nil, err
		}
		if uint64(nIxs) > rd.rem()/10 {
			return nil, fmt.Errorf("feed: cold txs instruction count %d out of bounds", nIxs)
		}
		if nIxs > 0 {
			tx.Message.Instructions = make([]solana.CompiledInstruction, nIxs)
			for j := range tx.Message.Instructions {
				ix := &tx.Message.Instructions[j]
				if ix.ProgramIDIndex, err = rd.readU16(); err != nil {
					return nil, err
				}
				nAccs, err := rd.readU32()
				if err != nil {
					return nil, err
				}
				if uint64(nAccs) > rd.rem()/2 {
					return nil, fmt.Errorf("feed: cold txs ix account count %d out of bounds", nAccs)
				}
				if nAccs > 0 {
					ix.Accounts = make([]uint16, nAccs)
					ab, err := rd.readBytes(uint64(nAccs) * 2)
					if err != nil {
						return nil, err
					}
					for k := range ix.Accounts {
						ix.Accounts[k] = binary.LittleEndian.Uint16(ab[k*2 : k*2+2])
					}
				}
				dLen, err := rd.readU32()
				if err != nil {
					return nil, err
				}
				if dLen > 0 {
					db, err := rd.readBytes(uint64(dLen))
					if err != nil {
						return nil, err
					}
					ix.Data = copyToSlab(db)
				}
			}
		}

		if verByte == 1 {
			nLookups, err := rd.readU32()
			if err != nil {
				return nil, err
			}
			if uint64(nLookups) > rd.rem()/40 {
				return nil, fmt.Errorf("feed: cold txs lookup count %d out of bounds", nLookups)
			}
			if nLookups > 0 {
				lookups := make([]solana.MessageAddressTableLookup, nLookups)
				for j := range lookups {
					ak, err := rd.readBytes(32)
					if err != nil {
						return nil, err
					}
					copy(lookups[j].AccountKey[:], ak)
					wLen, err := rd.readU32()
					if err != nil {
						return nil, err
					}
					if wLen > 0 {
						wb, err := rd.readBytes(uint64(wLen))
						if err != nil {
							return nil, err
						}
						lookups[j].WritableIndexes = copyToSlab(wb)
					}
					rLen, err := rd.readU32()
					if err != nil {
						return nil, err
					}
					if rLen > 0 {
						rb, err := rd.readBytes(uint64(rLen))
						if err != nil {
							return nil, err
						}
						lookups[j].ReadonlyIndexes = copyToSlab(rb)
					}
				}
				tx.Message.SetAddressTableLookups(lookups)
			}
		}
		return tx, nil
	case coldTxModeWire:
		wLen, err := rd.readU32()
		if err != nil {
			return nil, err
		}
		wire, err := rd.readBytes(uint64(wLen))
		if err != nil {
			return nil, err
		}
		// Copy wire into the persistent block slab so solana-go's zero-copy
		// instruction Data sub-slices cannot be overwritten when decodeColdTxs
		// reuses chunkBuf for subsequent MFT2 chunks.
		return solana.TransactionFromBytes(copyToSlab(wire))
	default:
		return nil, fmt.Errorf("feed: cold txs invalid tx mode %d", mode)
	}
}

// encodeTxs packs a bank's TxEvents into 256 KiB L2-resident S2 chunks (MFT2)
// so cold compaction never evicts shared L3 cache or retains multi-megabyte
// scratch buffers. Returns nil if any transaction cannot be marshaled or
// exceeds coldMaxDecodedBytes.
func (sc *coldAccountScratch) encodeTxs(txs []TxEvent) []byte {
	if len(txs) == 0 || len(txs) > math.MaxUint32 || uint64(len(txs)) > coldMaxDecodedBytes/126 {
		return nil
	}
	const txHeaderBytes = 8 // magic(4) + count(4)
	perTxEst := 192
	for i := 0; i < len(txs) && i < 8; i++ {
		if txs[i].HasFullMetadata {
			perTxEst = 576
			break
		}
	}
	outCap := txHeaderBytes + len(txs)*perTxEst
	if outCap > coldMaxDecodedBytes {
		outCap = coldMaxDecodedBytes
	}
	if outCap < 1024 {
		outCap = 1024
	}
	out := make([]byte, txHeaderBytes, outCap)
	copy(out[0:4], coldTxMagicChunked[:])
	binary.LittleEndian.PutUint32(out[4:8], uint32(len(txs)))

	if cap(sc.raw) < coldAccountChunkTarget {
		sc.raw = make([]byte, 0, coldAccountChunkTarget)
	}
	raw := sc.raw[:0]
	var totalRaw uint64

	flushChunk := func(chunkCount uint32) bool {
		if len(raw) == 0 {
			return true
		}
		totalRaw += uint64(len(raw))
		if totalRaw > coldMaxDecodedBytes {
			return false
		}
		out = binary.LittleEndian.AppendUint32(out, chunkCount)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(raw)))
		if len(raw) >= 64 {
			maxComp := s2.MaxEncodedLen(len(raw))
			if cap(sc.comp) < maxComp {
				sc.comp = make([]byte, maxComp)
			}
			encoded := s2.Encode(sc.comp[:maxComp], raw)
			if len(encoded) < len(raw)-len(raw)/16 {
				out = binary.LittleEndian.AppendUint32(out, uint32(len(encoded)))
				out = append(out, 1)
				out = append(out, encoded...)
				raw = raw[:0]
				return true
			}
		}
		out = binary.LittleEndian.AppendUint32(out, uint32(len(raw)))
		out = append(out, 0)
		out = append(out, raw...)
		raw = raw[:0]
		return true
	}

	appendTokenBalances := func(b []byte, tbs []TokenBalance) []byte {
		b = binary.LittleEndian.AppendUint32(b, uint32(len(tbs)))
		for i := range tbs {
			tb := &tbs[i]
			b = binary.LittleEndian.AppendUint16(b, tb.AccountIndex)
			b = append(b, tb.Mint[:]...)
			b = append(b, tb.Owner[:]...)
			b = append(b, tb.ProgramID[:]...)
			b = binary.LittleEndian.AppendUint64(b, tb.Amount)
			b = append(b, tb.Decimals)
		}
		return b
	}

	var chunkCount uint32
	for i := range txs {
		if len(raw) >= coldAccountChunkTarget {
			if !flushChunk(chunkCount) {
				sc.raw = nil
				sc.comp = nil
				return nil
			}
			chunkCount = 0
		}
		ev := &txs[i]
		var flags uint8
		if ev.IsVote {
			flags |= coldTxFlagVote
		}
		if ev.HasCostUnits {
			flags |= coldTxFlagCost
		}
		if ev.HasFullMetadata {
			flags |= coldTxFlagFullMeta
		}
		if ev.ReturnData != nil {
			flags |= coldTxFlagRetData
		}
		if ev.LogMessages != nil {
			flags |= coldTxFlagLogsNonN
		}
		if ev.Err != nil {
			flags |= coldTxFlagErrNonN
		}
		if ev.Tx != nil {
			flags |= coldTxFlagHasTx
		}

		raw = binary.LittleEndian.AppendUint64(raw, ev.Bank.Slot)
		raw = binary.LittleEndian.AppendUint64(raw, ev.Bank.Gen)
		raw = binary.LittleEndian.AppendUint32(raw, ev.Index)
		raw = append(raw, ev.Signature[:]...)
		raw = append(raw, flags)
		raw = binary.LittleEndian.AppendUint64(raw, ev.Fee)
		raw = binary.LittleEndian.AppendUint64(raw, ev.ComputeUnits)
		raw = binary.LittleEndian.AppendUint64(raw, ev.CostUnits)

		var txErr error
		if raw, txErr = appendColdSolanaTx(raw, ev.Tx); txErr != nil {
			sc.raw = nil
			return nil
		}

		raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ev.Loaded.Writable)))
		for j := range ev.Loaded.Writable {
			raw = append(raw, ev.Loaded.Writable[j][:]...)
		}
		raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ev.Loaded.Readonly)))
		for j := range ev.Loaded.Readonly {
			raw = append(raw, ev.Loaded.Readonly[j][:]...)
		}

		raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ev.Err)))
		raw = append(raw, ev.Err...)

		raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ev.PreBalances)))
		for _, v := range ev.PreBalances {
			raw = binary.LittleEndian.AppendUint64(raw, v)
		}
		raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ev.PostBalances)))
		for _, v := range ev.PostBalances {
			raw = binary.LittleEndian.AppendUint64(raw, v)
		}

		if ev.HasFullMetadata {
			raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ev.LogMessages)))
			for _, line := range ev.LogMessages {
				raw = binary.LittleEndian.AppendUint32(raw, uint32(len(line)))
				raw = append(raw, line...)
			}
			raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ev.InnerInstructions)))
			for g := range ev.InnerInstructions {
				grp := &ev.InnerInstructions[g]
				raw = append(raw, grp.Index)
				raw = binary.LittleEndian.AppendUint32(raw, uint32(len(grp.Instructions)))
				for k := range grp.Instructions {
					ix := &grp.Instructions[k]
					raw = append(raw, ix.ProgramIDIndex)
					raw = binary.LittleEndian.AppendUint32(raw, ix.StackHeight)
					raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ix.Accounts)))
					raw = append(raw, ix.Accounts...)
					raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ix.Data)))
					raw = append(raw, ix.Data...)
				}
			}
			raw = appendTokenBalances(raw, ev.PreTokenBalances)
			raw = appendTokenBalances(raw, ev.PostTokenBalances)
			if ev.ReturnData != nil {
				raw = append(raw, ev.ReturnData.ProgramID[:]...)
				raw = binary.LittleEndian.AppendUint32(raw, uint32(len(ev.ReturnData.Data)))
				raw = append(raw, ev.ReturnData.Data...)
			}
		}
		chunkCount++
		if totalRaw+uint64(len(raw)) > coldMaxDecodedBytes {
			sc.raw = nil
			sc.comp = nil
			return nil
		}
	}
	if !flushChunk(chunkCount) {
		sc.raw = nil
		sc.comp = nil
		return nil
	}

	sc.raw = resetColdScratch(raw, 512<<10)
	sc.comp = resetColdScratch(sc.comp, 512<<10)
	return trimColdOutput(out)
}

type coldReader struct {
	b   []byte
	pos uint64
}

func (r *coldReader) rem() uint64 {
	return uint64(len(r.b)) - r.pos
}

func (r *coldReader) readBytes(n uint64) ([]byte, error) {
	if n > r.rem() {
		return nil, fmt.Errorf("feed: cold txs truncated (need %d, have %d)", n, r.rem())
	}
	out := r.b[r.pos : r.pos+n]
	r.pos += n
	return out, nil
}

func (r *coldReader) readU8() (uint8, error) {
	b, err := r.readBytes(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (r *coldReader) readU16() (uint16, error) {
	b, err := r.readBytes(2)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(b), nil
}

func (r *coldReader) readU32() (uint32, error) {
	b, err := r.readBytes(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

func (r *coldReader) readU64() (uint64, error) {
	b, err := r.readBytes(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

func (r *coldReader) readPubkeys(label string) ([]solana.PublicKey, error) {
	n, err := r.readU32()
	if err != nil {
		return nil, err
	}
	if uint64(n) > r.rem()/32 {
		return nil, fmt.Errorf("feed: %s count %d out of bounds", label, n)
	}
	if n == 0 {
		return nil, nil
	}
	b, err := r.readBytes(uint64(n) * 32)
	if err != nil {
		return nil, err
	}
	out := make([]solana.PublicKey, n)
	for i := range out {
		copy(out[i][:], b[i*32:(i+1)*32])
	}
	return out, nil
}

func (r *coldReader) readU64s(label string) ([]uint64, error) {
	n, err := r.readU32()
	if err != nil {
		return nil, err
	}
	if uint64(n) > r.rem()/8 {
		return nil, fmt.Errorf("feed: %s count %d out of bounds", label, n)
	}
	if n == 0 {
		return nil, nil
	}
	b, err := r.readBytes(uint64(n) * 8)
	if err != nil {
		return nil, err
	}
	out := make([]uint64, n)
	for i := range out {
		out[i] = binary.LittleEndian.Uint64(b[i*8 : (i+1)*8])
	}
	return out, nil
}

func (r *coldReader) readSlabBytes(copyToSlab func([]byte) []byte) ([]byte, error) {
	n, err := r.readU32()
	if err != nil || n == 0 {
		return nil, err
	}
	b, err := r.readBytes(uint64(n))
	if err != nil {
		return nil, err
	}
	return copyToSlab(b), nil
}

// decodeColdTxs validates header and chunk bounds against coldMaxDecodedBytes
// before allocating and inflates a compacted bank's TxEvents (MFT2 chunked
// format) with overflow-safe bounds checks on every field.
func decodeColdTxs(blob []byte) ([]TxEvent, error) {
	if len(blob) == 0 {
		return nil, nil
	}
	const txHeaderBytes = 8
	if len(blob) < txHeaderBytes || [4]byte(blob[0:4]) != coldTxMagicChunked {
		return nil, fmt.Errorf("feed: invalid cold txs header")
	}
	count := binary.LittleEndian.Uint32(blob[4:8])
	if uint64(count) > coldMaxDecodedBytes/126 {
		return nil, fmt.Errorf("feed: cold txs count %d out of bounds", count)
	}
	if count > 0 && len(blob) == txHeaderBytes {
		return nil, fmt.Errorf("feed: cold txs truncated (count=%d with no chunks)", count)
	}
	chunks, scanCount, _, err := parseColdChunks(blob, txHeaderBytes, true, uint64(count), coldMaxDecodedBytes, "cold txs")
	if err != nil {
		return nil, err
	}
	if scanCount != uint64(count) {
		return nil, fmt.Errorf("feed: cold txs chunk count mismatch (got %d/%d)", scanCount, count)
	}
	txs := make([]TxEvent, count)

	var dataSlab []byte
	copyToSlab := func(src []byte) []byte {
		if len(src) == 0 {
			return nil
		}
		if cap(dataSlab)-len(dataSlab) < len(src) {
			dataSlab = make([]byte, 0, max(64<<10, len(src)))
		}
		base := len(dataSlab)
		dataSlab = append(dataSlab, src...)
		return dataSlab[base : base+len(src) : base+len(src)]
	}

	var chunkBuf []byte
	var txIdx uint32
	for _, ch := range chunks {
		var raw []byte
		if ch.flags == 0 {
			raw = ch.payload
		} else {
			if cap(chunkBuf) < int(ch.rawLen) {
				chunkBuf = make([]byte, ch.rawLen)
			}
			var derr error
			raw, derr = s2.Decode(chunkBuf[:ch.rawLen], ch.payload)
			if derr != nil {
				return nil, fmt.Errorf("feed: decode cold txs chunk: %w", derr)
			}
		}
		rd := coldReader{b: raw}
		if err := decodeColdTxRange(&rd, txs[txIdx:txIdx+ch.count], int(txIdx), copyToSlab); err != nil {
			return nil, err
		}
		if rd.rem() != 0 {
			return nil, fmt.Errorf("feed: cold txs chunk trailing %d bytes", rd.rem())
		}
		txIdx += ch.count
	}
	return txs, nil
}

func decodeColdTxRange(rd *coldReader, txs []TxEvent, baseIdx int, copyToSlab func([]byte) []byte) error {
	readTokenBalances := func() ([]TokenBalance, error) {
		n, err := rd.readU32()
		if err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, nil
		}
		if uint64(n) > rd.rem()/107 {
			return nil, fmt.Errorf("feed: cold txs token balance count %d out of bounds", n)
		}
		out := make([]TokenBalance, n)
		for i := range out {
			tb := &out[i]
			if tb.AccountIndex, err = rd.readU16(); err != nil {
				return nil, err
			}
			b, err := rd.readBytes(105)
			if err != nil {
				return nil, err
			}
			copy(tb.Mint[:], b[0:32])
			copy(tb.Owner[:], b[32:64])
			copy(tb.ProgramID[:], b[64:96])
			tb.Amount = binary.LittleEndian.Uint64(b[96:104])
			tb.Decimals = b[104]
		}
		return out, nil
	}

	for localIdx := range txs {
		i := baseIdx + localIdx
		ev := &txs[localIdx]
		hdr, err := rd.readBytes(109)
		if err != nil {
			return err
		}
		ev.Bank.Slot = binary.LittleEndian.Uint64(hdr[0:8])
		ev.Bank.Gen = binary.LittleEndian.Uint64(hdr[8:16])
		ev.Index = binary.LittleEndian.Uint32(hdr[16:20])
		copy(ev.Signature[:], hdr[20:84])
		flags := hdr[84]
		ev.IsVote = flags&coldTxFlagVote != 0
		ev.HasCostUnits = flags&coldTxFlagCost != 0
		ev.HasFullMetadata = flags&coldTxFlagFullMeta != 0
		ev.Fee = binary.LittleEndian.Uint64(hdr[85:93])
		ev.ComputeUnits = binary.LittleEndian.Uint64(hdr[93:101])
		ev.CostUnits = binary.LittleEndian.Uint64(hdr[101:109])

		txObj, err := readColdSolanaTx(rd, copyToSlab)
		if err != nil {
			return fmt.Errorf("feed: cold txs decode transaction %d: %w", i, err)
		}
		if ev.Loaded.Writable, err = rd.readPubkeys("cold txs loaded writable"); err != nil {
			return err
		}
		if ev.Loaded.Readonly, err = rd.readPubkeys("cold txs loaded readonly"); err != nil {
			return err
		}

		if flags&coldTxFlagHasTx != 0 && txObj != nil {
			if txObj.Message.GetVersion() == solana.MessageVersionV0 && txObj.Message.NumLookups() > 0 &&
				(len(ev.Loaded.Writable) > 0 || len(ev.Loaded.Readonly) > 0) {
				if err := txObj.Message.ResolveLookupsWith(ev.Loaded.Writable, ev.Loaded.Readonly); err != nil {
					return fmt.Errorf("feed: cold txs resolve lookups %d: %w", i, err)
				}
			}
			ev.Tx = txObj
		}

		if ev.Err, err = rd.readSlabBytes(copyToSlab); err != nil {
			return err
		}
		if ev.Err == nil && flags&coldTxFlagErrNonN != 0 {
			ev.Err = []byte{}
		}
		if ev.PreBalances, err = rd.readU64s("cold txs pre-balance"); err != nil {
			return err
		}
		if ev.PostBalances, err = rd.readU64s("cold txs post-balance"); err != nil {
			return err
		}

		if ev.HasFullMetadata {
			logCount, err := rd.readU32()
			if err != nil {
				return err
			}
			if uint64(logCount) > rd.rem()/4 {
				return fmt.Errorf("feed: cold txs log count %d out of bounds", logCount)
			}
			if logCount > 0 {
				ev.LogMessages = make([]string, logCount)
				for j := range ev.LogMessages {
					cp, err := rd.readSlabBytes(copyToSlab)
					if err != nil {
						return err
					}
					if len(cp) > 0 {
						ev.LogMessages[j] = unsafe.String(unsafe.SliceData(cp), len(cp))
					}
				}
			} else if flags&coldTxFlagLogsNonN != 0 {
				ev.LogMessages = []string{}
			}

			grpCount, err := rd.readU32()
			if err != nil {
				return err
			}
			if uint64(grpCount) > rd.rem()/5 {
				return fmt.Errorf("feed: cold txs inner group count %d out of bounds", grpCount)
			}
			if grpCount > 0 {
				ev.InnerInstructions = make([]InnerInstructionGroup, grpCount)
				for g := range ev.InnerInstructions {
					grp := &ev.InnerInstructions[g]
					if grp.Index, err = rd.readU8(); err != nil {
						return err
					}
					ixCount, err := rd.readU32()
					if err != nil {
						return err
					}
					if uint64(ixCount) > rd.rem()/13 {
						return fmt.Errorf("feed: cold txs inner ix count %d out of bounds", ixCount)
					}
					if ixCount > 0 {
						grp.Instructions = make([]InnerInstruction, ixCount)
						for k := range grp.Instructions {
							ix := &grp.Instructions[k]
							if ix.ProgramIDIndex, err = rd.readU8(); err != nil {
								return err
							}
							if ix.StackHeight, err = rd.readU32(); err != nil {
								return err
							}
							if ix.Accounts, err = rd.readSlabBytes(copyToSlab); err != nil {
								return err
							}
							if ix.Data, err = rd.readSlabBytes(copyToSlab); err != nil {
								return err
							}
						}
					}
				}
			}

			if ev.PreTokenBalances, err = readTokenBalances(); err != nil {
				return err
			}
			if ev.PostTokenBalances, err = readTokenBalances(); err != nil {
				return err
			}

			if flags&coldTxFlagRetData != 0 {
				progBytes, err := rd.readBytes(32)
				if err != nil {
					return err
				}
				rdData, err := rd.readSlabBytes(copyToSlab)
				if err != nil {
					return err
				}
				ret := &ReturnData{Data: rdData}
				copy(ret.ProgramID[:], progBytes)
				ev.ReturnData = ret
			}
		}
	}
	return nil
}
