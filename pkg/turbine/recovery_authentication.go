package turbine

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
)

// authenticateRecoveredFEC follows Agave's merkle::recover: reconstruct every
// missing shard, rebuild the full tree (including coding shreds), and compare
// its root with a received shred's authenticated root before publishing data.
// Signature verification of received shreds is the ingress caller's contract;
// Reed-Solomon reconstruction alone is never evidence of authenticity.
func (a *SlotAssembler) authenticateRecoveredFEC(f *fecState, shards [][]byte, recovered []*Shred, scratch *fecRecoveryScratch) error {
	var highestCode *Shred
	f.forEachCoding(func(_ uint16, s *Shred) {
		if highestCode == nil || s.Position > highestCode.Position {
			highestCode = s
		}
	})
	encoder, err := a.fecEncoder(f.layout)
	if err != nil {
		return err
	}
	data := make([]*Shred, int(f.layout.dataShreds))
	f.forEachData(func(idx uint32, s *Shred) {
		if int(idx) < len(data) {
			data[idx] = s
		}
	})
	coding := make([]*Shred, int(f.layout.codingShreds))
	f.forEachCoding(func(pos uint16, s *Shred) {
		if int(pos) < len(coding) {
			coding[pos] = s
		}
	})
	return authenticateRecoveredFECJob(&fecRecoveryJob{
		slot:        f.slot,
		fecSetIndex: f.fecSetIndex,
		layout:      f.layout,
		data:        data,
		coding:      coding,
		highestCode: highestCode,
		encoder:     encoder,
	}, shards, recovered, scratch)
}

func authenticateRecoveredFECJob(job *fecRecoveryJob, shards [][]byte, recovered []*Shred, scratch *fecRecoveryScratch) error {
	code := job.highestCode
	if code == nil {
		return fmt.Errorf("recover FEC: missing coding template")
	}
	proofSize, chained, _, ok := merkleVariantInfo(code.Variant)
	if !ok || int(proofSize) != bits.Len(uint(len(shards)-1)) {
		return fmt.Errorf("recover FEC: invalid Merkle proof depth")
	}
	if code.Index < uint32(code.Position) {
		return fmt.Errorf("recover FEC: invalid coding index")
	}
	codeBase := code.Index - uint32(code.Position)
	if uint64(codeBase)+uint64(job.layout.codingShreds)-1 > math.MaxUint32 {
		return fmt.Errorf("recover FEC: coding index overflow")
	}
	expected, err := code.MerkleRoot()
	if err != nil {
		return err
	}
	// Present shards are read-only. Only absent coding shards remain after the
	// caller's data recovery, so this also checks commitments to missing parity.
	// The caller gave those entries scratch capacity, which Reconstruct fills.
	if err = job.encoder.Reconstruct(shards); err != nil {
		return fmt.Errorf("recover FEC authentication: %w", err)
	}
	dataCount := int(job.layout.dataShreds)
	data := scratch.shredsByIndex(dataCount)
	for _, s := range recovered {
		// Chained root and retransmitter signature are outside the erasure region.
		// Copy the template suffix now, then replace its proof after authenticating.
		copy(s.Payload[shredSignatureSize+job.layout.shardSize:], code.Payload[codingHeaderSize+job.layout.shardSize:])
		pos := s.Index - job.fecSetIndex
		if pos >= uint32(dataCount) {
			return fmt.Errorf("recover FEC: recovered data index %d outside set", s.Index)
		}
		data[pos] = s
	}
	nodes := scratch.merkleNodes(merkleTreeSize(len(shards)))
	for i, shard := range shards {
		var s *Shred
		if i < dataCount {
			s = job.data[i]
			if s == nil {
				s = data[i]
			}
		} else {
			pos := uint16(i - dataCount)
			s = job.coding[pos]
			if s == nil {
				// Scratch copy used only to hash this leaf, then overwritten.
				payload := scratch.codingPayload(code.Payload)
				binary.LittleEndian.PutUint32(payload[shredIndexOffset:], codeBase+uint32(pos))
				binary.LittleEndian.PutUint16(payload[codingPositionOffset:], pos)
				copy(payload[codingHeaderSize:], shard)
				// Only header fields and bytes consumed by merkleLeaf are needed here.
				copyOfCode := *code
				copyOfCode.Payload = payload
				copyOfCode.Index = codeBase + uint32(pos)
				copyOfCode.Position = pos
				s = &copyOfCode
			}
		}
		if s == nil {
			return fmt.Errorf("recover FEC: missing reconstructed data %d", i)
		}
		leaf, err := s.merkleLeaf()
		if err != nil {
			return err
		}
		nodes = append(nodes, leaf)
	}
	for size := len(shards); size > 1; size = (size + 1) >> 1 {
		offset := len(nodes) - size
		for i := 0; i < size; i += 2 {
			right := min(i+1, size-1)
			nodes = append(nodes, merkleHashNode(nodes[offset+i][:merkleProofEntrySize], nodes[offset+right][:merkleProofEntrySize]))
		}
	}
	if nodes[len(nodes)-1] != expected {
		return fmt.Errorf("%w: recovered FEC Merkle root mismatch slot=%d fec_set=%d", ErrInvalidSignature, job.slot, job.fecSetIndex)
	}
	proofOffset := shredSignatureSize + job.layout.shardSize
	if chained {
		proofOffset += merkleRootSize
	}
	for _, s := range recovered {
		writeMerkleProof(s.Payload[proofOffset:], nodes, int(s.Index-job.fecSetIndex), len(shards))
	}
	return nil
}
