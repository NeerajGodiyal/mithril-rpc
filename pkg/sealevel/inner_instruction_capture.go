package sealevel

import "errors"

const (
	// These are optional capture ceilings, not instruction validation limits.
	// Replay currently permits 64 instruction trace entries. Capture happens
	// before Push, so failed invocations need their own entry and byte bounds.
	maxRecordedInnerInstructions = 64
	// Apply the current C/Rust CPI maxima as optional per-entry capture limits.
	// This does not validate or restrict NativeInvoke execution.
	maxRecordedInnerInstructionBytes = maxRecordedInnerInstructions * (MaxCpiInstructionDataLen + MaxCpiInstructionAccounts)
)

var (
	errInnerInstructionCaptureLimit = errors.New("inner instruction capture limit exceeded")
	emptyInnerBytes                 = []byte{}
)

// EnableBoundedInnerInstructions enables optional bounded CPI capture on a
// fresh execution context, before any instruction executes. The default
// RecordInnerInstructions path remains unbounded for existing callers.
func (execCtx *ExecutionCtx) EnableBoundedInnerInstructions() {
	execCtx.RecordInnerInstructions = true
	execCtx.boundedInnerInstructions = true
}

// RecordedInnerInstructionBytes returns the total Data + Accounts byte count
// across execCtx.InnerInstrs in O(1) when bounded capture is enabled.
func (execCtx *ExecutionCtx) RecordedInnerInstructionBytes() int {
	if execCtx == nil || len(execCtx.InnerInstrs) == 0 {
		return 0
	}
	if execCtx.boundedInnerInstructions {
		return execCtx.innerInstructionBytes
	}
	n := 0
	for i := range execCtx.InnerInstrs {
		n += len(execCtx.InnerInstrs[i].Data) + len(execCtx.InnerInstrs[i].Accounts)
	}
	return n
}

// recordInnerInstruction reports whether it appended an entry.
func (execCtx *ExecutionCtx) recordInnerInstruction(data []byte, instructionAccts []InstructionAccount, programIndex uint8) bool {
	if execCtx.boundedInnerInstructions {
		if execCtx.InnerInstructionsCaptureError != nil {
			return false
		}
		remaining := maxRecordedInnerInstructionBytes - execCtx.innerInstructionBytes
		if len(data) > MaxCpiInstructionDataLen || len(instructionAccts) > MaxCpiInstructionAccounts ||
			len(execCtx.InnerInstrs) >= maxRecordedInnerInstructions || len(data) > remaining || len(instructionAccts) > remaining-len(data) {
			execCtx.invalidateInnerInstructionCapture(errInnerInstructionCaptureLimit)
			return false
		}
		execCtx.innerInstructionBytes += len(data) + len(instructionAccts)
	}

	need := len(instructionAccts) + len(data)
	var acctIdxs []uint8
	var dataCopy []byte
	if need > 0 {
		if len(execCtx.innerSlab) < need {
			if execCtx.SharedInnerSlab != nil {
				chunkSize := 256
				if execCtx.innerInstructionBytes >= 256 {
					chunkSize = 1024
				}
				if need > chunkSize {
					chunkSize = need
				}
				execCtx.innerSlab = execCtx.SharedInnerSlab.alloc(chunkSize)
			} else {
				chunkSize := 512
				if need > chunkSize {
					chunkSize = need
				}
				execCtx.innerSlab = make([]byte, chunkSize)
			}
		}
		buf := execCtx.innerSlab[:need:need]
		execCtx.innerSlab = execCtx.innerSlab[need:]
		if len(instructionAccts) > 0 {
			acctIdxs = buf[:len(instructionAccts):len(instructionAccts)]
			for i, account := range instructionAccts {
				acctIdxs[i] = uint8(account.IndexInTransaction)
			}
		} else {
			acctIdxs = emptyInnerBytes
		}
		if len(data) > 0 {
			dataCopy = buf[len(instructionAccts):need:need]
			copy(dataCopy, data)
		} else {
			dataCopy = emptyInnerBytes
		}
	} else {
		acctIdxs = emptyInnerBytes
		dataCopy = emptyInnerBytes
	}
	if execCtx.InnerInstrs == nil {
		execCtx.InnerInstrs = make([]RecordedInnerInstr, 0, 4)
	}
	execCtx.InnerInstrs = append(execCtx.InnerInstrs, RecordedInnerInstr{
		TopLevelIdx:    execCtx.currentTopLevelInstrIdx,
		StackHeight:    uint8(execCtx.StackHeight() + 1),
		ProgramIdIndex: programIndex,
		Accounts:       acctIdxs,
		Data:           dataCopy,
	})
	return true
}

// dropLastInnerInstruction removes the entry of an invocation that never
// started. Such a call fails its transaction, so the list still names every
// invocation that ran. (Agave keeps the entry when the failure is the call
// depth limit; that one case differs.)
func (execCtx *ExecutionCtx) dropLastInnerInstruction() {
	last := len(execCtx.InnerInstrs) - 1
	if last < 0 {
		return
	}
	if execCtx.boundedInnerInstructions {
		execCtx.innerInstructionBytes -= len(execCtx.InnerInstrs[last].Data) + len(execCtx.InnerInstrs[last].Accounts)
	}
	execCtx.InnerInstrs = execCtx.InnerInstrs[:last]
}

func (execCtx *ExecutionCtx) invalidateInnerInstructionCapture(err error) {
	if execCtx.boundedInnerInstructions && execCtx.InnerInstructionsCaptureError == nil {
		execCtx.InnerInstructionsCaptureError = err
		execCtx.InnerInstrs = nil
	}
}
