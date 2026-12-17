package replay

import (
	"encoding/binary"
	"errors"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
)

var staticTxErrorBincode = func() [64][]byte {
	var tbl [64][]byte
	for i := range tbl {
		b := make([]byte, 4)
		binary.LittleEndian.PutUint32(b, uint32(i))
		tbl[i] = b
	}
	return tbl
}()

// EncodeTransactionErrorBincode serializes txErr using Solana's bincode layout
// for solana_transaction_error::TransactionError (u32 LE enum discriminant, plus
// variant payload). Returns nil for a nil error.
func EncodeTransactionErrorBincode(txErr *TransactionError) []byte {
	if txErr == nil {
		return nil
	}
	switch txErr.ErrorType {
	case TransactionErrorInstructionError,
		TransactionErrorDuplicateInstruction,
		TransactionErrorInsufficientFundsForRent,
		TransactionErrorProgramExecutionTemporarilyRestricted:
	default:
		if int(txErr.ErrorType) >= 0 && int(txErr.ErrorType) < len(staticTxErrorBincode) {
			return staticTxErrorBincode[txErr.ErrorType]
		}
	}
	var stack [16]byte
	binary.LittleEndian.PutUint32(stack[:4], uint32(txErr.ErrorType))
	buf := stack[:4]

	switch txErr.ErrorType {
	case TransactionErrorInstructionError:
		var idx uint8
		if txErr.InstructionIndex != nil {
			idx = *txErr.InstructionIndex
		}
		buf = append(buf, idx)
		buf = appendInstructionErrorBincode(buf, txErr.InstructionError)
	case TransactionErrorDuplicateInstruction:
		var idx uint8
		if txErr.InstructionIndex != nil {
			idx = *txErr.InstructionIndex
		}
		buf = append(buf, idx)
	case TransactionErrorInsufficientFundsForRent,
		TransactionErrorProgramExecutionTemporarilyRestricted:
		var ai uint8
		if txErr.AccountIndex != nil {
			ai = *txErr.AccountIndex
		}
		buf = append(buf, ai)
	}
	out := make([]byte, len(buf))
	copy(out, buf)
	return out
}

func appendInstructionErrorBincode(buf []byte, err error) []byte {
	var custom sealevel.InstrErrCustomCode
	if errors.As(err, &custom) {
		var tmp [8]byte
		binary.LittleEndian.PutUint32(tmp[0:4], sealevel.InstrErrCodeCustom)
		binary.LittleEndian.PutUint32(tmp[4:8], custom.Code)
		return append(buf, tmp[:]...)
	}
	if sealevel.IsCustomErr(err) {
		code := uint32(sealevel.TranslateErrToErrCode(err))
		var tmp [8]byte
		binary.LittleEndian.PutUint32(tmp[0:4], sealevel.InstrErrCodeCustom)
		binary.LittleEndian.PutUint32(tmp[4:8], code)
		return append(buf, tmp[:]...)
	}
	name, convErr := agaveInstrErrName(err)
	if convErr == nil {
		switch v := name.(type) {
		case string:
			if code, exists := instructionErrorCodes[v]; exists {
				var tmp [4]byte
				binary.LittleEndian.PutUint32(tmp[:], uint32(code))
				return append(buf, tmp[:]...)
			}
		case map[string]uint32:
			if code, exists := v["Custom"]; exists {
				var tmp [8]byte
				binary.LittleEndian.PutUint32(tmp[0:4], sealevel.InstrErrCodeCustom)
				binary.LittleEndian.PutUint32(tmp[4:8], code)
				return append(buf, tmp[:]...)
			}
		}
	}
	// Fallback: InstructionError::InvalidError (26) if unmapped.
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], sealevel.InstrErrCodeInvalidError)
	return append(buf, tmp[:]...)
}
