package replay

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/stretchr/testify/require"
)

func TestEncodeTransactionErrorBincode(t *testing.T) {
	require.Nil(t, EncodeTransactionErrorBincode(nil))

	// Unit variant: ProgramAccountNotFound = 3.
	b := EncodeTransactionErrorBincode(&TransactionError{ErrorType: TransactionErrorProgramAccountNotFound})
	require.Equal(t, []byte{3, 0, 0, 0}, b)

	// InstructionError(2, Custom(6001)) -> [8,0,0,0, 2, 25,0,0,0, 0x71,0x17,0,0].
	idx2 := uint8(2)
	b = EncodeTransactionErrorBincode(&TransactionError{
		ErrorType:        TransactionErrorInstructionError,
		InstructionIndex: &idx2,
		InstructionError: sealevel.InstrErrCustomCode{Code: 6001},
	})
	require.Len(t, b, 13)
	require.Equal(t, uint32(8), binary.LittleEndian.Uint32(b[0:4]))
	require.Equal(t, uint8(2), b[4])
	require.Equal(t, uint32(25), binary.LittleEndian.Uint32(b[5:9]))
	require.Equal(t, uint32(6001), binary.LittleEndian.Uint32(b[9:13]))

	// Wrapped unit InstructionError (InsufficientFunds = 5).
	idx0 := uint8(0)
	b = EncodeTransactionErrorBincode(&TransactionError{
		ErrorType:        TransactionErrorInstructionError,
		InstructionIndex: &idx0,
		InstructionError: fmt.Errorf("failed: %w", sealevel.InstrErrInsufficientFunds),
	})
	require.Len(t, b, 9)
	require.Equal(t, uint32(8), binary.LittleEndian.Uint32(b[0:4]))
	require.Equal(t, uint8(0), b[4])
	require.Equal(t, uint32(5), binary.LittleEndian.Uint32(b[5:9]))

	// InsufficientFundsForRent{account_index: 4} -> [31,0,0,0, 4].
	acct4 := uint8(4)
	b = EncodeTransactionErrorBincode(&TransactionError{
		ErrorType:    TransactionErrorInsufficientFundsForRent,
		AccountIndex: &acct4,
	})
	require.Equal(t, []byte{31, 0, 0, 0, 4}, b)

	// DuplicateInstruction(1) -> [30,0,0,0, 1].
	idx1 := uint8(1)
	b = EncodeTransactionErrorBincode(&TransactionError{
		ErrorType:        TransactionErrorDuplicateInstruction,
		InstructionIndex: &idx1,
	})
	require.Equal(t, []byte{30, 0, 0, 0, 1}, b)

	// Wrapped native custom error maps to {"Custom": code}.
	b = EncodeTransactionErrorBincode(&TransactionError{
		ErrorType:        TransactionErrorInstructionError,
		InstructionIndex: &idx1,
		InstructionError: fmt.Errorf("wrapped: %w", sealevel.SystemProgErrInvalidAccountDataLength),
	})
	require.Len(t, b, 13)
	require.Equal(t, uint32(8), binary.LittleEndian.Uint32(b[0:4]))
	require.Equal(t, uint8(1), b[4])
	require.Equal(t, uint32(sealevel.InstrErrCodeCustom), binary.LittleEndian.Uint32(b[5:9]))
	require.Equal(t, uint32(sealevel.TranslateErrToErrCode(sealevel.SystemProgErrInvalidAccountDataLength)), binary.LittleEndian.Uint32(b[9:13]))
}
