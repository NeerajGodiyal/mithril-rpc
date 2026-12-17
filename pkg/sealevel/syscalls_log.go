package sealevel

import (
	"encoding/binary"
	"strconv"
	"unicode/utf8"

	//"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/gagliardetto/solana-go"
)

func SyscallLogImpl(vm sbpf.VM, ptr, strlen uint64) (uint64, error) {
	execCtx := executionCtx(vm)

	cost := max(cu.CUSyscallBaseCost, strlen)
	err := execCtx.ComputeMeter.Consume(cost)
	if err != nil {
		return syscallCuErr()
	}

	var mem []byte
	if strlen == 0 {
		if err = vm.Read(ptr, nil); err != nil {
			return syscallErr(err)
		}
	} else {
		mem, err = vm.Translate(ptr, strlen, false)
		if err != nil {
			return syscallErr(err)
		}
		if !utf8.Valid(mem) {
			return syscallErr(SyscallErrInvalidString)
		}
	}

	if !execCtx.logsDiscarded() {
		logPrefixedBytes(execCtx.Log, "Program log: ", mem)
	}

	return syscallSuccess(0)
}

var SyscallLog = sbpf.SyscallFunc2(SyscallLogImpl)

func appendHex0x(b []byte, v uint64) []byte {
	b = append(b, '0', 'x')
	return strconv.AppendUint(b, v, 16)
}

func SyscallLog64Impl(vm sbpf.VM, r1, r2, r3, r4, r5 uint64) (uint64, error) {
	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cu.CULog64Units)
	if err != nil {
		return syscallCuErr()
	}

	if !execCtx.logsDiscarded() {
		var buf [140]byte
		b := append(buf[:0], "Program log: "...)
		b = appendHex0x(b, r1)
		b = append(b, ", "...)
		b = appendHex0x(b, r2)
		b = append(b, ", "...)
		b = appendHex0x(b, r3)
		b = append(b, ", "...)
		b = appendHex0x(b, r4)
		b = append(b, ", "...)
		b = appendHex0x(b, r5)
		logCopyBytes(execCtx.Log, b)
	}
	return syscallSuccess(0)
}

var SyscallLog64 = sbpf.SyscallFunc5(SyscallLog64Impl)

func SyscallLogCUsImpl(vm sbpf.VM) (uint64, error) {
	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cu.CUSyscallBaseCost)
	if err != nil {
		return syscallCuErr()
	}

	if !execCtx.logsDiscarded() {
		var buf [80]byte
		b := append(buf[:0], "Program consumption: "...)
		b = strconv.AppendUint(b, execCtx.ComputeMeter.Remaining(), 10)
		b = append(b, " units remaining"...)
		logCopyBytes(execCtx.Log, b)
	}
	return syscallSuccess(0)
}

var SyscallLogCUs = sbpf.SyscallFunc0(SyscallLogCUsImpl)

func SyscallLogPubkeyImpl(vm sbpf.VM, pubkeyAddr uint64) (uint64, error) {
	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cu.CULogPubkeyUnits)
	if err != nil {
		return syscallCuErr()
	}

	var pubkey solana.PublicKey
	if err = vm.Read(pubkeyAddr, pubkey[:]); err != nil {
		return syscallErr(err)
	}

	if !execCtx.logsDiscarded() {
		var buf [64]byte
		b := append(buf[:0], "Program log: "...)
		b = append(b, pubkey.String()...)
		logCopyBytes(execCtx.Log, b)
	}
	return syscallSuccess(0)
}

var SyscallLogPubkey = sbpf.SyscallFunc1(SyscallLogPubkeyImpl)

func SyscallLogDataImpl(vm sbpf.VM, addr uint64, countTotal uint64) (uint64, error) {
	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cu.CUSyscallBaseCost)
	if err != nil {
		return syscallCuErr()
	}

	size, err := safemath.CheckedMulU64(countTotal, 16)
	if err != nil {
		return syscallErr(err)
	}

	mem, err := vm.Translate(addr, size, false)
	if err != nil {
		return syscallErr(err)
	}

	err = execCtx.ComputeMeter.Consume(safemath.SaturatingMulU64(countTotal, cu.CUSyscallBaseCost))
	if err != nil {
		return syscallCuErr()
	}

	// Every charge and translation below happens whether or not the line is
	// kept; only its encoding is skipped.
	discard := execCtx.logsDiscarded()
	var inlineFields [8][]byte
	var fields [][]byte
	if !discard {
		if countTotal <= uint64(len(inlineFields)) {
			fields = inlineFields[:0]
		} else {
			fields = make([][]byte, 0, countTotal)
		}
	}

	for count := uint64(0); count < countTotal; count++ {
		off := count * 16
		vecAddr := binary.LittleEndian.Uint64(mem[off : off+8])
		vecLen := binary.LittleEndian.Uint64(mem[off+8 : off+16])

		err = execCtx.ComputeMeter.Consume(vecLen)
		if err != nil {
			return syscallCuErr()
		}

		data, err := vm.Translate(vecAddr, vecLen, false)
		if err != nil {
			return syscallErr(err)
		}
		if discard {
			continue
		}
		fields = append(fields, data)
	}

	if !discard {
		logBase64Fields(execCtx.Log, "Program data: ", fields)
	}

	return syscallSuccess(0)
}

var SyscallLogData = sbpf.SyscallFunc2(SyscallLogDataImpl)
