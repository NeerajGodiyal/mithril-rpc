package sealevel

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/gagliardetto/solana-go"
)

type progB58Entry struct {
	pk          solana.PublicKey
	s           string
	successLog  string
	invokeLogs  [6]string // depths 1..5 prebuilt
	consumedPfx string
	failedPfx   string
	returnPfx   string
}

// Bounded direct-mapped cache for program ID base58 strings and immutable
// static log lines (no unbounded growth, zero interface boxing on lookup).
var programBase58Cache [2048]atomic.Pointer[progB58Entry]

func programBase58Entry(pk solana.PublicKey) *progB58Entry {
	slot := (binary.LittleEndian.Uint64(pk[0:8]) ^ binary.LittleEndian.Uint64(pk[24:32])) & 2047
	if e := programBase58Cache[slot].Load(); e != nil && e.pk == pk {
		return e
	}
	s := pk.String()
	e := &progB58Entry{
		pk:          pk,
		s:           s,
		successLog:  "Program " + s + " success",
		consumedPfx: "Program " + s + " consumed ",
		failedPfx:   "Program " + s + " failed: ",
		returnPfx:   "Program return: " + s + " ",
	}
	for d := 1; d < len(e.invokeLogs); d++ {
		e.invokeLogs[d] = "Program " + s + " invoke [" + strconv.Itoa(d) + "]"
	}
	programBase58Cache[slot].Store(e)
	return e
}

func formatProgramInvokeLog(pk solana.PublicKey, depth uint64) string {
	e := programBase58Entry(pk)
	if depth >= 1 && depth < uint64(len(e.invokeLogs)) {
		return e.invokeLogs[depth]
	}
	var buf [96]byte
	b := append(buf[:0], "Program "...)
	b = append(b, e.s...)
	b = append(b, " invoke ["...)
	b = strconv.AppendUint(b, depth, 10)
	b = append(b, ']')
	return string(b)
}

func formatProgramSuccessLog(pk solana.PublicKey) string {
	return programBase58Entry(pk).successLog
}

const (
	maxRecordedLogBytes   = 10_000
	maxRecordedLogEntries = 10_000
)

type Logger interface {
	Log(s string)
}

// LogDiscarder is implemented by a Logger that drops every line. The log
// syscalls then skip formatting the line. They still charge the same compute
// units and fail on the same inputs.
type LogDiscarder interface {
	DiscardsLogs() bool
}

// logsDiscarded reports whether the context's logger drops every line.
func (execCtx *ExecutionCtx) logsDiscarded() bool {
	if execCtx.SkipStableLogs {
		return true
	}
	if _, ok := execCtx.Log.(*LogRecorder); ok {
		return false
	}
	d, ok := execCtx.Log.(LogDiscarder)
	return ok && d.DiscardsLogs()
}

// LogSlab packs dynamic log strings from many transactions in one block into
// contiguous 64 KiB pointer-free chunks, eliminating per-tx makeslice calls
// while keeping block lifetimes cleanly isolated.
type LogSlab struct {
	mu  sync.Mutex
	cur []byte
	_   [32]byte // pad to own cache line (64B)
}

func (s *LogSlab) alloc(n int) []byte {
	s.mu.Lock()
	if len(s.cur) < n {
		chunkSize := 64 << 10
		if n > chunkSize {
			chunkSize = n
		}
		s.cur = make([]byte, chunkSize)
	}
	out := s.cur[:n:n]
	s.cur = s.cur[n:]
	s.mu.Unlock()
	return out
}

// LogRecorder retains messages in call order. Its zero value is unbounded.
// Logs must not be modified while recording.
type LogRecorder struct {
	Logs []string

	bounded      bool
	bytesWritten int
	truncated    bool

	// sharedSlab, when provided (per-block sharded slab), backs dynamic log
	// strings with zero per-tx makeslice calls. Otherwise falls back to slab.
	sharedSlab *LogSlab
	slab       []byte
}

func (r *LogRecorder) allocSlab(n int) []byte {
	if n == 0 {
		return nil
	}
	if len(r.slab) < n {
		if r.sharedSlab != nil {
			// Progressive local carve: start at 512B for small txs and step to
			// 1 KiB once a tx logs >512B, avoiding 4-6x slab bloat per block.
			chunk := 512
			if r.bytesWritten >= 512 {
				chunk = 1024
			}
			if n > chunk {
				chunk = n
			}
			r.slab = r.sharedSlab.alloc(chunk)
		} else {
			chunkSize := 512
			if n > chunkSize {
				chunkSize = n
			}
			r.slab = make([]byte, chunkSize)
		}
	}
	out := r.slab[:n:n]
	r.slab = r.slab[n:]
	return out
}

func (r *LogRecorder) canAccept(n int) bool {
	if !r.bounded {
		return true
	}
	if len(r.Logs) >= maxRecordedLogEntries || n >= maxRecordedLogBytes-r.bytesWritten {
		if !r.truncated {
			r.Logs = append(r.Logs, "Log truncated")
			r.truncated = true
		}
		return false
	}
	return true
}

// NewBoundedLogRecorder retains fewer than 10,000 content bytes and at most
// 10,001 entries. It inserts one "Log truncated" marker when the byte or
// 10,000-entry threshold is reached. The marker counts toward the entry
// threshold, but not the byte budget. Later messages may fit after a rejection.
// This does not limit allocations made by callers before Log.
func NewBoundedLogRecorder() *LogRecorder {
	return &LogRecorder{
		Logs:    make([]string, 0, 8),
		bounded: true,
	}
}

// NewBoundedLogRecorderWithSlab creates a bounded LogRecorder backed by a
// caller-owned per-block LogSlab for zero per-tx log byte slice allocations.
func NewBoundedLogRecorderWithSlab(slab *LogSlab) *LogRecorder {
	return &LogRecorder{
		Logs:       make([]string, 0, 8),
		bounded:    true,
		sharedSlab: slab,
	}
}

// RecordedBytes returns the total string bytes across all entries in r.Logs.
// For bounded recorders this is O(1) without rescanning every line.
func (r *LogRecorder) RecordedBytes() int {
	if r == nil {
		return 0
	}
	if r.bounded {
		n := r.bytesWritten
		if r.truncated {
			n += len("Log truncated")
		}
		return n
	}
	n := 0
	for _, s := range r.Logs {
		n += len(s)
	}
	return n
}

func (r *LogRecorder) Log(s string) {
	if !r.bounded {
		r.Logs = append(r.Logs, s)
		return
	}
	if !r.canAccept(len(s)) {
		return
	}
	r.bytesWritten += len(s)
	if len(s) == 0 {
		r.Logs = append(r.Logs, "")
		return
	}
	dst := r.allocSlab(len(s))
	copy(dst, s)
	r.Logs = append(r.Logs, unsafe.String(unsafe.SliceData(dst), len(dst)))
}

// LogOwned appends an immutable string known not to alias a mutable or
// oversized backing buffer, avoiding any copy on hot execution paths.
func (r *LogRecorder) LogOwned(s string) {
	if !r.canAccept(len(s)) {
		return
	}
	if r.bounded {
		r.bytesWritten += len(s)
	}
	r.Logs = append(r.Logs, s)
}

func (r *LogRecorder) logBytesIntoSlab(b []byte) {
	if !r.canAccept(len(b)) {
		return
	}
	if r.bounded {
		r.bytesWritten += len(b)
	}
	if len(b) == 0 {
		r.Logs = append(r.Logs, "")
		return
	}
	dst := r.allocSlab(len(b))
	copy(dst, b)
	r.Logs = append(r.Logs, unsafe.String(unsafe.SliceData(dst), len(dst)))
}

func (r *LogRecorder) logPrefixedBytesIntoSlab(prefix string, body []byte) {
	total := len(prefix) + len(body)
	if !r.canAccept(total) {
		return
	}
	if r.bounded {
		r.bytesWritten += total
	}
	if total == 0 {
		r.Logs = append(r.Logs, "")
		return
	}
	dst := r.allocSlab(total)
	copy(dst, prefix)
	copy(dst[len(prefix):], body)
	r.Logs = append(r.Logs, unsafe.String(unsafe.SliceData(dst), len(dst)))
}

func (r *LogRecorder) logBase64FieldsIntoSlab(prefix string, fields [][]byte) {
	total := len(prefix)
	for i, f := range fields {
		if i > 0 {
			total++
		}
		total += base64.StdEncoding.EncodedLen(len(f))
	}
	if !r.canAccept(total) {
		return
	}
	if r.bounded {
		r.bytesWritten += total
	}
	dst := r.allocSlab(total)
	pos := copy(dst, prefix)
	for i, f := range fields {
		if i > 0 {
			dst[pos] = ' '
			pos++
		}
		n := base64.StdEncoding.EncodedLen(len(f))
		base64.StdEncoding.Encode(dst[pos:pos+n], f)
		pos += n
	}
	r.Logs = append(r.Logs, unsafe.String(unsafe.SliceData(dst), len(dst)))
}

func logOwned(l Logger, s string) {
	if r, ok := l.(*LogRecorder); ok {
		r.LogOwned(s)
		return
	}
	l.Log(s)
}

func logCopyBytes(l Logger, b []byte) {
	if r, ok := l.(*LogRecorder); ok {
		r.logBytesIntoSlab(b)
		return
	}
	l.Log(string(b))
}

func logPrefixedBytes(l Logger, prefix string, body []byte) {
	if r, ok := l.(*LogRecorder); ok {
		r.logPrefixedBytesIntoSlab(prefix, body)
		return
	}
	buf := make([]byte, len(prefix)+len(body))
	copy(buf, prefix)
	copy(buf[len(prefix):], body)
	l.Log(unsafe.String(unsafe.SliceData(buf), len(buf)))
}

func logBase64Fields(l Logger, prefix string, fields [][]byte) {
	if r, ok := l.(*LogRecorder); ok {
		r.logBase64FieldsIntoSlab(prefix, fields)
		return
	}
	total := len(prefix)
	for i, f := range fields {
		if i > 0 {
			total++
		}
		total += base64.StdEncoding.EncodedLen(len(f))
	}
	buf := make([]byte, total)
	pos := copy(buf, prefix)
	for i, f := range fields {
		if i > 0 {
			buf[pos] = ' '
			pos++
		}
		n := base64.StdEncoding.EncodedLen(len(f))
		base64.StdEncoding.Encode(buf[pos:pos+n], f)
		pos += n
	}
	l.Log(unsafe.String(unsafe.SliceData(buf), len(buf)))
}

func logProgramConsumed(l Logger, pk solana.PublicKey, consumed, available uint64) {
	e := programBase58Entry(pk)
	var buf [128]byte
	b := append(buf[:0], e.consumedPfx...)
	b = strconv.AppendUint(b, consumed, 10)
	b = append(b, " of "...)
	b = strconv.AppendUint(b, available, 10)
	b = append(b, " compute units"...)
	logCopyBytes(l, b)
}

func logProgramFailed(l Logger, pk solana.PublicKey, message string) {
	e := programBase58Entry(pk)
	var buf [160]byte
	b := append(buf[:0], e.failedPfx...)
	b = append(b, message...)
	logCopyBytes(l, b)
}

func logProgramReturn(l Logger, pk solana.PublicKey, data []byte) {
	e := programBase58Entry(pk)
	var fields [1][]byte
	fields[0] = data
	logBase64Fields(l, e.returnPfx, fields[:])
}

// instructionErrorLogMessage matches Agave InstructionError's Display without
// changing Mithril's execution errors or their JSON/numerical representation.
func instructionErrorLogMessage(err error) string {
	for current := err; current != nil; current = errors.Unwrap(current) {
		if IsCustomErr(current) {
			return fmt.Sprintf("custom program error: %#x", TranslateErrToErrCode(current))
		}
	}
	if code, ok := solanaErrCode(err); ok && code >= 0 && code < len(instructionErrorLogMessages) && instructionErrorLogMessages[code] != "" {
		return instructionErrorLogMessages[code]
	}
	return err.Error()
}

// Indexed by the existing Solana InstructionError numerical codes. These are
// protocol log text, not Go error names (Agave SDK instruction-error Display).
var instructionErrorLogMessages = [...]string{
	"generic instruction error",
	"invalid program argument",
	"invalid instruction data",
	"invalid account data for instruction",
	"account data too small for instruction",
	"insufficient funds for instruction",
	"incorrect program id for instruction",
	"missing required signature for instruction",
	"instruction requires an uninitialized account",
	"instruction requires an initialized account",
	"sum of account balances before and after instruction do not match",
	"instruction illegally modified the program id of an account",
	"instruction spent from the balance of an account it does not own",
	"instruction modified data of an account it does not own",
	"instruction changed the balance of a read-only account",
	"instruction modified data of a read-only account",
	"instruction contains duplicate accounts",
	"instruction changed executable bit of an account",
	"instruction modified rent epoch of an account",
	"insufficient account keys for instruction",
	"program other than the account's owner changed the size of the account data",
	"instruction expected an executable account",
	"instruction tries to borrow reference for an account which is already borrowed",
	"instruction left account with an outstanding borrowed reference",
	"instruction modifications of multiply-passed account differ",
	"", // Custom carries its own u32 value.
	"program returned invalid error code",
	"instruction changed executable accounts data",
	"instruction changed the balance of an executable account",
	"executable accounts must be rent exempt",
	"Unsupported program id",
	"Cross-program invocation call depth too deep",
	"An account required by the instruction is missing",
	"Cross-program invocation reentrancy not allowed for this instruction",
	"Length of the seed is too long for address generation",
	"Provided seeds do not result in a valid address",
	"Failed to reallocate account data",
	"Computational budget exceeded",
	"Cross-program invocation with unauthorized signer or writable account",
	"Failed to create program execution environment",
	"Program failed to complete",
	"Program failed to compile",
	"Account is immutable",
	"Incorrect authority provided",
	"Failed to serialize or deserialize account data",
	"An account does not have enough lamports to be rent-exempt",
	"Invalid account owner",
	"Program arithmetic overflowed",
	"Unsupported sysvar",
	"Provided owner is not allowed",
	"Accounts data allocations exceeded the maximum allowed per transaction",
	"Max accounts exceeded",
	"Max instruction trace length exceeded",
	"Builtin programs must consume compute units",
}
