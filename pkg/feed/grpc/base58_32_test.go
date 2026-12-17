package grpc

import (
	"crypto/rand"
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestEncodeBase58_32MatchesReference(t *testing.T) {
	// Edge cases: all zero, all 0xFF, single bits, leading zero prefixes, well-known Solana IDs.
	cases := [][32]byte{
		{},
		{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		[32]byte(solana.TokenProgramID),
		[32]byte(solana.Token2022ProgramID),
		[32]byte(solana.SystemProgramID),
		[32]byte(solana.VoteProgramID),
	}
	for b := 0; b < 32; b++ {
		var k1, k2 [32]byte
		k1[b] = 1
		k2[b] = 0xff
		cases = append(cases, k1, k2)
	}
	for i := 0; i < 4096; i++ {
		var k [32]byte
		_, _ = rand.Read(k[:])
		if i%8 == 0 {
			for z := 0; z < (i/8)%32; z++ {
				k[z] = 0
			}
		}
		cases = append(cases, k)
	}
	var dst [44]byte
	for _, raw := range cases {
		n := encodeBase58_32(&dst, &raw)
		want := solana.PublicKey(raw).String()
		require.Equal(t, want, string(dst[:n]), "mismatch for key %x", raw)
	}
}

func BenchmarkEncodeBase58_32(b *testing.B) {
	raw := [32]byte(solana.TokenProgramID)
	var dst [44]byte
	b.ReportAllocs()
	b.ResetTimer()
	n := 0
	for i := 0; i < b.N; i++ {
		raw[31] = byte(i)
		n += encodeBase58_32(&dst, &raw)
	}
	if n == 0 {
		b.Fatal("unexpected zero")
	}
}

func TestDecodeBase58_32MatchesReference(t *testing.T) {
	valid := [][32]byte{
		{},
		{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff},
		[32]byte(solana.TokenProgramID),
		[32]byte(solana.Token2022ProgramID),
		[32]byte(solana.SystemProgramID),
		[32]byte(solana.VoteProgramID),
	}
	for b := 0; b < 32; b++ {
		var k1, k2 [32]byte
		k1[b] = 1
		k2[b] = 0xff
		valid = append(valid, k1, k2)
	}
	for i := 0; i < 4096; i++ {
		var k [32]byte
		_, _ = rand.Read(k[:])
		if i%8 == 0 {
			for z := 0; z < (i/8)%32; z++ {
				k[z] = 0
			}
		}
		valid = append(valid, k)
	}
	for _, raw := range valid {
		s := solana.PublicKey(raw).String()
		got, err := decodeBase58_32(s)
		require.NoError(t, err, "valid key %s", s)
		require.Equal(t, raw, got, "roundtrip %s", s)
	}

	// Exhaustive invalid / adversarial cases must match solana.PublicKeyFromBase58 error behavior.
	invalid := []string{
		"",
		"1",
		"1111111111111111111111111111111",   // 31 '1's (31 zero bytes)
		"111111111111111111111111111111111", // 33 '1's (33 zero bytes)
		"111111111111111111111111111111112", // 32 '1's + '2' (33 bytes)
		"22222222222222222222222222222222",  // 32 '2's (< 32 decoded bytes)
		"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",   // 44 'z's (overflows 256 bits)
		"JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFH",   // 2^256 (0xff*32 + 1)
		"1JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFG",  // 45 chars (too long)
		"14vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi",   // leading '1' + 32-byte value (43 chars) = 33 bytes (44 chars total)
		"0okenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",    // invalid char '0'
		"OokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",    // invalid char 'O'
		"IokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",    // invalid char 'I'
		"lokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",    // invalid char 'l'
		"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5D\x80", // non-ASCII byte
		"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5D ",    // trailing space
	}
	for _, s := range invalid {
		_, refErr := solana.PublicKeyFromBase58(s)
		_, gotErr := decodeBase58_32(s)
		require.Error(t, refErr, "expected reference error for %q", s)
		require.Error(t, gotErr, "expected decodeBase58_32 error for %q", s)
	}
}

func BenchmarkDecodeBase58_32(b *testing.B) {
	s := solana.TokenProgramID.String()
	b.ReportAllocs()
	b.ResetTimer()
	var sink byte
	for i := 0; i < b.N; i++ {
		pk, err := decodeBase58_32(s)
		if err != nil {
			b.Fatal(err)
		}
		sink ^= pk[31]
	}
	if sink == 0xff && b.N == -1 {
		b.Fatal("unreachable")
	}
}
