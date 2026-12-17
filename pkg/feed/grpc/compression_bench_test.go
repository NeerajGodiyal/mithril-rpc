package grpc

import (
	"bytes"
	"io"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/mem"
)

func TestZstdCompressorRoundTripAndEmpty(t *testing.T) {
	c := &zstdCompressor{}
	cases := [][]byte{
		nil,
		{},
		{0x42},
		[]byte("hello solana yellowstone"),
		bytes.Repeat([]byte("A"), 255),
		bytes.Repeat([]byte("C"), 384),
		bytes.Repeat([]byte("SubscribeUpdateTransactionMeta0123456789"), 25),
		bytes.Repeat([]byte{0x00, 0x01, 0x02, 0x03, 0xff}, 40000),
	}
	kpDec, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer kpDec.Close()

	for _, tc := range cases {
		var wire bytes.Buffer
		w, err := c.Compress(&wire)
		require.NoError(t, err)
		if len(tc) > 0 {
			n, err := w.Write(tc)
			require.NoError(t, err)
			require.Equal(t, len(tc), n)
		}
		require.NoError(t, w.Close())

		r, err := c.Decompress(bytes.NewReader(wire.Bytes()))
		require.NoError(t, err)
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		if len(tc) == 0 {
			require.Empty(t, got)
		} else {
			require.Equal(t, tc, got)
		}

		// Independent klauspost DecodeAll check.
		kpGot, err := kpDec.DecodeAll(wire.Bytes(), nil)
		require.NoError(t, err)
		if len(tc) == 0 {
			require.Empty(t, kpGot)
		} else {
			require.Equal(t, tc, kpGot)
		}

		// Zero-len Read + post-EOF idempotence over grpc mem.Reader.
		mr := mem.BufferSlice{mem.SliceBuffer(append([]byte(nil), wire.Bytes()...))}.Reader()
		dr, err := c.Decompress(mr)
		require.NoError(t, err)
		n0, err := dr.Read(make([]byte, 0))
		if len(tc) > 0 {
			require.NoError(t, err)
		}
		require.Equal(t, 0, n0)
		rest, err := io.ReadAll(dr)
		require.NoError(t, err)
		if len(tc) == 0 {
			require.Empty(t, rest)
		} else {
			require.Equal(t, tc, rest)
		}
		var extra [16]byte
		n2, err := dr.Read(extra[:])
		require.Equal(t, 0, n2)
		require.Equal(t, io.EOF, err)
	}
}

func BenchmarkZstdOneShotRoundtrip(b *testing.B) {
	payload := make([]byte, 850)
	for i := 0; i < 400; i++ {
		payload[i] = byte((i*131 + 17) ^ (i >> 2))
	}
	copy(payload[400:], bytes.Repeat([]byte("Program TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA invoke [1]\n"), 8))

	c := &zstdCompressor{}
	var wire bytes.Buffer
	var readBuf [2048]byte
	b.ReportAllocs()
	for b.Loop() {
		wire.Reset()
		w, _ := c.Compress(&wire)
		_, _ = w.Write(payload)
		_ = w.Close()
		r, _ := c.Decompress(bytes.NewReader(wire.Bytes()))
		_, _ = r.Read(readBuf[:])
	}
}
