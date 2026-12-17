package grpc

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/gzip" // register standard gzip compressor for production Yellowstone clients
)

const (
	// ZstdName is the Yellowstone gRPC zstd compression encoding name.
	ZstdName = "zstd"

	// GzipName is the Yellowstone gRPC gzip compression encoding name.
	GzipName = "gzip"

	// zstdOneShotMaxOutBytes caps eager one-shot DecodeAll allocation to 4 MiB
	// (matching WithDecoderMaxWindow(4 << 20)) so single-segment frames > 4 MiB
	// route cleanly to single-pass streaming decompression without window errors
	// or double decompression.
	zstdOneShotMaxOutBytes = 4 << 20

	// zstdMaxDecompressSize caps total compressed/decompressed stream bytes.
	zstdMaxDecompressSize = 64 << 20

	// zstdMaxPooledBufBytes caps buffers retained in sync.Pool to avoid pinning
	// large transient allocations across calls.
	zstdMaxPooledBufBytes = 256 << 10
)

func init() {
	encoding.RegisterCompressor(&zstdCompressor{})
}

type zstdCompressor struct {
	writerPool sync.Pool // *pooledZstdOneShotWriter
	decPool    sync.Pool // *zstd.Decoder (bounded to 4 MiB one-shot DecodeAll)
	outBufPool sync.Pool // *[]byte (<= 256 KiB)
}

func (c *zstdCompressor) Name() string { return ZstdName }

func (c *zstdCompressor) getOutBuf() *[]byte {
	if p, ok := c.outBufPool.Get().(*[]byte); ok && p != nil {
		*p = (*p)[:0]
		return p
	}
	b := make([]byte, 0, 4096)
	return &b
}

func (c *zstdCompressor) putOutBuf(p *[]byte) {
	if p == nil || cap(*p) > zstdMaxPooledBufBytes {
		return
	}
	*p = (*p)[:0]
	c.outBufPool.Put(p)
}

func (c *zstdCompressor) getDecoder() (*zstd.Decoder, error) {
	if dec, ok := c.decPool.Get().(*zstd.Decoder); ok && dec != nil {
		return dec, nil
	}
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxWindow(4<<20),
		zstd.WithDecoderMaxMemory(zstdOneShotMaxOutBytes),
		zstd.WithDecoderLowmem(true),
	)
	if err != nil {
		return nil, fmt.Errorf("zstd decoder: %w", err)
	}
	return dec, nil
}

type pooledZstdOneShotWriter struct {
	enc    *zstd.Encoder
	inBuf  []byte
	outBuf []byte
	dst    io.Writer
	pool   *sync.Pool
	closed bool
}

func (c *zstdCompressor) Compress(w io.Writer) (io.WriteCloser, error) {
	pw, _ := c.writerPool.Get().(*pooledZstdOneShotWriter)
	if pw == nil {
		enc, err := zstd.NewWriter(nil,
			zstd.WithZeroFrames(true),
			zstd.WithLowerEncoderMem(true),
			zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithNoEntropyCompression(true),
			zstd.WithEncoderConcurrency(1),
			zstd.WithWindowSize(32<<10),
			zstd.WithEncoderCRC(false),
		)
		if err != nil {
			return nil, fmt.Errorf("zstd encoder: %w", err)
		}
		pw = &pooledZstdOneShotWriter{
			enc:    enc,
			inBuf:  make([]byte, 0, 4096),
			outBuf: make([]byte, 0, 4096),
			pool:   &c.writerPool,
		}
	}
	pw.inBuf = pw.inBuf[:0]
	pw.outBuf = pw.outBuf[:0]
	pw.dst = w
	pw.closed = false
	return pw, nil
}

func (w *pooledZstdOneShotWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, io.ErrClosedPipe
	}
	w.inBuf = append(w.inBuf, p...)
	return len(p), nil
}

func (w *pooledZstdOneShotWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	dst := w.dst
	w.dst = nil

	w.outBuf = w.enc.EncodeAll(w.inBuf, w.outBuf[:0])
	var writeErr error
	if len(w.outBuf) > 0 {
		_, writeErr = dst.Write(w.outBuf)
	}
	if cap(w.inBuf) > zstdMaxPooledBufBytes {
		w.inBuf = make([]byte, 0, 4096)
	} else {
		w.inBuf = w.inBuf[:0]
	}
	if cap(w.outBuf) > zstdMaxPooledBufBytes {
		w.outBuf = make([]byte, 0, 4096)
	} else {
		w.outBuf = w.outBuf[:0]
	}
	w.pool.Put(w)
	return writeErr
}

type pooledBytesReader struct {
	buf  []byte
	off  int
	ptr  *[]byte
	pool *zstdCompressor
}

func (r *pooledBytesReader) Read(p []byte) (int, error) {
	if r.off >= len(r.buf) {
		r.release()
		return 0, io.EOF
	}
	n := copy(p, r.buf[r.off:])
	r.off += n
	if r.off >= len(r.buf) {
		r.release()
		// Returning (n, io.EOF) lets grpc/mem.ReadAll finish in one Read call.
		return n, io.EOF
	}
	return n, nil
}

func (r *pooledBytesReader) release() {
	if ptr := r.ptr; ptr != nil {
		pool := r.pool
		r.buf = nil
		r.off = 0
		r.ptr = nil
		r.pool = nil
		pool.putOutBuf(ptr)
	}
}

func (c *zstdCompressor) Decompress(r io.Reader) (io.Reader, error) {
	// Peek the zstd frame header (~10ns, 0 allocs) so oversized or streaming
	// frames route directly to single-pass streaming decompression without
	// ever running DecodeAll and re-decompressing from byte 0 on bombs.
	var hdrBuf [zstd.HeaderMaxSize]byte
	n, err := io.ReadFull(r, hdrBuf[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, err
	}
	if n == 0 {
		return bytes.NewReader(nil), nil
	}

	var hdr zstd.Header
	if herr := hdr.Decode(hdrBuf[:n]); herr != nil {
		return nil, herr
	}
	if !hdr.Skippable {
		if hdr.HasFCS && hdr.FrameContentSize > zstdMaxDecompressSize {
			return nil, zstd.ErrDecoderSizeExceeded
		}
		if !hdr.SingleSegment && hdr.WindowSize > 8<<20 {
			return nil, zstd.ErrWindowSizeExceeded
		}
	}

	// Fast pooled one-shot DecodeAll path only for bounded single-frame inputs
	// whose declared content size and window fit within the 4 MiB one-shot cap.
	useOneShot := !hdr.Skippable &&
		hdr.HasFCS &&
		hdr.FrameContentSize <= zstdOneShotMaxOutBytes &&
		(hdr.SingleSegment || hdr.WindowSize <= 4<<20)

	if useOneShot {
		var inBuf []byte
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			inBuf = hdrBuf[:n]
		} else {
			rem := int64(zstdMaxDecompressSize - n)
			tail, rerr := io.ReadAll(io.LimitReader(r, rem+1))
			if rerr != nil {
				return nil, rerr
			}
			if int64(len(tail)) > rem {
				return nil, fmt.Errorf("zstd compressed input exceeds cap (%d bytes)", zstdMaxDecompressSize)
			}
			inBuf = make([]byte, n+len(tail))
			copy(inBuf, hdrBuf[:n])
			copy(inBuf[n:], tail)
		}
		dec, derr := c.getDecoder()
		if derr != nil {
			return nil, derr
		}
		outPtr := c.getOutBuf()
		out, decErr := dec.DecodeAll(inBuf, (*outPtr)[:0])
		c.decPool.Put(dec)
		if decErr != nil {
			c.putOutBuf(outPtr)
			// Frame 2+ window > 4 MiB is rejected at header parse (zero decompression
			// cost), so valid multi-frame streams with an 8 MiB window can safely
			// stream single-pass. Do NOT fall back on ErrDecoderSizeExceeded: crafted
			// 2-frame bombs (tiny Frame 1 + >4 MiB Frame 2) would otherwise double work.
			if errors.Is(decErr, zstd.ErrWindowSizeExceeded) {
				streamDec, serr := zstd.NewReader(bytes.NewReader(inBuf),
					zstd.WithDecoderConcurrency(1),
					zstd.WithDecoderMaxWindow(8<<20),
					zstd.WithDecoderMaxMemory(zstdMaxDecompressSize),
					zstd.WithDecoderLowmem(true),
				)
				if serr != nil {
					return nil, serr
				}
				return &streamingZstdReader{dec: streamDec, limit: zstdMaxDecompressSize}, nil
			}
			return nil, decErr
		}
		if cap(out) <= zstdMaxPooledBufBytes {
			*outPtr = out
			return &pooledBytesReader{buf: out, ptr: outPtr, pool: c}, nil
		}
		c.putOutBuf(outPtr)
		return bytes.NewReader(out), nil
	}

	// Single-pass bounded streaming decode for >4 MiB, 8 MiB-window, skippable,
	// or unknown-size frames so gRPC enforces MaxRecvMsgSize with zero double work.
	var src io.Reader = bytes.NewReader(hdrBuf[:n])
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		src = io.MultiReader(src, &cappedZstdInputReader{
			r:   r,
			rem: int64(zstdMaxDecompressSize - n),
		})
	}
	streamDec, serr := zstd.NewReader(src,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxWindow(8<<20),
		zstd.WithDecoderMaxMemory(zstdMaxDecompressSize),
		zstd.WithDecoderLowmem(true),
	)
	if serr != nil {
		return nil, serr
	}
	return &streamingZstdReader{dec: streamDec, limit: zstdMaxDecompressSize}, nil
}

type cappedZstdInputReader struct {
	r   io.Reader
	rem int64
}

func (c *cappedZstdInputReader) Read(p []byte) (int, error) {
	if c.rem <= 0 {
		var probe [1]byte
		n, err := c.r.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("zstd compressed input exceeds cap (%d bytes)", zstdMaxDecompressSize)
		}
		if err != nil {
			return 0, err
		}
		return 0, nil
	}
	if int64(len(p)) > c.rem {
		p = p[:c.rem]
	}
	n, err := c.r.Read(p)
	c.rem -= int64(n)
	return n, err
}

type streamingZstdReader struct {
	dec   *zstd.Decoder
	read  int64
	limit int64
}

func (r *streamingZstdReader) Read(p []byte) (int, error) {
	if r.dec == nil {
		return 0, io.EOF
	}
	n, err := r.dec.Read(p)
	r.read += int64(n)
	if r.limit > 0 && r.read > r.limit {
		r.dec.Close()
		r.dec = nil
		return n, zstd.ErrDecoderSizeExceeded
	}
	if err != nil {
		r.dec.Close()
		r.dec = nil
	}
	return n, err
}
