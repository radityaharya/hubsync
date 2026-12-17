package wire

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func poolPayload(i int) []byte {
	var b bytes.Buffer
	for j := 0; j < 500+i*37; j++ {
		fmt.Fprintf(&b, `{"stream":%d,"row":%d}`+"\n", i, j)
	}
	return b.Bytes()
}

func poolCompress(t testing.TB, p []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	w, err := NewCompressWriter(&out, EncZstd)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(p); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func poolDecode(b []byte) ([]byte, error) {
	r, err := NewDecompressReader(bytes.NewReader(b), EncZstd)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}

// Pooled zstd encoders must produce exactly the bytes a fresh encoder does, must
// not leak data between streams, and must stay correct under concurrent use.
func TestCompressPool_ZstdEncoderReuse(t *testing.T) {
	fresh := func(p []byte) []byte {
		var out bytes.Buffer
		zw, err := zstd.NewWriter(&out, zstd.WithEncoderConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = zw.Write(p)
		_ = zw.Close()
		return out.Bytes()
	}
	tests := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"byte identical to a fresh encoder across reuse", func(t *testing.T) {
			for i := 0; i < 20; i++ {
				p := poolPayload(i)
				if got, want := poolCompress(t, p), fresh(p); !bytes.Equal(got, want) {
					t.Fatalf("stream %d: pooled output differs from a fresh encoder (%d vs %d bytes)", i, len(got), len(want))
				}
			}
		}},
		{"concurrent streams round trip", func(t *testing.T) {
			var wg sync.WaitGroup
			for i := 0; i < 32; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					p := poolPayload(i)
					got, err := poolDecode(poolCompress(t, p))
					if err != nil || !bytes.Equal(got, p) {
						t.Errorf("stream %d: round trip failed: %v", i, err)
					}
				}(i)
			}
			wg.Wait()
		}},
		{"flush then close keeps a valid frame", func(t *testing.T) {
			var out bytes.Buffer
			w, _ := NewCompressWriter(&out, EncZstd)
			f, ok := w.(interface{ Flush() error })
			if !ok {
				t.Fatal("zstd writer lost its Flush method; pull and push rely on it")
			}
			_, _ = w.Write([]byte("header\n"))
			if err := f.Flush(); err != nil {
				t.Fatal(err)
			}
			_, _ = w.Write([]byte("rows\n"))
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := poolDecode(out.Bytes())
			if err != nil || string(got) != "header\nrows\n" {
				t.Fatalf("got %q, %v", got, err)
			}
		}},
		{"use after close fails and double close is safe", func(t *testing.T) {
			w, _ := NewCompressWriter(io.Discard, EncZstd)
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("second close: %v", err)
			}
			if _, err := w.Write([]byte("x")); err == nil {
				t.Fatal("write after close succeeded")
			}
		}},
		{"failing writer does not poison the pool", func(t *testing.T) {
			w, _ := NewCompressWriter(poolFailWriter{}, EncZstd)
			_, _ = w.Write(poolPayload(3))
			if err := w.Close(); err == nil {
				t.Fatal("close on a failing writer returned nil")
			}
			p := poolPayload(4)
			if got, want := poolCompress(t, p), fresh(p); !bytes.Equal(got, want) {
				t.Fatal("stream after a failed one differs from a fresh encoder")
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, tc.run)
	}
}

// Pooled zstd decoders must not carry state from one stream to the next: not
// data, not the error of a corrupt or truncated stream, and not a lost limit.
func TestCompressPool_ZstdDecoderReuse(t *testing.T) {
	good := bytes.Repeat([]byte("row,1,2,3\n"), 5000)
	tests := []struct {
		name string
		bad  []byte
	}{
		{"after a truncated stream", poolCompress(t, good)[:40]},
		{"after a corrupt stream", append([]byte{0x28, 0xb5, 0x2f, 0xfd}, bytes.Repeat([]byte{0xff}, 64)...)},
		{"after an empty stream", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := poolDecode(tc.bad); err == nil {
				t.Fatal("bad stream decoded without error")
			}
			got, err := poolDecode(poolCompress(t, good))
			if err != nil {
				t.Fatalf("next stream failed: %v", err)
			}
			if !bytes.Equal(got, good) {
				t.Fatal("next stream decoded to different bytes")
			}
		})
	}
	t.Run("concurrent decode", func(t *testing.T) {
		var wg sync.WaitGroup
		for i := 0; i < 32; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				p := poolPayload(i)
				got, err := poolDecode(poolCompress(t, p))
				if err != nil || !bytes.Equal(got, p) {
					t.Errorf("stream %d: %v", i, err)
				}
			}(i)
		}
		wg.Wait()
	})
	// The 1 GiB body limit is enforced by the wire Decoder's LimitedReader on
	// top of the decompressor (WithDecoderMaxMemory alone does not stop a
	// streaming read, with or without pooling). Check that path on a reused
	// decoder: an oversized single line must still fail with ErrTooLarge.
	t.Run("body limit still enforced on a reused decoder", func(t *testing.T) {
		_, _ = poolDecode(poolCompress(t, good)) // leave a decoder in the pool
		huge := poolCompress(t, bytes.Repeat([]byte{'a'}, int(MaxUncompressedBody)+1024))
		r, err := NewDecompressReader(bytes.NewReader(huge), EncZstd)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		if _, err := NewDecoder(r).Header(); !errors.Is(err, ErrTooLarge) {
			t.Fatalf("oversized stream: err = %v, want ErrTooLarge", err)
		}
	})
	t.Run("read after close fails and double close is safe", func(t *testing.T) {
		r, err := NewDecompressReader(bytes.NewReader(poolCompress(t, good)), EncZstd)
		if err != nil {
			t.Fatal(err)
		}
		_ = r.Close()
		if err := r.Close(); err != nil {
			t.Fatalf("second close: %v", err)
		}
		if _, err := r.Read(make([]byte, 8)); err == nil {
			t.Fatal("read after close succeeded")
		}
	})
}

type poolFailWriter struct{}

func (poolFailWriter) Write([]byte) (int, error) { return 0, errors.New("boom") }

func benchPayload() []byte {
	var payload bytes.Buffer
	for i := 0; payload.Len() < 64<<10; i++ {
		fmt.Fprintf(&payload, `{"table":"public.sale","op":"I","row":{"site_id":"store-1","sale_id":%d,"total":"%d.00"}}`+"\n", i, i%9000)
	}
	return payload.Bytes()
}

// BenchmarkCompressWriterBatch compresses one batch-sized payload through a
// new stream, which is what every pull response and push request does.
func BenchmarkCompressWriterBatch(b *testing.B) {
	p := benchPayload()
	b.SetBytes(int64(len(p)))
	b.ReportAllocs()
	for b.Loop() {
		w, err := NewCompressWriter(io.Discard, EncZstd)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := w.Write(p); err != nil {
			b.Fatal(err)
		}
		if err := w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkDecompressReaderBatch decodes one batch-sized payload through a new
// stream, which is what every push request (hub) and pull response (agent) does.
func BenchmarkDecompressReaderBatch(b *testing.B) {
	p := benchPayload()
	comp := poolCompress(b, p)
	b.SetBytes(int64(len(p)))
	b.ReportAllocs()
	for b.Loop() {
		r, err := NewDecompressReader(bytes.NewReader(comp), EncZstd)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, r); err != nil {
			b.Fatal(err)
		}
		_ = r.Close()
	}
}
