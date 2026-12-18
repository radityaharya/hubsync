package wire

import (
	"encoding/json"
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func TestWire_Stream1M(t *testing.T) {
	bigField := strings.Repeat("x", 850)
	payload := json.RawMessage(`{"site_id":17,"sale_id":9001,"total":"125000.00","detail":"` + bigField + `"}`)
	if len(payload) < 900 {
		t.Fatalf("stream row payload too small: %d bytes", len(payload))
	}

	pr, pw := io.Pipe()
	var encErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer pw.Close()
		enc := NewEncoder(pw)
		h := testHeader(streamRows)
		if err := enc.WriteHeader(h); err != nil {
			encErr = err
			pw.CloseWithError(err)
			return
		}
		row := testRow()
		row.Row = payload
		for i := 0; i < streamRows; i++ {
			row.C = int64(i + 1)
			row.Seq = int64(i + 1)
			if err := enc.WriteRow(row); err != nil {
				encErr = err
				pw.CloseWithError(err)
				return
			}
		}
		if err := enc.Flush(); err != nil {
			encErr = err
			pw.CloseWithError(err)
			return
		}
	}()

	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	peak := base.HeapInuse

	dec := NewDecoder(pr)
	h, err := dec.Header()
	if err != nil {
		t.Fatalf("Header: %v", err)
	}
	if h.RowCount != streamRows {
		t.Fatalf("header row_count = %d, want %d", h.RowCount, streamRows)
	}
	count := 0
	for {
		row, err := dec.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Next at row %d: %v", count, err)
		}
		count++
		if row.C != int64(count) {
			t.Fatalf("row %d has c=%d", count, row.C)
		}
		if count%10000 == 0 {
			// Live heap after a collection: HeapInuse between collections
			// also counts garbage, which depends on GC timing on the runner.
			runtime.GC()
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			if ms.HeapInuse > peak {
				peak = ms.HeapInuse
			}
		}
	}
	wg.Wait()
	if encErr != nil {
		t.Fatalf("encoder: %v", encErr)
	}
	if count != streamRows {
		t.Fatalf("decoded %d rows, want %d", count, streamRows)
	}
	if peak > base.HeapInuse+maxHeapGrowth {
		t.Fatalf("heap growth %d MiB exceeds %d MiB", (peak-base.HeapInuse)>>20, maxHeapGrowth>>20)
	}
	t.Logf("streamed %d rows, heap baseline=%d MiB peak=%d MiB", count, base.HeapInuse>>20, peak>>20)
}

func BenchmarkWire_EncodeRow(b *testing.B) {
	var sink countingWriter
	enc := NewEncoder(&sink)
	if err := enc.WriteHeader(testHeader(b.N)); err != nil {
		b.Fatal(err)
	}
	row := testRow()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		row.C = int64(i + 1)
		if err := enc.WriteRow(row); err != nil {
			b.Fatal(err)
		}
	}
	if err := enc.Flush(); err != nil {
		b.Fatal(err)
	}
}

type countingWriter struct{ n int64 }

func (w *countingWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	return len(p), nil
}

var _ = fmt.Sprintf
