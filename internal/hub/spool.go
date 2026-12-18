package hub

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
)

// defaultSpoolMemoryLimit is the largest decoded batch kept in memory before
// spilling to a temp file. It bounds memory per concurrent push request.
const defaultSpoolMemoryLimit = 1 << 20

// pushSpool buffers a decompressed push body, keeping small batches in memory
// and spilling larger ones to a bounded temp file in dir. The same bytes are
// read twice: once to validate the header before admission and once by the
// applier from the spool.
type pushSpool struct {
	dir     string
	maxMem  int64
	mem     bytes.Buffer
	file    *os.File
	written int64
}

func newPushSpool(dir string) *pushSpool {
	if dir == "" {
		dir = os.TempDir()
	}
	return &pushSpool{dir: dir, maxMem: defaultSpoolMemoryLimit}
}

func (s *pushSpool) Write(p []byte) (int, error) {
	if s.file == nil && s.written+int64(len(p)) <= s.maxMem {
		n, err := s.mem.Write(p)
		s.written += int64(n)
		return n, err
	}
	if s.file == nil {
		f, err := os.CreateTemp(s.dir, "hubsync-push-*.spool")
		if err != nil {
			return 0, fmt.Errorf("hub: create push spool: %w", err)
		}
		s.file = f
		if s.mem.Len() > 0 {
			if _, err := s.file.Write(s.mem.Bytes()); err != nil {
				_ = s.cleanup()
				return 0, fmt.Errorf("hub: spill push spool: %w", err)
			}
		}
		s.mem.Reset()
	}
	n, err := s.file.Write(p)
	s.written += int64(n)
	if err != nil {
		return n, fmt.Errorf("hub: write push spool: %w", err)
	}
	return n, nil
}

func (s *pushSpool) ByteLen() int64 { return s.written }

// Reader returns a fresh independent reader over the spooled bytes.
func (s *pushSpool) Reader() (io.Reader, error) {
	if s.file == nil {
		return bytes.NewReader(s.mem.Bytes()), nil
	}
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("hub: seek push spool: %w", err)
	}
	return s.file, nil
}

func (s *pushSpool) cleanup() error {
	var err error
	if s.file != nil {
		name := s.file.Name()
		if cerr := s.file.Close(); cerr != nil && err == nil {
			err = cerr
		}
		if rerr := os.Remove(name); rerr != nil && !errors.Is(rerr, os.ErrNotExist) && err == nil {
			err = rerr
		}
		s.file = nil
	}
	return err
}
