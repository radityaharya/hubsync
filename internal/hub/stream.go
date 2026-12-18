package hub

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"time"
)

// streamGrace is the initial allowance for a stream before any bytes move, and
// the added slack on top of the minimum-throughput credit. It is capped by the
// configured maximum stream duration.
const streamGrace = 5 * time.Second

// errStreamSlow marks a read/write aborted by the stream deadline watchdog.
var errStreamSlow = errors.New("hub: stream deadline exceeded")

const (
	abortReasonSlow        = "slow"
	abortReasonMaxDuration = "max_duration"
	abortReasonError       = "error"
)

func isDeadlineError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

type deadlineTracker struct {
	start          time.Time
	maxDuration    time.Duration
	minBytesPerSec int64
	grace          time.Duration

	lastDeadline time.Time
	reason       string
	timedOut     bool
}

func newDeadlineTracker(start time.Time, maxDuration time.Duration, minBytesPerSec int64) deadlineTracker {
	grace := streamGrace
	if maxDuration > 0 && maxDuration < grace {
		grace = maxDuration
	}
	return deadlineTracker{
		start:          start,
		maxDuration:    maxDuration,
		minBytesPerSec: minBytesPerSec,
		grace:          grace,
	}
}

// deadlineFor returns the deadline for a stream that has moved bytes so far,
// including the current operation's expected bytes. The deadline is the
// earlier of start+maxDuration and start+grace+(bytes/rate).
func (d *deadlineTracker) deadlineFor(bytes int64, now time.Time) (time.Time, string) {
	maxDL := now
	if d.maxDuration > 0 {
		maxDL = d.start.Add(d.maxDuration)
	}
	if d.minBytesPerSec <= 0 {
		d.lastDeadline, d.reason = maxDL, abortReasonMaxDuration
		return d.lastDeadline, d.reason
	}
	if bytes < 0 {
		bytes = 0
	}
	secs := time.Duration(bytes / d.minBytesPerSec)
	rem := bytes % d.minBytesPerSec
	frac := time.Duration(float64(rem) / float64(d.minBytesPerSec) * float64(time.Second))
	allowed := d.grace + secs*time.Second + frac
	dl := d.start.Add(allowed)
	reason := abortReasonSlow
	if d.maxDuration > 0 && !dl.Before(maxDL) {
		dl = maxDL
		reason = abortReasonMaxDuration
	}
	d.lastDeadline, d.reason = dl, reason
	return dl, reason
}

func (d *deadlineTracker) noteError(err error) error {
	if err == nil {
		return nil
	}
	if isDeadlineError(err) {
		d.timedOut = true
		if d.reason == "" {
			d.reason = abortReasonSlow
		}
		return fmt.Errorf("%w: %w", errStreamSlow, err)
	}
	return err
}

// readWatchdog updates the connection read deadline from progress while a push
// body is read. Progress on the raw wire bytes (before decompression) counts;
// a client that stalls or sends too slowly hits its deadline and the read
// fails, releasing the handler without ever taking an apply slot.
type readWatchdog struct {
	r       io.Reader
	rc      *http.ResponseController
	tracker deadlineTracker
	n       int64
}

func newReadWatchdog(w http.ResponseWriter, r io.Reader, start time.Time, maxDuration time.Duration, minBytesPerSec int64) *readWatchdog {
	return &readWatchdog{
		r:       r,
		rc:      http.NewResponseController(w),
		tracker: newDeadlineTracker(start, maxDuration, minBytesPerSec),
	}
}

func (w *readWatchdog) Read(p []byte) (int, error) {
	dl, _ := w.tracker.deadlineFor(w.n, time.Now())
	_ = w.rc.SetReadDeadline(dl)
	n, err := w.r.Read(p)
	w.n += int64(n)
	if err != nil {
		if werr := w.tracker.noteError(err); werr != err {
			return n, werr
		}
	}
	return n, err
}

func (w *readWatchdog) Close() error {
	if c, ok := w.r.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

func (w *readWatchdog) abortReason() string {
	if w.tracker.timedOut {
		if w.tracker.reason != "" {
			return w.tracker.reason
		}
		return abortReasonSlow
	}
	return ""
}

// writeWatchdog updates the connection write deadline from progress while a
// pull batch streams to the agent. A client that stops reading eventually
// blocks in Write/Flush until the deadline expires, which aborts the stream
// and rolls back the repeatable-read transaction.
type writeWatchdog struct {
	w       http.ResponseWriter
	rc      *http.ResponseController
	tracker deadlineTracker
	n       int64
}

func newWriteWatchdog(w http.ResponseWriter, start time.Time, maxDuration time.Duration, minBytesPerSec int64) *writeWatchdog {
	ww := &writeWatchdog{
		w:       w,
		rc:      http.NewResponseController(w),
		tracker: newDeadlineTracker(start, maxDuration, minBytesPerSec),
	}
	ww.arm(0)
	return ww
}

func (w *writeWatchdog) arm(extra int64) {
	dl, reason := w.tracker.writeDeadlineFor(extra, time.Now())
	w.tracker.lastDeadline, w.tracker.reason = dl, reason
	_ = w.rc.SetWriteDeadline(dl)
}

// writeDeadlineFor bounds one write by grace plus the time its pending bytes
// need at the minimum rate, capped by the overall stream max duration. Unlike
// the read path, server-side query time before the write does not consume the
// client's credited window.
func (d *deadlineTracker) writeDeadlineFor(pending int64, now time.Time) (time.Time, string) {
	maxDL := now
	if d.maxDuration > 0 {
		maxDL = d.start.Add(d.maxDuration)
	}
	if d.minBytesPerSec <= 0 {
		return maxDL, abortReasonMaxDuration
	}
	if pending < 0 {
		pending = 0
	}
	credit := time.Duration(pending/int64(d.minBytesPerSec)) * time.Second
	rem := pending % int64(d.minBytesPerSec)
	credit += time.Duration(float64(rem) / float64(d.minBytesPerSec) * float64(time.Second))
	dl := now.Add(d.grace + credit)
	reason := abortReasonSlow
	if d.maxDuration > 0 && !dl.Before(maxDL) {
		dl = maxDL
		reason = abortReasonMaxDuration
	}
	return dl, reason
}

func (w *writeWatchdog) Write(p []byte) (int, error) {
	w.arm(int64(len(p)))
	n, err := w.w.Write(p)
	w.n += int64(n)
	if err != nil {
		if werr := w.tracker.noteError(err); werr != err {
			return n, werr
		}
	}
	return n, err
}

func (w *writeWatchdog) Flush() {
	w.arm(0)
	if f, ok := w.w.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *writeWatchdog) abortReason() string {
	if w.tracker.timedOut {
		if w.tracker.reason != "" {
			return w.tracker.reason
		}
		return abortReasonSlow
	}
	return ""
}
