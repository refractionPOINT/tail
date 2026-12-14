package tail

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nxadm/tail/ratelimiter"
)

func nextLine(t *testing.T, tail *Tail) string {
	t.Helper()
	select {
	case l, ok := <-tail.Lines:
		if !ok {
			t.Fatalf("tail ended early: %v", tail.Err())
		}
		return l.Text
	case <-time.After(5 * time.Second):
		t.Fatal("no line within 5s")
	}
	return ""
}

func expectLines(t *testing.T, tail *Tail, want ...string) {
	t.Helper()
	for _, w := range want {
		if got := nextLine(t, tail); got != w {
			t.Fatalf("got line %q, want %q", got, w)
		}
	}
}

func expectNoLine(t *testing.T, tail *Tail) {
	t.Helper()
	select {
	case l, ok := <-tail.Lines:
		if ok {
			t.Fatalf("unexpected line %q", l.Text)
		}
	case <-time.After(200 * time.Millisecond):
	}
}

// After a rotation the writer can keep appending to the renamed file until
// it switches to the new one. Those lines are read before the new file.
func TestRotationReadsOldFileToTheEnd(t *testing.T) {
	for _, completeLines := range []bool{false, true} {
		t.Run(fmt.Sprintf("CompleteLines=%v", completeLines), func(t *testing.T) {
			tailTest, cleanup := NewTailTest("rotation-drain", t)
			defer cleanup()
			tailTest.CreateFile("test.log", "a\n")
			tail := tailTest.StartTail("test.log", Config{Follow: true, ReOpen: true, MustExist: true, CompleteLines: completeLines})
			defer tail.Cleanup()
			defer tail.Stop()
			expectLines(t, tail, "a")

			tailTest.RenameFile("test.log", "test.log.1")
			tailTest.AppendFile("test.log.1", "b\n")
			tailTest.CreateFile("test.log", "c\n")
			expectLines(t, tail, "b", "c")

			tailTest.AppendFile("test.log", "d\n")
			expectLines(t, tail, "d")
			expectNoLine(t, tail)
		})
	}
}

// Cleanup after Stop must not leave a later tail on the same path without a
// watch.
func TestCleanupAfterStopKeepsNextTailWatching(t *testing.T) {
	tailTest, cleanup := NewTailTest("cleanup-after-stop", t)
	defer cleanup()
	tailTest.CreateFile("test.log", "a\n")

	first := tailTest.StartTail("test.log", Config{Follow: true, ReOpen: true, MustExist: true})
	expectLines(t, first, "a")
	first.Stop()
	first.Cleanup()

	second := tailTest.StartTail("test.log", Config{Follow: true, ReOpen: true, MustExist: true})
	defer second.Cleanup()
	defer second.Stop()
	expectLines(t, second, "a")
	tailTest.AppendFile("test.log", "b\n")
	expectLines(t, second, "b")
	// By now the second tail has registered its watch, so this line can
	// only arrive through it.
	tailTest.AppendFile("test.log", "c\n")
	expectLines(t, second, "c")
}

// StopAtEOF delivers every line up to the end of the file, even when the
// consumer only starts reading after the stop was requested.
func TestStopAtEOFDeliversEveryLine(t *testing.T) {
	tailTest, cleanup := NewTailTest("stop-at-eof-all", t)
	defer cleanup()
	const n = 200
	content := ""
	for i := 0; i < n; i++ {
		content += fmt.Sprintf("line%d\n", i)
	}
	tailTest.CreateFile("test.log", content)
	tail := tailTest.StartTail("test.log", Config{Follow: true, MustExist: true})
	// Unblocks the tail if the test fails before reading every line.
	defer tail.Stop()

	stopped := make(chan struct{})
	go func() {
		tail.StopAtEOF()
		close(stopped)
	}()
	waitOrFail(t, tail.Dying(), "tail did not start stopping")

	deadline := time.After(10 * time.Second)
	got := 0
	for done := false; !done; {
		select {
		case l, ok := <-tail.Lines:
			if !ok {
				done = true
				break
			}
			if want := fmt.Sprintf("line%d", got); l.Text != want {
				t.Fatalf("got line %q, want %q", l.Text, want)
			}
			got++
		case <-deadline:
			t.Fatalf("Lines not closed within 10s, got %d lines", got)
		}
	}
	waitOrFail(t, stopped, "StopAtEOF did not return")
	if got != n {
		t.Fatalf("got %d lines, want %d", got, n)
	}
}

func waitOrFail(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatal(msg + " within 10s")
	}
}

// A consumer that stops reading can still end a StopAtEOF with Stop.
func TestStopEndsStopAtEOFWithUnreadLines(t *testing.T) {
	tailTest, cleanup := NewTailTest("stop-ends-stop-at-eof", t)
	defer cleanup()
	tailTest.CreateFile("test.log", "a\nb\nc\n")
	tail := tailTest.StartTail("test.log", Config{Follow: true, MustExist: true})

	atEOF := make(chan struct{})
	go func() {
		tail.StopAtEOF()
		close(atEOF)
	}()
	waitOrFail(t, tail.Dying(), "tail did not start stopping")

	stopped := make(chan struct{})
	go func() {
		tail.Stop()
		close(stopped)
	}()
	waitOrFail(t, stopped, "Stop did not return")
	waitOrFail(t, atEOF, "StopAtEOF did not return")
}

// Moving another file over the tailed path replaces the file. The open file
// only gets an attribute change (it is still open), and the path now names a
// shorter file. That is a rotation: the new file is read, and the old one is
// not read again from the start.
func TestFileMovedOverPathIsReadOnce(t *testing.T) {
	tailTest, cleanup := NewTailTest("moved-over", t)
	defer cleanup()
	tailTest.CreateFile("test.log", "a\nb\n")
	tail := tailTest.StartTail("test.log", Config{Follow: true, ReOpen: true, MustExist: true})
	defer tail.Stop()
	expectLines(t, tail, "a", "b")
	// After this line the tail usually has its watch registered, so the
	// move below is mostly seen by the watch's event loop; when it lands
	// before the watch, the watch setup handles it. Both must read the
	// new file once.
	tailTest.AppendFile("test.log", "b2\n")
	expectLines(t, tail, "b2")

	tailTest.CreateFile("next.log", "c\n")
	tailTest.RenameFile("next.log", "test.log")
	expectLines(t, tail, "c")
	tailTest.AppendFile("test.log", "d\n")
	expectLines(t, tail, "d")
	expectNoLine(t, tail)
}

// Stop after StopAtEOF gives up the remaining lines at once instead of
// reading them to the end of the file first.
func TestStopAfterStopAtEOFGivesUpBacklog(t *testing.T) {
	tailTest, cleanup := NewTailTest("stop-after-stop-at-eof", t)
	defer cleanup()
	const n = 100000
	var b strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "line%d\n", i)
	}
	tailTest.CreateFile("test.log", b.String())
	tail := tailTest.StartTail("test.log", Config{Follow: true, MustExist: true})
	defer tail.Stop()
	expectLines(t, tail, "line0")

	atEOF := make(chan struct{})
	go func() {
		tail.StopAtEOF()
		close(atEOF)
	}()
	waitOrFail(t, tail.Dying(), "tail did not start stopping")
	stopped := make(chan struct{})
	go func() {
		tail.Stop()
		close(stopped)
	}()
	waitOrFail(t, stopped, "Stop did not return")
	waitOrFail(t, atEOF, "StopAtEOF did not return")
	// line0 was taken and line1 was waiting for the consumer when Stop
	// was called; nothing after it is read.
	if tail.lineNum > 2 {
		t.Fatalf("read %d lines, want at most 2 (line0 taken, line1 pending) after Stop", tail.lineNum)
	}
}

// Stop ends a tail that waits to hand over the rate limiter's cooloff
// notice to a consumer that no longer reads.
func TestStopDuringRateLimitCooloff(t *testing.T) {
	tailTest, cleanup := NewTailTest("stop-during-cooloff", t)
	defer cleanup()
	tailTest.CreateFile("test.log", "a\nb\nc\nd\n")
	tail := tailTest.StartTail("test.log", Config{
		Follow:      true,
		MustExist:   true,
		RateLimiter: ratelimiter.NewLeakyBucket(1, time.Hour),
	})
	defer tail.Stop()
	// The bucket holds one line: the next one overflows it and the tail
	// then waits to send the cooloff notice, which is never read.
	expectLines(t, tail, "a", "b")

	stopped := make(chan struct{})
	go func() {
		tail.Stop()
		close(stopped)
	}()
	waitOrFail(t, stopped, "Stop did not return")
}
