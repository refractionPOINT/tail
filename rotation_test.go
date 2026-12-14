package tail

import (
	"fmt"
	"testing"
	"time"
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
	defer tail.Cleanup()

	stopped := make(chan struct{})
	go func() {
		tail.StopAtEOF()
		close(stopped)
	}()
	<-tail.Dying()

	got := 0
	for l := range tail.Lines {
		if want := fmt.Sprintf("line%d", got); l.Text != want {
			t.Fatalf("got line %q, want %q", l.Text, want)
		}
		got++
	}
	<-stopped
	if got != n {
		t.Fatalf("got %d lines, want %d", got, n)
	}
}
