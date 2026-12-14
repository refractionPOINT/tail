package watch

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"gopkg.in/tomb.v1"
)

// A tail reads to EOF and only then asks for change events. Changes made in
// between must still be reported, or the tail waits until the next write.
func TestChangeEventsReportsChangesBeforeWatch(t *testing.T) {
	cases := []struct {
		name    string
		content string
		pos     int64
		want    func(*FileChanges) chan bool
	}{
		{"appended", "line1\nline2\n", 6, func(c *FileChanges) chan bool { return c.Modified }},
		{"truncated", "x\n", 6, func(c *FileChanges) chan bool { return c.Truncated }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "test.log")
			if err := os.WriteFile(name, []byte(tc.content), 0644); err != nil {
				t.Fatal(err)
			}

			var tmb tomb.Tomb
			defer tmb.Done()
			defer tmb.Kill(nil)
			changes, err := NewInotifyFileWatcher(name).ChangeEvents(&tmb, tc.pos)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-tc.want(changes):
			case <-time.After(5 * time.Second):
				t.Fatalf("%s change not reported", tc.name)
			}
		})
	}
}

// A file rotated away after the last read cannot be watched any more. That
// is a deletion for the caller (which reopens the file), not an error that
// ends the tail.
func TestChangeEventsReportsFileGoneBeforeWatch(t *testing.T) {
	name := filepath.Join(t.TempDir(), "test.log")
	var tmb tomb.Tomb
	defer tmb.Done()
	defer tmb.Kill(nil)
	changes, err := NewInotifyFileWatcher(name).ChangeEvents(&tmb, 6)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-changes.Deleted:
	default:
		t.Fatal("missing file not reported as deleted")
	}
	if Events(name) != nil {
		t.Fatal("failed watch left its event channel behind")
	}

	// The failed watch left nothing behind: once the file is back it is
	// watched normally.
	if err := os.WriteFile(name, []byte("line1\n"), 0644); err != nil {
		t.Fatal(err)
	}
	changes, err = NewInotifyFileWatcher(name).ChangeEvents(&tmb, 6)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(name, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString("line2\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changes.Modified:
	case <-time.After(5 * time.Second):
		t.Fatal("write not reported after the file came back")
	}
}

// Rotation renames the file and creates a new one at the same path. If that
// happens before the watch, the caller must reopen exactly once: reported as
// a deletion, not also as a truncation of the new, shorter file.
// After a truncation reported up front, a later write that leaves the file
// still shorter than the old position is a modification, not a second
// truncation (which would make the tail read the file again from the start).
func TestChangeEventsAfterEarlyTruncation(t *testing.T) {
	name := filepath.Join(t.TempDir(), "test.log")
	if err := os.WriteFile(name, []byte("x\n"), 0644); err != nil {
		t.Fatal(err)
	}
	var tmb tomb.Tomb
	defer tmb.Done()
	defer tmb.Kill(nil)
	changes, err := NewInotifyFileWatcher(name).ChangeEvents(&tmb, 100)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-changes.Truncated:
	default:
		t.Fatal("truncation not reported")
	}

	f, err := os.OpenFile(name, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString("y\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changes.Modified:
	case <-changes.Truncated:
		t.Fatal("write after the truncation reported as another truncation")
	case <-time.After(5 * time.Second):
		t.Fatal("write after the truncation not reported")
	}
}

func TestChangeEventsReportsReplacedFileOnce(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "test.log")
	if err := os.WriteFile(name, []byte("line1\nline2\n"), 0644); err != nil {
		t.Fatal(err)
	}
	opened, err := os.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(name, name+".1"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte("new\n"), 0644); err != nil {
		t.Fatal(err)
	}

	var tmb tomb.Tomb
	defer tmb.Done()
	defer tmb.Kill(nil)
	fw := NewInotifyFileWatcher(name)
	fw.SetOpenedFile(opened)
	changes, err := fw.ChangeEvents(&tmb, 12)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-changes.Deleted:
	default:
		t.Fatal("replaced file not reported as deleted")
	}
	select {
	case <-changes.Truncated:
		t.Fatal("replaced file also reported as truncated")
	case <-changes.Modified:
		t.Fatal("replaced file also reported as modified")
	default:
	}

	// The opened file only applies to that one call.
	changes, err = fw.ChangeEvents(&tmb, 4)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-changes.Deleted:
		t.Fatal("unchanged file reported as deleted")
	default:
	}
}

func TestChangeEventsQuietWhenUnchanged(t *testing.T) {
	name := filepath.Join(t.TempDir(), "test.log")
	if err := os.WriteFile(name, []byte("line1\n"), 0644); err != nil {
		t.Fatal(err)
	}
	var tmb tomb.Tomb
	defer tmb.Done()
	defer tmb.Kill(nil)
	changes, err := NewInotifyFileWatcher(name).ChangeEvents(&tmb, 6)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-changes.Modified:
		t.Fatal("modification reported for an unchanged file")
	case <-changes.Truncated:
		t.Fatal("truncation reported for an unchanged file")
	case <-changes.Deleted:
		t.Fatal("deletion reported for an unchanged file")
	default:
	}

	f, err := os.OpenFile(name, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString("line2\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-changes.Modified:
	case <-time.After(5 * time.Second):
		t.Fatal("write after the watch not reported")
	}
}
