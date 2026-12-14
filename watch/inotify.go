// Copyright (c) 2019 FOSS contributors of https://github.com/nxadm/tail
// Copyright (c) 2015 HPE Software Inc. All rights reserved.
// Copyright (c) 2013 ActiveState Software Inc. All rights reserved.

package watch

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/nxadm/tail/util"

    "github.com/fsnotify/fsnotify"
	"gopkg.in/tomb.v1"
)

// InotifyFileWatcher uses inotify to monitor file changes.
type InotifyFileWatcher struct {
	Filename string
	Size     int64

	opened os.FileInfo
}

// SetOpenedFile tells the next ChangeEvents call which file the caller has
// open, so it can tell a file replaced at the same path (log rotation) from
// one that was appended to or truncated.
func (fw *InotifyFileWatcher) SetOpenedFile(fi os.FileInfo) {
	fw.opened = fi
}

func NewInotifyFileWatcher(filename string) *InotifyFileWatcher {
	fw := &InotifyFileWatcher{Filename: filepath.Clean(filename)}
	return fw
}

func (fw *InotifyFileWatcher) BlockUntilExists(t *tomb.Tomb) error {
	err := WatchCreate(fw.Filename)
	if err != nil {
		return err
	}
	defer RemoveWatchCreate(fw.Filename)

	// Do a real check now as the file might have been created before
	// calling `WatchFlags` above.
	if _, err = os.Stat(fw.Filename); !os.IsNotExist(err) {
		// file exists, or stat returned an error.
		return err
	}

	events := Events(fw.Filename)

	for {
		select {
		case evt, ok := <-events:
			if !ok {
				return fmt.Errorf("inotify watcher has been closed")
			}
			evtName, err := filepath.Abs(evt.Name)
			if err != nil {
				return err
			}
			fwFilename, err := filepath.Abs(fw.Filename)
			if err != nil {
				return err
			}
			if evtName == fwFilename {
				return nil
			}
		case <-t.Dying():
			return tomb.ErrDying
		}
	}
	panic("unreachable")
}

func (fw *InotifyFileWatcher) ChangeEvents(t *tomb.Tomb, pos int64) (*FileChanges, error) {
	changes := NewFileChanges()
	opened := fw.opened
	fw.opened = nil

	// gone reports whether the path no longer names the file the caller
	// has open: it was deleted, or moved away and possibly replaced by a
	// new file, as log rotation does. The caller must then reopen it.
	gone := func(fi os.FileInfo, err error) bool {
		if err != nil {
			return os.IsNotExist(err)
		}
		return opened != nil && !os.SameFile(opened, fi)
	}

	for attempt := 1; ; attempt++ {
		err := Watch(fw.Filename)
		if err == nil {
			break
		}
		// The file can be moved away between the caller's last read and
		// this watch. That is a deletion to the caller, not a failure.
		if gone(os.Stat(fw.Filename)) {
			changes.NotifyDeleted()
			return changes, nil
		}
		// The same file can be back by now (a rotation that was undone):
		// try again before giving up on the tail.
		if attempt == 3 {
			return nil, err
		}
	}

	// The caller read up to pos before this watch existed, so a write, a
	// truncation, a deletion or a rotation that happened in between produced
	// no event. Without this check that change is not seen until the file
	// changes again, which for a quiet log can be never.
	fw.Size = pos
	fi, err := os.Stat(fw.Filename)
	switch {
	case gone(fi, err):
		// The watch may be on either the old or the new file: drop it
		// rather than let it report the same change a second time.
		RemoveWatch(fw.Filename)
		changes.NotifyDeleted()
		return changes, nil
	case err != nil:
		// Leave it to the event loop.
	case fi.Size() < pos:
		// The event loop compares against fw.Size: start it from the
		// truncated size, or the next write looks like another truncation.
		fw.Size = fi.Size()
		changes.NotifyTruncated()
	case fi.Size() > pos:
		changes.NotifyModified()
	}

	go func() {

		events := Events(fw.Filename)

		for {
			prevSize := fw.Size

			var evt fsnotify.Event
			var ok bool

			select {
			case evt, ok = <-events:
				if !ok {
					RemoveWatch(fw.Filename)
					return
				}
			case <-t.Dying():
				RemoveWatch(fw.Filename)
				return
			}

			switch {
			case evt.Op&fsnotify.Remove == fsnotify.Remove:
				fallthrough

			case evt.Op&fsnotify.Rename == fsnotify.Rename:
				RemoveWatch(fw.Filename)
				changes.NotifyDeleted()
				return

			//With an open fd, unlink(fd) - inotify returns IN_ATTRIB (==fsnotify.Chmod)
			case evt.Op&fsnotify.Chmod == fsnotify.Chmod:
				fallthrough

			case evt.Op&fsnotify.Write == fsnotify.Write:
				fi, err := os.Stat(fw.Filename)
				if err != nil {
					if os.IsNotExist(err) {
						RemoveWatch(fw.Filename)
						changes.NotifyDeleted()
						return
					}
					// XXX: report this error back to the user
					util.Fatal("Failed to stat file %v: %v", fw.Filename, err)
				}
				// The stat is of the path. If another file was moved
				// over it (the old one only gets an attribute event while
				// it is open), the open file was replaced, not truncated
				// or extended: report it like a rename.
				if opened != nil && !os.SameFile(opened, fi) {
					RemoveWatch(fw.Filename)
					changes.NotifyDeleted()
					return
				}
				fw.Size = fi.Size()

				if prevSize > 0 && prevSize > fw.Size {
					changes.NotifyTruncated()
				} else {
					changes.NotifyModified()
				}
				prevSize = fw.Size
			}
		}
	}()

	return changes, nil
}
