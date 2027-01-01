package erofs_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"testing"

	erofs "github.com/erofs/go-erofs"
)

// TestWriterIno compares Ino with what the written image reports for every
// path in it.
func TestWriterIno(t *testing.T) {
	var buf testBuffer
	w := erofs.Create(&buf)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	file := func(name string, size int) {
		t.Helper()
		f, err := w.Create(name)
		must(err)
		_, err = f.Write(make([]byte, size))
		must(err)
		must(f.Close())
	}
	// Directories of several blocks, and files with data inline and in
	// blocks, so that the numbers are not simply consecutive.
	for d := range 3 {
		must(w.Mkdir(fmt.Sprintf("/dir%d", d), 0o755))
		for i := range 300 {
			file(fmt.Sprintf("/dir%d/file-with-a-longer-name-%03d", d, i), i*40)
		}
	}
	must(w.CreateHole("/dir0/hole", 1<<30))
	must(w.Setxattr("/dir0/hole", "user.test", "value"))
	must(w.Symlink("dir0/hole", "/link"))
	must(w.Link("/dir2/file-with-a-longer-name-007", "/dir0/alias"))
	must(w.Link("/dir2/file-with-a-longer-name-007", "/removed-alias"))
	must(w.Remove("/removed-alias"))
	// The first name of an inode may go while another keeps it.
	must(w.Link("/dir1/file-with-a-longer-name-009", "/survivor"))
	must(w.Remove("/dir1/file-with-a-longer-name-009"))

	if _, err := w.Ino("/link"); err == nil {
		t.Error("Ino before Close: got no error")
	}
	must(w.Close())

	img, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	must(err)
	seen := 0
	must(fs.WalkDir(img, ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		got, err := w.Ino(p)
		if err != nil {
			return err
		}
		if want := uint64(info.Sys().(*erofs.Stat).Ino); got != want {
			t.Errorf("Ino(%q) = %d, want %d", p, got, want)
		}
		seen++
		return nil
	}))
	if want := 1 + 3 + 900 + 4 - 1; seen != want {
		t.Errorf("paths in the image: got %d, want %d", seen, want)
	}

	original, err := w.Ino("/dir2/file-with-a-longer-name-007")
	must(err)
	if alias, err := w.Ino("dir0/alias"); err != nil || alias != original {
		t.Errorf("Ino of a hard link = %d, %v, want %d", alias, err, original)
	}
	for _, p := range []string{"/missing", "/removed-alias"} {
		if _, err := w.Ino(p); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Ino(%q): got %v, want %v", p, err, fs.ErrNotExist)
		}
	}
}

// failingWriter accepts only the first n bytes of an image.
type failingWriter struct{ n int }

func (w *failingWriter) Write(p []byte) (int, error) {
	if len(p) > w.n {
		return 0, errors.New("refused")
	}
	w.n -= len(p)
	return len(p), nil
}

// TestWriterInoAfterFailedClose: an image that was not written has no inode
// numbers.
func TestWriterInoAfterFailedClose(t *testing.T) {
	w := erofs.Create(&failingWriter{n: 1024})
	if err := w.Close(); err == nil {
		t.Fatal("Close: got no error")
	}
	if _, err := w.Ino("/"); err == nil {
		t.Error("Ino after a failed Close: got no error")
	}
}
