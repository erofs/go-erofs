package erofs_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"testing/fstest"
	"time"

	erofs "github.com/erofs/go-erofs"
	"github.com/erofs/go-erofs/internal/builder"
	"github.com/erofs/go-erofs/internal/disk"
	"github.com/erofs/go-erofs/internal/erofstest"
)

// TestCreateFSSpool exercises spool mode: CreateFS without a data file.
func TestCreateFSSpool(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	// Create a regular file.
	f, err := fsys.Create("/hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("hello world\n")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Create a directory and a file inside it.
	if err := fsys.Mkdir("/subdir", 0o755); err != nil {
		t.Fatal(err)
	}
	f2, err := fsys.Create("/subdir/nested.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f2.Write([]byte("nested\n")); err != nil {
		t.Fatal(err)
	}
	if err := f2.Close(); err != nil {
		t.Fatal(err)
	}

	// Create a symlink.
	if err := fsys.Symlink("hello.txt", "/link"); err != nil {
		t.Fatal(err)
	}

	// Create an empty file.
	f3, err := fsys.Create("/empty")
	if err != nil {
		t.Fatal(err)
	}
	if err := f3.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())

	// Read back the image.
	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	erofstest.CheckFile(t, efs, "hello.txt", "hello world\n")
	erofstest.CheckFile(t, efs, "subdir/nested.txt", "nested\n")
	erofstest.CheckFile(t, efs, "empty", "")
	erofstest.CheckSymlink(t, efs, "link", "hello.txt")
	erofstest.CheckDirEntries(t, efs, ".", []string{"empty", "hello.txt", "link", "subdir"})
	erofstest.CheckDirEntries(t, efs, "subdir", []string{"nested.txt"})
}

// TestCreateFSNonSeekable writes an image to an io.Writer that cannot seek
// and already holds data, and checks that the image follows that data and
// matches the image written to a seekable buffer.
func TestCreateFSNonSeekable(t *testing.T) {
	build := func(out io.Writer) {
		t.Helper()
		fsys := erofs.Create(out)
		f, err := fsys.Create("/dir/file.txt")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(bytes.Repeat([]byte("streamed "), 1000)); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := fsys.Symlink("dir/file.txt", "/link"); err != nil {
			t.Fatal(err)
		}
		if err := fsys.Close(); err != nil {
			t.Fatal("Close:", err)
		}
	}

	var seekable testBuffer
	build(&seekable)

	prefix := []byte("not part of the image")
	stream := bytes.NewBuffer(slices.Clone(prefix))
	build(stream)

	got := stream.Bytes()
	if !bytes.Equal(got[:len(prefix)], prefix) {
		t.Fatal("data before the image was overwritten")
	}
	img := got[len(prefix):]
	if !bytes.Equal(img, seekable.Bytes()) {
		t.Fatal("image written to a stream differs from the image written to a seekable buffer")
	}

	erofstest.FsckErofsBytes(t, img)
	efs, err := erofs.Open(bytes.NewReader(img))
	if err != nil {
		t.Fatal("EroFS:", err)
	}
	erofstest.CheckFileBytes(t, efs, "dir/file.txt", bytes.Repeat([]byte("streamed "), 1000))
	erofstest.CheckSymlink(t, efs, "link", "dir/file.txt")
}

// TestCreateFSDataFile exercises data file mode (metadata-only).
func TestCreateFSDataFile(t *testing.T) {
	dataPath := filepath.Join(t.TempDir(), "data.bin")
	df, err := os.Create(dataPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = df.Close() }()

	var metaBuf testBuffer
	fsys := erofs.Create(&metaBuf, erofs.WithDataFile(df))

	f, err := fsys.Create("/hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("data file mode\n")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	f2, err := fsys.Create("/big.bin")
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("ABCDEFGH"), 1024) // 8KB
	if _, err := f2.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f2.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	// Re-open data file as ReaderAt for verification.
	dfRead, err := os.Open(dataPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dfRead.Close() }()

	efs, err := erofs.Open(bytes.NewReader(metaBuf.Bytes()), erofs.WithExtraDevices(dfRead))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	erofstest.CheckFile(t, efs, "hello.txt", "data file mode\n")
	erofstest.CheckFileBytes(t, efs, "big.bin", data)
}

// TestCreateFSDeviceTable verifies that the superblock's device table offset
// leads to the data file's block count, in the image and in a metadata-only
// copy of it.
func TestCreateFSDeviceTable(t *testing.T) {
	df, err := os.Create(filepath.Join(t.TempDir(), "data.bin"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = df.Close() }()
	var metaBuf testBuffer
	fsys := erofs.Create(&metaBuf, erofs.WithDataFile(df))
	f, err := fsys.Create("/file.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, 3*4096+1)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	deviceBlocks := func(t *testing.T, img []byte) uint32 {
		t.Helper()
		var sb disk.SuperBlock
		if _, err := binary.Decode(img[disk.SuperBlockOffset:], binary.LittleEndian, &sb); err != nil {
			t.Fatal(err)
		}
		var dev disk.DeviceSlot
		off := int(sb.DevtSlotOff) * disk.SizeDeviceSlot
		if _, err := binary.Decode(img[off:], binary.LittleEndian, &dev); err != nil {
			t.Fatal(err)
		}
		return dev.Blocks
	}
	if got := deviceBlocks(t, metaBuf.Bytes()); got != 4 {
		t.Errorf("device blocks = %d, want 4", got)
	}

	efs, err := erofs.Open(bytes.NewReader(metaBuf.Bytes()), erofs.WithExtraDevices(df))
	if err != nil {
		t.Fatal("Open:", err)
	}
	var out testBuffer
	w := erofs.Create(&out)
	if err := w.CopyFrom(efs, erofs.MetadataOnly()); err != nil {
		t.Fatal("CopyFrom:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}
	if got := deviceBlocks(t, out.Bytes()); got != 4 {
		t.Errorf("device blocks after copy = %d, want 4", got)
	}
}

// TestCreateFSMetadata verifies Chmod, Chown, Setxattr, SetMtime.
func TestCreateFSMetadata(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	f, err := fsys.Create("/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("content\n")); err != nil {
		t.Fatal(err)
	}
	if err := f.Chmod(0o755); err != nil {
		t.Fatal(err)
	}
	if err := f.Chown(1000, 2000); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Setxattr("/file.txt", "user.test", "value123"); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Chtimes("/file.txt", time.Time{}, time.Unix(1700000000, 123456789)); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Mkdir("/mydir", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Chmod("/mydir", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Chown("/mydir", 500, 600); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	// Check file metadata.
	st := erofstest.Stat(t, efs, "file.txt")
	if st.Mode.Perm() != 0o755 {
		t.Errorf("file perm: got %o, want 755", st.Mode.Perm())
	}
	if st.UID != 1000 || st.GID != 2000 {
		t.Errorf("file uid/gid: got %d/%d, want 1000/2000", st.UID, st.GID)
	}
	if st.Mtime != 1700000000 {
		t.Errorf("file mtime: got %d, want 1700000000", st.Mtime)
	}
	if st.MtimeNs != 123456789 {
		t.Errorf("file mtimeNs: got %d, want 123456789", st.MtimeNs)
	}
	erofstest.CheckXattrs(t, efs, "file.txt", map[string]string{"user.test": "value123"})

	// Check dir metadata.
	dst := erofstest.Stat(t, efs, "mydir")
	if dst.Mode.Perm() != 0o700 {
		t.Errorf("dir perm: got %o, want 700", dst.Mode.Perm())
	}
	if dst.UID != 500 || dst.GID != 600 {
		t.Errorf("dir uid/gid: got %d/%d, want 500/600", dst.UID, dst.GID)
	}
}

// TestCreateFSMknod verifies char and block device creation.
func TestCreateFSMknod(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	if err := fsys.Mknod("/null", disk.StatTypeChrdev|0o666, 1<<8|3); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mknod("/sda", disk.StatTypeBlkdev|0o660, 8<<8); err != nil { //nolint:staticcheck // minor=0
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	erofstest.CheckDevice(t, efs, "null", fs.ModeDevice|fs.ModeCharDevice, 1<<8|3)
	erofstest.CheckDevice(t, efs, "sda", fs.ModeDevice, 8<<8) //nolint:staticcheck // minor=0
}

// TestCreateFSLargeFile tests a file that spans many blocks and exercises
// the Chunk.Count uint16 split for files > 65535 blocks.
func TestCreateFSLargeFile(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	// 128KB file — enough to span multiple blocks but not absurdly large.
	data := make([]byte, 128*1024)
	for i := range data {
		data[i] = byte(i % 251)
	}

	f, err := fsys.Create("/large.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	erofstest.CheckFileBytes(t, efs, "large.bin", data)
}

// TestCreateFSLargeFileDataFile tests a large file with data file mode,
// including chunk splitting for files > 65535 blocks.
func TestCreateFSLargeFileDataFile(t *testing.T) {
	dataPath := filepath.Join(t.TempDir(), "data.bin")
	df, err := os.Create(dataPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = df.Close() }()

	var metaBuf testBuffer
	fsys := erofs.Create(&metaBuf, erofs.WithDataFile(df))

	// 128KB file.
	data := make([]byte, 128*1024)
	for i := range data {
		data[i] = byte(i % 251)
	}

	f, err := fsys.Create("/large.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	dfRead, err := os.Open(dataPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dfRead.Close() }()

	efs, err := erofs.Open(bytes.NewReader(metaBuf.Bytes()), erofs.WithExtraDevices(dfRead))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	erofstest.CheckFileBytes(t, efs, "large.bin", data)
}

// TestCreateFSErrors tests error cases.
func TestCreateFSErrors(t *testing.T) {
	t.Run("duplicate path", func(t *testing.T) {
		var buf testBuffer
		fsys := erofs.Create(&buf)
		f, err := fsys.Create("/dup.txt")
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		_, err = fsys.Create("/dup.txt")
		if err == nil {
			t.Fatal("expected error for duplicate path")
		}
	})

	t.Run("write after close", func(t *testing.T) {
		var buf testBuffer
		fsys := erofs.Create(&buf)
		f, err := fsys.Create("/file.txt")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("data")); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		_, err = f.Write([]byte("more"))
		if err == nil {
			t.Fatal("expected error writing to closed file")
		}
	})

	t.Run("file double close", func(t *testing.T) {
		var buf testBuffer
		fsys := erofs.Create(&buf)
		f, err := fsys.Create("/file.txt")
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		err = f.Close()
		if err == nil {
			t.Fatal("expected error on double close")
		}
	})

	t.Run("FS double close", func(t *testing.T) {
		var buf testBuffer
		fsys := erofs.Create(&buf)
		if err := fsys.Close(); err != nil {
			t.Fatal(err)
		}
		err := fsys.Close()
		if err == nil {
			t.Fatal("expected error on FS double close")
		}
	})

	t.Run("create after FS close", func(t *testing.T) {
		var buf testBuffer
		fsys := erofs.Create(&buf)
		if err := fsys.Close(); err != nil {
			t.Fatal(err)
		}
		_, err := fsys.Create("/file.txt")
		if err == nil {
			t.Fatal("expected error creating after FS close")
		}
	})
}

// TestCreateFSImplicitDirs verifies that parent directories are created
// implicitly when creating deeply nested files.
func TestCreateFSImplicitDirs(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	f, err := fsys.Create("/a/b/c/deep.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("deep\n")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	erofstest.CheckFile(t, efs, "a/b/c/deep.txt", "deep\n")

	// Verify implicit directories exist.
	for _, dir := range []string{"a", "a/b", "a/b/c"} {
		fi, err := fs.Stat(efs, dir)
		if err != nil {
			t.Errorf("stat %s: %v", dir, err)
			continue
		}
		if !fi.IsDir() {
			t.Errorf("%s: not a directory", dir)
		}
	}
}

// writeFile creates name in w with data.
func writeFile(t *testing.T, w *erofs.Writer, name, data string) {
	t.Helper()
	f, err := w.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// checkDirOwner checks the mode and owner of the directory name.
func checkDirOwner(t *testing.T, fsys fs.FS, name string, mode fs.FileMode, uid, gid uint32) {
	t.Helper()
	info, err := fs.Stat(fsys, name)
	if err != nil {
		t.Fatalf("stat %s: %v", name, err)
	}
	st := info.Sys().(*erofs.Stat)
	if info.Mode() != fs.ModeDir|mode || st.UID != uid || st.GID != gid {
		t.Errorf("%s = %v %d:%d, want %v %d:%d", name, info.Mode(), st.UID, st.GID, fs.ModeDir|mode, uid, gid)
	}
}

// TestCreateFSImplicitDirDefault verifies that an implicit directory takes
// the permission bits and owner of its parent.
func TestCreateFSImplicitDirDefault(t *testing.T) {
	var buf testBuffer
	w := erofs.Create(&buf)
	if err := w.Mkdir("/", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := w.Chown("/", 1000, 1000); err != nil {
		t.Fatal(err)
	}
	writeFile(t, w, "/a/b/file", "a")
	if err := w.Mkdir("/x", 0o750); err != nil {
		t.Fatal(err)
	}
	if err := w.Chown("/x", 5, 6); err != nil {
		t.Fatal(err)
	}
	writeFile(t, w, "/x/y/z/file", "x")
	// Setting metadata makes a directory explicit.
	writeFile(t, w, "/p/file", "p")
	if err := w.Chmod("/p", 0o711); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	checkDirOwner(t, efs, "a", 0o700, 1000, 1000)
	checkDirOwner(t, efs, "a/b", 0o700, 1000, 1000)
	checkDirOwner(t, efs, "x/y", 0o750, 5, 6)
	checkDirOwner(t, efs, "x/y/z", 0o750, 5, 6)
	checkDirOwner(t, efs, "p", 0o711, 0, 0)
}

// TestCreateFSImplicitDirFunc verifies that Close resolves implicit
// directories through WithImplicitDir, parents first.
func TestCreateFSImplicitDirFunc(t *testing.T) {
	var calls []string
	lower := map[string]*erofs.Stat{
		"/":  {Mode: fs.ModeDir | 0o755, UID: 1, GID: 1},
		"/a": {Mode: fs.ModeDir | 0o701, UID: 7, GID: 8, Xattrs: map[string]string{"user.k": "lower", "user.l": "lower"}},
	}
	fn := func(name string) (*erofs.Stat, error) {
		calls = append(calls, name)
		return lower[name], nil
	}

	var buf testBuffer
	w := erofs.Create(&buf, erofs.WithImplicitDir(fn))
	writeFile(t, w, "/a/b/file", "a")
	if err := w.Setxattr("/a", "user.k", "mine"); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	if want := []string{"/", "/a", "/a/b"}; !slices.Equal(calls, want) {
		t.Errorf("calls = %v, want %v", calls, want)
	}
	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	checkDirOwner(t, efs, ".", 0o755, 1, 1)
	checkDirOwner(t, efs, "a", 0o701, 7, 8)
	// Not found by fn: the default from the resolved parent.
	checkDirOwner(t, efs, "a/b", 0o701, 7, 8)
	erofstest.CheckXattrs(t, efs, "a", map[string]string{"user.k": "mine", "user.l": "lower"})
}

// closeCountFS counts the files opened from it that are still open.
type closeCountFS struct {
	fstest.MapFS
	open *int
}

func (f closeCountFS) Open(name string) (fs.File, error) {
	file, err := f.MapFS.Open(name)
	if err != nil {
		return nil, err
	}
	*f.open++
	return closeCountFile{file, f.open}, nil
}

type closeCountFile struct {
	fs.File
	open *int
}

func (f closeCountFile) Close() error {
	*f.open--
	return f.File.Close()
}

// TestCreateFSImplicitDirFuncErrorClosesData verifies that a Close that fails
// in the WithImplicitDir function closes the files retained from CopyFrom.
func TestCreateFSImplicitDirFuncErrorClosesData(t *testing.T) {
	var open int
	src := closeCountFS{
		MapFS: fstest.MapFS{
			"file":     {Data: []byte("data"), Mode: 0o644},
			"dir/file": {Data: []byte("data"), Mode: 0o644},
		},
		open: &open,
	}
	errLookup := errors.New("lookup failed")
	var buf testBuffer
	w := erofs.Create(&buf, erofs.WithImplicitDir(func(string) (*erofs.Stat, error) {
		return nil, errLookup
	}))
	if err := w.CopyFrom(src); err != nil {
		t.Fatal("CopyFrom:", err)
	}
	writeFile(t, w, "/implicit/file", "a")
	if err := w.Close(); !errors.Is(err, errLookup) {
		t.Fatalf("Close = %v, want %v", err, errLookup)
	}
	if open != 0 {
		t.Errorf("%d files open after Close, want 0", open)
	}
}

// TestCreateFSImplicitDirFuncError verifies that Close returns an error from
// the WithImplicitDir function.
func TestCreateFSImplicitDirFuncError(t *testing.T) {
	errLookup := errors.New("lookup failed")
	var buf testBuffer
	w := erofs.Create(&buf, erofs.WithImplicitDir(func(string) (*erofs.Stat, error) {
		return nil, errLookup
	}))
	writeFile(t, w, "/a/file", "a")
	if err := w.Close(); !errors.Is(err, errLookup) {
		t.Fatalf("Close = %v, want %v", err, errLookup)
	}
}

// implicitFS reports the directories in implicit as implicit through their
// fs.FileInfo.
type implicitFS struct {
	fstest.MapFS
	implicit map[string]bool
}

func (f implicitFS) ReadDir(name string) ([]fs.DirEntry, error) {
	des, err := f.MapFS.ReadDir(name)
	for i, de := range des {
		if f.implicit[path.Join(name, de.Name())] {
			des[i] = implicitDirEntry{de}
		}
	}
	return des, err
}

func (f implicitFS) Stat(name string) (fs.FileInfo, error) {
	info, err := f.MapFS.Stat(name)
	if err == nil && f.implicit[name] {
		info = implicitDirInfo{info}
	}
	return info, err
}

type implicitDirEntry struct{ fs.DirEntry }

func (e implicitDirEntry) Info() (fs.FileInfo, error) {
	info, err := e.DirEntry.Info()
	if err != nil {
		return nil, err
	}
	return implicitDirInfo{info}, nil
}

type implicitDirInfo struct{ fs.FileInfo }

func (implicitDirInfo) Implicit() bool { return true }

// TestMergeImplicitDir verifies that an implicit directory from CopyFrom keeps
// an existing directory, and that a missing one is resolved at Close.
func TestMergeImplicitDir(t *testing.T) {
	base := fstest.MapFS{
		".": {Mode: fs.ModeDir | 0o750, Sys: &erofs.Stat{UID: 3, GID: 4, Nlink: 2}},
		"dir": {
			Mode: fs.ModeDir | 0o700,
			Sys:  &erofs.Stat{UID: 1000, GID: 1000, Nlink: 2},
		},
		"dir/old.txt": {Data: []byte("old"), Mode: 0o644},
	}
	overlay := implicitFS{
		MapFS: fstest.MapFS{
			"dir/new.txt":       {Data: []byte("new"), Mode: 0o644},
			"newdir/file.txt":   {Data: []byte("file"), Mode: 0o644},
			"lookedup/file.txt": {Data: []byte("file"), Mode: 0o644},
		},
		implicit: map[string]bool{".": true, "dir": true, "newdir": true, "lookedup": true},
	}

	var buf testBuffer
	w := erofs.Create(&buf, erofs.WithImplicitDir(func(name string) (*erofs.Stat, error) {
		if name == "/lookedup" {
			return &erofs.Stat{Mode: fs.ModeDir | 0o711, UID: 9, GID: 9}, nil
		}
		return nil, nil
	}))
	if err := w.CopyFrom(base); err != nil {
		t.Fatal("CopyFrom base:", err)
	}
	if err := w.CopyFrom(overlay, erofs.Merge()); err != nil {
		t.Fatal("CopyFrom overlay:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("Open:", err)
	}

	erofstest.CheckFile(t, efs, "dir/old.txt", "old")
	erofstest.CheckFile(t, efs, "dir/new.txt", "new")
	erofstest.CheckFile(t, efs, "newdir/file.txt", "file")
	checkDirOwner(t, efs, "dir", 0o700, 1000, 1000)
	checkDirOwner(t, efs, "newdir", 0o750, 3, 4)
	checkDirOwner(t, efs, "lookedup", 0o711, 9, 9)
}

// TestMergeImplicitDirStat verifies that a missing implicit directory from
// CopyFrom keeps the mtime and xattrs of its *erofs.Stat, that its xattrs take
// precedence over those from the WithImplicitDir function, that the source's
// xattrs are not modified, and that its link count is computed from the tree.
func TestMergeImplicitDirStat(t *testing.T) {
	srcXattrs := map[string]string{"user.k": "src"}
	src := implicitFS{
		MapFS: fstest.MapFS{
			"kept":          {Mode: fs.ModeDir | 0o755, Sys: &erofs.Stat{Mtime: 1000, Nlink: 1, Xattrs: srcXattrs}},
			"kept/file":     {Data: []byte("file"), Mode: 0o644},
			"kept/sub/file": {Data: []byte("file"), Mode: 0o644},
			"lookedup":      {Mode: fs.ModeDir | 0o755, Sys: &erofs.Stat{Mtime: 1000, Xattrs: srcXattrs}},
			"lookedup/file": {Data: []byte("file"), Mode: 0o644},
		},
		implicit: map[string]bool{"kept": true, "lookedup": true},
	}

	var buf testBuffer
	w := erofs.Create(&buf, erofs.WithImplicitDir(func(name string) (*erofs.Stat, error) {
		if name == "/lookedup" {
			return &erofs.Stat{
				Mode:   fs.ModeDir | 0o711,
				Xattrs: map[string]string{"user.k": "fn", "user.l": "fn"},
			}, nil
		}
		return nil, nil
	}))
	if err := w.CopyFrom(src); err != nil {
		t.Fatal("CopyFrom:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	if want := map[string]string{"user.k": "src"}; !maps.Equal(srcXattrs, want) {
		t.Errorf("source xattrs = %v, want %v", srcXattrs, want)
	}
	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("Open:", err)
	}
	info, err := fs.Stat(efs, "kept")
	if err != nil {
		t.Fatal(err)
	}
	st := info.Sys().(*erofs.Stat)
	if st.Mtime != 1000 {
		t.Errorf("kept mtime = %d, want 1000", st.Mtime)
	}
	if st.Nlink != 3 {
		t.Errorf("kept nlink = %d, want 3", st.Nlink)
	}
	erofstest.CheckXattrs(t, efs, "kept", map[string]string{"user.k": "src"})
	checkDirOwner(t, efs, "lookedup", 0o711, 0, 0)
	erofstest.CheckXattrs(t, efs, "lookedup", map[string]string{"user.k": "src", "user.l": "fn"})
}

// TestCreateFSSpecialModeBits verifies that setuid, setgid and sticky bits
// written by the Writer are reported by the reader's fs.FileInfo.Mode, and
// that plain entries come back as well-formed fs.FileMode values with no raw
// on-disk bits left in them.
func TestCreateFSSpecialModeBits(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	for _, f := range []struct {
		name string
		mode fs.FileMode
	}{
		{"/su", 0755 | fs.ModeSetuid},
		{"/wall", 0755 | fs.ModeSetgid},
		{"/all-bits", 0700 | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky},
		{"/plain", 0644},
	} {
		fh, err := fsys.Create(f.name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fh.Write([]byte(f.name)); err != nil {
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		if err := fsys.Chmod(f.name, f.mode); err != nil {
			t.Fatal(err)
		}
	}

	if err := fsys.Mkdir("/tmp", 0777|fs.ModeSticky); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mkdir("/var", 0775|fs.ModeSetgid); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Symlink("/su", "/su-link"); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mknod("/null", disk.StatTypeChrdev|0666, 0x0103); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	erofstest.CheckMode(t, efs, "su", 0755|fs.ModeSetuid)
	erofstest.CheckMode(t, efs, "wall", 0755|fs.ModeSetgid)
	erofstest.CheckMode(t, efs, "all-bits", 0700|fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky)
	erofstest.CheckMode(t, efs, "plain", 0644)
	erofstest.CheckMode(t, efs, "tmp", 0777|fs.ModeDir|fs.ModeSticky)
	erofstest.CheckMode(t, efs, "var", 0775|fs.ModeDir|fs.ModeSetgid)
	erofstest.CheckMode(t, efs, "su-link", 0777|fs.ModeSymlink)
	erofstest.CheckMode(t, efs, "null", 0666|fs.ModeDevice|fs.ModeCharDevice)

	// Writer and reader must agree on the mode they report for an entry.
	wfi, err := fsys.Stat("/su")
	if err != nil {
		t.Fatal(err)
	}
	rfi, err := fs.Stat(efs, "su")
	if err != nil {
		t.Fatal(err)
	}
	if wfi.Mode() != rfi.Mode() {
		t.Errorf("su: writer mode %v (%#o), reader mode %v (%#o)",
			wfi.Mode(), uint32(wfi.Mode()), rfi.Mode(), uint32(rfi.Mode()))
	}
}

// TestCreateFSEmpty verifies that an empty FS produces a valid image.
func TestCreateFSEmpty(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)
	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	entries, err := fs.ReadDir(efs, ".")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("expected empty root dir, got %d entries", len(entries))
	}
}

// TestCreateFSBlockSize verifies WithBlockSize produces valid images
// with different block sizes and that invalid sizes are rejected.
func TestCreateFSBlockSize(t *testing.T) {
	for _, bs := range []int{512, 1024, 4096, 65536} {
		t.Run(fmt.Sprintf("%d", bs), func(t *testing.T) {
			var buf testBuffer
			fsys := erofs.Create(&buf, erofs.WithBlockSize(bs))

			f, err := fsys.Create("/file.txt")
			if err != nil {
				t.Fatal(err)
			}
			// Write enough data to span multiple blocks at the smallest size.
			data := bytes.Repeat([]byte("X"), bs+1)
			if _, err := f.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}

			if err := fsys.Mkdir("/dir", 0o755); err != nil {
				t.Fatal(err)
			}

			if err := fsys.Close(); err != nil {
				t.Fatal("Close:", err)
			}

			// fsck.erofs mmaps the superblock and refuses block sizes
			// larger than the host's page size, so skip it in that case.
			// The library itself produces a valid image regardless; the
			// remaining checks below verify it independently.
			if bs <= os.Getpagesize() {
				erofstest.FsckErofsBytes(t, buf.Bytes())
			}

			// Verify BlkSizeBits in the superblock.
			var sb disk.SuperBlock
			r := bytes.NewReader(buf.Bytes()[disk.SuperBlockOffset:])
			if err := binary.Read(r, binary.LittleEndian, &sb); err != nil {
				t.Fatal("decode superblock:", err)
			}
			if got := 1 << sb.BlkSizeBits; got != bs {
				t.Errorf("superblock block size = %d, want %d", got, bs)
			}

			efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
			if err != nil {
				t.Fatal("Open:", err)
			}

			erofstest.CheckFileBytes(t, efs, "file.txt", data)
		})
	}

	// Invalid sizes must surface from the first Writer operation, not be
	// deferred until Close — otherwise a data file in WithDataFile mode
	// could be partially written before the error fires.
	for _, c := range []struct {
		name string
		size int
	}{
		{"not-power-of-two", 1000},
		{"too-small", 256},
		{"too-large", 1 << 17},
	} {
		t.Run("invalid/"+c.name, func(t *testing.T) {
			var buf testBuffer
			fsys := erofs.Create(&buf, erofs.WithBlockSize(c.size))
			if _, err := fsys.Create("/file.txt"); err == nil {
				t.Errorf("Create: expected error for invalid block size %d", c.size)
			}
			if err := fsys.Mkdir("/dir", 0o755); err == nil {
				t.Errorf("Mkdir: expected error for invalid block size %d", c.size)
			}
			if err := fsys.Close(); err == nil {
				t.Errorf("Close: expected error for invalid block size %d", c.size)
			}
		})
	}

	// Data-file mode exercises the padding/chunk-index paths in
	// File.closeDataFile, which use resolveBlockSize and so are sensitive
	// to a non-default block size.
	t.Run("dataFile/1024", func(t *testing.T) {
		const bs = 1024
		dataPath := filepath.Join(t.TempDir(), "data.bin")
		df, err := os.Create(dataPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = df.Close() }()

		var metaBuf testBuffer
		fsys := erofs.Create(&metaBuf, erofs.WithBlockSize(bs), erofs.WithDataFile(df))

		// Span multiple blocks so chunk indexes and padding both run.
		data := bytes.Repeat([]byte("Y"), bs*3+17)
		f, err := fsys.Create("/big.bin")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		// Second file, smaller than a block, to verify padding around it.
		small := []byte("hi\n")
		f2, err := fsys.Create("/small.txt")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f2.Write(small); err != nil {
			t.Fatal(err)
		}
		if err := f2.Close(); err != nil {
			t.Fatal(err)
		}

		if err := fsys.Close(); err != nil {
			t.Fatal("Close:", err)
		}

		// Data file must be padded to a block boundary.
		fi, err := os.Stat(dataPath)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Size()%int64(bs) != 0 {
			t.Errorf("data file size %d is not a multiple of block size %d", fi.Size(), bs)
		}

		dfRead, err := os.Open(dataPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = dfRead.Close() }()

		efs, err := erofs.Open(bytes.NewReader(metaBuf.Bytes()), erofs.WithExtraDevices(dfRead))
		if err != nil {
			t.Fatal("Open:", err)
		}
		erofstest.CheckFileBytes(t, efs, "big.bin", data)
		erofstest.CheckFileBytes(t, efs, "small.txt", small)
	})
}

// TestCreateFSSetNlink verifies that SetNlink overrides computed nlink.
func TestCreateFSSetNlink(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	f, err := fsys.Create("/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.SetNlink("/file.txt", 42); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	st := erofstest.Stat(t, efs, "file.txt")
	if st.Nlink != 42 {
		t.Errorf("nlink: got %d, want 42", st.Nlink)
	}
}

// TestCreateFSDirNlink verifies that directory nlink = 2 + child_dir_count.
func TestCreateFSDirNlink(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	if err := fsys.Mkdir("/parent", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mkdir("/parent/child1", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mkdir("/parent/child2", 0o755); err != nil {
		t.Fatal(err)
	}

	f, err := fsys.Create("/parent/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	st := erofstest.Stat(t, efs, "parent")
	// nlink should be 2 (self + parent) + 2 (child dirs) = 4
	if st.Nlink != 4 {
		t.Errorf("parent nlink: got %d, want 4", st.Nlink)
	}
}

// TestCreateFSWithTempDir verifies that WithTempDir is respected.
func TestCreateFSWithTempDir(t *testing.T) {
	tmpDir := t.TempDir()
	var buf testBuffer
	fsys := erofs.Create(&buf, erofs.WithTempDir(tmpDir))

	f, err := fsys.Create("/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	erofstest.CheckFile(t, efs, "file.txt", "hello")
}

// TestCreateFSRootMetadata verifies that Mkdir("/") sets root permissions
// and path-based methods can set metadata on it.
func TestCreateFSRootMetadata(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	if err := fsys.Mkdir("/", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Chown("/", 1000, 2000); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	st := erofstest.Stat(t, efs, ".")
	if st.Mode.Perm() != 0o700 {
		t.Errorf("root perm: got %o, want 700", st.Mode.Perm())
	}
	if st.UID != 1000 || st.GID != 2000 {
		t.Errorf("root uid/gid: got %d/%d, want 1000/2000", st.UID, st.GID)
	}
}

// TestCreateFSMultipleFiles tests creating many files to exercise the
// spool and verify ordering.
func TestCreateFSMultipleFiles(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	for i := range 100 {
		f, err := fsys.Create(fmt.Sprintf("/file%03d.txt", i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fmt.Fprintf(f, "content %d\n", i); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}

	if err := fsys.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("EroFS:", err)
	}

	for i := range 100 {
		name := fmt.Sprintf("file%03d.txt", i)
		expected := fmt.Sprintf("content %d\n", i)
		erofstest.CheckFile(t, efs, name, expected)
	}

	// Verify directory has all 100 entries.
	entries, err := fs.ReadDir(efs, ".")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 100 {
		t.Errorf("got %d entries, want 100", len(entries))
	}
}

// TestWriterOpen tests Open and Read for regular files in spool mode.
func TestWriterOpen(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	f, err := fsys.Create("/hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("hello world\n")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Open and read back.
	rf, err := fsys.Open("/hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rf.Close() }()

	got, err := io.ReadAll(rf)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "hello world\n" {
		t.Errorf("got %q, want %q", got, "hello world\n")
	}
}

// TestWriterOpenDataFile tests Open and Read for regular files in data file mode.
func TestWriterOpenDataFile(t *testing.T) {
	dataPath := filepath.Join(t.TempDir(), "data.bin")
	df, err := os.Create(dataPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = df.Close() }()

	var metaBuf testBuffer
	fsys := erofs.Create(&metaBuf, erofs.WithDataFile(df))

	f, err := fsys.Create("/hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("data file content\n")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	rf, err := fsys.Open("/hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rf.Close() }()

	got, err := io.ReadAll(rf)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "data file content\n" {
		t.Errorf("got %q, want %q", got, "data file content\n")
	}
}

// TestWriterOpenEmpty tests Open on an empty file.
func TestWriterOpenEmpty(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	f, err := fsys.Create("/empty")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	rf, err := fsys.Open("/empty")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rf.Close() }()

	got, err := io.ReadAll(rf)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Errorf("expected empty, got %d bytes", len(got))
	}
}

// TestWriterStat tests Stat for various entry types.
func TestWriterStat(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	f, err := fsys.Create("/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("content\n")); err != nil {
		t.Fatal(err)
	}
	if err := f.Chmod(0o755); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Chtimes("/file.txt", time.Time{}, time.Unix(1700000000, 123456789)); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mkdir("/dir", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Symlink("file.txt", "/link"); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mknod("/null", disk.StatTypeChrdev|0o666, 1<<8|3); err != nil {
		t.Fatal(err)
	}

	// Stat regular file.
	fi, err := fsys.Stat("/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if fi.Name() != "file.txt" {
		t.Errorf("name: got %q, want %q", fi.Name(), "file.txt")
	}
	if fi.Size() != 8 {
		t.Errorf("size: got %d, want 8", fi.Size())
	}
	if fi.Mode().Perm() != 0o755 {
		t.Errorf("mode: got %o, want 755", fi.Mode().Perm())
	}
	if !fi.Mode().IsRegular() {
		t.Errorf("expected regular file mode")
	}
	if fi.ModTime() != time.Unix(1700000000, 123456789) {
		t.Errorf("modtime: got %v, want %v", fi.ModTime(), time.Unix(1700000000, 123456789))
	}

	// Stat directory.
	di, err := fsys.Stat("/dir")
	if err != nil {
		t.Fatal(err)
	}
	if !di.IsDir() {
		t.Error("expected directory")
	}
	if di.Mode().Perm() != 0o700 {
		t.Errorf("dir mode: got %o, want 700", di.Mode().Perm())
	}

	// Stat symlink.
	li, err := fsys.Stat("/link")
	if err != nil {
		t.Fatal(err)
	}
	if li.Mode().Type() != fs.ModeSymlink {
		t.Errorf("expected symlink, got %v", li.Mode().Type())
	}

	// Stat device.
	ni, err := fsys.Stat("/null")
	if err != nil {
		t.Fatal(err)
	}
	if ni.Mode()&fs.ModeCharDevice == 0 {
		t.Errorf("expected char device, got %v", ni.Mode())
	}

	// Stat root.
	ri, err := fsys.Stat("/")
	if err != nil {
		t.Fatal(err)
	}
	if !ri.IsDir() {
		t.Error("root: expected directory")
	}
	if ri.Name() != "/" {
		t.Errorf("root name: got %q, want %q", ri.Name(), "/")
	}

	// Stat not found.
	_, err = fsys.Stat("/nonexistent")
	if err == nil {
		t.Fatal("expected error for nonexistent path")
	}
}

// TestWriterReadDir tests Open on directories and ReadDir.
func TestWriterReadDir(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	if err := fsys.Mkdir("/subdir", 0o755); err != nil {
		t.Fatal(err)
	}

	f1, err := fsys.Create("/hello.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f1.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := f1.Close(); err != nil {
		t.Fatal(err)
	}

	f2, err := fsys.Create("/subdir/nested.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f2.Write([]byte("nested")); err != nil {
		t.Fatal(err)
	}
	if err := f2.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Symlink("hello.txt", "/link"); err != nil {
		t.Fatal(err)
	}

	// ReadDir on root.
	d, err := fsys.Open("/")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.Close() }()

	rdf, ok := d.(fs.ReadDirFile)
	if !ok {
		t.Fatal("root Open did not return ReadDirFile")
	}

	entries, err := rdf.ReadDir(-1)
	if err != nil {
		t.Fatal(err)
	}

	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	want := []string{"hello.txt", "link", "subdir"}
	if len(names) != len(want) {
		t.Fatalf("got %v, want %v", names, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Errorf("entry[%d]: got %q, want %q", i, names[i], want[i])
		}
	}

	// Verify subdir entry is a directory.
	for _, e := range entries {
		if e.Name() == "subdir" && !e.IsDir() {
			t.Error("subdir should be a directory")
		}
	}

	// ReadDir on subdir.
	sd, err := fsys.Open("/subdir")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sd.Close() }()

	sdEntries, err := sd.(fs.ReadDirFile).ReadDir(-1)
	if err != nil {
		t.Fatal(err)
	}
	if len(sdEntries) != 1 || sdEntries[0].Name() != "nested.txt" {
		t.Errorf("subdir entries: got %v, want [nested.txt]", sdEntries)
	}
}

// TestWriterOpenErrors tests error cases for Open.
func TestWriterOpenErrors(t *testing.T) {
	t.Run("not found", func(t *testing.T) {
		var buf testBuffer
		fsys := erofs.Create(&buf)
		_, err := fsys.Open("/nonexistent")
		if err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("file not yet closed", func(t *testing.T) {
		var buf testBuffer
		fsys := erofs.Create(&buf)
		f, err := fsys.Create("/file.txt")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("data")); err != nil {
			t.Fatal(err)
		}

		_, err = fsys.Open("/file.txt")
		if err == nil {
			t.Fatal("expected error opening file still being written")
		}

		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		// Should succeed now.
		rf, err := fsys.Open("/file.txt")
		if err != nil {
			t.Fatal("expected success after file closed:", err)
		}
		_ = rf.Close()
	})

	t.Run("read from dir", func(t *testing.T) {
		var buf testBuffer
		fsys := erofs.Create(&buf)
		if err := fsys.Mkdir("/dir", 0o755); err != nil {
			t.Fatal(err)
		}

		d, err := fsys.Open("/dir")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = d.Close() }()

		_, err = d.Read(make([]byte, 10))
		if err == nil {
			t.Fatal("expected error reading from directory")
		}
	})
}

// TestMetadataOnlyNoFileData verifies that metadata-only images do not
// contain file data. The EROFS output should hold only inodes, dirents,
// xattrs, and chunk indexes — never the file content itself.
func TestMetadataOnlyNoFileData(t *testing.T) {
	// Use a recognizable, non-trivial pattern that won't appear by coincidence.
	marker := bytes.Repeat([]byte("EROFS_DATA_LEAK_CHECK!"), 200) // 4400 bytes

	t.Run("MetadataOnly flag", func(t *testing.T) {
		var meta testBuffer
		w := erofs.Create(&meta)

		srcFS := fstest.MapFS{
			"testfile.bin": &fstest.MapFile{Data: marker, Mode: 0o644},
		}
		if err := w.CopyFrom(srcFS, erofs.MetadataOnly()); err != nil {
			t.Fatal("CopyFrom:", err)
		}

		if err := w.Close(); err != nil {
			t.Fatal("Close:", err)
		}

		if bytes.Contains(meta.Bytes(), marker) {
			t.Error("metadata image contains file data — data leaked into metadata-only output")
		}
		t.Logf("metadata size: %d bytes, marker size: %d bytes", len(meta.Bytes()), len(marker))
	})

	t.Run("WithDataFile", func(t *testing.T) {
		dataPath := filepath.Join(t.TempDir(), "data.bin")
		df, err := os.Create(dataPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = df.Close() }()

		var meta testBuffer
		w := erofs.Create(&meta, erofs.WithDataFile(df))

		f, err := w.Create("/testfile.bin")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(marker); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		if err := w.Close(); err != nil {
			t.Fatal("Close:", err)
		}

		if bytes.Contains(meta.Bytes(), marker) {
			t.Error("metadata image contains file data — data leaked into metadata-only output")
		}

		// Data file should contain the file data.
		dfRead, err := os.ReadFile(dataPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(dfRead, marker) {
			t.Error("data file does not contain file data")
		}
		t.Logf("metadata: %d bytes, data file: %d bytes", len(meta.Bytes()), len(dfRead))
	})

	t.Run("CopyFrom with pre-existing chunks", func(t *testing.T) {
		// Simulate a source that provides chunk mappings (like ext4).
		// The metadata image must not contain file data, and no data
		// should be written to a data file.

		dataPath := filepath.Join(t.TempDir(), "data.bin")
		df, err := os.Create(dataPath)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = df.Close() }()

		var meta testBuffer
		w := erofs.Create(&meta, erofs.WithDataFile(df))

		// Build a source FS where entries carry pre-existing chunks.
		srcFS := newChunkedFS(marker)

		if err := w.CopyFrom(srcFS, erofs.MetadataOnly()); err != nil {
			t.Fatal("CopyFrom:", err)
		}
		if err := w.Close(); err != nil {
			t.Fatal("Close:", err)
		}

		if bytes.Contains(meta.Bytes(), marker) {
			t.Error("metadata image contains file data — data leaked into metadata-only output")
		}

		// Data file should be empty — chunks reference the original device,
		// so no data should be copied.
		dfInfo, err := os.Stat(dataPath)
		if err != nil {
			t.Fatal(err)
		}
		if dfInfo.Size() != 0 {
			t.Errorf("data file should be empty for pre-existing chunks, got %d bytes", dfInfo.Size())
		}
		t.Logf("metadata: %d bytes, data file: %d bytes", len(meta.Bytes()), dfInfo.Size())
	})
}

// chunkedFS is a test fs.FS that provides entries with pre-existing chunk
// mappings and data readers, simulating an ext4-like source.
type chunkedFS struct {
	data []byte
}

func newChunkedFS(data []byte) *chunkedFS {
	return &chunkedFS{data: data}
}

func (cfs *chunkedFS) DeviceBlocks() uint64 { return 1024 }

func (cfs *chunkedFS) Open(name string) (fs.File, error) {
	if name == "." {
		return &chunkedDir{cfs: cfs}, nil
	}
	if name == "testfile.bin" {
		return &chunkedFile{data: cfs.data}, nil
	}
	return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
}

type chunkedDir struct {
	cfs     *chunkedFS
	didRead bool
}

func (d *chunkedDir) Stat() (fs.FileInfo, error) {
	return &chunkedDirInfo{}, nil
}
func (d *chunkedDir) Read([]byte) (int, error) {
	return 0, &fs.PathError{Op: "read", Path: ".", Err: fmt.Errorf("is a directory")}
}
func (d *chunkedDir) Close() error { return nil }
func (d *chunkedDir) ReadDir(n int) ([]fs.DirEntry, error) {
	if d.didRead {
		return nil, io.EOF
	}
	d.didRead = true
	return []fs.DirEntry{&chunkedDirEntry{data: d.cfs.data}}, nil
}

type chunkedDirInfo struct{}

func (i *chunkedDirInfo) Name() string       { return "." }
func (i *chunkedDirInfo) Size() int64        { return 0 }
func (i *chunkedDirInfo) Mode() fs.FileMode  { return fs.ModeDir | 0o755 }
func (i *chunkedDirInfo) ModTime() time.Time { return time.Time{} }
func (i *chunkedDirInfo) IsDir() bool        { return true }
func (i *chunkedDirInfo) Sys() any           { return nil }

type chunkedDirEntry struct {
	data []byte
}

func (e *chunkedDirEntry) Name() string      { return "testfile.bin" }
func (e *chunkedDirEntry) IsDir() bool       { return false }
func (e *chunkedDirEntry) Type() fs.FileMode { return 0 }
func (e *chunkedDirEntry) Info() (fs.FileInfo, error) {
	return &chunkedFileInfo{size: int64(len(e.data))}, nil
}

type chunkedFileInfo struct {
	size int64
}

func (i *chunkedFileInfo) Name() string       { return "testfile.bin" }
func (i *chunkedFileInfo) Size() int64        { return i.size }
func (i *chunkedFileInfo) Mode() fs.FileMode  { return 0o644 }
func (i *chunkedFileInfo) ModTime() time.Time { return time.Time{} }
func (i *chunkedFileInfo) IsDir() bool        { return false }
func (i *chunkedFileInfo) Sys() any {
	nblocks := (i.size + 4095) / 4096
	return &builder.Entry{
		Nlink: 1,
		Data:  bytes.NewReader(make([]byte, i.size)),
		Chunks: []builder.Chunk{{
			PhysicalBlock: 100,
			Count:         uint16(nblocks),
			DeviceID:      1,
		}},
	}
}

type chunkedFile struct {
	data   []byte
	offset int
}

func (f *chunkedFile) Stat() (fs.FileInfo, error) {
	return &chunkedFileInfo{size: int64(len(f.data))}, nil
}
func (f *chunkedFile) Read(p []byte) (int, error) {
	if f.offset >= len(f.data) {
		return 0, io.EOF
	}
	n := copy(p, f.data[f.offset:])
	f.offset += n
	return n, nil
}
func (f *chunkedFile) Close() error { return nil }

// --- Merge tests ---

// TestMergeBasic verifies that two CopyFrom calls merge entries.
func TestMergeBasic(t *testing.T) {
	base := fstest.MapFS{
		"file1.txt":     {Data: []byte("base1"), Mode: 0o644},
		"dir/file2.txt": {Data: []byte("base2"), Mode: 0o644},
	}
	overlay := fstest.MapFS{
		"file3.txt":     {Data: []byte("overlay"), Mode: 0o644},
		"dir/file4.txt": {Data: []byte("new"), Mode: 0o644},
	}

	var buf testBuffer
	w := erofs.Create(&buf)

	if err := w.CopyFrom(base); err != nil {
		t.Fatal("CopyFrom base:", err)
	}
	if err := w.CopyFrom(overlay, erofs.Merge()); err != nil {
		t.Fatal("CopyFrom overlay:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("Open:", err)
	}

	erofstest.CheckFile(t, efs, "file1.txt", "base1")
	erofstest.CheckFile(t, efs, "dir/file2.txt", "base2")
	erofstest.CheckFile(t, efs, "file3.txt", "overlay")
	erofstest.CheckFile(t, efs, "dir/file4.txt", "new")
}

// TestMergeWhiteout verifies that .wh.<name> files delete entries.
func TestMergeWhiteout(t *testing.T) {
	base := fstest.MapFS{
		"keep.txt":   {Data: []byte("keep"), Mode: 0o644},
		"remove.txt": {Data: []byte("gone"), Mode: 0o644},
		"dir/a.txt":  {Data: []byte("a"), Mode: 0o644},
	}
	overlay := fstest.MapFS{
		".wh.remove.txt": {Data: []byte{}, Mode: 0o644},
		"dir/.wh.a.txt":  {Data: []byte{}, Mode: 0o644},
		"dir/b.txt":      {Data: []byte("b"), Mode: 0o644},
	}

	var buf testBuffer
	w := erofs.Create(&buf)

	if err := w.CopyFrom(base); err != nil {
		t.Fatal("CopyFrom base:", err)
	}
	if err := w.CopyFrom(overlay, erofs.Merge()); err != nil {
		t.Fatal("CopyFrom overlay:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("Open:", err)
	}

	erofstest.CheckFile(t, efs, "keep.txt", "keep")
	erofstest.CheckNotExists(t, efs, "remove.txt")
	erofstest.CheckNotExists(t, efs, "dir/a.txt")
	erofstest.CheckFile(t, efs, "dir/b.txt", "b")
}

// TestMergeOpaque verifies that .wh..wh..opq removes all prior children.
func TestMergeOpaque(t *testing.T) {
	base := fstest.MapFS{
		"dir/old1.txt":     {Data: []byte("old1"), Mode: 0o644},
		"dir/old2.txt":     {Data: []byte("old2"), Mode: 0o644},
		"dir/sub/deep.txt": {Data: []byte("deep"), Mode: 0o644},
	}
	overlay := fstest.MapFS{
		"dir/.wh..wh..opq": {Data: []byte{}, Mode: 0o644},
		"dir/new.txt":      {Data: []byte("new"), Mode: 0o644},
	}

	var buf testBuffer
	w := erofs.Create(&buf)

	if err := w.CopyFrom(base); err != nil {
		t.Fatal("CopyFrom base:", err)
	}
	if err := w.CopyFrom(overlay, erofs.Merge()); err != nil {
		t.Fatal("CopyFrom overlay:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("Open:", err)
	}

	erofstest.CheckNotExists(t, efs, "dir/old1.txt")
	erofstest.CheckNotExists(t, efs, "dir/old2.txt")
	erofstest.CheckNotExists(t, efs, "dir/sub/deep.txt")
	erofstest.CheckFile(t, efs, "dir/new.txt", "new")
}

// TestMergeOverwrite verifies that overlay files replace base files.
func TestMergeOverwrite(t *testing.T) {
	base := fstest.MapFS{
		"file.txt": {Data: []byte("old"), Mode: 0o644},
	}
	overlay := fstest.MapFS{
		"file.txt": {Data: []byte("new"), Mode: 0o644},
	}

	var buf testBuffer
	w := erofs.Create(&buf)

	if err := w.CopyFrom(base); err != nil {
		t.Fatal("CopyFrom base:", err)
	}
	if err := w.CopyFrom(overlay, erofs.Merge()); err != nil {
		t.Fatal("CopyFrom overlay:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("Open:", err)
	}

	erofstest.CheckFile(t, efs, "file.txt", "new")
}

// TestMergeWhiteoutDir verifies that a whiteout can remove an entire directory.
func TestMergeWhiteoutDir(t *testing.T) {
	base := fstest.MapFS{
		"dir/file.txt": {Data: []byte("content"), Mode: 0o644},
	}
	overlay := fstest.MapFS{
		".wh.dir": {Data: []byte{}, Mode: 0o644},
	}

	var buf testBuffer
	w := erofs.Create(&buf)

	if err := w.CopyFrom(base); err != nil {
		t.Fatal("CopyFrom base:", err)
	}
	if err := w.CopyFrom(overlay, erofs.Merge()); err != nil {
		t.Fatal("CopyFrom overlay:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	erofstest.FsckErofsBytes(t, buf.Bytes())
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("Open:", err)
	}

	erofstest.CheckNotExists(t, efs, "dir")
	erofstest.CheckNotExists(t, efs, "dir/file.txt")
}

func TestMergeOverlayWhiteout(t *testing.T) {
	base := fstest.MapFS{
		"keep.txt":   {Data: []byte("keep"), Mode: 0o644},
		"remove.txt": {Data: []byte("gone"), Mode: 0o644},
	}
	overlay := fstest.MapFS{
		"remove.txt": {
			Mode: fs.ModeDevice | fs.ModeCharDevice | 0o600,
			Sys:  &builder.Entry{Rdev: 0},
		},
		"null": {
			Mode: fs.ModeDevice | fs.ModeCharDevice | 0o666,
			Sys:  &builder.Entry{Rdev: 1<<8 | 3},
		},
	}

	var buf testBuffer
	w := erofs.Create(&buf)
	if err := w.CopyFrom(base); err != nil {
		t.Fatal("CopyFrom base:", err)
	}
	if err := w.CopyFrom(overlay, erofs.MergeOverlay()); err != nil {
		t.Fatal("CopyFrom overlay:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("Open:", err)
	}
	erofstest.CheckFile(t, efs, "keep.txt", "keep")
	erofstest.CheckNotExists(t, efs, "remove.txt")
	erofstest.CheckDevice(t, efs, "null", fs.ModeDevice|fs.ModeCharDevice, 1<<8|3)
}

func TestMergeOverlayOpaqueDirectory(t *testing.T) {
	base := fstest.MapFS{
		"dir/old.txt": {Data: []byte("old"), Mode: 0o644},
	}
	overlay := fstest.MapFS{
		"dir": {
			Mode: fs.ModeDir | 0o755,
			Sys: &builder.Entry{Xattrs: map[string]string{
				"trusted.overlay.opaque": "y",
				"user.keep":              "value",
			}},
		},
		"dir/new.txt": {Data: []byte("new"), Mode: 0o644},
	}

	var buf testBuffer
	w := erofs.Create(&buf)
	if err := w.CopyFrom(base); err != nil {
		t.Fatal("CopyFrom base:", err)
	}
	if err := w.CopyFrom(overlay, erofs.MergeOverlay()); err != nil {
		t.Fatal("CopyFrom overlay:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal("Open:", err)
	}
	erofstest.CheckNotExists(t, efs, "dir/old.txt")
	erofstest.CheckFile(t, efs, "dir/new.txt", "new")
	erofstest.CheckXattrs(t, efs, "dir", map[string]string{"user.keep": "value"})
	if value := overlay["dir"].Sys.(*builder.Entry).Xattrs["trusted.overlay.opaque"]; value != "y" {
		t.Fatalf("source opaque xattr = %q, want y", value)
	}
}

func TestMergeOverlayFromEROFSImage(t *testing.T) {
	write := func(w *erofs.Writer, name, data string) {
		t.Helper()
		f, err := w.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte(data)); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}

	var baseBuf testBuffer
	bw := erofs.Create(&baseBuf)
	write(bw, "/keep.txt", "keep")
	write(bw, "/remove.txt", "gone")
	if err := bw.Mkdir("/dir", 0o755); err != nil {
		t.Fatal(err)
	}
	write(bw, "/dir/old.txt", "old")
	if err := bw.Close(); err != nil {
		t.Fatal(err)
	}

	var overlayBuf testBuffer
	ow := erofs.Create(&overlayBuf)
	if err := ow.Mknod("/remove.txt", disk.StatTypeChrdev|0o600, 0); err != nil {
		t.Fatal(err)
	}
	if err := ow.Mkdir("/dir", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := ow.Setxattr("/dir", "trusted.overlay.opaque", "y"); err != nil {
		t.Fatal(err)
	}
	write(ow, "/dir/new.txt", "new")
	if err := ow.Close(); err != nil {
		t.Fatal(err)
	}

	baseFS, err := erofs.Open(bytes.NewReader(baseBuf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	overlayFS, err := erofs.Open(bytes.NewReader(overlayBuf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}

	var buf testBuffer
	w := erofs.Create(&buf)
	if err := w.CopyFrom(baseFS); err != nil {
		t.Fatal(err)
	}
	if err := w.CopyFrom(overlayFS, erofs.MergeOverlay()); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	erofstest.CheckFile(t, efs, "keep.txt", "keep")
	erofstest.CheckFile(t, efs, "dir/new.txt", "new")
	erofstest.CheckNotExists(t, efs, "remove.txt")
	erofstest.CheckNotExists(t, efs, "dir/old.txt")
	erofstest.CheckXattrs(t, efs, "dir", nil)
}

func TestMergeWhiteoutFormats(t *testing.T) {
	for _, source := range []string{"map", "image", "image-metadata"} {
		for _, mode := range []struct {
			name    string
			options []erofs.CopyOpt
			aufs    bool
			overlay bool
		}{
			{name: "plain"},
			{name: "aufs", options: []erofs.CopyOpt{erofs.Merge()}, aufs: true},
			{name: "overlay", options: []erofs.CopyOpt{erofs.MergeOverlay()}, overlay: true},
		} {
			t.Run(source+"/"+mode.name, func(t *testing.T) {
				base := fstest.MapFS{
					"aufs.txt":               {Data: []byte("aufs")},
					"aufs-opaque/old.txt":    {Data: []byte("old")},
					"overlay.txt":            {Data: []byte("overlay")},
					"overlay-opaque/old.txt": {Data: []byte("old")},
					"dir/keep.txt":           {Data: []byte("keep")},
					"keep.txt":               {Data: []byte("keep")},
				}
				upper := fstest.MapFS{
					".wh.":                     {},
					"dir/.wh.":                 {},
					".wh.aufs.txt":             {},
					"aufs-opaque/.wh..wh..opq": {},
					"overlay.txt": {
						Mode: fs.ModeDevice | fs.ModeCharDevice | 0o600,
						Sys:  &builder.Entry{Rdev: 0},
					},
					"overlay-opaque": {
						Mode: fs.ModeDir | 0o755,
						Sys: &builder.Entry{Xattrs: map[string]string{
							"trusted.overlay.opaque": "y",
							"user.keep":              "value",
						}},
					},
				}
				var upperFS fs.FS = upper
				if source != "map" {
					var sourceBuf testBuffer
					writer := erofs.Create(&sourceBuf)
					if err := writer.CopyFrom(upper); err != nil {
						t.Fatal(err)
					}
					if err := writer.Close(); err != nil {
						t.Fatal(err)
					}
					var err error
					upperFS, err = erofs.Open(bytes.NewReader(sourceBuf.Bytes()))
					if err != nil {
						t.Fatal(err)
					}
				}
				options := append([]erofs.CopyOpt(nil), mode.options...)
				if source == "image-metadata" {
					options = append(options, erofs.MetadataOnly())
				}
				var buf testBuffer
				writer := erofs.Create(&buf)
				if err := writer.CopyFrom(base); err != nil {
					t.Fatal(err)
				}
				if err := writer.CopyFrom(upperFS, options...); err != nil {
					t.Fatal(err)
				}
				// Copy options apply only to the selected source.
				if err := writer.CopyFrom(fstest.MapFS{
					".wh.keep.txt": {},
					"later-whiteout": {
						Mode: fs.ModeDevice | fs.ModeCharDevice | 0o600,
						Sys:  &builder.Entry{Rdev: 0},
					},
				}); err != nil {
					t.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					t.Fatal(err)
				}
				erofstest.FsckErofsBytes(t, buf.Bytes())
				image, err := erofs.Open(bytes.NewReader(buf.Bytes()))
				if err != nil {
					t.Fatal(err)
				}
				for _, name := range []string{"aufs.txt", "aufs-opaque/old.txt", ".wh.aufs.txt", "aufs-opaque/.wh..wh..opq"} {
					_, err := fs.Stat(image, name)
					if mode.aufs {
						if !errors.Is(err, fs.ErrNotExist) {
							t.Errorf("%s: got %v, want not found", name, err)
						}
					} else if err != nil {
						t.Errorf("%s: %v", name, err)
					}
				}
				if mode.overlay {
					erofstest.CheckNotExists(t, image, "overlay.txt")
					erofstest.CheckNotExists(t, image, "overlay-opaque/old.txt")
					erofstest.CheckXattrs(t, image, "overlay-opaque", map[string]string{"user.keep": "value"})
				} else {
					erofstest.CheckDevice(t, image, "overlay.txt", fs.ModeDevice|fs.ModeCharDevice, 0)
					erofstest.CheckFile(t, image, "overlay-opaque/old.txt", "old")
					erofstest.CheckXattrs(t, image, "overlay-opaque", map[string]string{"trusted.overlay.opaque": "y", "user.keep": "value"})
				}
				erofstest.CheckFile(t, image, ".wh.", "")
				erofstest.CheckFile(t, image, "dir/.wh.", "")
				erofstest.CheckFile(t, image, "dir/keep.txt", "keep")
				erofstest.CheckFile(t, image, "keep.txt", "keep")
				erofstest.CheckFile(t, image, ".wh.keep.txt", "")
				erofstest.CheckDevice(t, image, "later-whiteout", fs.ModeDevice|fs.ModeCharDevice, 0)
			})
		}
	}
}

func TestMergeOverlayRootOpaque(t *testing.T) {
	for _, source := range []string{"map", "image", "image-metadata"} {
		for _, value := range []string{"y", "x"} {
			t.Run(source+"/"+value, func(t *testing.T) {
				upper := fstest.MapFS{
					".": {
						Mode: fs.ModeDir | 0o755,
						Sys: &builder.Entry{Xattrs: map[string]string{
							"trusted.overlay.opaque": value,
							"user.keep":              "value",
						}},
					},
					"new.txt": {},
				}
				var upperFS fs.FS = upper
				if source != "map" {
					var sourceBuf testBuffer
					writer := erofs.Create(&sourceBuf)
					if err := writer.CopyFrom(upper); err != nil {
						t.Fatal(err)
					}
					if err := writer.Close(); err != nil {
						t.Fatal(err)
					}
					var err error
					upperFS, err = erofs.Open(bytes.NewReader(sourceBuf.Bytes()))
					if err != nil {
						t.Fatal(err)
					}
				}
				options := []erofs.CopyOpt{erofs.MergeOverlay()}
				if source == "image-metadata" {
					options = append(options, erofs.MetadataOnly())
				}
				var buf testBuffer
				writer := erofs.Create(&buf)
				if err := writer.CopyFrom(fstest.MapFS{"old.txt": {Data: []byte("old")}}); err != nil {
					t.Fatal(err)
				}
				if err := writer.CopyFrom(upperFS, options...); err != nil {
					t.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					t.Fatal(err)
				}
				erofstest.FsckErofsBytes(t, buf.Bytes())
				image, err := erofs.Open(bytes.NewReader(buf.Bytes()))
				if err != nil {
					t.Fatal(err)
				}
				if value == "y" {
					erofstest.CheckNotExists(t, image, "old.txt")
				} else {
					erofstest.CheckFile(t, image, "old.txt", "old")
				}
				erofstest.CheckFile(t, image, "new.txt", "")
				erofstest.CheckXattrs(t, image, ".", map[string]string{"user.keep": "value"})
			})
		}
	}
}

// TestCreateFSUIDGID tests a variety of UID/GID values including boundary
// values for compact (uint16) and extended (uint32) inodes.
func TestCreateFSUIDGID(t *testing.T) {
	type uidgid struct {
		uid, gid int
	}
	cases := []uidgid{
		{0, 0},
		{1, 1},
		{1000, 2000},
		{65534, 65534}, // nobody/nogroup on many systems
		{65535, 65535}, // max compact inode UID/GID
		{65536, 65536}, // first value requiring extended inode
		{100000, 100000},
		{0, 65536}, // mixed: compact-range UID, extended-range GID
		{65536, 0}, // mixed: extended-range UID, compact-range GID
		{0x7FFFFFFF, 0x7FFFFFFF},
	}

	for _, tc := range cases {
		t.Run(fmt.Sprintf("uid%d_gid%d", tc.uid, tc.gid), func(t *testing.T) {
			var buf testBuffer
			fsys := erofs.Create(&buf)

			// Test UID/GID on a regular file via File.Chown.
			f, err := fsys.Create("/file.txt")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write([]byte("hello")); err != nil {
				t.Fatal(err)
			}
			if err := f.Chown(tc.uid, tc.gid); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}

			// Test UID/GID on a directory via Writer.Chown.
			if err := fsys.Mkdir("/dir", 0o755); err != nil {
				t.Fatal(err)
			}
			if err := fsys.Chown("/dir", tc.uid, tc.gid); err != nil {
				t.Fatal(err)
			}

			// Test UID/GID on a symlink.
			if err := fsys.Symlink("file.txt", "/link"); err != nil {
				t.Fatal(err)
			}
			if err := fsys.Chown("/link", tc.uid, tc.gid); err != nil {
				t.Fatal(err)
			}

			if err := fsys.Close(); err != nil {
				t.Fatal("Close:", err)
			}

			erofstest.FsckErofsBytes(t, buf.Bytes())
			efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
			if err != nil {
				t.Fatal("Open:", err)
			}

			wantUID := uint32(tc.uid)
			wantGID := uint32(tc.gid)

			// Verify file UID/GID.
			st := erofstest.Stat(t, efs, "file.txt")
			if st.UID != wantUID || st.GID != wantGID {
				t.Errorf("file uid/gid: got %d/%d, want %d/%d", st.UID, st.GID, wantUID, wantGID)
			}

			// Verify directory UID/GID.
			dst := erofstest.Stat(t, efs, "dir")
			if dst.UID != wantUID || dst.GID != wantGID {
				t.Errorf("dir uid/gid: got %d/%d, want %d/%d", dst.UID, dst.GID, wantUID, wantGID)
			}

			// Verify symlink UID/GID.
			lst := erofstest.Lstat(t, efs, "link")
			if lst.UID != wantUID || lst.GID != wantGID {
				t.Errorf("symlink uid/gid: got %d/%d, want %d/%d", lst.UID, lst.GID, wantUID, wantGID)
			}
		})
	}
}

// TestCopyFromStatSource verifies that CopyFrom preserves directory xattrs,
// directory ownership, and file ownership when the source FS returns *Stat
// from FileInfo.Sys() (the generic/EROFS reader path, not *builder.Entry).
//
// Before the fix, CopyFrom fell through to add(p, info) for directories
// and non-regular entries when be was extracted from *Stat, losing all
// metadata because entryFromSys does not handle *Stat.
func TestCopyFromStatSource(t *testing.T) {
	// Build a source EROFS image with a directory that has xattrs and
	// custom ownership, plus a file with custom ownership.
	var srcBuf erofstest.TestBuffer
	w := erofs.Create(&srcBuf)

	if err := w.Mkdir("/", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := w.Mkdir("/mydir", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := w.Setxattr("/mydir", "trusted.overlay.opaque", "y"); err != nil {
		t.Fatal(err)
	}
	if err := w.Setxattr("/mydir", "user.custom", "val"); err != nil {
		t.Fatal(err)
	}
	if err := w.Chown("/mydir", 1000, 1000); err != nil {
		t.Fatal(err)
	}
	f, err := w.Create("/mydir/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("content")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Chown("/mydir/file.txt", 2000, 2000); err != nil {
		t.Fatal(err)
	}

	// Add a character device with custom ownership.
	if err := w.Mknod("/mydir/null", disk.StatTypeChrdev|0o666, 1<<8|3); err != nil {
		t.Fatal(err)
	}
	if err := w.Chown("/mydir/null", 3000, 3000); err != nil {
		t.Fatal(err)
	}

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Open the source EROFS — Sys() returns *erofs.Stat, not *builder.Entry.
	srcFS, err := erofs.Open(bytes.NewReader(srcBuf.Bytes()))
	if err != nil {
		t.Fatal("open source:", err)
	}

	// CopyFrom into a new Writer (non-MetadataOnly → uses WalkDir path).
	var dstBuf erofstest.TestBuffer
	w2 := erofs.Create(&dstBuf)
	if err := w2.CopyFrom(srcFS); err != nil {
		t.Fatal("CopyFrom:", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal("Close:", err)
	}

	// Open the destination and verify metadata survived the round-trip.
	dstFS, err := erofs.Open(bytes.NewReader(dstBuf.Bytes()))
	if err != nil {
		t.Fatal("open dest:", err)
	}

	// Directory xattrs must be preserved.
	erofstest.CheckXattrs(t, dstFS, "mydir", map[string]string{
		"trusted.overlay.opaque": "y",
		"user.custom":            "val",
	})

	// Directory ownership must be preserved.
	dirSt := erofstest.Stat(t, dstFS, "mydir")
	if dirSt.UID != 1000 {
		t.Errorf("mydir UID = %d, want 1000", dirSt.UID)
	}
	if dirSt.GID != 1000 {
		t.Errorf("mydir GID = %d, want 1000", dirSt.GID)
	}

	// File content and ownership must be preserved.
	erofstest.CheckFile(t, dstFS, "mydir/file.txt", "content")
	fileSt := erofstest.Stat(t, dstFS, "mydir/file.txt")
	if fileSt.UID != 2000 {
		t.Errorf("file.txt UID = %d, want 2000", fileSt.UID)
	}
	if fileSt.GID != 2000 {
		t.Errorf("file.txt GID = %d, want 2000", fileSt.GID)
	}

	// Device node metadata must be preserved.
	erofstest.CheckDevice(t, dstFS, "mydir/null", fs.ModeDevice|fs.ModeCharDevice, 1<<8|3)
	devSt := erofstest.Stat(t, dstFS, "mydir/null")
	if devSt.UID != 3000 {
		t.Errorf("null UID = %d, want 3000", devSt.UID)
	}
	if devSt.GID != 3000 {
		t.Errorf("null GID = %d, want 3000", devSt.GID)
	}
}

// --- DataRange-driven CopyFrom tests ---

// dataRangerFileInfo is a test fs.FileInfo whose DataRange() returns
// caller-supplied ranges, simulating a source (e.g. ext4 or OCI layer
// reader) that knows where its file bytes live without holding a data reader.
// content is the data returned by Read(); if nil, Read returns zeros.
type dataRangerFileInfo struct {
	name    string
	size    int64
	ranges  []erofs.DataRange
	content []byte // data served by Read(); nil means return zeros
}

func (fi *dataRangerFileInfo) Name() string                 { return fi.name }
func (fi *dataRangerFileInfo) Size() int64                  { return fi.size }
func (fi *dataRangerFileInfo) Mode() fs.FileMode            { return 0o644 }
func (fi *dataRangerFileInfo) ModTime() time.Time           { return time.Time{} }
func (fi *dataRangerFileInfo) IsDir() bool                  { return false }
func (fi *dataRangerFileInfo) Sys() any                     { return nil }
func (fi *dataRangerFileInfo) DataRange() []erofs.DataRange { return fi.ranges }

// dataRangerFS is a minimal fs.FS that exposes one regular file whose
// FileInfo implements DataRange().  It also implements DeviceBlocks() so
// CopyFrom records the backing-device size.
type dataRangerFS struct {
	file *dataRangerFileInfo
	// deviceBlocks is the declared size (in 4096-byte blocks) of the backing device.
	deviceBlocks uint64
}

func (f *dataRangerFS) DeviceBlocks() uint64 { return f.deviceBlocks }

func (f *dataRangerFS) Open(name string) (fs.File, error) {
	if name == "." {
		return &dataRangerDir{fs: f}, nil
	}
	if name == f.file.name {
		return &dataRangerFile{info: f.file}, nil
	}
	return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
}

type dataRangerDir struct {
	fs      *dataRangerFS
	didRead bool
}

func (d *dataRangerDir) Stat() (fs.FileInfo, error) {
	return &dataRangerDirInfo{}, nil
}
func (d *dataRangerDir) Read([]byte) (int, error) {
	return 0, &fs.PathError{Op: "read", Path: ".", Err: fmt.Errorf("is a directory")}
}
func (d *dataRangerDir) Close() error { return nil }
func (d *dataRangerDir) ReadDir(n int) ([]fs.DirEntry, error) {
	if d.didRead {
		return nil, io.EOF
	}
	d.didRead = true
	return []fs.DirEntry{&dataRangerEntry{info: d.fs.file}}, nil
}

type dataRangerDirInfo struct{}

func (i *dataRangerDirInfo) Name() string       { return "." }
func (i *dataRangerDirInfo) Size() int64        { return 0 }
func (i *dataRangerDirInfo) Mode() fs.FileMode  { return fs.ModeDir | 0o755 }
func (i *dataRangerDirInfo) ModTime() time.Time { return time.Time{} }
func (i *dataRangerDirInfo) IsDir() bool        { return true }
func (i *dataRangerDirInfo) Sys() any           { return nil }

type dataRangerEntry struct{ info *dataRangerFileInfo }

func (e *dataRangerEntry) Name() string               { return e.info.name }
func (e *dataRangerEntry) IsDir() bool                { return false }
func (e *dataRangerEntry) Type() fs.FileMode          { return 0 }
func (e *dataRangerEntry) Info() (fs.FileInfo, error) { return e.info, nil }

type dataRangerFile struct {
	info   *dataRangerFileInfo
	offset int64
}

func (f *dataRangerFile) Stat() (fs.FileInfo, error) { return f.info, nil }
func (f *dataRangerFile) Read(p []byte) (int, error) {
	if f.offset >= f.info.size {
		return 0, io.EOF
	}
	var n int
	if f.info.content != nil {
		// Serve actual content so leak-detection tests can catch accidental reads.
		n = copy(p, f.info.content[f.offset:])
	} else {
		// No content supplied: return zeros up to size.
		end := f.info.size - f.offset
		if int64(len(p)) < end {
			end = int64(len(p))
		}
		for i := range p[:end] {
			p[i] = 0
		}
		n = int(end)
	}
	f.offset += int64(n)
	return n, nil
}
func (f *dataRangerFile) Close() error { return nil }

// TestCopyFromDataRange verifies that CopyFrom(MetadataOnly) uses the
// DataRange() accessor from a source FileInfo to synthesise chunk indexes
// in the output EROFS image, and that the resulting image is valid.
//
// It also verifies that chunksFromRanges rejects invalid inputs (negative
// offsets, non-positive sizes, unaligned offsets).
func TestCopyFromDataRange(t *testing.T) {
	const blockSize = 4096

	t.Run("single contiguous range", func(t *testing.T) {
		// One file, two blocks starting at physical block 10 on device 0.
		src := &dataRangerFS{
			deviceBlocks: 1024,
			file: &dataRangerFileInfo{
				name: "data.bin",
				size: blockSize * 2,
				ranges: []erofs.DataRange{
					{Device: 0, Offset: blockSize * 10, Size: blockSize * 2},
				},
			},
		}

		var buf testBuffer
		w := erofs.Create(&buf)
		if err := w.CopyFrom(src, erofs.MetadataOnly()); err != nil {
			t.Fatal("CopyFrom:", err)
		}
		if err := w.Close(); err != nil {
			t.Fatal("Close:", err)
		}

		erofstest.FsckErofsBytes(t, buf.Bytes())

		// Open the output image and verify DataRange() on the file.
		dstFS, err := erofs.Open(bytes.NewReader(buf.Bytes()),
			erofs.WithExtraDevices(bytes.NewReader(make([]byte, 1024*blockSize))))
		if err != nil {
			t.Fatal("Open:", err)
		}
		info := statDataRange(t, dstFS, "data.bin")
		if len(info) == 0 {
			t.Fatal("DataRange() returned nil for chunk-based file")
		}
		// Device 0 on the source becomes DeviceID=1 in EROFS, which is
		// what buildChunkDataRanges stores directly into DataRange.Device.
		got := info[0]
		if got.Device != 1 {
			t.Errorf("Device = %d, want 1", got.Device)
		}
		if got.Offset != blockSize*10 {
			t.Errorf("Offset = %d, want %d", got.Offset, blockSize*10)
		}
		if got.Size != blockSize*2 {
			t.Errorf("Size = %d, want %d", got.Size, blockSize*2)
		}
	})

	t.Run("multiple ranges on one device", func(t *testing.T) {
		// Non-contiguous ranges: block 5 (1 block) and block 20 (3 blocks).
		src := &dataRangerFS{
			deviceBlocks: 1024,
			file: &dataRangerFileInfo{
				name: "sparse.bin",
				size: blockSize * 4, // 4 logical blocks total
				ranges: []erofs.DataRange{
					{Device: 0, Offset: blockSize * 5, Size: blockSize * 1},
					{Device: 0, Offset: blockSize * 20, Size: blockSize * 3},
				},
			},
		}

		var buf testBuffer
		w := erofs.Create(&buf)
		if err := w.CopyFrom(src, erofs.MetadataOnly()); err != nil {
			t.Fatal("CopyFrom:", err)
		}
		if err := w.Close(); err != nil {
			t.Fatal("Close:", err)
		}

		erofstest.FsckErofsBytes(t, buf.Bytes())

		dstFS, err := erofs.Open(bytes.NewReader(buf.Bytes()),
			erofs.WithExtraDevices(bytes.NewReader(make([]byte, 1024*blockSize))))
		if err != nil {
			t.Fatal("Open:", err)
		}
		ranges := statDataRange(t, dstFS, "sparse.bin")
		if len(ranges) != 2 {
			t.Fatalf("DataRange() len = %d, want 2; ranges = %v", len(ranges), ranges)
		}
		if ranges[0].Device != 1 || ranges[0].Offset != blockSize*5 || ranges[0].Size != blockSize {
			t.Errorf("ranges[0] = %+v, want {Device:1 Offset:%d Size:%d}", ranges[0], blockSize*5, blockSize)
		}
		if ranges[1].Device != 1 || ranges[1].Offset != blockSize*20 || ranges[1].Size != blockSize*3 {
			t.Errorf("ranges[1] = %+v, want {Device:1 Offset:%d Size:%d}", ranges[1], blockSize*20, blockSize*3)
		}
	})

	t.Run("no data written for metadata-only", func(t *testing.T) {
		// CopyFrom(MetadataOnly) must not copy any file data into the image.
		// Read() returns the marker so that if CopyFrom accidentally opens
		// and reads the file the marker will appear in the output image.
		marker := bytes.Repeat([]byte("DATA_LEAK_CHECK"), 100)
		src := &dataRangerFS{
			deviceBlocks: 256,
			file: &dataRangerFileInfo{
				name:    "file.bin",
				size:    int64(len(marker)),
				content: marker,
				ranges:  []erofs.DataRange{{Device: 0, Offset: 0, Size: int64(len(marker))}},
			},
		}
		var buf testBuffer
		w := erofs.Create(&buf)
		if err := w.CopyFrom(src, erofs.MetadataOnly()); err != nil {
			t.Fatal("CopyFrom:", err)
		}
		if err := w.Close(); err != nil {
			t.Fatal("Close:", err)
		}
		if bytes.Contains(buf.Bytes(), marker) {
			t.Error("metadata-only image contains file data — leak detected")
		}
	})

	t.Run("sparse_hole_round_trip", func(t *testing.T) {
		// A full-coverage slice with a hole entry should round-trip correctly.
		// File layout: 1 data block at physical block 7, then 3-block hole.
		// After CopyFrom(MetadataOnly) the output image should be valid (fsck),
		// and reading the file back must yield:
		//   - DataRange with Device=1, Offset=blockSize*7, Size=blockSize  (data)
		//   - DataRange with Offset==-1, Size=blockSize*3                  (hole)
		const blockSize = 4096
		src := &dataRangerFS{
			deviceBlocks: 1024,
			file: &dataRangerFileInfo{
				name: "sparse.bin",
				size: blockSize * 4,
				ranges: []erofs.DataRange{
					{Device: 0, Offset: blockSize * 7, Size: blockSize},
					{Offset: -1, Size: blockSize * 3},
				},
			},
		}
		var buf testBuffer
		w := erofs.Create(&buf)
		if err := w.CopyFrom(src, erofs.MetadataOnly()); err != nil {
			t.Fatal("CopyFrom:", err)
		}
		if err := w.Close(); err != nil {
			t.Fatal("Close:", err)
		}

		erofstest.FsckErofsBytes(t, buf.Bytes())

		dstFS, err := erofs.Open(bytes.NewReader(buf.Bytes()),
			erofs.WithExtraDevices(bytes.NewReader(make([]byte, 1024*blockSize))))
		if err != nil {
			t.Fatal("Open:", err)
		}
		ranges := statDataRange(t, dstFS, "sparse.bin")

		// Verify total coverage equals file size.
		var total int64
		for _, r := range ranges {
			total += r.Size
		}
		if total != blockSize*4 {
			t.Fatalf("total DataRange size = %d, want %d; ranges = %+v", total, blockSize*4, ranges)
		}

		// Find the data range and verify it points to physical block 7 on device 1.
		var dataRanges, holeRanges []erofs.DataRange
		for _, r := range ranges {
			if r.Offset == -1 {
				holeRanges = append(holeRanges, r)
			} else {
				dataRanges = append(dataRanges, r)
			}
		}
		if len(dataRanges) != 1 {
			t.Fatalf("want 1 data range, got %d; ranges = %+v", len(dataRanges), ranges)
		}
		dr := dataRanges[0]
		if dr.Device != 1 || dr.Offset != blockSize*7 || dr.Size != blockSize {
			t.Errorf("data range = %+v, want {Device:1 Offset:%d Size:%d}", dr, blockSize*7, blockSize)
		}
		// Hole ranges should cover the remaining 3 blocks.
		var holeTotal int64
		for _, r := range holeRanges {
			holeTotal += r.Size
		}
		if holeTotal != blockSize*3 {
			t.Errorf("hole total = %d, want %d; holeRanges = %+v", holeTotal, blockSize*3, holeRanges)
		}
	})
}

// TestChunksFromRangesValidation verifies that chunksFromRanges rejects
// invalid DataRange inputs instead of silently producing corrupt chunk entries.
func TestChunksFromRangesValidation(t *testing.T) {
	// Use a non-EROFS source that exercises the chunksFromRanges code path.
	// CopyFrom(MetadataOnly) on a DataRange-implementing source calls it.
	tryRanges := func(t *testing.T, ranges []erofs.DataRange) error {
		t.Helper()
		src := &dataRangerFS{
			deviceBlocks: 1024,
			file: &dataRangerFileInfo{
				name:   "f.bin",
				size:   4096 * 4,
				ranges: ranges,
			},
		}
		var buf testBuffer
		w := erofs.Create(&buf)
		err := w.CopyFrom(src, erofs.MetadataOnly())
		if err == nil {
			_ = w.Close()
		}
		return err
	}

	t.Run("negative offset", func(t *testing.T) {
		err := tryRanges(t, []erofs.DataRange{{Device: 0, Offset: -4096, Size: 4096}})
		if err == nil {
			t.Fatal("expected error for negative Offset, got nil")
		}
	})

	t.Run("zero size", func(t *testing.T) {
		err := tryRanges(t, []erofs.DataRange{{Device: 0, Offset: 0, Size: 0}})
		if err == nil {
			t.Fatal("expected error for zero Size, got nil")
		}
	})

	t.Run("negative size", func(t *testing.T) {
		err := tryRanges(t, []erofs.DataRange{{Device: 0, Offset: 0, Size: -1}})
		if err == nil {
			t.Fatal("expected error for negative Size, got nil")
		}
	})

	t.Run("unaligned offset", func(t *testing.T) {
		err := tryRanges(t, []erofs.DataRange{{Device: 0, Offset: 100, Size: 4096}})
		if err == nil {
			t.Fatal("expected error for unaligned Offset, got nil")
		}
	})

	t.Run("device out of range", func(t *testing.T) {
		err := tryRanges(t, []erofs.DataRange{{Device: 1, Offset: 4096, Size: 4096}})
		if err == nil {
			t.Fatal("expected error for Device!=0, got nil")
		}
	})

	t.Run("device wrap overflow", func(t *testing.T) {
		err := tryRanges(t, []erofs.DataRange{{Device: 0xFFFF, Offset: 4096, Size: 4096}})
		if err == nil {
			t.Fatal("expected error for Device=0xFFFF (wraps to DeviceID=0), got nil")
		}
	})

	t.Run("total_size_mismatch_under", func(t *testing.T) {
		// Slice total (4096) < file size (16384).
		err := tryRanges(t, []erofs.DataRange{{Device: 0, Offset: 0, Size: 4096}})
		if err == nil {
			t.Fatal("expected error for under-coverage, got nil")
		}
	})

	t.Run("total_size_mismatch_over", func(t *testing.T) {
		// Slice total (4096*5) > file size (16384).
		err := tryRanges(t, []erofs.DataRange{{Device: 0, Offset: 0, Size: 4096 * 5}})
		if err == nil {
			t.Fatal("expected error for over-coverage, got nil")
		}
	})

	t.Run("hole_entry_accepted", func(t *testing.T) {
		// Full-coverage slice with a hole entry — holes are now supported.
		// 1 data block + 3-block hole = 4 blocks == file size (16384).
		err := tryRanges(t, []erofs.DataRange{
			{Device: 0, Offset: 0, Size: 4096},
			{Offset: -1, Size: 4096 * 3},
		})
		if err != nil {
			t.Fatalf("unexpected error for valid hole entry: %v", err)
		}
	})

	t.Run("non_final_size_unaligned", func(t *testing.T) {
		// Middle range has non-block-aligned Size (100 bytes).
		// total = 100 + (16384-100) = 16384 so coverage is satisfied.
		err := tryRanges(t, []erofs.DataRange{
			{Device: 0, Offset: 0, Size: 100},
			{Device: 0, Offset: 4096, Size: 4096*4 - 100},
		})
		if err == nil {
			t.Fatal("expected error for non-final unaligned Size, got nil")
		}
	})

	t.Run("final_size_partial_ok", func(t *testing.T) {
		// Final range has a partial last block (file size is 16384 = 4*4096 exactly,
		// but here we use a 3.5-block file to get a partial tail).
		// Override file size via a separate dataRangerFS with size 4096*3+512.
		partialSize := int64(4096*3 + 512)
		src := &dataRangerFS{
			deviceBlocks: 1024,
			file: &dataRangerFileInfo{
				name: "f.bin",
				size: partialSize,
				ranges: []erofs.DataRange{
					{Device: 0, Offset: 0, Size: 4096 * 3},
					{Device: 0, Offset: 4096 * 3, Size: 512},
				},
			},
		}
		var buf testBuffer
		w := erofs.Create(&buf)
		err := w.CopyFrom(src, erofs.MetadataOnly())
		if err == nil {
			_ = w.Close()
		}
		if err != nil {
			t.Fatalf("unexpected error for valid partial final range: %v", err)
		}
	})

	t.Run("valid range passes", func(t *testing.T) {
		err := tryRanges(t, []erofs.DataRange{{Device: 0, Offset: 4096, Size: 4096 * 4}})
		if err != nil {
			t.Fatalf("unexpected error for valid range: %v", err)
		}
	})
}

// statDataRange opens the named file in fsys via Stat() and returns its
// DataRange() if the FileInfo supports it.
func statDataRange(t *testing.T, fsys fs.FS, name string) []erofs.DataRange {
	t.Helper()
	f, err := fsys.Open(name)
	if err != nil {
		t.Fatalf("Open(%s): %v", name, err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat(%s): %v", name, err)
	}
	type dataRanger interface {
		DataRange() []erofs.DataRange
	}
	dr, ok := info.(dataRanger)
	if !ok {
		t.Fatalf("FileInfo for %s does not implement DataRange()", name)
	}
	return dr.DataRange()
}

// ---------------------------------------------------------------------------
// Tests for new features: WriterStat (Sys), ReadLink/Lstat, Link
// ---------------------------------------------------------------------------

// TestWriterSys verifies that FileInfo.Sys() returns a *WriterStat with
// correct UID, GID, Rdev, Mtime, Nlink, and Xattrs — all accessible before
// Close is called.
func TestWriterSys(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	// Regular file with ownership, custom mtime, and xattr.
	f, err := fsys.Create("/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := f.Chown(1000, 2000); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Chtimes("/file.txt", time.Time{}, time.Unix(1700000000, 999)); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Setxattr("/file.txt", "user.foo", "bar"); err != nil {
		t.Fatal(err)
	}

	// Directory.
	if err := fsys.Mkdir("/dir", 0o750); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Chown("/dir", 500, 600); err != nil {
		t.Fatal(err)
	}

	// Symlink.
	if err := fsys.Symlink("file.txt", "/link"); err != nil {
		t.Fatal(err)
	}

	// Character device (whiteout style: rdev=0).
	if err := fsys.Mknod("/null", disk.StatTypeChrdev, 0); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Chown("/null", 0, 0); err != nil {
		t.Fatal(err)
	}

	// --- Check regular file ---
	fi, err := fsys.Stat("/file.txt")
	if err != nil {
		t.Fatal(err)
	}
	ws, ok := fi.Sys().(*erofs.WriterStat)
	if !ok {
		t.Fatalf("Sys() returned %T, want *erofs.WriterStat", fi.Sys())
	}
	if ws.UID != 1000 {
		t.Errorf("file UID = %d, want 1000", ws.UID)
	}
	if ws.GID != 2000 {
		t.Errorf("file GID = %d, want 2000", ws.GID)
	}
	if ws.Mtime != 1700000000 {
		t.Errorf("file Mtime = %d, want 1700000000", ws.Mtime)
	}
	if ws.MtimeNs != 999 {
		t.Errorf("file MtimeNs = %d, want 999", ws.MtimeNs)
	}
	if ws.Nlink != 1 {
		t.Errorf("file Nlink = %d, want 1", ws.Nlink)
	}
	if ws.Xattrs["user.foo"] != "bar" {
		t.Errorf("file xattr user.foo = %q, want %q", ws.Xattrs["user.foo"], "bar")
	}

	// --- Check directory ---
	di, err := fsys.Stat("/dir")
	if err != nil {
		t.Fatal(err)
	}
	dws, ok := di.Sys().(*erofs.WriterStat)
	if !ok {
		t.Fatalf("dir Sys() returned %T, want *erofs.WriterStat", di.Sys())
	}
	if dws.UID != 500 {
		t.Errorf("dir UID = %d, want 500", dws.UID)
	}
	if dws.GID != 600 {
		t.Errorf("dir GID = %d, want 600", dws.GID)
	}
	if dws.Nlink != 2 { // directory nlink starts at 2 (self + parent)
		t.Errorf("dir Nlink = %d, want 2", dws.Nlink)
	}

	// --- Check symlink ---
	li, err := fsys.Stat("/link")
	if err != nil {
		t.Fatal(err)
	}
	lws, ok := li.Sys().(*erofs.WriterStat)
	if !ok {
		t.Fatalf("link Sys() returned %T, want *erofs.WriterStat", li.Sys())
	}
	if lws.Nlink != 1 {
		t.Errorf("symlink Nlink = %d, want 1", lws.Nlink)
	}

	// --- Check char device ---
	ni, err := fsys.Stat("/null")
	if err != nil {
		t.Fatal(err)
	}
	nws, ok := ni.Sys().(*erofs.WriterStat)
	if !ok {
		t.Fatalf("device Sys() returned %T, want *erofs.WriterStat", ni.Sys())
	}
	if nws.Rdev != 0 {
		t.Errorf("device Rdev = %d, want 0", nws.Rdev)
	}

	// --- Verify WriterStat xattr map is a copy (mutations don't affect writer) ---
	ws.Xattrs["user.foo"] = "mutated"
	fi2, _ := fsys.Stat("/file.txt")
	ws2, _ := fi2.Sys().(*erofs.WriterStat)
	if ws2.Xattrs["user.foo"] != "bar" {
		t.Error("WriterStat Xattrs is not a defensive copy")
	}

	// --- Verify Sys() is consistent with round-tripped image ---
	if err := fsys.Close(); err != nil {
		t.Fatal(err)
	}
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	imgFI, err := fs.Stat(efs, "file.txt")
	if err != nil {
		t.Fatal(err)
	}
	imgSt, ok := imgFI.Sys().(*erofs.Stat)
	if !ok {
		t.Fatalf("image Sys() returned %T, want *erofs.Stat", imgFI.Sys())
	}
	if imgSt.UID != 1000 {
		t.Errorf("round-trip UID = %d, want 1000", imgSt.UID)
	}
	if imgSt.GID != 2000 {
		t.Errorf("round-trip GID = %d, want 2000", imgSt.GID)
	}
	if imgSt.Mtime != 1700000000 {
		t.Errorf("round-trip Mtime = %d, want 1700000000", imgSt.Mtime)
	}
	xval, ok := imgSt.Xattrs["user.foo"]
	if !ok || xval != "bar" {
		t.Errorf("round-trip xattr user.foo = %q (ok=%v), want %q", xval, ok, "bar")
	}
}

// TestWriterSysDirNlink verifies that WriterStat.Nlink for a directory
// accounts for live child directories (2 + childDirs), matching the on-disk
// nlink computed by buildErofsTree, rather than a flat 2. It also checks
// that removing a child directory is reflected before Close.
func TestWriterSysDirNlink(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	if err := fsys.Mkdir("/parent", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mkdir("/parent/sub1", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mkdir("/parent/sub2", 0o755); err != nil {
		t.Fatal(err)
	}
	// A regular file child should not contribute to nlink.
	f, err := fsys.Create("/parent/file")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	fi, err := fsys.Stat("/parent")
	if err != nil {
		t.Fatal(err)
	}
	ws, ok := fi.Sys().(*erofs.WriterStat)
	if !ok {
		t.Fatalf("Sys() returned %T, want *erofs.WriterStat", fi.Sys())
	}
	if ws.Nlink != 4 { // 2 (self + "..") + 2 child directories
		t.Errorf("parent Nlink = %d, want 4", ws.Nlink)
	}

	// Explicit SetNlink should still override the computed value.
	if err := fsys.SetNlink("/parent", 9); err != nil {
		t.Fatal(err)
	}
	fi3, err := fsys.Stat("/parent")
	if err != nil {
		t.Fatal(err)
	}
	ws3, _ := fi3.Sys().(*erofs.WriterStat)
	if ws3.Nlink != 9 {
		t.Errorf("parent Nlink after SetNlink = %d, want 9", ws3.Nlink)
	}

	if err := fsys.Close(); err != nil {
		t.Fatal(err)
	}
	erofstest.FsckErofsBytes(t, buf.Bytes())
}

// TestWriterMetadataOpsErrorOp verifies that Chmod, Chown, Chtimes,
// Setxattr, and SetNlink each report their own operation name in the
// returned *fs.PathError.Op (e.g. "chmod"), rather than a generic
// internal lookup name, when given a path that does not exist.
func TestWriterMetadataOpsErrorOp(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	cases := []struct {
		wantOp string
		fn     func() error
	}{
		{"chmod", func() error { return fsys.Chmod("/missing", 0o644) }},
		{"chown", func() error { return fsys.Chown("/missing", 1000, 1000) }},
		{"chtimes", func() error { return fsys.Chtimes("/missing", time.Now(), time.Now()) }},
		{"setxattr", func() error { return fsys.Setxattr("/missing", "user.foo", "bar") }},
		{"setnlink", func() error { return fsys.SetNlink("/missing", 2) }},
	}
	for _, tc := range cases {
		err := tc.fn()
		if err == nil {
			t.Errorf("%s: expected error for missing path, got nil", tc.wantOp)
			continue
		}
		var pe *fs.PathError
		if !errors.As(err, &pe) {
			t.Errorf("%s: error is not *fs.PathError: %T %v", tc.wantOp, err, err)
			continue
		}
		if pe.Op != tc.wantOp {
			t.Errorf("%s: PathError.Op = %q, want %q", tc.wantOp, pe.Op, tc.wantOp)
		}
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s: error is not fs.ErrNotExist: %v", tc.wantOp, err)
		}
	}
}

// TestWriterReadLink verifies that ReadLink returns the correct target and
// errors correctly for non-symlinks. Together with Lstat it checks that
// Writer implements fs.ReadLinkFS.
func TestWriterReadLink(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	if err := fsys.Symlink("/some/target", "/link"); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Symlink("relative/path", "/rellink"); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Mkdir("/dir", 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := fsys.Create("/file")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// ReadLink on an absolute symlink.
	target, err := fsys.ReadLink("/link")
	if err != nil {
		t.Fatalf("ReadLink /link: %v", err)
	}
	if target != "/some/target" {
		t.Errorf("ReadLink /link = %q, want %q", target, "/some/target")
	}

	// ReadLink on a relative symlink.
	target, err = fsys.ReadLink("/rellink")
	if err != nil {
		t.Fatalf("ReadLink /rellink: %v", err)
	}
	if target != "relative/path" {
		t.Errorf("ReadLink /rellink = %q, want %q", target, "relative/path")
	}

	// ReadLink on a directory must fail.
	_, err = fsys.ReadLink("/dir")
	if err == nil {
		t.Error("ReadLink on directory should fail")
	}

	// ReadLink on a regular file must fail.
	_, err = fsys.ReadLink("/file")
	if err == nil {
		t.Error("ReadLink on regular file should fail")
	}

	// ReadLink on a nonexistent path must fail.
	_, err = fsys.ReadLink("/nonexistent")
	if err == nil {
		t.Error("ReadLink on nonexistent path should fail")
	}

	// Lstat on a symlink does not follow; reports ModeSymlink.
	fi, err := fsys.Lstat("/link")
	if err != nil {
		t.Fatalf("Lstat /link: %v", err)
	}
	if fi.Mode().Type() != fs.ModeSymlink {
		t.Errorf("Lstat /link mode = %v, want symlink", fi.Mode().Type())
	}

	// Lstat on a directory reports ModeDir.
	fi, err = fsys.Lstat("/dir")
	if err != nil {
		t.Fatalf("Lstat /dir: %v", err)
	}
	if !fi.IsDir() {
		t.Errorf("Lstat /dir: expected directory")
	}

	// Writer satisfies the readLinker interface (Lstat + ReadLink + Open).
	type readLinker interface {
		Lstat(string) (fs.FileInfo, error)
		ReadLink(string) (string, error)
	}
	var _ readLinker = fsys

	// Verify round-trip: after Close + Open, ReadLink still works.
	if err := fsys.Close(); err != nil {
		t.Fatal(err)
	}
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	// The opened image also implements Lstat + ReadLink.
	rls, ok := efs.(interface{ ReadLink(string) (string, error) })
	if !ok {
		t.Fatal("opened image does not implement ReadLink")
	}
	imgTarget, err := rls.ReadLink("link")
	if err != nil {
		t.Fatalf("image ReadLink link: %v", err)
	}
	if imgTarget != "/some/target" {
		t.Errorf("image ReadLink link = %q, want %q", imgTarget, "/some/target")
	}
}

// TestWriterLink verifies that Link creates a hard link: both names resolve
// to the same inode, nlink is updated on both, and the data is shared.
func TestWriterLink(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	// Create a file then hard-link it.
	f, err := fsys.Create("/original")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("shared content")); err != nil {
		t.Fatal(err)
	}
	if err := f.Chown(42, 43); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	if err := fsys.Link("/original", "/hardlink"); err != nil {
		t.Fatal(err)
	}

	// Both entries should report nlink == 2 via Sys().
	orig, err := fsys.Stat("/original")
	if err != nil {
		t.Fatal(err)
	}
	ows, ok := orig.Sys().(*erofs.WriterStat)
	if !ok {
		t.Fatalf("Sys() %T, want *WriterStat", orig.Sys())
	}
	if ows.Nlink != 2 {
		t.Errorf("original Nlink = %d, want 2", ows.Nlink)
	}

	link, err := fsys.Stat("/hardlink")
	if err != nil {
		t.Fatal(err)
	}
	lws, ok := link.Sys().(*erofs.WriterStat)
	if !ok {
		t.Fatalf("Sys() %T, want *WriterStat", link.Sys())
	}
	if lws.Nlink != 2 {
		t.Errorf("hardlink Nlink = %d, want 2", lws.Nlink)
	}

	// Data is readable through the hard link.
	hf, err := fsys.Open("/hardlink")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(hf)
	if cerr := hf.Close(); cerr != nil && err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "shared content" {
		t.Errorf("hardlink data = %q, want %q", data, "shared content")
	}

	// Third link: nlink becomes 3.
	if err := fsys.Mkdir("/subdir", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Link("/original", "/subdir/link3"); err != nil {
		t.Fatal(err)
	}
	orig3, err := fsys.Stat("/original")
	if err != nil {
		t.Fatal(err)
	}
	if ws3, _ := orig3.Sys().(*erofs.WriterStat); ws3.Nlink != 3 {
		t.Errorf("after third link, Nlink = %d, want 3", ws3.Nlink)
	}

	// Link errors: nonexistent source.
	if err := fsys.Link("/nonexistent", "/dst"); err == nil {
		t.Error("Link nonexistent source should fail")
	}

	// Link errors: duplicate destination.
	if err := fsys.Link("/original", "/hardlink"); err == nil {
		t.Error("Link to existing destination should fail")
	}

	// Link errors: directory source.
	if err := fsys.Link("/subdir", "/dirlink"); err == nil {
		t.Error("Link of directory should fail")
	}

	// Verify round-trip: nlink and data must survive Close + Open.
	if err := fsys.Close(); err != nil {
		t.Fatal(err)
	}
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	erofstest.CheckFile(t, efs, "original", "shared content")
	erofstest.CheckFile(t, efs, "hardlink", "shared content")
	erofstest.CheckFile(t, efs, "subdir/link3", "shared content")

	imgFI, err := fs.Stat(efs, "original")
	if err != nil {
		t.Fatal(err)
	}
	imgSt, ok := imgFI.Sys().(*erofs.Stat)
	if !ok {
		t.Fatalf("image Sys() %T, want *erofs.Stat", imgFI.Sys())
	}
	if imgSt.Nlink != 3 {
		t.Errorf("image nlink = %d, want 3", imgSt.Nlink)
	}

	// All three names must share the same inode number.
	liFI, err := fs.Stat(efs, "hardlink")
	if err != nil {
		t.Fatal(err)
	}
	liSt, _ := liFI.Sys().(*erofs.Stat)
	l3FI, err := fs.Stat(efs, "subdir/link3")
	if err != nil {
		t.Fatal(err)
	}
	l3St, _ := l3FI.Sys().(*erofs.Stat)

	if imgSt.Ino != liSt.Ino {
		t.Errorf("original ino %d != hardlink ino %d", imgSt.Ino, liSt.Ino)
	}
	if imgSt.Ino != l3St.Ino {
		t.Errorf("original ino %d != link3 ino %d", imgSt.Ino, l3St.Ino)
	}
}

// TestWriterLinkSharedInode verifies that hard links share the inode: a link
// taken before the source file is closed still sees the final data and size,
// and a metadata change through one name is visible through the other.
func TestWriterLinkSharedInode(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	f, err := fsys.Create("/a")
	if err != nil {
		t.Fatal(err)
	}
	// Link before any data is written and before Close.
	if err := fsys.Link("/a", "/b"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("late content")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// The link must see the final size and data written after Link.
	bi, err := fsys.Stat("/b")
	if err != nil {
		t.Fatal(err)
	}
	if bi.Size() != int64(len("late content")) {
		t.Errorf("link size = %d, want %d", bi.Size(), len("late content"))
	}
	bf, err := fsys.Open("/b")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(bf)
	if cerr := bf.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "late content" {
		t.Errorf("link data = %q, want %q", data, "late content")
	}

	// Metadata change through one name is visible through the other.
	if err := fsys.Chown("/a", 7, 8); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Chmod("/b", 0o600); err != nil {
		t.Fatal(err)
	}
	ai, err := fsys.Stat("/a")
	if err != nil {
		t.Fatal(err)
	}
	as := ai.Sys().(*erofs.WriterStat)
	if as.UID != 7 || as.GID != 8 {
		t.Errorf("source owner = %d:%d, want 7:8", as.UID, as.GID)
	}
	if ai.Mode().Perm() != 0o600 {
		t.Errorf("source mode = %o, want 600 (chmod via link)", ai.Mode().Perm())
	}

	// A link of a link resolves to the same single inode owner.
	if err := fsys.Link("/b", "/c"); err != nil {
		t.Fatal(err)
	}
	ci := fsvStat(t, fsys, "/c")
	if ci.Sys().(*erofs.WriterStat).Nlink != 3 {
		t.Errorf("nlink after chained link = %d, want 3", ci.Sys().(*erofs.WriterStat).Nlink)
	}
}

// fsvStat is a small helper to stat and fail the test on error.
func fsvStat(t *testing.T, fsys *erofs.Writer, name string) fs.FileInfo {
	t.Helper()
	fi, err := fsys.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	return fi
}

// TestWriterSymlinkTraversal verifies that the Writer does not follow symlinks
// during lookup and reports an explicit ErrNotDirectory when a path traverses
// through a symlink or a regular file, distinguishing misuse from a plain miss.
func TestWriterSymlinkTraversal(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	if err := fsys.Mkdir("/dir", 0o755); err != nil {
		t.Fatal(err)
	}
	df, err := fsys.Create("/dir/file")
	if err != nil {
		t.Fatal(err)
	}
	if err := df.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Symlink("/dir", "/link"); err != nil {
		t.Fatal(err)
	}
	rf, err := fsys.Create("/regular")
	if err != nil {
		t.Fatal(err)
	}
	if err := rf.Close(); err != nil {
		t.Fatal(err)
	}

	// Traversal through a symlink is not supported: explicit ErrNotDirectory,
	// not a bare ErrNotExist.
	for _, op := range []struct {
		name string
		fn   func(string) error
	}{
		{"open", func(p string) error { _, e := fsys.Open(p); return e }},
		{"stat", func(p string) error { _, e := fsys.Stat(p); return e }},
		{"readlink", func(p string) error { _, e := fsys.ReadLink(p); return e }},
	} {
		err := op.fn("/link/file")
		if !errors.Is(err, erofs.ErrNotDirectory) {
			t.Errorf("%s through symlink: got %v, want ErrNotDirectory", op.name, err)
		}
		if errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s through symlink should not report ErrNotExist", op.name)
		}
	}

	// Traversal through a regular file is also ErrNotDirectory.
	if _, err := fsys.Open("/regular/child"); !errors.Is(err, erofs.ErrNotDirectory) {
		t.Errorf("open through regular file: got %v, want ErrNotDirectory", err)
	}

	// A genuinely absent path under a real directory is ErrNotExist.
	if _, err := fsys.Open("/dir/missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("open missing path: got %v, want ErrNotExist", err)
	}
	if errors.Is(func() error { _, e := fsys.Open("/dir/missing"); return e }(), erofs.ErrNotDirectory) {
		t.Error("missing path should not report ErrNotDirectory")
	}

	// ReadLink on the symlink itself still works.
	target, err := fsys.ReadLink("/link")
	if err != nil {
		t.Fatalf("ReadLink /link: %v", err)
	}
	if target != "/dir" {
		t.Errorf("ReadLink /link = %q, want /dir", target)
	}
}

// TestWriterLinkRemoveNlink verifies that removing a hard-linked name via a
// whiteout (Merge) decrements the shared nlink counter, so the surviving names
// report the correct count.
func TestWriterLinkRemoveNlink(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	// Create three names for one inode.
	f, err := fsys.Create("/a")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Link("/a", "/b"); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Link("/a", "/c"); err != nil {
		t.Fatal(err)
	}

	checkNlink := func(name string, want uint32) {
		t.Helper()
		fi, err := fsys.Stat(name)
		if err != nil {
			t.Fatalf("Stat %s: %v", name, err)
		}
		ws, ok := fi.Sys().(*erofs.WriterStat)
		if !ok {
			t.Fatalf("Sys() %T", fi.Sys())
		}
		if ws.Nlink != want {
			t.Errorf("%s: Nlink = %d, want %d", name, ws.Nlink, want)
		}
	}

	checkNlink("/a", 3)
	checkNlink("/b", 3)
	checkNlink("/c", 3)

	// Simulate a whiteout removing /b via a Merge layer.
	// Merge uses AUFS-style whiteouts: a file named ".wh.<target>".
	var buf2 testBuffer
	layer := erofs.Create(&buf2)
	wh, err := layer.Create("/.wh.b")
	if err != nil {
		t.Fatal(err)
	}
	if err := wh.Close(); err != nil {
		t.Fatal(err)
	}
	if err := layer.Close(); err != nil {
		t.Fatal(err)
	}
	layerFS, err := erofs.Open(bytes.NewReader(buf2.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if err := fsys.CopyFrom(layerFS, erofs.Merge()); err != nil {
		t.Fatal(err)
	}

	// /b is gone; /a and /c nlink should now be 2.
	if _, err := fsys.Stat("/b"); err == nil {
		t.Error("/b should be absent after whiteout")
	}
	checkNlink("/a", 2)
	checkNlink("/c", 2)

	// The round-tripped image must also reflect nlink=2.
	if err := fsys.Close(); err != nil {
		t.Fatal(err)
	}
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	aFI, err := fs.Stat(efs, "a")
	if err != nil {
		t.Fatal(err)
	}
	aSt, ok := aFI.Sys().(*erofs.Stat)
	if !ok {
		t.Fatalf("image Sys() %T", aFI.Sys())
	}
	if aSt.Nlink != 2 {
		t.Errorf("image nlink = %d, want 2", aSt.Nlink)
	}
}

// TestWriterHardLinkReadDir verifies that ReadDir on a directory containing a
// hard link returns the correct Type(), IsDir(), and Info() for the link entry
// before Close is called. Secondary hard-link fsEntries carry no mode of their
// own; dirEntry must resolve through the inode owner.
func TestWriterHardLinkReadDir(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	// Create a regular file and a symlink, then hard-link the file.
	f, err := fsys.Create("/original")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	if err := f.Chown(10, 20); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Symlink("original", "/sym"); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Link("/original", "/hardlink"); err != nil {
		t.Fatal(err)
	}

	// Open root as a directory and read its entries.
	d, err := fsys.Open("/")
	if err != nil {
		t.Fatal(err)
	}
	rdf, ok := d.(fs.ReadDirFile)
	if !ok {
		t.Fatal("root Open did not return ReadDirFile")
	}
	entries, err := rdf.ReadDir(-1)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	byName := make(map[string]fs.DirEntry, len(entries))
	for _, e := range entries {
		byName[e.Name()] = e
	}

	// "original": regular file.
	orig, ok := byName["original"]
	if !ok {
		t.Fatal("original not found in ReadDir")
	}
	if orig.IsDir() {
		t.Error("original: IsDir() should be false")
	}
	if orig.Type() != 0 {
		t.Errorf("original: Type() = %v, want 0 (regular)", orig.Type())
	}

	// "hardlink": secondary hard-link entry — must reflect the source's mode.
	hl, ok := byName["hardlink"]
	if !ok {
		t.Fatal("hardlink not found in ReadDir")
	}
	if hl.IsDir() {
		t.Error("hardlink: IsDir() should be false for a regular file hard link")
	}
	if hl.Type() != 0 {
		t.Errorf("hardlink: Type() = %v, want 0 (regular); got wrong type (mode not resolved through inode)", hl.Type())
	}
	hlInfo, err := hl.Info()
	if err != nil {
		t.Fatal(err)
	}
	if hlInfo.Mode().Perm() == 0 {
		t.Error("hardlink: Info().Mode().Perm() is zero; inode not resolved")
	}
	hlStat, ok := hlInfo.Sys().(*erofs.WriterStat)
	if !ok {
		t.Fatalf("hardlink Info Sys() = %T, want *WriterStat", hlInfo.Sys())
	}
	if hlStat.UID != 10 || hlStat.GID != 20 {
		t.Errorf("hardlink owner = %d:%d, want 10:20", hlStat.UID, hlStat.GID)
	}
	if hlStat.Nlink != 2 {
		t.Errorf("hardlink Nlink = %d, want 2", hlStat.Nlink)
	}

	// "sym": symlink.
	sym, ok := byName["sym"]
	if !ok {
		t.Fatal("sym not found in ReadDir")
	}
	if sym.IsDir() {
		t.Error("sym: IsDir() should be false")
	}
	if sym.Type() != fs.ModeSymlink {
		t.Errorf("sym: Type() = %v, want ModeSymlink", sym.Type())
	}
}

// TestWriterLinkWhiteoutPrimary verifies that whiting out the original name
// of a hard-link set leaves the surviving names intact: data, nlink, and the
// shared on-disk inode (identical Ino) must all be correct. Under the old
// primary/linkSource model this worked by accident; under the shared-*fsInode
// model it is guaranteed regardless of which name is removed.
func TestWriterLinkWhiteoutPrimary(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	// /original is the first name created; /b and /c are hard links.
	f, err := fsys.Create("/original")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("inode content")); err != nil {
		t.Fatal(err)
	}
	if err := f.Chown(11, 22); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Link("/original", "/b"); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Link("/original", "/c"); err != nil {
		t.Fatal(err)
	}

	// Whiteout /original (the primary name) via a Merge layer.
	var wbuf testBuffer
	layer := erofs.Create(&wbuf)
	wh, err := layer.Create("/.wh.original")
	if err != nil {
		t.Fatal(err)
	}
	if err := wh.Close(); err != nil {
		t.Fatal(err)
	}
	if err := layer.Close(); err != nil {
		t.Fatal(err)
	}
	layerFS, err := erofs.Open(bytes.NewReader(wbuf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if err := fsys.CopyFrom(layerFS, erofs.Merge()); err != nil {
		t.Fatal(err)
	}

	// /original must be gone.
	if _, err := fsys.Stat("/original"); err == nil {
		t.Error("/original should be absent after whiteout")
	}

	// /b and /c must survive with nlink=2 and correct metadata.
	for _, name := range []string{"/b", "/c"} {
		fi, err := fsys.Stat(name)
		if err != nil {
			t.Fatalf("Stat %s: %v", name, err)
		}
		ws, ok := fi.Sys().(*erofs.WriterStat)
		if !ok {
			t.Fatalf("%s Sys() = %T", name, fi.Sys())
		}
		if ws.Nlink != 2 {
			t.Errorf("%s Nlink = %d, want 2", name, ws.Nlink)
		}
		if ws.UID != 11 || ws.GID != 22 {
			t.Errorf("%s owner = %d:%d, want 11:22", name, ws.UID, ws.GID)
		}
	}

	// Data must be readable through both surviving names.
	for _, name := range []string{"/b", "/c"} {
		rf, err := fsys.Open(name)
		if err != nil {
			t.Fatalf("Open %s: %v", name, err)
		}
		data, err := io.ReadAll(rf)
		_ = rf.Close()
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != "inode content" {
			t.Errorf("%s data = %q, want %q", name, data, "inode content")
		}
	}

	// Round-trip: /b and /c share exactly one on-disk inode (same Ino).
	if err := fsys.Close(); err != nil {
		t.Fatal(err)
	}
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	erofstest.CheckFile(t, efs, "b", "inode content")
	erofstest.CheckFile(t, efs, "c", "inode content")

	bFI, err := fs.Stat(efs, "b")
	if err != nil {
		t.Fatal(err)
	}
	cFI, err := fs.Stat(efs, "c")
	if err != nil {
		t.Fatal(err)
	}
	bSt := bFI.Sys().(*erofs.Stat)
	cSt := cFI.Sys().(*erofs.Stat)

	if bSt.Nlink != 2 {
		t.Errorf("image b Nlink = %d, want 2", bSt.Nlink)
	}
	if bSt.Ino != cSt.Ino {
		t.Errorf("b ino %d != c ino %d: should share one on-disk inode", bSt.Ino, cSt.Ino)
	}
}

// TestWriterLinkOverwriteNlink verifies that overwriting a hard-linked name
// via CopyFrom (merge overwrite semantics) decrements the shared nlink so
// the surviving names report the correct count. Before the fix, existing.ino
// was swapped without calling unlinkInode, leaving the shared nlink inflated.
func TestWriterLinkOverwriteNlink(t *testing.T) {
	var buf testBuffer
	fsys := erofs.Create(&buf)

	// /a and /b share one inode; nlink = 2.
	f, err := fsys.Create("/a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("original")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fsys.Link("/a", "/b"); err != nil {
		t.Fatal(err)
	}

	// Overwrite /b via a Merge layer with a new, independent file.
	var wbuf testBuffer
	layer := erofs.Create(&wbuf)
	lf, err := layer.Create("/b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lf.Write([]byte("replacement")); err != nil {
		t.Fatal(err)
	}
	if err := lf.Close(); err != nil {
		t.Fatal(err)
	}
	if err := layer.Close(); err != nil {
		t.Fatal(err)
	}
	layerFS, err := erofs.Open(bytes.NewReader(wbuf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if err := fsys.CopyFrom(layerFS, erofs.Merge()); err != nil {
		t.Fatal(err)
	}

	// /a's shared inode now has only one name; nlink must be 1.
	ai, err := fsys.Stat("/a")
	if err != nil {
		t.Fatal(err)
	}
	aws, ok := ai.Sys().(*erofs.WriterStat)
	if !ok {
		t.Fatalf("/a Sys() = %T, want *WriterStat", ai.Sys())
	}
	if aws.Nlink != 1 {
		t.Errorf("/a Nlink = %d, want 1 after /b was overwritten", aws.Nlink)
	}

	// /b is now an independent file with its own inode.
	bi, err := fsys.Stat("/b")
	if err != nil {
		t.Fatal(err)
	}
	bws, ok := bi.Sys().(*erofs.WriterStat)
	if !ok {
		t.Fatalf("/b Sys() = %T, want *WriterStat", bi.Sys())
	}
	if bws.Nlink != 0 && bws.Nlink != 1 {
		t.Errorf("/b Nlink = %d, want 0 or 1 (standalone)", bws.Nlink)
	}

	// Round-trip: /a must appear as a standalone inode with nlink=1.
	if err := fsys.Close(); err != nil {
		t.Fatal(err)
	}
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	erofstest.CheckFile(t, efs, "a", "original")
	erofstest.CheckFile(t, efs, "b", "replacement")

	aFI, err := fs.Stat(efs, "a")
	if err != nil {
		t.Fatal(err)
	}
	aSt, ok := aFI.Sys().(*erofs.Stat)
	if !ok {
		t.Fatalf("image /a Sys() = %T, want *Stat", aFI.Sys())
	}
	if aSt.Nlink != 1 {
		t.Errorf("image /a Nlink = %d, want 1", aSt.Nlink)
	}

	bFI, err := fs.Stat(efs, "b")
	if err != nil {
		t.Fatal(err)
	}
	bSt, ok := bFI.Sys().(*erofs.Stat)
	if !ok {
		t.Fatalf("image /b Sys() = %T, want *Stat", bFI.Sys())
	}
	// /a and /b must have distinct inodes now.
	if aSt.Ino == bSt.Ino {
		t.Errorf("/a ino %d == /b ino %d: should be distinct after overwrite", aSt.Ino, bSt.Ino)
	}
}

// TestCopyFromHostHardlinks verifies that CopyFrom, given a real host
// filesystem source containing hard-linked files, detects the shared (Dev,
// Ino) identity and coalesces the names onto one fsInode — the same effect
// as an explicit Link() call — instead of emitting duplicate, independent
// copies of the data.
func TestCopyFromHostHardlinks(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skipf("hard-link detection from syscall.Stat_t is not implemented for %s", runtime.GOOS)
	}

	dir := t.TempDir()
	origPath := filepath.Join(dir, "original")
	if err := os.WriteFile(origPath, []byte("shared content"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(origPath, filepath.Join(dir, "hardlink")); err != nil {
		t.Fatal(err)
	}
	// An unrelated file must not be treated as hard-linked.
	if err := os.WriteFile(filepath.Join(dir, "other"), []byte("unrelated"), 0o644); err != nil {
		t.Fatal(err)
	}

	var buf testBuffer
	fsys := erofs.Create(&buf)
	if err := fsys.CopyFrom(os.DirFS(dir)); err != nil {
		t.Fatal("CopyFrom:", err)
	}
	if err := fsys.Close(); err != nil {
		t.Fatal(err)
	}

	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	erofstest.CheckFile(t, efs, "original", "shared content")
	erofstest.CheckFile(t, efs, "hardlink", "shared content")
	erofstest.CheckFile(t, efs, "other", "unrelated")

	origSt := erofstest.Stat(t, efs, "original")
	linkSt := erofstest.Stat(t, efs, "hardlink")
	otherSt := erofstest.Stat(t, efs, "other")

	if origSt.Nlink != 2 {
		t.Errorf("original Nlink = %d, want 2", origSt.Nlink)
	}
	if linkSt.Nlink != 2 {
		t.Errorf("hardlink Nlink = %d, want 2", linkSt.Nlink)
	}
	if origSt.Ino != linkSt.Ino {
		t.Errorf("original ino %d != hardlink ino %d", origSt.Ino, linkSt.Ino)
	}
	if otherSt.Nlink != 1 {
		t.Errorf("other Nlink = %d, want 1", otherSt.Nlink)
	}
	if otherSt.Ino == origSt.Ino {
		t.Errorf("other ino %d == original ino %d: should be distinct", otherSt.Ino, origSt.Ino)
	}
}

// buildHardlinkSourceImage creates a source EROFS image with an explicit
// hard link (/original and /hardlink share one inode) plus an unrelated
// /other file, and returns its encoded bytes.
func buildHardlinkSourceImage(t *testing.T) []byte {
	t.Helper()
	var buf testBuffer
	w := erofs.Create(&buf)
	f, err := w.Create("/original")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("shared content")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Link("/original", "/hardlink"); err != nil {
		t.Fatal(err)
	}
	of, err := w.Create("/other")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := of.Write([]byte("unrelated")); err != nil {
		t.Fatal(err)
	}
	if err := of.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestCopyFromImageHardlinksMetadataOnly verifies that CopyFrom(src,
// MetadataOnly()), which uses the copyFromImage fast path, detects a hard
// link that already exists in the source image (by NID) and coalesces the
// names instead of emitting two independent inodes.
func TestCopyFromImageHardlinksMetadataOnly(t *testing.T) {
	srcBytes := buildHardlinkSourceImage(t)
	srcFS, err := erofs.Open(bytes.NewReader(srcBytes))
	if err != nil {
		t.Fatal("open source:", err)
	}

	dataPath := filepath.Join(t.TempDir(), "data.bin")
	dataFile, err := os.Create(dataPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dataFile.Close() }()

	var buf testBuffer
	w := erofs.Create(&buf, erofs.WithDataFile(dataFile))
	if err := w.CopyFrom(srcFS, erofs.MetadataOnly()); err != nil {
		t.Fatal("CopyFrom:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	dfRead, err := os.Open(dataPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dfRead.Close() }()

	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()), erofs.WithExtraDevices(dfRead))
	if err != nil {
		t.Fatal(err)
	}

	origSt := erofstest.Stat(t, efs, "original")
	linkSt := erofstest.Stat(t, efs, "hardlink")
	otherSt := erofstest.Stat(t, efs, "other")

	if origSt.Nlink != 2 {
		t.Errorf("original Nlink = %d, want 2", origSt.Nlink)
	}
	if linkSt.Nlink != 2 {
		t.Errorf("hardlink Nlink = %d, want 2", linkSt.Nlink)
	}
	if origSt.Ino != linkSt.Ino {
		t.Errorf("original ino %d != hardlink ino %d", origSt.Ino, linkSt.Ino)
	}
	if otherSt.Ino == origSt.Ino {
		t.Errorf("other ino %d == original ino %d: should be distinct", otherSt.Ino, origSt.Ino)
	}
}

// TestCopyFromImageHardlinksFullCopy verifies that CopyFrom(src) (no
// MetadataOnly, generic fs.WalkDir path) also detects a hard link already
// present in an *erofs.image source, coalescing the names via the *Stat.Ino
// (NID) identity handled in add().
func TestCopyFromImageHardlinksFullCopy(t *testing.T) {
	srcBytes := buildHardlinkSourceImage(t)
	srcFS, err := erofs.Open(bytes.NewReader(srcBytes))
	if err != nil {
		t.Fatal("open source:", err)
	}

	var buf testBuffer
	w := erofs.Create(&buf)
	if err := w.CopyFrom(srcFS); err != nil {
		t.Fatal("CopyFrom:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	erofstest.CheckFile(t, efs, "original", "shared content")
	erofstest.CheckFile(t, efs, "hardlink", "shared content")

	origSt := erofstest.Stat(t, efs, "original")
	linkSt := erofstest.Stat(t, efs, "hardlink")
	otherSt := erofstest.Stat(t, efs, "other")

	if origSt.Nlink != 2 {
		t.Errorf("original Nlink = %d, want 2", origSt.Nlink)
	}
	if linkSt.Nlink != 2 {
		t.Errorf("hardlink Nlink = %d, want 2", linkSt.Nlink)
	}
	if origSt.Ino != linkSt.Ino {
		t.Errorf("original ino %d != hardlink ino %d", origSt.Ino, linkSt.Ino)
	}
	if otherSt.Ino == origSt.Ino {
		t.Errorf("other ino %d == original ino %d: should be distinct", otherSt.Ino, origSt.Ino)
	}
}

// buildSingleFileSourceImage creates a minimal source EROFS image with one
// root-level regular file at name, containing content. Its NID numbering
// follows the same allocation order as buildHardlinkSourceImage's /original,
// so the two sources are likely to share NID values despite being unrelated.
func buildSingleFileSourceImage(t *testing.T, name, content string) []byte {
	t.Helper()
	var buf testBuffer
	w := erofs.Create(&buf)
	f, err := w.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestCopyFromTwiceDistinctHardlinkScope verifies that two separate CopyFrom
// calls into the same Writer never coalesce entries across sources, even
// when their underlying source Ino (NID) values collide — which is expected
// here, since both sources allocate NIDs in the same order. Without scoping
// the hard-link key by the CopyFrom call, the second source's file would
// incorrectly be treated as a secondary hard link of the first, losing its
// own data.
func TestCopyFromTwiceDistinctHardlinkScope(t *testing.T) {
	srcA := buildHardlinkSourceImage(t)
	srcAFS, err := erofs.Open(bytes.NewReader(srcA))
	if err != nil {
		t.Fatal("open source A:", err)
	}
	srcB := buildSingleFileSourceImage(t, "/b-original", "distinct b content")
	srcBFS, err := erofs.Open(bytes.NewReader(srcB))
	if err != nil {
		t.Fatal("open source B:", err)
	}

	var buf testBuffer
	w := erofs.Create(&buf)
	if err := w.CopyFrom(srcAFS); err != nil {
		t.Fatal("CopyFrom A:", err)
	}
	if err := w.CopyFrom(srcBFS); err != nil {
		t.Fatal("CopyFrom B:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	// /original and /hardlink from source A must still be hard-linked
	// (Nlink 2) to each other and unaffected by the second CopyFrom call.
	erofstest.CheckFile(t, efs, "original", "shared content")
	erofstest.CheckFile(t, efs, "hardlink", "shared content")
	origSt := erofstest.Stat(t, efs, "original")
	linkSt := erofstest.Stat(t, efs, "hardlink")
	if origSt.Nlink != 2 {
		t.Errorf("original Nlink = %d, want 2", origSt.Nlink)
	}
	if origSt.Ino != linkSt.Ino {
		t.Errorf("original ino %d != hardlink ino %d", origSt.Ino, linkSt.Ino)
	}

	// /b-original must retain its own content and Nlink 1, not be coalesced
	// with /original just because their source NIDs happen to match.
	erofstest.CheckFile(t, efs, "b-original", "distinct b content")
	bSt := erofstest.Stat(t, efs, "b-original")
	if bSt.Nlink != 1 {
		t.Errorf("b-original Nlink = %d, want 1", bSt.Nlink)
	}
	if bSt.Ino == origSt.Ino {
		t.Errorf("b-original ino %d == original ino %d: must be distinct across CopyFrom calls", bSt.Ino, origSt.Ino)
	}
}

// TestCopyFromHardlinkRequiresSameDev verifies that hard-link detection
// requires the source Dev to match, not just Ino: two files reporting the
// same source inode number but a different device (e.g. a bind mount or
// other filesystem nested inside the tree being copied) must never be
// coalesced, since inode numbers are only unique within a single device —
// the same (dev, ino) rule tar/cpio use to detect real hard links.
func TestCopyFromHardlinkRequiresSameDev(t *testing.T) {
	srcFS := fstest.MapFS{
		"a": &fstest.MapFile{
			Data: []byte("content from device 1"),
			Mode: 0o644,
			Sys:  &builder.Entry{Nlink: 2, Dev: 1, Ino: 100},
		},
		"b": &fstest.MapFile{
			Data: []byte("content from device 2"),
			Mode: 0o644,
			Sys:  &builder.Entry{Nlink: 2, Dev: 2, Ino: 100},
		},
	}

	var buf testBuffer
	w := erofs.Create(&buf)
	if err := w.CopyFrom(srcFS); err != nil {
		t.Fatal("CopyFrom:", err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	// Each file must retain its own content — if they were incorrectly
	// coalesced, one name would shadow the other's data.
	erofstest.CheckFile(t, efs, "a", "content from device 1")
	erofstest.CheckFile(t, efs, "b", "content from device 2")

	aSt := erofstest.Stat(t, efs, "a")
	bSt := erofstest.Stat(t, efs, "b")
	if aSt.Ino == bSt.Ino {
		t.Errorf("a ino %d == b ino %d: same Ino but different Dev must not be coalesced", aSt.Ino, bSt.Ino)
	}
}

// TestCreateWithNoInlineData verifies that WithNoInlineData stores small
// regular files (<4KiB) with LayoutFlatPlain rather than tail-packing them
// with LayoutFlatInline.
func TestCreateWithNoInlineData(t *testing.T) {
	build := func(t *testing.T, opts ...erofs.CreateOpt) fs.FS {
		t.Helper()
		var buf testBuffer
		w := erofs.Create(&buf, opts...)
		f, err := w.Create("/small.txt")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("small file\n")); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		erofstest.FsckErofsBytes(t, buf.Bytes())
		efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		return efs
	}

	// Default: small file fits in the metadata block tail and uses LayoutFlatInline.
	defaultFS := build(t)
	erofstest.CheckFile(t, defaultFS, "small.txt", "small file\n")
	if st := erofstest.Stat(t, defaultFS, "small.txt"); st.InodeLayout != disk.LayoutFlatInline {
		t.Fatalf("default small.txt InodeLayout = %d, want %d (LayoutFlatInline)", st.InodeLayout, disk.LayoutFlatInline)
	}

	// WithNoInlineData: small file uses block-aligned LayoutFlatPlain.
	noInlineFS := build(t, erofs.WithNoInlineData())
	erofstest.CheckFile(t, noInlineFS, "small.txt", "small file\n")
	if st := erofstest.Stat(t, noInlineFS, "small.txt"); st.InodeLayout != disk.LayoutFlatPlain {
		t.Fatalf("WithNoInlineData small.txt InodeLayout = %d, want %d (LayoutFlatPlain)", st.InodeLayout, disk.LayoutFlatPlain)
	}
}

// TestCompactInodeEndsImage covers images whose last 32 bytes are a compact
// inode. The reader used to read a full extended inode there and fail with
// EOF. The file counts span a metadata block so one of them ends exactly at
// the block boundary.
func TestCompactInodeEndsImage(t *testing.T) {
	for n := 70; n < 100; n++ {
		buf := &testBuffer{}
		w := erofs.Create(buf, erofs.WithBuildTime(0, 0))
		for i := range n {
			f, err := w.Create(fmt.Sprintf("/f%03d", i))
			if err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
		if err != nil {
			t.Fatalf("n=%d: Open: %v", n, err)
		}
		if err := fs.WalkDir(efs, ".", func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			_, err = d.Info()
			return err
		}); err != nil {
			t.Errorf("n=%d: WalkDir: %v", n, err)
		}
		cw := erofs.Create(&testBuffer{})
		if err := cw.CopyFrom(efs); err != nil {
			t.Errorf("n=%d: CopyFrom: %v", n, err)
		}
	}
}

// TestCopyFromReplaceDirWithFile checks that a later CopyFrom replacing a
// directory with a file drops the directory's contents.
func TestCopyFromReplaceDirWithFile(t *testing.T) {
	var buf testBuffer
	w := erofs.Create(&buf)
	if err := w.CopyFrom(fstest.MapFS{
		"d/x":   {Data: []byte("x")},
		"d/s/y": {Data: []byte("y")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.CopyFrom(fstest.MapFS{"d": {Data: []byte("file")}}); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/d/x", "/d/s", "/d/s/y"} {
		if _, err := w.Stat(p); err == nil {
			t.Errorf("Stat(%s) after /d became a file: got nil error, want an error", p)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	img, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	erofstest.CheckFile(t, img, "d", "file")
}

// TestCopyFromImageReplaceDirWithFile checks that a MetadataOnly CopyFrom
// of an image replacing a directory with a file drops the directory's
// contents.
func TestCopyFromImageReplaceDirWithFile(t *testing.T) {
	var src testBuffer
	sw := erofs.Create(&src)
	if err := sw.CopyFrom(fstest.MapFS{"d": {Data: []byte("file")}}); err != nil {
		t.Fatal(err)
	}
	if err := sw.Close(); err != nil {
		t.Fatal(err)
	}
	srcImg, err := erofs.Open(bytes.NewReader(src.Bytes()))
	if err != nil {
		t.Fatal(err)
	}

	var buf testBuffer
	w := erofs.Create(&buf)
	if err := w.CopyFrom(fstest.MapFS{
		"d/x":   {Data: []byte("x")},
		"d/s/y": {Data: []byte("y")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.CopyFrom(srcImg, erofs.MetadataOnly()); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/d/x", "/d/s", "/d/s/y"} {
		if _, err := w.Stat(p); err == nil {
			t.Errorf("Stat(%s) after /d became a file: got nil error, want an error", p)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	img, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	if err := fs.WalkDir(img, ".", func(p string, _ fs.DirEntry, err error) error {
		got = append(got, p)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{".", "d"}; !slices.Equal(got, want) {
		t.Errorf("entries in image = %q, want %q", got, want)
	}
	fi, err := fs.Stat(img, "d")
	if err != nil {
		t.Fatal(err)
	}
	if !fi.Mode().IsRegular() || fi.Size() != 4 {
		t.Errorf("Stat(d) = mode %v, size %d; want a regular file of 4 bytes", fi.Mode(), fi.Size())
	}
}

// TestCopyFromModTimeWithoutSys checks that CopyFrom takes the mtime from
// ModTime when Sys does not hold stat data, as on Windows. A zero or
// pre-1970 ModTime gives mtime 0.
func TestCopyFromModTimeWithoutSys(t *testing.T) {
	mtime := time.Unix(1700000000, 123456700)
	src := fstest.MapFS{
		"dir":         {Mode: fs.ModeDir | 0o755, ModTime: mtime},
		"dir/file":    {Data: []byte("data"), Mode: 0o644, ModTime: mtime.Add(time.Second)},
		"zero":        {Data: []byte("z"), Mode: 0o644},
		"before-1970": {Data: []byte("b"), Mode: 0o644, ModTime: time.Unix(-10, 0)},
	}
	buf := &testBuffer{}
	w := erofs.Create(buf)
	if err := w.CopyFrom(src); err != nil {
		t.Fatalf("CopyFrom: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	efs, err := erofs.Open(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for name, want := range map[string]time.Time{
		"dir":         mtime,
		"dir/file":    mtime.Add(time.Second),
		"zero":        time.Unix(0, 0),
		"before-1970": time.Unix(0, 0),
	} {
		st := erofstest.Stat(t, efs, name)
		if got := time.Unix(int64(st.Mtime), int64(st.MtimeNs)); !got.Equal(want) {
			t.Errorf("%s mtime = %v, want %v", name, got, want)
		}
	}
}
