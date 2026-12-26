// Copyright 2026 The go-erofs Authors.
//
// SPDX-License-Identifier: Apache-2.0

package erofs_test

import (
	"bytes"
	"io/fs"
	"os"
	"strings"
	"testing"

	erofs "github.com/erofs/go-erofs"
)

// TestReadRustWriterClassicLZMA reads a fixture produced by the frozen linyaps
// reference writer. That writer stores classic LZMA1 headers in compressed
// pclusters, while mkfs.erofs stores headerless microLZMA streams.
func TestReadRustWriterClassicLZMA(t *testing.T) {
	file, err := os.Open("testdata/rust-lzma-classic.img")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := file.Close(); err != nil {
			t.Errorf("close fixture: %v", err)
		}
	})

	image, err := erofs.Open(file)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	got, err := fs.ReadFile(image, "probe.txt")
	if err != nil {
		t.Fatalf("ReadFile(probe.txt): %v", err)
	}
	want := strings.Repeat("linyaps compressed erofs compatibility probe\n", 256)
	if !bytes.Equal(got, []byte(want)) {
		t.Fatalf("probe.txt = %d bytes, want %d", len(got), len(want))
	}
}
