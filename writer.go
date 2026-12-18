package erofs

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"sort"

	"github.com/erofs/go-erofs/internal/builder"
	"github.com/erofs/go-erofs/internal/disk"
)

// maxBlockSize is the largest block size we support. EROFS images with
// larger block sizes are unmountable on common platforms (aarch64 caps
// page size at 64 KiB) and the reader rejects BlkSizeBits > 16.
const maxBlockSize = 1 << 16

// onlyWriter wraps an io.Writer to hide io.ReaderFrom so that
// io.CopyBuffer uses the caller-provided buffer instead of
// the destination's ReadFrom (which allocates its own).
type onlyWriter struct{ io.Writer }

// erofsWriter serializes EROFS metadata to an io.Writer.
type erofsWriter struct {
	entries      []*erofsEntry // all entries in NID order
	rootNid      uint64
	metaBlkAddr  uint32
	totalInodes  uint64
	buildTime    uint64
	buildTimeNs  uint32
	devices      []uint64 // per-device block counts (one slot per entry)
	blockSize    int
	chunkBits    uint8                        // log2(chunkSize / blockSize); chunkSize = blockSize << chunkBits
	noInlineData bool                         // disable tail-packing for regular files
	copyBuf      []byte                       // reusable buffer for io.CopyBuffer
	progress     *progressCounters            // see Writer.Progress
	done         int64                        // entries written so far, including the root
	dataDone     int64                        // file data bytes written so far
	tails        tailQueue                    // inline tails read in the data pass, see tailQueue
	zeroBuf      []byte                       // blockSize-length zero buffer for padding
	inodeBuf     [disk.SizeInodeExtended]byte // scratch buffer for writeInode
}

// inodeSize returns the on-disk inode header size for e.
func inodeCoreSize(e *erofsEntry) int {
	if e.compact {
		return disk.SizeInodeCompact
	}
	return disk.SizeInodeExtended
}

// entryChunkBits returns the chunk bits for a specific entry.
// Contiguous entries use a larger chunk size to minimize chunk indexes.
func (w *erofsWriter) entryChunkBits(e *erofsEntry) uint8 {
	if e.chunkBits > 0 {
		return e.chunkBits
	}
	return w.chunkBits
}

// entryChunkSize returns the chunk size in bytes for a specific entry.
// It is 64-bit because a contiguous entry's chunk can exceed the int range
// on 32-bit platforms.
func (w *erofsWriter) entryChunkSize(e *erofsEntry) uint64 {
	return uint64(w.blockSize) << w.entryChunkBits(e)
}

// minChunkBits returns the minimum chunkBits such that file size fits in
// one chunk (chunkSize >= size). Capped at 31 (LayoutChunkFormatBits max).
func (w *erofsWriter) minChunkBits(size uint64) uint8 {
	bits := w.chunkBits
	for uint64(w.blockSize)<<bits < size && bits < 31 {
		bits++
	}
	return bits
}

// write uses a data-first on-disk layout: block0, data blocks, metadata.
// This matches how mkfs.erofs lays out streaming sources. The layout is
// fully planned before anything is written, so the superblock is written
// first and out is written strictly in order.
func (w *erofsWriter) write(out io.Writer) error {
	w.copyBuf = make([]byte, 256*1024) // shared io.CopyBuffer buffer

	// Set metaBlkAddr to a sentinel so assignDataBlocks uses data-first.
	w.metaBlkAddr = 0xFFFFFFFF
	w.assignDataBlocks()

	if err := w.writeBlock0(out); err != nil {
		return err
	}

	// Stream data blocks directly to output.
	if err := w.writeDataBlocks(out); err != nil {
		return err
	}

	// Write metadata through a fixed-size buffer.
	meta := bufio.NewWriterSize(out, metaBufferSize)
	if err := w.writeMetadataInodes(meta); err != nil {
		return err
	}
	if err := meta.Flush(); err != nil {
		return err
	}
	w.progress.dataBytesWritten.Store(w.dataDone)
	w.progress.entriesWritten.Store(int64(len(w.entries) - 1))
	return nil
}

// entriesWritten returns the entry count reported by Writer.Progress. Each
// entry is counted once: in writeDataBlocks if it has data blocks, otherwise
// in writeMetadataInodes. The count excludes the root and stays below the
// total until write has written the metadata.
func (w *erofsWriter) entriesWritten() int64 {
	return max(min(w.done-1, int64(len(w.entries)-2)), 0)
}

// metadataEntryDone counts an entry written by writeMetadataInodes, with n
// bytes of file data written as part of its inode. It publishes the counts
// every 64 entries to keep the cost low for many small entries.
func (w *erofsWriter) metadataEntryDone(n int64) {
	w.dataDone += n
	w.done++
	if w.done%64 == 0 {
		w.progress.entriesWritten.Store(w.entriesWritten())
		w.progress.dataBytesWritten.Store(w.dataDone)
	}
}

// hasDataBlocks reports whether writeDataBlocks writes data for e, which is
// when dataAreaSize(e) > 0. It avoids dataAreaSize's directory size
// calculation, which sorts the children's names.
func (w *erofsWriter) hasDataBlocks(e *erofsEntry) bool {
	if e.hardLinkPrimary != nil {
		return false
	}
	if e.layout == disk.LayoutFlatInline && e.mode&disk.StatTypeMask == disk.StatTypeReg {
		return e.size >= uint64(w.blockSize)
	}
	if e.layout != disk.LayoutFlatPlain {
		return false
	}
	switch e.mode & disk.StatTypeMask {
	case disk.StatTypeReg:
		return e.size > 0 && e.data != nil
	case disk.StatTypeDir:
		return true // always holds "." and ".."
	case disk.StatTypeSymlink:
		return len(e.symTarget) > 0
	}
	return false
}

// metaBufferSize is the size of the buffer metadata is written through.
const metaBufferSize = 256 << 10

// assignDataBlocks assigns data block addresses to flat-plain entries.
// For metadata-first layout, data follows metadata.
// For data-first layout, data starts after the superblock area.
func (w *erofsWriter) assignDataBlocks() {
	sbBlks := w.sbAreaBlocks()
	if w.metaBlkAddr == uint32(sbBlks) {
		// Metadata-first: data blocks come after metadata.
		totalMetaBytes := 0
		for _, e := range w.entries {
			if e.hardLinkPrimary != nil {
				continue
			}
			expectedOff := int(e.nid) * 32
			sz := inodeCoreSize(e) + e.xattrSize + e.chunkPad + e.trailingSize
			if sz%32 != 0 {
				sz = (sz + 31) & ^31
			}
			end := expectedOff + sz
			if end > totalMetaBytes {
				totalMetaBytes = end
			}
		}
		metaBlocks := (totalMetaBytes + w.blockSize - 1) / w.blockSize
		addr := uint32(w.sbAreaBlocks() + metaBlocks)
		for _, e := range w.entries {
			if e.hardLinkPrimary != nil {
				continue
			}
			if ds := w.dataAreaSize(e); ds > 0 {
				e.dataBlkAddr = addr
				addr += uint32((ds + w.blockSize - 1) / w.blockSize)
			}
		}
	} else {
		// Data-first: data starts after superblock area.
		addr := uint32(w.sbAreaBlocks())
		for _, e := range w.entries {
			if e.hardLinkPrimary != nil {
				continue // secondary entries share the primary's data blocks
			}
			if ds := w.dataAreaSize(e); ds > 0 {
				e.dataBlkAddr = addr
				addr += uint32((ds + w.blockSize - 1) / w.blockSize)
			}
		}
		w.metaBlkAddr = addr // metadata follows data
	}
}

// sbAreaSize returns the number of bytes needed for the superblock area
// (blocks before metadata): 1024-byte pad + superblock + device slots,
// rounded up to block boundary.
func (w *erofsWriter) sbAreaSize() int {
	n := disk.SuperBlockOffset + disk.SizeSuperBlock
	if len(w.devices) > 0 {
		n += len(w.devices) * disk.SizeDeviceSlot
	}
	return ((n + w.blockSize - 1) / w.blockSize) * w.blockSize
}

// sbAreaBlocks returns the number of blocks occupied by the superblock area.
func (w *erofsWriter) sbAreaBlocks() int {
	return w.sbAreaSize() / w.blockSize
}

// metadataBytes computes the total size of the metadata area, including
// any zero-padding inserted to reach each inode's expected offset (NID * 32)
// and rounding each entry up to a 32-byte boundary.
func (w *erofsWriter) metadataBytes() int {
	curOff := 0
	for _, e := range w.entries {
		if e.hardLinkPrimary != nil {
			continue // secondary entries have no on-disk inode
		}
		expectedOff := int(e.nid) * 32
		if curOff < expectedOff {
			curOff = expectedOff
		}
		sz := inodeCoreSize(e) + e.xattrSize + e.chunkPad + e.trailingSize
		if rem := sz % 32; rem != 0 {
			sz += 32 - rem
		}
		curOff += sz
	}
	return curOff
}

func (w *erofsWriter) writeBlock0(buf io.Writer) error {
	sbArea := make([]byte, w.sbAreaSize())

	totalMetaBytes := w.metadataBytes()
	metaBlocks := (totalMetaBytes + w.blockSize - 1) / w.blockSize

	// Count data blocks (skip secondary hard-link entries).
	dataBlocks := 0
	for _, e := range w.entries {
		if e.hardLinkPrimary != nil {
			continue
		}
		if ds := w.dataAreaSize(e); ds > 0 {
			dataBlocks += (ds + w.blockSize - 1) / w.blockSize
		}
	}
	totalBlocks := w.sbAreaBlocks() + metaBlocks + dataBlocks

	var featureIncompat uint32
	var extraDevices uint16
	var devtSlotOff uint16

	if len(w.devices) > 0 {
		featureIncompat |= disk.FeatureIncompatDeviceTable
		extraDevices = uint16(len(w.devices))
		devtSlotOff = uint16((disk.SuperBlockOffset + disk.SizeSuperBlock) / disk.SizeDeviceSlot)
	}
	for _, e := range w.entries {
		if e.layout == disk.LayoutChunkBased {
			featureIncompat |= disk.FeatureIncompatChunkedFile
			break
		}
	}

	sb := disk.SuperBlock{
		MagicNumber:     disk.MagicNumber,
		BlkSizeBits:     blkBits(w.blockSize),
		RootNid:         uint16(w.rootNid),
		Inos:            w.totalInodes,
		BuildTime:       w.buildTime,
		BuildTimeNs:     w.buildTimeNs,
		Blocks:          uint32(totalBlocks),
		MetaBlkAddr:     w.metaBlkAddr,
		FeatureIncompat: featureIncompat,
		ExtraDevices:    extraDevices,
		DevtSlotOff:     devtSlotOff,
	}

	sbBuf := &bytes.Buffer{}
	if err := binary.Write(sbBuf, binary.LittleEndian, &sb); err != nil {
		return fmt.Errorf("write superblock: %w", err)
	}
	copy(sbArea[disk.SuperBlockOffset:], sbBuf.Bytes())

	// Write device slots right after superblock.
	for i, blocks := range w.devices {
		if blocks > math.MaxUint32 {
			return fmt.Errorf("device %d block count %d exceeds 32-bit limit", i+1, blocks)
		}
		devSlot := disk.DeviceSlot{
			Blocks: uint32(blocks),
		}
		devBuf := &bytes.Buffer{}
		if err := binary.Write(devBuf, binary.LittleEndian, &devSlot); err != nil {
			return fmt.Errorf("write device slot: %w", err)
		}
		off := disk.SuperBlockOffset + disk.SizeSuperBlock + i*disk.SizeDeviceSlot
		copy(sbArea[off:], devBuf.Bytes())
	}

	_, err := buf.Write(sbArea)
	return err
}

// writeMetadataInodes writes inode metadata. Data block addresses must
// already be assigned on each entry before calling this method.
func (w *erofsWriter) writeMetadataInodes(buf io.Writer) error {
	metaStart := 0
	for _, e := range w.entries {
		// Secondary hard-link entries share the primary's on-disk inode and
		// data.
		if e.hardLinkPrimary != nil {
			w.metadataEntryDone(0)
			continue
		}

		expectedOff := int(e.nid) * 32
		if expectedOff > metaStart {
			if _, err := buf.Write(w.zeroBuf[:expectedOff-metaStart]); err != nil {
				return err
			}
			metaStart = expectedOff
		}

		if err := w.writeInode(buf, e); err != nil {
			return fmt.Errorf("write inode for %s: %w", e.path, err)
		}
		if e.compact {
			metaStart += disk.SizeInodeCompact
		} else {
			metaStart += disk.SizeInodeExtended
		}

		// Write xattr area
		if e.xattrSize > 0 {
			if err := w.writeXattrs(buf, e); err != nil {
				return fmt.Errorf("write xattrs for %s: %w", e.path, err)
			}
			metaStart += e.xattrSize
		}

		// Write trailing data
		switch e.mode & disk.StatTypeMask {
		case disk.StatTypeReg:
			switch {
			case e.layout == disk.LayoutChunkBased && (e.size > 0 || len(e.chunks) > 0):
				// Align the chunk-index map to the chunk-index unit.
				if e.chunkPad > 0 {
					if _, err := buf.Write(w.zeroBuf[:e.chunkPad]); err != nil {
						return err
					}
					metaStart += e.chunkPad
				}
				if err := w.writeChunkIndexes(buf, e); err != nil {
					return fmt.Errorf("write chunks for %s: %w", e.path, err)
				}
				metaStart += e.trailingSize
			case e.layout == disk.LayoutFlatInline && e.size > 0 && e.data != nil:
				n, err := w.writeInlineData(buf, e)
				if err != nil {
					return fmt.Errorf("write inline data for %s: %w", e.path, err)
				}
				metaStart += n
			}
		case disk.StatTypeDir:
			if e.layout == disk.LayoutFlatInline {
				n, err := w.writeDirents(buf, e)
				if err != nil {
					return fmt.Errorf("write dirents for %s: %w", e.path, err)
				}
				metaStart += n
			}
		case disk.StatTypeSymlink:
			if e.layout == disk.LayoutFlatInline {
				if _, err := io.WriteString(buf, e.symTarget); err != nil {
					return fmt.Errorf("write symlink for %s: %w", e.path, err)
				}
				metaStart += len(e.symTarget)
			}
		}

		// Pad to 32-byte boundary
		inodeSize := disk.SizeInodeExtended
		if e.compact {
			inodeSize = disk.SizeInodeCompact
		}
		totalWritten := inodeSize + e.xattrSize + e.chunkPad + e.trailingSize
		if totalWritten%32 != 0 {
			padSize := 32 - (totalWritten % 32)
			if _, err := buf.Write(w.zeroBuf[:padSize]); err != nil {
				return err
			}
			metaStart += padSize
		}

		// Entries with data blocks were counted by writeDataBlocks. Inline
		// data and data in the data file are written here, as part of the
		// inode.
		if !w.hasDataBlocks(e) {
			w.metadataEntryDone(e.dataBytes)
		}
	}

	// Pad metadata to full block boundary
	if metaStart%w.blockSize != 0 {
		padSize := w.blockSize - (metaStart % w.blockSize)
		if _, err := buf.Write(w.zeroBuf[:padSize]); err != nil {
			return err
		}
	}

	return nil
}

func (w *erofsWriter) writeInode(buf io.Writer, e *erofsEntry) error {
	var inodeData uint32

	switch e.mode & disk.StatTypeMask {
	case disk.StatTypeReg:
		if e.layout == disk.LayoutChunkBased {
			inodeData = disk.LayoutChunkFormatIndexes | uint32(w.entryChunkBits(e))
		} else if w.dataAreaSize(e) > 0 {
			inodeData = e.dataBlkAddr
		}
	case disk.StatTypeDir, disk.StatTypeSymlink:
		if e.layout == disk.LayoutFlatPlain {
			inodeData = e.dataBlkAddr
		}
	case disk.StatTypeChrdev, disk.StatTypeBlkdev, disk.StatTypeFifo, disk.StatTypeSock:
		inodeData = e.rdev
	}

	fileSize := e.size
	switch e.mode & disk.StatTypeMask {
	case disk.StatTypeDir:
		fileSize = uint64(w.direntDataSize(e))
	case disk.StatTypeSymlink:
		fileSize = uint64(len(e.symTarget))
	}

	b := &w.inodeBuf
	clear(b[:])

	if e.compact {
		mtimeOff, _ := w.compactMtime(e)
		binary.LittleEndian.PutUint16(b[0:2], inodeFormat(e.layout, true))
		binary.LittleEndian.PutUint16(b[2:4], xattrCount(e.xattrSize))
		binary.LittleEndian.PutUint16(b[4:6], e.mode)
		binary.LittleEndian.PutUint16(b[6:8], uint16(e.nlink))
		binary.LittleEndian.PutUint32(b[8:12], uint32(fileSize))
		binary.LittleEndian.PutUint32(b[12:16], mtimeOff)
		binary.LittleEndian.PutUint32(b[16:20], inodeData)
		binary.LittleEndian.PutUint16(b[24:26], uint16(e.uid))
		binary.LittleEndian.PutUint16(b[26:28], uint16(e.gid))
		_, err := buf.Write(b[:disk.SizeInodeCompact])
		return err
	}

	binary.LittleEndian.PutUint16(b[0:2], inodeFormat(e.layout, false))
	binary.LittleEndian.PutUint16(b[2:4], xattrCount(e.xattrSize))
	binary.LittleEndian.PutUint16(b[4:6], e.mode)
	binary.LittleEndian.PutUint64(b[8:16], fileSize)
	binary.LittleEndian.PutUint32(b[16:20], inodeData)
	binary.LittleEndian.PutUint32(b[24:28], e.uid)
	binary.LittleEndian.PutUint32(b[28:32], e.gid)
	binary.LittleEndian.PutUint64(b[32:40], e.mtime)
	binary.LittleEndian.PutUint32(b[40:44], e.mtimeNs)
	binary.LittleEndian.PutUint32(b[44:48], e.nlink)
	_, err := buf.Write(b[:disk.SizeInodeExtended])
	return err
}

func (w *erofsWriter) writeXattrs(buf io.Writer, e *erofsEntry) error {
	// XattrHeader: 4-byte name filter + 1-byte shared count + 7 reserved = 12 bytes
	var xhdr [12]byte
	binary.LittleEndian.PutUint32(xhdr[0:4], 0xFFFFFFFF) // name filter unused
	if _, err := buf.Write(xhdr[:]); err != nil {
		return err
	}

	for _, name := range sortedXattrKeys(e.xattrs) {
		value := e.xattrs[name]
		nameIndex, suffix := xattrSplit(name)

		var xent [disk.SizeXattrEntry]byte
		xent[0] = uint8(len(suffix))
		xent[1] = nameIndex
		binary.LittleEndian.PutUint16(xent[2:4], uint16(len(value)))
		if _, err := buf.Write(xent[:]); err != nil {
			return err
		}
		if _, err := io.WriteString(buf, suffix); err != nil {
			return err
		}
		if _, err := io.WriteString(buf, value); err != nil {
			return err
		}

		// Pad to 4-byte boundary
		entryLen := disk.SizeXattrEntry + len(suffix) + len(value)
		if entryLen%4 != 0 {
			if _, err := buf.Write(w.zeroBuf[:4-entryLen%4]); err != nil {
				return err
			}
		}
	}
	return nil
}

// writeChunkIndexes writes chunk index entries for a regular file.
// Each index entry covers one logical chunk (chunkSize bytes).
func (w *erofsWriter) writeChunkIndexes(buf io.Writer, e *erofsEntry) error {
	cs := w.entryChunkSize(e)
	blocksPerChunk := uint64(1) << w.entryChunkBits(e)
	nchunks := int((e.size + cs - 1) / cs)

	// Null chunk index (no mapping): StartBlkHi=0xFFFF, DeviceID=0, StartBlkLo=NullAddr.
	var nullIdx [disk.SizeChunkIndex]byte
	binary.LittleEndian.PutUint16(nullIdx[0:2], 0xFFFF)
	binary.LittleEndian.PutUint32(nullIdx[4:8], nullAddr)

	if len(e.chunks) > 0 {
		// Walk source chunks and emit one index per logical chunk.
		// Source chunks use block-granularity counts; we step by blocksPerChunk.
		// A chunk with PhysicalBlock == builder.NullPhysicalBlock is a hole:
		// emit nullIdx entries for its block span.
		var scratch [disk.SizeChunkIndex]byte
		ci := 0           // index into source chunks
		coff := uint64(0) // block offset within current source chunk
		for n := 0; n < nchunks; n++ {
			if ci >= len(e.chunks) {
				if _, err := buf.Write(nullIdx[:]); err != nil {
					return err
				}
				continue
			}
			c := e.chunks[ci]
			if c.PhysicalBlock == builder.NullPhysicalBlock {
				// Hole chunk: emit a null index entry.
				if _, err := buf.Write(nullIdx[:]); err != nil {
					return err
				}
			} else {
				phys := c.PhysicalBlock + coff
				binary.LittleEndian.PutUint16(scratch[0:2], uint16(phys>>32))
				binary.LittleEndian.PutUint16(scratch[2:4], c.DeviceID)
				binary.LittleEndian.PutUint32(scratch[4:8], uint32(phys))
				if _, err := buf.Write(scratch[:]); err != nil {
					return err
				}
			}
			coff += blocksPerChunk
			for ci < len(e.chunks) && coff >= uint64(e.chunks[ci].Count) {
				coff -= uint64(e.chunks[ci].Count)
				ci++
			}
		}
	} else {
		for n := 0; n < nchunks; n++ {
			if _, err := buf.Write(nullIdx[:]); err != nil {
				return err
			}
		}
	}

	return nil
}

// writeDirents writes EROFS directory entries packed into block-sized chunks.
func (w *erofsWriter) writeDirents(buf io.Writer, e *erofsEntry) (int, error) {
	type direntInfo struct {
		name     string
		nid      uint64
		fileType uint8
	}

	// Build the full entry list including "." and ".." then sort
	// alphabetically. EROFS requires dirents to be sorted within each block;
	// "." and ".." are not guaranteed to sort first (filenames with ASCII
	// values below '.' such as '-' or ',' sort before them).
	allEnts := make([]direntInfo, 0, len(e.children)+2)
	allEnts = append(allEnts,
		direntInfo{".", e.nid, disk.FileTypeDir},
		direntInfo{"..", e.parentNid, disk.FileTypeDir},
	)
	for _, c := range e.children {
		allEnts = append(allEnts, direntInfo{
			name:     c.name,
			nid:      c.nid,
			fileType: c.erofsFileType,
		})
	}
	sort.Slice(allEnts, func(i, j int) bool {
		return allEnts[i].name < allEnts[j].name
	})

	totalWritten := 0
	i := 0
	for i < len(allEnts) {
		// Determine how many entries fit in this block
		start := i
		blockUsed := 0
		nameSize := 0
		for j := i; j < len(allEnts); j++ {
			headerSize := (j - start + 1) * disk.SizeDirent
			nameSize += len(allEnts[j].name)
			needed := headerSize + nameSize
			if needed > w.blockSize {
				break
			}
			blockUsed = needed
			i = j + 1
		}
		if i == start {
			// Single entry too large for a block (shouldn't happen)
			blockUsed = disk.SizeDirent + len(allEnts[i].name)
			i++
		}

		blockEnts := allEnts[start:i]
		blockHeaderSize := len(blockEnts) * disk.SizeDirent

		// Write dirent headers
		var scratch [disk.SizeDirent]byte
		nameOff := uint16(blockHeaderSize)
		for j, de := range blockEnts {
			if j > 0 {
				nameOff += uint16(len(blockEnts[j-1].name))
			}
			binary.LittleEndian.PutUint64(scratch[0:8], de.nid)
			binary.LittleEndian.PutUint16(scratch[8:10], nameOff)
			scratch[10] = de.fileType
			scratch[11] = 0
			if _, err := buf.Write(scratch[:]); err != nil {
				return totalWritten, err
			}
			totalWritten += disk.SizeDirent
		}

		// Write names
		for _, de := range blockEnts {
			n, err := io.WriteString(buf, de.name)
			if err != nil {
				return totalWritten, err
			}
			totalWritten += n
		}

		// Pad to block boundary if there are more entries
		if i < len(allEnts) && blockUsed%w.blockSize != 0 {
			padSize := w.blockSize - (blockUsed % w.blockSize)
			if _, err := buf.Write(w.zeroBuf[:padSize]); err != nil {
				return totalWritten, err
			}
			totalWritten += padSize
		}
	}

	return totalWritten, nil
}

// writeDataBlocks writes data blocks for flat-plain entries directly to out.
func (w *erofsWriter) writeDataBlocks(out io.Writer) error {
	for _, e := range w.entries {
		if e.hardLinkPrimary != nil {
			continue // secondary hard-link entries share the primary's data blocks
		}
		ds := w.dataAreaSize(e)
		if ds == 0 {
			continue
		}

		var n int
		switch e.mode & disk.StatTypeMask {
		case disk.StatTypeReg:
			expected := int64(ds)
			written, err := w.copyData(out, e.data, expected)
			if c, ok := e.data.(io.Closer); ok {
				if err == nil && written == expected && e.layout == disk.LayoutFlatInline {
					// Queue the rest for the inline data written with the
					// metadata, as the source is closed below.
					_, err = io.ReadFull(e.data, w.tails.push(regInlineSize(e.size, w.blockSize)))
				}
				_ = c.Close()
			}
			if err != nil {
				return fmt.Errorf("write data for %s: %w", e.path, err)
			}
			if written != expected {
				return fmt.Errorf("write data for %s: short read: got %d bytes, expected %d", e.path, written, expected)
			}
			n = int(written)
		case disk.StatTypeDir:
			written, err := w.writeDirents(out, e)
			if err != nil {
				return fmt.Errorf("write dirents for %s: %w", e.path, err)
			}
			n = written
		case disk.StatTypeSymlink:
			written, err := io.WriteString(out, e.symTarget)
			if err != nil {
				return fmt.Errorf("write symlink data for %s: %w", e.path, err)
			}
			n = written
		}

		if n%w.blockSize != 0 {
			padSize := w.blockSize - (n % w.blockSize)
			if _, err := out.Write(w.zeroBuf[:padSize]); err != nil {
				return fmt.Errorf("write padding for %s: %w", e.path, err)
			}
		}
		// copyData has already published DataBytesWritten.
		w.done++
		w.progress.entriesWritten.Store(w.entriesWritten())
	}
	return nil
}

// copyChunk bounds how much file data is copied between updates of
// DataBytesWritten, so that a single large file still shows progress.
// Splitting the copy costs one extra copy_file_range call per piece for
// *os.File sources, and nothing measurable otherwise.
const copyChunk = 8 << 20

// copyData copies size bytes from src to out, adding each piece to
// DataBytesWritten. Writes to out go through its ReadFrom for *os.File
// sources, such as files from a CopyFrom of os.DirFS, so the copy can use
// copy_file_range. Spooled data is read through an io.SectionReader and
// copied with copyBuf.
func (w *erofsWriter) copyData(out io.Writer, src io.Reader, size int64) (int64, error) {
	dst := out
	if _, ok := src.(*os.File); !ok {
		dst = onlyWriter{out}
	}
	limited := &io.LimitedReader{R: src}
	var written int64
	for written < size {
		limited.N = min(size-written, copyChunk)
		n, err := io.CopyBuffer(dst, limited, w.copyBuf)
		written += n
		w.dataDone += n
		w.progress.dataBytesWritten.Store(w.dataDone)
		if err != nil {
			return written, err
		}
		if n == 0 {
			break // short source; the caller reports the mismatch
		}
	}
	return written, nil
}

// writeInlineData writes the inline data of a flat-inline regular file
// after its inode and returns the number of bytes written. For a file with
// data blocks, writeDataBlocks has copied the full blocks. If it closed the
// source, it queued the rest in w.tails; otherwise the rest is read from
// where it stopped.
func (w *erofsWriter) writeInlineData(buf io.Writer, e *erofsEntry) (int, error) {
	n := regInlineSize(e.size, w.blockSize)
	hasBlocks := w.hasDataBlocks(e)
	if hasBlocks {
		w.dataDone += int64(n) // counted with the entry's data blocks
		if _, ok := e.data.(io.Closer); ok {
			return buf.Write(w.tails.pop(n))
		}
	}
	// e.data may be an unbounded reader (e.g. directData from CopyFrom);
	// read exactly n bytes to prevent overwriting subsequent metadata. n is
	// less than a block, so it fits in copyBuf.
	p := w.copyBuf[:n]
	read, err := io.ReadFull(e.data, p)
	if c, ok := e.data.(io.Closer); ok && !hasBlocks {
		_ = c.Close()
	}
	if err == io.ErrUnexpectedEOF || err == io.EOF {
		return 0, fmt.Errorf("short read: got %d bytes, expected %d", read, n)
	}
	if err != nil {
		return 0, err
	}
	return buf.Write(p)
}

// tailQueue holds the inline tails of files whose source writeDataBlocks
// closed, in entry order, until writeMetadataInodes writes them. Tails are
// stored in 64 KiB arenas to avoid an allocation per file.
type tailQueue struct {
	arenas [][]byte
	off    int // read offset in arenas[0]
}

// push returns an n-byte buffer for the next tail.
func (q *tailQueue) push(n int) []byte {
	if n == 0 {
		return nil
	}
	last := len(q.arenas) - 1
	if last < 0 || cap(q.arenas[last])-len(q.arenas[last]) < n {
		q.arenas = append(q.arenas, make([]byte, 0, max(n, 64<<10)))
		last++
	}
	a := q.arenas[last]
	start := len(a)
	q.arenas[last] = a[:start+n]
	return q.arenas[last][start : start+n]
}

// pop returns the oldest n-byte tail. Calls to pop must match the sizes
// and order of the calls to push.
func (q *tailQueue) pop(n int) []byte {
	if n == 0 {
		return nil
	}
	if q.off+n > len(q.arenas[0]) {
		// push started a new arena for this tail; drop the read one.
		q.arenas[0] = nil
		q.arenas = q.arenas[1:]
		q.off = 0
	}
	p := q.arenas[0][q.off : q.off+n]
	q.off += n
	return p
}

// dataAreaSize returns the number of bytes e stores in data blocks: all of
// its data with the flat-plain layout, the full blocks of a regular file
// with the flat-inline layout, or 0.
func (w *erofsWriter) dataAreaSize(e *erofsEntry) int {
	if e.layout == disk.LayoutFlatInline && e.mode&disk.StatTypeMask == disk.StatTypeReg {
		return int(e.size) - regInlineSize(e.size, w.blockSize)
	}
	if e.layout != disk.LayoutFlatPlain {
		return 0
	}
	switch e.mode & disk.StatTypeMask {
	case disk.StatTypeReg:
		if e.size > 0 && e.data != nil {
			return int(e.size)
		}
	case disk.StatTypeDir:
		return w.direntDataSize(e)
	case disk.StatTypeSymlink:
		return len(e.symTarget)
	}
	return 0
}
