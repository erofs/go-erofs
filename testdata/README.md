`rust-lzma-classic.img` is a compressed EROFS test fixture generated with the
vendored `am-fs-erofs` Rust writer used by the frozen linyaps reference tree.
It contains a root directory with one regular file, `probe.txt`, holding 256
repetitions of `"linyaps compressed erofs compatibility probe\n"` (11520 bytes)
and uses the classic LZMA1 header form in each compressed pcluster, legacy
lcluster index, no tail-packing and one-block pclusters.

It guards the reader's compatibility with images produced by that writer; the
stock `mkfs.erofs` tool emits the headerless microLZMA form instead.
