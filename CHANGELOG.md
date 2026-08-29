# Changelog

All notable changes to `bllist` will be documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [0.4.0] - 2026-08-28

**`bllist` is deprecated as of this release and is no longer developed.**  0.4.0
exists only to stay compatible with `bstack` 0.4.x; no further features or fixes
are planned.  For almost every use `bstack` itself is the better choice — its
`BStackByteVec` is a persistent, resizable byte sequence with far better
locality than any linked list, and its allocator suite
(`SegregatedBStackAllocator`, `CheckedSlabBStackAllocator`,
`FirstFitBStackAllocator`, `GhostTreeBstackAllocator`, ...) covers the
block-management ground this crate was built for.  The one thing a persistent
linked list still does better is O(1) insertion or removal in the middle given a
block reference.

### Changed

- **`bstack` dependency raised from `>=0.2.3` to `0.4.3`.**  The four list types
  needed no code changes: they address the file through logical offsets, so the
  BStack header growth is invisible to them.  All 124 unit tests and the doc
  tests pass unmodified.
- **The `bstack` dependency now enables only the `set` feature**, down from
  `set` + `alloc` + `atomic`.  Neither `alloc` nor `atomic` was used once
  `BinAlloc` was removed.
- **Documented file layouts now show a 32-byte BStack header** (was 16), in
  `lib.rs`, `fixed.rs`, `dynamic.rs`, and the README.

### Added

- **`pub use bstack;`** — the underlying crate is re-exported.  `bllist`'s public
  API already exposes `bstack` types (e.g. `DynamicBlockList::bstack`), and
  upgrading a pre-0.4 file needs `bstack::BStack::migrate`, so callers no longer
  have to pin a matching `bstack` version themselves.
- **"Upgrading from 0.3" section** in the crate docs and README, covering the
  on-disk format change and the `migrate` call.

### Removed

- **`bllist::allocator` — `BinAlloc`, `RepairLevel`, and `ReservedAllocator`
  (breaking).**  The module was never used by any of the four list types, which
  implement their own inline bin allocation.  `bstack` 0.4.x ships
  `SegregatedBStackAllocator`, which is the same binned free-list design plus
  in-place resize, leak reclamation by linear scan, double-free detection,
  `alloc_uninit`, and `Sync` operation with no allocator-level lock under the
  `atomic` feature.  Use that instead.

### Breaking: on-disk format

`bstack` 0.4.0 grew the file header from 16 to 32 bytes to hold a
write-in-progress journal that makes in-place mutations crash-atomic.  **A file
written by `bllist` 0.3 or earlier is rejected by 0.4.0.**  Upgrade each file
once before opening it:

```rust
// Errors if the file is not a legacy file, so it is safe to skip
// once a file has already been upgraded.
let _ = bllist::bstack::BStack::migrate("data.blls");

let list = bllist::FixedBlockList::<52>::open("data.blls")?;
```

`migrate` rewrites the file through a sibling `data.blls.migrating` and renames
it atomically, so a crash mid-upgrade leaves either the intact original or the
finished new file — never a corrupt one.  Files created by 0.4.0 need no
migration.

---

## [0.3.0] - 2026-08-28

### Added

- **`FixedDblList<PAYLOAD_CAPACITY>`** — crash-safe, checksummed **doubly-linked**
  list of fixed-size blocks (file magic `"BLDF"`).  Each block occupies
  `PAYLOAD_CAPACITY + 20` bytes on disk: 4-byte CRC32, 8-byte `prev` pointer,
  8-byte `next` pointer, and the payload field.  The 32-byte file header stores
  `root`, `tail`, and `free_head`.
  - `push_front` / `pop_front` / `pop_front_into` — same semantics as `FixedBlockList`.
  - `push_back` / `pop_back` / `pop_back_into` — O(1) append/remove from tail.
  - `root()` / `tail()` — current head and tail of the active list.
  - `set_prev` / `get_prev` — update or read the prev pointer of a block.
  - `iter()` → `FixedDblIter<'_, N>` — implements `Iterator` **and**
    `DoubleEndedIterator`; supports forward traversal (head→tail), reverse
    traversal (tail→head via `.rev()`), and alternating front/back consumption.
  - Crash recovery on `open` rebuilds the tail pointer by walking the active
    list, in addition to the usual orphan reclamation.
  - Cannot be opened by `FixedBlockList`, `DynamicBlockList`, or
    `DynamicDblList`; wrong-type files are rejected immediately.

- **`DynamicDblList`** — crash-safe, checksummed **doubly-linked** list of
  variable-size blocks (file magic `"BLDD"`).  Uses the same bin-based
  power-of-two allocator as `DynamicBlockList` with the addition of a `prev`
  pointer in every block and a `tail` pointer in the file header.  The 280-byte
  file header stores `root`, `tail`, and 32 bin free-list heads.  Block layout:
  4-byte CRC32, 8-byte `prev`, 8-byte `next`, 4-byte `block_size`, 4-byte
  `data_len`, payload; minimum block is 32 bytes (bin 5), payload capacity = 4
  bytes.  `block_size_for(size)` computes the smallest power-of-two total size
  ≥ `size + 28`.
  - All operations from `DynamicBlockList` (`alloc`, `free`, `write`, `read`,
    `read_into`, `set_next`, `get_next`, `root`, `capacity`, `data_len`,
    `data_start`, `data_end`, `bstack`, `push_front`, `pop_front`,
    `pop_front_into`) are present.
  - `push_back` / `pop_back` / `pop_back_into` — O(1) append/remove from tail.
  - `tail()` — current tail of the active list.
  - `set_prev` / `get_prev` — update or read the prev pointer.
  - `iter()` → `DynDblIter<'_>` — implements `Iterator` **and**
    `DoubleEndedIterator`.
  - Splitting, coalescing, tail-block shrink, and orphan recovery all work
    identically to `DynamicBlockList`; recovery also rebuilds the tail pointer.
  - Rejects files from other list types.

- **`BlockDblRef`** — `Copy` handle encoding a `FixedDblList` block's logical
  byte offset.  Implements `Display` (`@offset`), `LowerHex`, `UpperHex`,
  `From<u64>`, and `From<BlockDblRef> for u64`.

- **`DynBlockDblRef`** — `Copy` handle encoding a `DynamicDblList` block's
  logical byte offset.  Same formatting traits as `BlockDblRef`, plus
  `data_start(self) -> u64` (pure, returns `self.0 + 28`).

- **`FixedDblIter<'a, N>`** and **`DynDblIter<'a>`** — double-ended iterators
  for the two new list types.  Both cursors (front and back) advance toward each
  other; when they converge on the same block it is yielded exactly once from
  whichever side calls next.

- All four new types are re-exported from the crate root.

- 44 new unit tests across `fixed_dbl` and `dynamic_dbl` (total test count: 101
  unit + 18 doc tests).


- **`FixedIter<'a, PAYLOAD_CAPACITY>`** — a forward iterator over a
  `FixedBlockList`.  Obtain via `list.iter()?`; each item is
  `Result<Vec<u8>, Error>` where the `Vec` is always `PAYLOAD_CAPACITY` bytes
  long (zero-padded past the last write).  CRC is verified on every step.
  Stops immediately after the first error.
- **`DynIter<'a>`** — a forward iterator over a `DynamicBlockList`.  Obtain via
  `list.iter()?`; each item is `Result<Vec<u8>, Error>` containing exactly the
  bytes last written to that block.  CRC is verified on every step.  Stops
  immediately after the first error.
- Both iterator types are re-exported from the crate root (`bllist::FixedIter`,
  `bllist::DynIter`).
- **`async` feature flag** — opt-in Tokio integration; add
  `bllist = { version = "0.3", features = ["async"] }` to enable.
- **`AsyncFixedBlockList<PAYLOAD_CAPACITY>`** — async wrapper around
  `FixedBlockList`.  Every method (`open`, `alloc`, `free`, `write`, `read`,
  `set_next`, `get_next`, `root`, `push_front`, `pop_front`) runs on Tokio's
  blocking-thread pool via `tokio::task::spawn_blocking`.  The type is `Clone`
  (cheap `Arc` increment) so multiple tasks can share one file handle without
  reopening it.
- **`AsyncDynamicBlockList`** — async wrapper around `DynamicBlockList` with
  the same design.  Adds async versions of `alloc(size)`, `free`, `write`,
  `read`, `set_next`, `get_next`, `root`, `capacity`, `data_len`, `data_end`,
  `push_front`, and `pop_front`.
- Data inputs accept `impl AsRef<[u8]> + Send + 'static` (e.g. `Vec<u8>`,
  `Box<[u8]>`, `&'static [u8]`) — no extra copy is made when owned data is
  provided.
- `inner()` method on both async types returns a `&`-reference to the
  underlying synchronous list, enabling direct BStack streaming reads from
  async contexts.
- 22 new unit tests (using `#[tokio::test]`) covering open, alloc/free, write/read,
  set/get_next, push/pop LIFO, mixed sizes, clone sharing, and persistence
  across reopen — for both async wrapper types.

### Changed

- **Tail-block pop on `free`** — when the block being freed is the last block
  in the file, it is now popped from the BStack (shrinking the file) instead
  of being linked into the free list / bin.  This prevents unbounded file
  growth in workloads where blocks are freed in reverse allocation order (e.g.
  sequential push followed by sequential pop-to-empty).  All four list types
  implement this optimisation.

- **`impl_block_ref!` macro** — the `Display`, `LowerHex`, `UpperHex`,
  `From<u64>`, and `From<T> for u64` implementations for `BlockRef` and
  `DynBlockRef` are now generated by a shared `macro_rules!` in `block.rs`,
  removing ~90 lines of repeated boilerplate.  Public API is unchanged.

### Dependencies

- [`tokio`](https://crates.io/crates/tokio) `1` with `features = ["rt"]`
  (optional; only compiled when `features = ["async"]` is set).

---

## [0.2.0] - 2026-04-24

### Changed

- **`DynamicBlockList` on-disk format bumped to version 2** (breaking — existing
  `.blld` version-1 files are rejected with `Error::Corruption` on open).
  The `capacity` field in every block header is replaced by `block_size`: the
  **total** on-disk size of the block (header + payload), always a power of two
  and at least 32 bytes.  The payload capacity is therefore `block_size − 20`
  rather than the value stored verbatim.
- **Bin semantics changed**: bin *k* now holds free blocks whose total on-disk
  size equals 2^*k*.  Bins 0–4 are never populated; the minimum usable bin is
  5 (32-byte blocks, 12-byte payload).  Previously bin *k* held blocks whose
  *payload capacity* equalled 2^*k*.
- **`capacity_for(size)` replaced by `block_size_for(size)`**: returns the
  smallest power-of-two total block size ≥ `size + 20`, with a minimum of 32.
- **`capacity(block)` semantics unchanged** (returns payload capacity in bytes)
  but internally computes `block_size − 20` instead of reading a stored value.

### Added

- **`MIN_BIN`** (`= 5`) — public constant for the smallest usable bin index.
- **`MAX_SPLIT`** (`= 3`) — public constant controlling the maximum number of
  bin levels searched above the target before the file is extended.
- **Splitting on allocation**: when the target bin is empty, `alloc` searches
  bins *k+1* through *k+`MAX_SPLIT`* for a free block.  If one is found at
  bin *m*, it is split by halving repeatedly — the upper half is placed in
  bin *m−1*, *m−2*, … until the lower half reaches the target bin.  The lower
  half's `block_size` field is updated first on each split step so the
  sequential scan remains consistent if a crash occurs mid-split.
- **Coalescing on open** (`recover_orphans`): after collecting all non-active
  blocks via sequential scan, adjacent free blocks whose combined size is a
  power of two are merged into a single block (one pass).  This handles runs of
  any length — e.g. three adjacent blocks of 256 + 512 + 256 = 1024 bytes merge
  into a single bin-10 block.  All bin free-lists are rebuilt from scratch using
  a two-phase header write (zero all bin heads first, then populate) so a crash
  mid-coalesce leaves only orphans that are safely reclaimed on the next open.
- **`DynBlockRef::data_start(self) -> u64`** — pure, infallible method on the
  ref itself; returns the logical byte offset of the first payload byte
  (`self.0 + 20`).  No file access or validation.
- **`DynamicBlockList::data_start(block) -> Result<u64, Error>`** — validates
  the block offset then returns the same value as `block.data_start()`.
  Consistent with the rest of the metadata API (`capacity`, `data_len`).
- **`DynamicBlockList::data_end(block) -> Result<u64, Error>`** — validates the
  offset, reads `data_len` from the file, and returns
  `block.data_start() + data_len`.  Equals `data_start` for an empty block.

---

## [0.1.0] - 2026-04-21

### Added

- `DynamicBlockList` — crash-safe singly-linked list of **variable-size** blocks
  backed by a single BStack file.
- `DynBlockRef(u64)` — `Copy` handle encoding a dynamic block's logical byte offset.
- **Block layout** (dynamic): 4-byte CRC32 + 8-byte next pointer + 4-byte capacity
  + 4-byte data_len + payload of `capacity` bytes; CRC covers
  `next + capacity + data_len + full payload`.
- **File layout** (dynamic): valid BStack file; bllist-dynamic header (272 bytes:
  `"BLLD"` magic, version `u32`, root `u64`, 32 × bin-head `u64`) at logical
  offset 0, followed by variably-sized blocks packed contiguously.
- **Bin allocator**: 32 power-of-two bins (bin *k* → capacity 2^k, covering 1 to
  2^31 bytes). `alloc(size)` rounds `size` up to the next power of two and serves
  from the matching bin; freed blocks return to their bin.
- **Crash recovery** on `open` (dynamic): sequential scan using each block's
  `capacity` field to step through the file; orphaned blocks are reclaimed into
  the appropriate bin.
- **Cross-type protection**: `DynamicBlockList::open` rejects `"BLLS"` files;
  `FixedBlockList::open` rejects `"BLLD"` files.
- **Public API** (`DynamicBlockList`):
  - `open(path)` — open or create; validates header; performs crash recovery
  - `alloc(size)` — pop from matching bin or grow file; capacity = next power of 2
  - `free(block)` — zero, set `data_len = 0`, link into bin
  - `write(block, data)` — write payload, set `data_len`, recompute CRC
  - `read(block)` → `Vec<u8>` — read exactly `data_len` bytes, CRC-verify
  - `read_into(block, buf)` — zero-copy variant; buf must be ≥ `data_len`
  - `set_next(block, next)` — update next pointer, preserve payload
  - `get_next(block)` → `Option<DynBlockRef>` — fast structural traversal (no CRC)
  - `root()` → `Option<DynBlockRef>` — current head of the active list
  - `capacity(block)` → `usize` — allocated payload capacity (power of two)
  - `data_len(block)` → `usize` — bytes written by last `write`
  - `push_front(data)` — alloc + write + link as new root
  - `pop_front()` → `Option<Vec<u8>>` — unlink head + read + free
  - `pop_front_into(buf)` — zero-copy variant of `pop_front`
  - `capacity_for(size)` — `const fn`: next power of two ≥ `size` (minimum 1)
- 25 unit tests for `DynamicBlockList`.
- `FixedBlockList<const PAYLOAD_CAPACITY: usize>` — crash-safe singly-linked
  list of fixed-size blocks backed by a single BStack file.
- `BlockRef(u64)` — `Copy` handle encoding a block's logical byte offset.
- **Block layout**: 4-byte CRC32 checksum + 8-byte next pointer + payload field
  of `PAYLOAD_CAPACITY` bytes; checksum covers `next + full payload`.
- **File layout**: valid BStack file; bllist header (24 bytes: `"BLLS"` magic,
  version `u32`, root `u64`, free-list-head `u64`) at logical offset 0, followed
  by contiguously-packed blocks starting at offset 24.
- **Crash recovery** on `open`: orphaned blocks (allocated but unreachable from
  active or free list) are detected by exhaustive slot enumeration and silently
  reclaimed into the free list.
- **Public API**:
  - `open(path)` — open or create; validates header; performs crash recovery
  - `alloc()` — pop from free list or grow file
  - `free(block)` — zero and link into free list
  - `write(block, data)` — write payload, preserve next, recompute CRC
  - `read(block)` → `Vec<u8>` — read and CRC-verify payload
  - `read_into(block, buf)` — zero-copy variant; reads directly into caller buffer
  - `set_next(block, next)` — update next pointer, preserve payload
  - `get_next(block)` → `Option<BlockRef>` — fast structural traversal (no CRC)
  - `root()` → `Option<BlockRef>` — current head of the active list
  - `push_front(data)` — alloc + write + link as new root
  - `pop_front()` → `Option<Vec<u8>>` — unlink head + read + free
  - `pop_front_into(buf)` — zero-copy variant of `pop_front`
  - `payload_capacity()` — `PAYLOAD_CAPACITY`
- **Error type** (`Error` enum): `Io`, `ChecksumMismatch`, `Corruption`,
  `InvalidBlock`, `BlockTooSmall`, `DataTooLarge`.
- Compile-time rejection of `PAYLOAD_CAPACITY = 0` via `const` assertion.
- `FixedBlockList` is `Send + Sync`; header mutations are serialised through an
  internal `Mutex<()>`; block-only operations (`write`, `read`, `set_next`, …)
  do not acquire the mutex.
- 20 unit tests and 2 doc tests.


### Dependencies

- [`bstack`](https://crates.io/crates/bstack) `>=0.1.3` with `features = ["set"]`
- [`crc32fast`](https://crates.io/crates/crc32fast) `1.5`

