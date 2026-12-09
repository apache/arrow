<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Row selection in the C++ Parquet reader

The synchronous C++ reader can return a few known rows without reading
every projected column chunk in full. This matters with pre-buffering.
By the time a decoder skips a record, the cache may already have fetched
the entire chunk. The reader therefore uses the
[Parquet offset index](https://github.com/apache/parquet-format/blob/master/PageIndex.md)
to choose pages before scheduling reads.

## Three questions for review

1. **Which rows reach the caller?** The result must match a full read of
   the requested row groups followed by a slice for each selected run.
   Reordering or repeating a group changes scan positions. Check
   `GetRecordBatchReaderWithSelection` with `SelectionFollowsRowGroupOrder`.
2. **Do all leaves return the same records?** An integer and a list may
   have different page boundaries. A leaf without an index must stay in
   step with an indexed leaf. Check `SkipWholePages` and
   `LoadSelectedBatch` with `AlignsIndexedAndUnindexedColumns`.
3. **Which bytes reach the file interface?** A request may span a page
   that the decoder omits. Check `CalculateOffsetRanges` with
   `OffsetIndexSkipsUnselectedPageBytes` for exact coverage and
   `SparseSelectionReadBytes` for the effect of default cache settings.

```text
RowSelection in scan order
  ├─ Original runs in scan order ──────────────────────┐
  └─ Split runs at row group boundaries                │
       └─ Combine visits for shared I/O                │
            └─ For each projected leaf                 │
                 ├─ Usable index → retained ordinals   │
                 └─ No index     → sequential access   │
                       ↓                               ↓
                page streams  ───────────────→  RecordReader
                                                 ↓
                                          Arrow record batches
```

The physical plan may reuse a page across visits. The logical plan
must preserve every visit, including duplicate rows. Both plans take
positions from the caller. Predicate evaluation, deriving a selection
from column statistics and scheduling asynchronous Dataset scans are
outside this experimental API.

## From scan positions to file rows

Consider a file whose third row group starts at file row 1000 and contains
50 rows. The first two Parquet leaf columns are an integer identifier and
the elements of a list. The following scan returns file rows **1010, 1011,
1041 and 1042**.

```cpp
#include <memory>

#include "arrow/record_batch.h"
#include "arrow/result.h"
#include "parquet/arrow/reader.h"
#include "parquet/row_selection.h"

arrow::Result<std::unique_ptr<arrow::RecordBatchReader>> ReadSelected(
    parquet::arrow::FileReader& file) {
  using parquet::RowSelection;
  using parquet::RowSelector;
  return file.GetRecordBatchReaderBuilder()
      .WithRowGroups({2})
      .WithProjection({0, 1})
      .WithRowSelection(RowSelection({RowSelector::Skip(10), RowSelector::Select(2),
                                      RowSelector::Skip(29), RowSelector::Select(2)}))
      .Build();
}
```

The caller keeps `file` alive while using the builder and the resulting reader.
The builder owns its configuration. Projection indices refer to Parquet
leaves. A list with ten elements still occupies one logical row.

| Coordinate | Meaning | Example |
| --- | --- | --- |
| Scan position | Zero-based position after concatenating the requested row groups in order | 41 |
| Group row | Logical row within this visit to a row group | 41 in group 2 |
| File row | Group start in the file plus the group row | 1041 |
| Page ordinal | Original data page number within one column chunk, excluding the dictionary | 4 in the identifier column below |
| Filtered page index | Position in the retained pages of that column | 1 for original page 4 |

`RowSelection::FromConsecutiveRanges({{10, 12}, {41, 43}}, 50)` selects the
same rows using half-open ranges. It includes a final skip of seven rows.
That skip describes the input extent and participates in the calculation
of the average run length. The reader does not execute a trailing skip.

### Ordering and repeated groups

`WithRowGroups({1, 0, 1})` makes three visits. If each group has five rows,
scan positions 1, 7 and 13 map to file rows **6, 2 and 8**, in that order.
The two visits to group 1 need local rows 1 and 3 respectively. Their
shared page index must cover both rows. Each visit decodes only its own
selection. Selecting the same row on two visits returns it twice.

An omitted selection reads all requested rows. An explicit empty selection
produces no batches. An explicit empty projection preserves the selected row
count with zero columns. Unspecified trailing rows are skipped. Runs of
length zero disappear and adjacent runs of the same kind merge. Negative
run lengths and totals that overflow `int64_t` raise `ParquetException`.
The range constructor rejects descending, overlapping or out-of-bounds
nonempty ranges.

## A page walk for two projected columns

Assume that data pages in the identifier column contain ten records each.
Pages in the list column start every twelve logical records. The final page
of either column may be shorter. All intervals below are half-open.

| Column | Retained original ordinals | Rows covered by those pages | How the decoder moves from row 12 to row 41 |
| --- | --- | --- | --- |
| Identifier | 1, 4 | [10, 20), [40, 50) | Skip 8 rows in page 1, jump over 20 rows, skip 1 row in page 4 |
| List | 0, 3 | [0, 12), [36, 48) | Jump over 24 rows, skip 5 rows in page 3 |

Both columns advance **29 logical rows**. They read different pages and
skip different amounts within a page. A shared list of page numbers would
be incorrect.

The important boundary is the end of identifier page 1. Its original
successor, page 2, starts at row 20. The next *retained* page starts at
row 40. Using 40 as the end of page 1 would count the 20 omitted records
as if their values were still in the page.

```text
Original ordinal       0        1        2        3        4
First row              0       10       20       30       40
Filtered position      -        0        -        -        1

page_ordinal(0) = 1       end_row_exclusive(0) = 20
page_ordinal(1) = 4       end_row_exclusive(1) = 50
```

For the last physical page, the row group count supplies the exclusive
end. For encrypted pages, the decoder authenticates the second retained
page using original ordinal 4. Using filtered position 1 would produce
the wrong additional authenticated data.

## Following a read through the code

All paths in this table are relative to `cpp/src/parquet/`.

| Start here | Responsibility | Invariant to check |
| --- | --- | --- |
| `arrow/reader.cc` · `GetRecordBatchReaderWithSelection` | Validate the projection and groups, split runs at group boundaries, and omit empty visits | Preserve scan order and the unconsumed part of each run |
| `file_reader.cc` · `BindRowGroupReaders` | Associate visits with physical groups and form the union needed for shared page access | Combining I/O must preserve repeated output rows |
| `row_selection.cc` · `FilterOffsetIndex` | Walk ordered runs and page starts together | Emit each intersecting original ordinal exactly once |
| `row_selection_internal.h` · `FilteredOffsetIndex` | Map filtered positions back to the original index | Use the original successor to compute the end of a page |
| `file_reader.cc` · `CalculateOffsetRanges` | Append dictionary and selected page ranges, or the full chunk for a fallback column | Pre-buffering and decoding consult the same filtered index |
| `column_reader.cc` · `SetFilteredOffsetIndex`, `SkipWholePages`, `NextPage` | Move through retained pages and open bounded streams | Preserve original row coordinates and encryption ordinals |
| `arrow/reader.cc` · `LoadSelectedBatch` | Consume the original runs through `RecordReader` | Every projected leaf must return the same number of logical rows |

The builder is a non-virtual entry point on `FileReader`. Without a
selection it delegates to existing overloads. An explicit selection on
a third-party `FileReader` that lacks this implementation returns
`NotImplemented`. Partial selections omit column-chunk statistics because
those statistics describe the full chunk.


### When the reader loads indexes

An exact `Select(scan_rows)` uses the ordinary reader. For a partial
scan, the reader splits runs once per visit and shares each visit's runs
across its columns. A column with narrower pages may require more reads,
but it sees the same sequence of logical rows.

With pre-buffering enabled, a scan owns a `ReadRangeCache`. The reader
unions the visits to each physical group before planning I/O. If that
union covers the group, it requests the projected chunks directly. For
a partial union it loads the projected offset indexes while calculating
the ranges to cache.

With pre-buffering disabled, full visits use the ordinary reader.
Partial visits share the index lookup on first access to the group.
The first group can be opened while building the reader. A
`std::once_flag` per group coordinates concurrent leaf readers.
Each leaf reader has its own page cursor, including on repeated visits.

### From indexes to read requests

For one column with *P* pages and *R* normalized runs, `FilterOffsetIndex`
advances each cursor only forward. The walk takes at most **O(P + R)**
time. The filtered index retains the original index and stores one
32-bit ordinal per retained page. There is no copy of the page locations
or a second set of row ranges for each column. The cost of forming a
union for repeated visits is separate.

Three kinds of byte ranges matter when inspecting an I/O trace.

1. `RowSelection::ScanRanges` accepts **group-relative** runs and the
   page locations of one column. It emits one range per selected data
   page, including the page header. The same walk populates the reader's
   filtered index.
2. `CalculateOffsetRanges` also includes any dictionary prefix from the
   chunk start to the first **physical** data page. Using the first
   retained page as the upper bound would fetch every skipped page
   before it. The reader preserves the prefix even if a retained page
   happens to use plain encoding.
3. The cache can merge ranges according to its hole and size limits.
   A merged request can include bytes from an omitted page. Disabling
   pre-buffering removes this cache. The page reader bounds each stream
   to the requested range so that header lookahead cannot cross into
   an adjacent page.

A missing offset index affects only its column. The same sequential
fallback applies to an empty index, a nonzero first row, non-increasing
or out-of-group row starts, overlapping or out-of-chunk byte ranges,
and nonpositive page sizes. These checks establish that the locations
can be used for seeking. They cannot detect every incorrect row number.
Errors reading or decrypting an index propagate. A data page whose
header type or encoded length contradicts a chosen location also fails
the read.

### Why a pruned page can still appear in a read

Suppose a list column retains pages 0 and 11. With no gap merging,
the cache can fetch two separate ranges and leave pages 1 through 10
untouched. If the bytes between them fit within the cache's hole and
range limits, a single request can cover all twelve pages. Both plans
use the same two pages for decoding and return the same lists.

To diagnose an unexpected read, compare the original page ordinals
with `ScanRanges` first. Then inspect the dictionary prefix and the
ranges passed to the cache. Finally compare the file's actual reads
with the omitted pages. This separates a wrong page choice from a
read introduced by coalescing.

### Keeping nested columns synchronized

At a page boundary, `SkipWholePages` advances over omitted rows and any
whole retained pages that this visit can skip. Inside a page,
`RecordReader` counts records using repetition levels. A null list, an
empty list and a list of 100 elements each advance the position by one.
Definition levels preserve the distinction between null and empty values.

The indexed path uses the record boundaries guaranteed by the offset
index. At the end of an indexed page it can finish a repeated record
without inspecting the first value of a later page. A sequential column
can still need that lookahead. When a visit ends partway through a
page, installing the next page reader must discard buffered levels and
decoder state belonging to the old visit.

## End of the scan

The range constructor validates its input against a supplied length.
A selection built from runs may describe more rows than the scan has.
The reader follows the default `Auto` policy in
[parquet-rs 60.2.0](https://github.com/apache/arrow-rs/blob/60.2.0/parquet/src/arrow/arrow_reader/selection/cursor.rs)
for the observable end-of-input behavior.

The reader splits runs at row group boundaries to plan page access.
Each projected leaf consumes the original runs in scan order.
`ReadSelectedRecords` checks the counts returned by `SkipRecords` and
`ReadRecords`. A skip can jump over pruned groups using the next visit's
start position. A read can span adjacent groups, so a short read in one
group does not by itself mean end of input. An empty projection uses the
same rules with group row counts as its only input.

An average run length below 32 requires exact reads, as in the Rust mask
path. Longer runs permit short reads. In the selector path a short read
consumes the requested part of the selector. A zero read ends the
current batch. An interior skip must reach its target in either case.
The average includes a final skip, which is discarded before reading.
The C++ reader needs no selection bitmap.

With 16 input rows and a batch size of 3, the distinction is visible
in calls to `Next()`.

| Runs | Rows delivered before termination | Final result |
| --- | ---: | --- |
| `Select(31)` | 15 | Invalid |
| `Select(32)` | 16 | End of stream |
| `Skip(16), Select(1)` | 0 | Invalid |
| `Skip(16), Select(48)` | 0 | End of stream |
| `Skip(17), Select(47)` | 0 | Invalid |
| `Select(1), Skip(100)` | 1 | End of stream |

For `Select(31)`, five batches succeed. The sixth exact read needs
three rows and finds only one. That incomplete batch is never delivered.
`ReadsLastGroupBeforeReportingShortRead` disables pre-buffering and
checks that the reader accesses the final group before reporting the
short read. The same end-of-input rule applies to an empty projection.
A file with zero rows returns an empty reader.

## Correspondence with other readers

| C++ name | Upstream reference | Difference to keep in mind |
| --- | --- | --- |
| `RowSelector`, `RowSelection`, `FromConsecutiveRanges`, `ScanRanges` | [parquet-rs selections](https://github.com/apache/arrow-rs/blob/60.2.0/parquet/src/arrow/arrow_reader/selection/mod.rs) | Half-open ranges and runs count logical rows. C++ returns Arrow byte ranges for one column. |
| `WithRowGroups`, `WithProjection`, `WithRowSelection` | [parquet-rs reader builder](https://github.com/apache/arrow-rs/blob/60.2.0/parquet/src/arrow/arrow_reader/mod.rs) | The C++ builder accepts Parquet leaf indices and borrows a file reader. |
| `BindRowGroupReaders` | [parquet-java readFilteredRowGroup](https://github.com/apache/parquet-java/blob/master/parquet-hadoop/src/main/java/org/apache/parquet/hadoop/ParquetFileReader.java) | Java accepts group-local `RowRanges` with inclusive ends. C++ binds readers to visits and can load the indexes lazily. |
| `FilterOffsetIndex`, `FilteredOffsetIndex::page_ordinal` | [parquet-java filterOffsetIndex and getPageOrdinal](https://github.com/apache/parquet-java/blob/master/parquet-hadoop/src/main/java/org/apache/parquet/hadoop/ColumnIndexFilterUtils.java) | Both use an index map. C++ exposes the exclusive end of a page where Java uses an inclusive last row. |
| `CalculateOffsetRanges` | [parquet-java calculateOffsetRanges](https://github.com/apache/parquet-java/blob/master/parquet-hadoop/src/main/java/org/apache/parquet/hadoop/ColumnIndexFilterUtils.java) | Arrow's cache handles range merging. Direct reads can open individual page streams. |
| `SkipWholePages` and `RecordReader` | [parquet-java SynchronizingColumnReader](https://github.com/apache/parquet-java/blob/master/parquet-column/src/main/java/org/apache/parquet/column/impl/SynchronizingColumnReader.java) | Java advances a target-row iterator. C++ consumes skip/select runs through its existing record decoder. |

For a comparison with Java, check whether the build includes the
[fix for the final selected row when skipping pages](https://github.com/apache/parquet-java/pull/3748).
Two implementations can agree on all page ranges and return different
records. Compare values with a full read as an independent reference.

Earlier work on the row interval API includes Gang Wu's
[Arrow #45234](https://github.com/apache/arrow/pull/45234) and Samuel
Wein's [Arrow #48635](https://github.com/apache/arrow/pull/48635).
[Arrow #39393](https://github.com/apache/arrow/pull/39393) explores
page pruning in the reader. [Paimon C++ #167](https://github.com/apache/paimon-cpp/pull/167)
illustrates seeking to selected pages, preserving the dictionary prefix
and checking the byte ranges requested from the file.

## Verifying the implementation

Start with the [C++ build prerequisites](building.rst) and the Arrow
and Parquet test data submodules. From the repository root, choose an
unused build directory. These commands use a single-configuration Ninja
build and enable encryption coverage.

```bash
export ARROW_TEST_DATA="$PWD/testing/data"
export PARQUET_TEST_DATA="$PWD/cpp/submodules/parquet-testing/data"
build=cpp/build-row-selection
cmake -S cpp -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Debug \
  -DARROW_PARQUET=ON -DARROW_COMPUTE=ON -DARROW_BUILD_TESTS=ON \
  -DPARQUET_REQUIRE_ENCRYPTION=ON
cmake --build "$build" --target parquet-row-selection-test \
  parquet-reader-test parquet-internals-test parquet-arrow-reader-writer-test
ctest --test-dir "$build" --output-on-failure \
  -R '^parquet-(row-selection|reader|internals|arrow-reader-writer)-test$'
```

The following tests in `cpp/src/parquet/arrow/row_selection_test.cc`
exercise different failure modes.

| Question | Test |
| --- | --- |
| Does a repeated visit keep its own order and share index access? | `SelectionFollowsRowGroupOrder`, `ReadsOffsetIndexOncePerPhysicalRowGroup` |
| Can the leaf readers stay synchronized across different page boundaries? | `LargeNestedRecordsAcrossPages`, `AlignsIndexedAndUnindexedColumns` |
| Do reads avoid the pruned page bytes when gaps cannot be merged? | `OffsetIndexSkipsUnselectedPageBytes` |
| Are the original page ordinals used for decryption? | `EncryptedPages` |
| Which batches are observable before end of stream or error? | `EndOfScanMatchesParquetRsAuto`, `AutoConsumesSelectorsAcrossRowGroups` |

The tests `ReplacePartiallyReadPageReader` and
`ReplacePartiallyReadRepeatedPageReader` in
`cpp/src/parquet/column_reader_test.cc` check decoder reuse.

To inspect the byte counts with the default cache settings, run the
following from the same shell.

```bash
"$build/debug/parquet-row-selection-test" \
  --gtest_filter=RowSelectionReader.SparseSelectionReadBytes \
  --gtest_output="xml:$build/row-selection-io.xml"
grep '_read_bytes' "$build/row-selection-io.xml"
```

This test selects rows 5000 and 60000 from 65,536 integers in a single
group with 16 pages. It counts the bytes requested through the file
interface after opening the file. The count includes index reads and
excludes opening the footer. Compare sparse and full reads **within**
each file, then repeat without an offset index. Different metadata
layouts, compression, page sizes and cache settings can change the
counts. These measurements do not establish remote latency or the
number of bytes transferred by a storage service.
