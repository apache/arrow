# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as fs
import pyarrow.parquet as pq

from _check import assert_type, check


def test_parquet_and_dataset(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow._parquet")
    pytest.importorskip("pyarrow._dataset")
    table = pa.table({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    path = tmp_path / "data.parquet"
    uri = tmp_path.as_uri()
    with pq.ParquetWriter(
        path.name, table.schema, filesystem=uri, compression=None, use_dictionary=["b"],
        sorting_columns=[pq.SortingColumn(0)]
    ) as writer:
        check(assert_type(writer.schema, pa.Schema), pa.Schema)
        check(assert_type(writer.file_handle, pa.NativeFile | None), pa.NativeFile)
        check(assert_type(writer.flavor, str | None), type(None))
        assert_type(writer.add_key_value_metadata({b"key": b"value"}), None)
        writer.write_table(table)

    read_back = pq.read_table(path, list_type=pa.LargeListType)
    check(assert_type(read_back, pa.Table), pa.Table)
    if TYPE_CHECKING:
        pq.write_table(
            table, path, compression={"a": "lz4_raw", "b": "GZIP"},
            use_byte_stream_split=["a"],
        )
        pq.write_table(table, path, compression="bz2")  # type: ignore[arg-type]
        pq.write_metadata(table.schema, tmp_path / "_metadata")
        instance = pa.large_list(pa.int64())
        pq.read_table(path, list_type=instance)  # type: ignore[arg-type]
        pq.read_table([pa.OSFile(str(path))])  # type: ignore[arg-type]
        pq.read_table([path.open("rb")])  # type: ignore[arg-type]
        pq.read_table(path, filters=("a", "==", 1))  # type: ignore[arg-type]
        pq.ParquetDataset(path, filters=("a", "==", 1))  # type: ignore[arg-type]
        pq.ParquetDataset(pa.py_buffer(b""))
        pq.ParquetDataset([pa.OSFile(str(path))])  # type: ignore[arg-type]
        pq.ParquetDataset([path.open("rb")])  # type: ignore[arg-type]

    pf = pq.ParquetFile(path.name, filesystem=uri, list_type=pa.ListType)
    check(assert_type(pf.metadata, pq.FileMetaData), pq.FileMetaData)
    check(assert_type(pf.common_metadata, pq.FileMetaData | None), type(None))
    check(assert_type(pf.reader.column_paths[0], list[str]), list)
    check(assert_type(pf.num_row_groups, int), int)
    check(assert_type(pf.read(columns={"a"}), pa.Table), pa.Table)
    check(assert_type(pf.read_row_group(0, columns={"a"}), pa.Table), pa.Table)
    if TYPE_CHECKING:
        pf.read(columns=[0])  # type: ignore[list-item]

    group_metadata = pf.metadata.row_group(0)
    sorting = group_metadata.sorting_columns
    check(assert_type(sorting, tuple[pq.SortingColumn, ...]), tuple)
    column = group_metadata.column(0)
    check(assert_type(column.bloom_filter_offset, int | None), type(None))
    check(assert_type(column.bloom_filter_length, int | None), type(None))
    row_group = pf.metadata.to_dict()["row_groups"][0]
    check(assert_type(row_group["sorting_columns"][0]["column_index"], int), int)
    column_dict = row_group["columns"][0]
    check(assert_type(column_dict["bloom_filter_offset"], int | None), type(None))
    check(assert_type(column_dict["bloom_filter_length"], int | None), type(None))
    check(assert_type(column_dict["geo_statistics"], dict[str, Any] | None), type(None))
    stats = column_dict["statistics"]
    if stats is not None:
        check(assert_type(stats["num_values"], int), int)

    projection = {"c": ds.field("a")}
    filters = [("a", "==", 1)]
    filtered = pq.read_table(path, columns=projection, filters=filters)
    check(assert_type(filtered, pa.Table), pa.Table)
    check(assert_type(pq.read_pandas([path]), pa.Table), pa.Table)
    if TYPE_CHECKING:
        pq.read_pandas(path, columns=("a",))  # type: ignore[arg-type]
    filtered_dataset = pq.ParquetDataset(
        path.name, filesystem=uri, filters=[[("a", "==", 1)], [("b", "in", {"y", "z"})]]
    )
    check(
        assert_type(filtered_dataset.partitioning, ds.Partitioning | None), type(None)
    )
    check(assert_type(filtered_dataset.read(columns=projection), pa.Table), pa.Table)
    expression = pq.filters_to_expression(ds.field("a") > 1)
    check(assert_type(expression, ds.Expression), ds.Expression)

    ds.ParquetFileFormat({"dictionary_columns": ["b"]}, {"pre_buffer": False})
    fmt = ds.ParquetFileFormat(cache_options=pa.CacheOptions(), decryption_config=None)
    buffer = pa.py_buffer(path.read_bytes())
    check(assert_type(fmt.inspect(buffer), pa.Schema), pa.Schema)
    local = fs.LocalFileSystem()
    infos = local.get_file_info([str(path)])
    factory = ds.FileSystemDatasetFactory(local, infos, fmt)
    check(assert_type(factory.inspect(), pa.Schema), pa.Schema)
    dset = ds.dataset(infos, format=fmt)
    check(assert_type(dset.schema, pa.Schema), pa.Schema)
    check(assert_type(dset.to_table(), pa.Table), pa.Table)
    check(assert_type(dset.head(1, columns=projection), pa.Table), pa.Table)
    if TYPE_CHECKING:
        dset.filter(None)  # type: ignore[arg-type]
        ds.UnionDataset()  # type: ignore[call-arg]  # ty: ignore[missing-argument]
        opts = ds.ParquetFragmentScanOptions()
        opts.decryption_config  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]  # noqa: E501
        ds.dataset(iter([table]), schema=table.schema)  # type: ignore[arg-type]
        ds.FileSystemDataset.from_paths([str(path)])  # type: ignore[call-arg]  # ty: ignore[missing-argument]  # noqa: E501
        ds.FileSystemDatasetFactory(local, {str(path)}, fmt)  # type: ignore[arg-type]
        factory.inspect(fragments="all")  # type: ignore[arg-type]
        factory.inspect(fragments=[])  # type: ignore[arg-type]
        part = ds.HivePartitioning.discover()
        ds.write_dataset(dset, tmp_path, partitioning=part)  # type: ignore[arg-type]

    ipc_fragment = ds.IpcFileFormat().make_fragment(pa.py_buffer(b""))
    check(assert_type(ipc_fragment, ds.FileFragment), ds.FileFragment)

    with path.open("rb") as source:
        fragment = fmt.make_fragment(source)
        check(assert_type(fragment.buffer, pa.Buffer | None), type(None))
        check(assert_type(fragment.filesystem, fs.FileSystem | None), type(None))
        check(assert_type(fragment.to_table(columns=projection), pa.Table), pa.Table)
        subset = fragment.subset(row_group_ids=[0])
        check(assert_type(subset, ds.ParquetFileFragment), ds.ParquetFileFragment)
        split = subset.split_by_row_group()[0]
        check(assert_type(split, ds.ParquetFileFragment), ds.ParquetFileFragment)
        group = split.row_groups[0]
        check(assert_type(group, ds.RowGroupInfo), ds.RowGroupInfo)
        check(assert_type(group.metadata, pq.RowGroupMetaData), pq.RowGroupMetaData)

    batches = table.to_batches()
    ds.Scanner.from_batches(batches, schema=table.schema)
    check(assert_type(ds.Scanner.from_batches(table), ds.Scanner), ds.Scanner)
    written: list[ds.WrittenFile] = []
    ds.write_dataset(
        table, tmp_path / "ds", format="parquet", file_visitor=written.append
    )
    pq.write_to_dataset(batches[0], tmp_path / "pq", file_visitor=written.append)
    if TYPE_CHECKING:
        ds.Scanner.from_batches(1)  # type: ignore[arg-type]
        ds.write_dataset(1, tmp_path)  # type: ignore[arg-type]
        pq.write_to_dataset(table.column(0), tmp_path)  # type: ignore[arg-type]
    for written_file in written:
        check(assert_type(written_file, ds.WrittenFile), ds.WrittenFile)


def test_partitioning() -> None:
    partitioning = ds.partitioning(pa.schema([("year", pa.int16())]), flavor="filename")
    check(assert_type(partitioning, ds.Partitioning), ds.FilenamePartitioning)
    options = ds.FileSystemFactoryOptions(partitioning=partitioning)
    factory = options.partitioning_factory
    check(assert_type(factory, ds.PartitioningFactory | None), type(None))
    options.partitioning_factory = ds.HivePartitioning.discover()
    check(assert_type(options.partitioning, ds.Partitioning | None), type(None))
    if TYPE_CHECKING:
        ds.partitioning(flavor="invalid")  # type: ignore[call-overload]


def test_encryption_column_keys() -> None:
    pytest.importorskip("pyarrow._parquet_encryption")
    from pyarrow.parquet.encryption import EncryptionConfiguration

    keys = {"key": ["column"]}
    config = EncryptionConfiguration("footer", column_keys=keys)
    check(assert_type(config.column_keys, dict[str, list[str]]), dict)
