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

import io
from collections.abc import Hashable
from pathlib import Path, PurePath
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

import pytest

import pyarrow as pa
import pyarrow.fs as fs

from _check import assert_type, check

pytest.importorskip("pyarrow._parquet")
pytest.importorskip("pyarrow._dataset")

import pyarrow._dataset as _ds  # noqa: E402
import pyarrow._parquet as _pq  # noqa: E402
import pyarrow.dataset as ds  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402


def test_parquet_and_dataset(tmp_path: Path) -> None:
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
        assert_type(writer.writer.add_key_value_metadata({b"k": b"v"}), None)
        writer.write_table(table)

    raw_writer = _pq.ParquetWriter(
        tmp_path / "raw.parquet", table.schema, False, {"a": "Lz4_raw", "b": "none"},
        "2.6", ("a",), None, False, None, None, 1024, False, None, False,
        {"a": "PLAIN"}, "V2", sorting_columns=[pq.SortingColumn(0)],
    )
    raw_writer.close()

    read_back = pq.read_table(path, list_type=pa.LargeListType)
    check(assert_type(read_back, pa.Table), pa.Table)
    if TYPE_CHECKING:
        _pq.ParquetWriter(
            path, table.schema, use_dictionary=False, column_encoding="PLAIN_DICTIONARY"  # type: ignore[arg-type]  # noqa: E501
        )
        pq.write_table(
            table, path, use_dictionary=False,
            column_encoding="plain",  # type: ignore[arg-type]
        )
        pq.write_table(table, path, coerce_timestamps="ns")  # type: ignore[arg-type]
        bloom: dict[str, bool] = {"a": True}
        pq.write_table(
            table, path, compression={"a": "lz4_raw", "b": "Gzip"},
            use_byte_stream_split=["a"], bloom_filter_options=bloom,
        )
        pq.write_metadata(table.schema, tmp_path / "_metadata")
        pq.write_metadata(table.schema, io.BytesIO())
        pq.read_metadata(pa.py_buffer(b""))
        pq.read_schema(pa.py_buffer(b""))
        instance = pa.large_list(pa.int64())
        pq.read_table(path, list_type=instance)  # type: ignore[arg-type]
        mixed_paths: list[str | Path] = [str(path), path]
        pq.read_table(mixed_paths)
        pq.ParquetFile(PurePath(path))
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
        pf.reader.scan_contents(column_indices=["a"])  # type: ignore[list-item]
        pf.metadata.write_metadata_file(pa.py_buffer(b""))  # type: ignore[arg-type]
        pq.RowGroupMetaData(pf.metadata, 0)  # type: ignore[call-arg]  # ty: ignore[too-many-positional-arguments]  # noqa: E501

    col_schema = pf.metadata.schema.column(0)
    check(assert_type(col_schema.length, int), int)
    if TYPE_CHECKING:
        _: str = col_schema.converted_type

    group_metadata = pf.metadata.row_group(0)
    sorting = group_metadata.sorting_columns
    check(assert_type(sorting, tuple[pq.SortingColumn, ...]), tuple)
    keys, _ = pq.SortingColumn.to_ordering(table.schema, iter(sorting))
    check(
        assert_type(keys, tuple[tuple[str, Literal["ascending", "descending"]], ...]),
        tuple,
    )
    column = group_metadata.column(0)
    check(assert_type(column.file_path, str), str)
    check(assert_type(column.bloom_filter_offset, int | None), type(None))
    check(assert_type(column.bloom_filter_length, int | None), type(None))
    row_group = pf.metadata.to_dict()["row_groups"][0]
    check(assert_type(row_group["sorting_columns"][0]["column_index"], int), int)
    column_dict = row_group["columns"][0]
    check(assert_type(column_dict["file_path"], str), str)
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
    ds.CsvFileFormat(default_fragment_scan_options={})
    ds.JsonFileFormat(default_fragment_scan_options={})
    fmt = ds.ParquetFileFormat(cache_options=pa.CacheOptions(), decryption_config=None)
    fmt.default_fragment_scan_options = None
    scan_opts = ds.ParquetFragmentScanOptions()
    check(assert_type(scan_opts.cache_options, pa.CacheOptions), pa.CacheOptions)
    pq_factory_opts = ds.ParquetFactoryOptions()
    check(assert_type(pq_factory_opts.partition_base_dir, str), str)
    buffer = pa.py_buffer(path.read_bytes())
    check(assert_type(fmt.inspect(buffer), pa.Schema), pa.Schema)
    local = fs.LocalFileSystem()
    infos = local.get_file_info([str(path)])
    factory = ds.FileSystemDatasetFactory(local, infos, fmt)
    check(assert_type(factory.inspect(), pa.Schema), pa.Schema)
    dset = ds.dataset(infos, format=fmt)
    check(assert_type(dset.files, list[str]), list)
    check(assert_type(next(dset.get_fragments()), ds.FileFragment), ds.FileFragment)
    check(assert_type(ds.dataset([dset]).children, list[ds.Dataset]), list)
    check(assert_type(ds.dataset(table), ds.InMemoryDataset), ds.InMemoryDataset)
    check(assert_type(dset.schema, pa.Schema), pa.Schema)
    check(assert_type(dset.to_table(), pa.Table), pa.Table)
    check(assert_type(dset.head(1, columns=projection), pa.Table), pa.Table)
    sorted_ds = dset.sort_by([("a", "ascending", "at_end")])
    check(assert_type(sorted_ds, ds.InMemoryDataset), ds.InMemoryDataset)
    if TYPE_CHECKING:
        fmt.inspect(pa.OSFile(str(path)))
        ds.parquet_dataset(path.name, filesystem=uri, partitioning=["a"])
        ds.write_dataset(dset, tmp_path, file_visitor=lambda f: f.path)
        ds.write_dataset(dset, tmp_path, partitioning_flavor="invalid")  # type: ignore[arg-type]  # noqa: E501
        dset.filter(None)  # type: ignore[arg-type]
        dset.join_asof(dset, "a", "b", 1, right_on=["a"])  # type: ignore[arg-type]
        ds.UnionDataset()  # type: ignore[call-arg]  # ty: ignore[missing-argument]
        scan_opts.decryption_config  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]  # noqa: E501
        scan_opts.decryption_properties = None  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501
        pq_factory_opts.partitioning = None  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501
        ds.ParquetReadOptions().coerce_int96_timestamp_unit = None
        ds.ParquetReadOptions().dictionary_columns = ["a"]  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501
        ds.ParquetFileWriteOptions(compression="snappy")  # type: ignore[call-arg]  # ty: ignore[unknown-argument]  # noqa: E501
        ds.ParquetDatasetFactory(str(path), local, ds.IpcFileFormat())  # type: ignore[arg-type]  # noqa: E501
        ds.ParquetDatasetFactory(str(path), uri, fmt)  # type: ignore[arg-type]
        _ds.RecordBatchIterator[pa.RecordBatch]  # type: ignore[misc]  # ty: ignore[not-subscriptable]  # noqa: E501
        ds.dataset(iter([table]), schema=table.schema)  # type: ignore[call-overload]  # ty: ignore[no-matching-overload]  # noqa: E501
        ds.dataset(table, format="parquet")  # type: ignore[call-overload]
        ds.FileSystemDataset.from_paths([str(path)])  # type: ignore[call-arg]  # ty: ignore[missing-argument]  # noqa: E501
        ds.FileSystemDatasetFactory(local, {str(path)}, fmt)  # type: ignore[arg-type]
        factory.inspect(fragments="all")  # type: ignore[arg-type]
        factory.inspect(fragments=[])  # type: ignore[arg-type]
        part = ds.HivePartitioning.discover(max_partition_dictionary_size=None)
        ds.write_dataset(dset, tmp_path, partitioning=part)  # type: ignore[arg-type]
        ds.write_dataset(dset, tmp_path, use_threads=None)  # type: ignore[arg-type]

    ipc_fragment = ds.IpcFileFormat().make_fragment(pa.py_buffer(b""))
    check(assert_type(ipc_fragment, ds.FileFragment), ds.FileFragment)

    with path.open("rb") as source:
        fragment = fmt.make_fragment(source)
        check(assert_type(fragment.buffer, pa.Buffer | None), type(None))
        check(assert_type(fragment.filesystem, fs.FileSystem | None), type(None))
        check(assert_type(fragment.to_table(columns=projection), pa.Table), pa.Table)
        subset = fragment.subset(row_group_ids=(0,))
        check(assert_type(subset, ds.ParquetFileFragment), ds.ParquetFileFragment)
        split = subset.split_by_row_group()[0]
        check(assert_type(split, ds.ParquetFileFragment), ds.ParquetFileFragment)
        ds.FileSystemDataset((split,), table.schema, fmt)
        ds.UnionDataset(dset.schema, (dset,))
        group = split.row_groups[0]
        check(assert_type(group, ds.RowGroupInfo), ds.RowGroupInfo)
        check(assert_type(group.metadata, pq.RowGroupMetaData), pq.RowGroupMetaData)

    batches = table.to_batches()
    ds.Scanner.from_batches(batches, schema=table.schema)
    check(assert_type(ds.Scanner.from_batches(table), ds.Scanner), ds.Scanner)
    written: list[ds.WrittenFile] = []
    ds.write_dataset(
        table, tmp_path / "ds", format="parquet", partitioning=("b",),
        partitioning_flavor="hive", file_visitor=written.append,
    )
    pq.write_to_dataset(
        batches[0], tmp_path / "pq", partitioning=("b",), file_visitor=written.append
    )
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
    options.partitioning_factory = ds.DirectoryPartitioning.discover(
        ["year"], max_partition_dictionary_size=None
    )
    check(assert_type(options.partitioning, ds.Partitioning | None), type(None))
    hive_factory = ds.partitioning(flavor="hive")
    check(assert_type(hive_factory, ds.PartitioningFactory), ds.PartitioningFactory)
    dictionaries = ds.HivePartitioning(partitioning.schema).dictionaries
    check(assert_type(dictionaries, list[pa.Array | None]), list)
    if TYPE_CHECKING:
        ds.partitioning(flavor="invalid")  # type: ignore[call-overload]  # ty: ignore[no-matching-overload]  # noqa: E501
        # Partitioning defines __eq__ without __hash__
        _: Hashable = partitioning  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501


def test_encryption() -> None:
    pytest.importorskip("pyarrow._parquet_encryption")
    import pyarrow._parquet_encryption as _pe
    import pyarrow.parquet.encryption as pe

    keys = {"key": ["column"]}
    config = pe.EncryptionConfiguration("footer", column_keys=keys)
    check(assert_type(config.column_keys, dict[str, list[str]]), dict)
    decryption = pe.DecryptionConfiguration(cache_lifetime=60, read_kms_url=True)
    check(assert_type(decryption.read_kms_url, bool), bool)
    if TYPE_CHECKING:
        pe.FileSystemKeyMaterialStore  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]  # noqa: E501
        config.footer_key = "other"  # type: ignore[misc]  # ty: ignore[invalid-assignment]  # noqa: E501
        _pe.KeyMaterial.parse("not-bytes")  # type: ignore[arg-type]
        store = _pe.FileSystemKeyMaterialStore()
        assert_type(store.get_key_id_set(), list[bytes])
        store.get_key_material(b"k")

        class _BytesKmsClient(pe.KmsClient):
            def wrap_key(self, key_bytes: bytes, master_key_identifier: str) -> bytes:
                return key_bytes


def test_dataset_collection_parameters(tmp_path: Path) -> None:
    schema = pa.schema([("year", pa.dictionary(pa.int32(), pa.string()))])
    dictionaries = MappingProxyType({"year": pa.array(["2025", "2026"])})
    for partitioning_cls in (
        ds.DirectoryPartitioning, ds.FilenamePartitioning, ds.HivePartitioning
    ):
        check(partitioning_cls(schema, dictionaries), partitioning_cls)
    check(ds.partitioning(schema, dictionaries=dictionaries), ds.Partitioning)
    check(
        assert_type(
            ds.DirectoryPartitioning.discover(("year", "month")), ds.PartitioningFactory
        ),
        ds.PartitioningFactory,
    )
    check(
        assert_type(
            ds.FilenamePartitioning.discover(("year", "month")), ds.PartitioningFactory
        ),
        ds.PartitioningFactory,
    )

    path = tmp_path / "data.parquet"
    pq.write_table(pa.table({"a": [1]}), path)
    dset = ds.FileSystemDataset.from_paths(
        (str(path),), pa.schema([("a", pa.int64())]), ds.ParquetFileFormat(),
        fs.LocalFileSystem(),
    )
    check(assert_type(dset, ds.FileSystemDataset), ds.FileSystemDataset)

    if TYPE_CHECKING:
        ds.DirectoryPartitioning.discover("year")  # type: ignore[arg-type]
        ds.FilenamePartitioning.discover("year")  # type: ignore[arg-type]
        paths = (p for p in [str(path)])
        ds.FileSystemDataset.from_paths(
            paths,  # type: ignore[arg-type]
            dset.schema, ds.ParquetFileFormat(), fs.LocalFileSystem(),
        )
