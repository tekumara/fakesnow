"""Per-instance local filesystem storage for internal Snowflake stages."""

from __future__ import annotations

import gzip
import os
import shutil
import tempfile
import uuid
from contextlib import suppress
from glob import escape as glob_escape
from pathlib import PurePath
from typing import Any
from urllib.parse import urlparse

import snowflake.connector.errors
from sqlglot import exp


def is_table_stage(stage_name: str) -> bool:
    """A stage name starting with % is an implicit table stage."""
    return stage_name.startswith("%")


def _file_name_prefix(stage_name: str) -> str:
    return "" if is_table_stage(stage_name) else f"{stage_name.lower()}/"


class StageStorage:
    """Owns the local temporary directory backing a FakeSnow instance's internal stages."""

    def __init__(self) -> None:
        self._tempdir = tempfile.TemporaryDirectory(prefix="fakesnow_bucket_")
        self.root = self._tempdir.name
        self.bucket_id = uuid.uuid4().hex

    def close(self) -> None:
        self._tempdir.cleanup()

    def is_internal(self, path: str) -> bool:
        return PurePath(path).is_relative_to(self.root)

    def file_path(self, url: str) -> str:
        """Extract a URL's path, keeping internal-stage filesystem paths literal."""
        return url if self.is_internal(url) else urlparse(url).path

    def rel_path(self, full_path: str) -> str:
        """Return a POSIX path relative to the bucket root for HTTP upload routing."""
        return os.path.relpath(full_path, self.root).replace(os.sep, "/")

    def load_history_key(self, url: str) -> str:
        """Return a stable load-history key: bucket-relative for internal files, unchanged for external URLs."""
        path = self.file_path(url)
        return self.rel_path(path) if self.is_internal(path) else url

    def internal_dir(self, fqname: str, path: str = "") -> str:
        """Return a directory within a stage, rejecting paths that escape its root."""
        catalog, schema, stage_name = fqname.split(".")
        root = f"{self.root}/{catalog}/{schema}/{stage_name}/"
        directory = f"{root}{path}"
        if not PurePath(os.path.realpath(directory)).is_relative_to(os.path.realpath(root)):
            error_details = f"HTTPError('403 Client Error: Forbidden for url: {directory}')"
            raise snowflake.connector.errors.OperationalError(
                msg=(
                    f"While putting file(s) there was an error: '{error_details}', "
                    "this might be caused by your access to the blob storage provider, or by Snowflake."
                ),
                errno=253003,
            )
        return directory

    def resolve_upload_path(self, rel_path: str) -> str | None:
        """Resolve an HTTP upload path within this bucket, returning None if it escapes root."""
        if not rel_path or os.path.isabs(rel_path):
            return None
        target = os.path.normpath(os.path.join(self.root, rel_path))
        if not target.startswith(self.root + os.sep):
            return None
        return target

    def exists(self, rel_path: str) -> bool | None:
        """Return whether an uploaded file exists, or None if rel_path is invalid."""
        target = self.resolve_upload_path(rel_path)
        if target is None:
            return None
        return os.path.isfile(target)

    def put_bytes(self, rel_path: str, body: bytes, *, overwrite: bool) -> str | None:
        """Write uploaded bytes to the bucket, returning target path or None if rel_path is invalid."""
        target = self.resolve_upload_path(rel_path)
        if target is None:
            return None
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "wb" if overwrite else "xb") as f:
            f.write(body)
        return target

    def delete_stage(self, fqname: str) -> None:
        """Remove a stage directory if it exists (used when replacing a stage)."""
        with suppress(FileNotFoundError):
            shutil.rmtree(self.internal_dir(fqname))

    def remove_file(self, path: str) -> None:
        """Remove a single internal-stage file (used by COPY INTO ... PURGE)."""
        if self.is_internal(path):
            os.remove(path)

    def internal_files_sql(self, prefix: str) -> str:
        """SQL matching files under an opaque internal stage prefix."""
        catalog, schema, stage_name, *_ = PurePath(prefix).relative_to(self.root).parts
        root = self.internal_dir(f"{catalog}.{schema}.{stage_name}")
        glob = exp.Literal.string(f"{glob_escape(root)}**/*").sql(dialect="duckdb")
        literal_prefix = exp.Literal.string(prefix).sql(dialect="duckdb")
        return f"SELECT file FROM glob({glob}) WHERE starts_with(file, {literal_prefix})"

    def internal_file_name(self, path: str) -> str:
        """Return a Snowflake result filename, preserving the path within its stage."""
        _, _, stage_name, *file_parts = PurePath(path).relative_to(self.root).parts
        return f"{_file_name_prefix(stage_name)}{'/'.join(file_parts)}"

    def list_stage_files_sql(self, stage_name: str) -> str:
        """Generate SQL to list files in a stage directory, matching Snowflake's LIST output."""
        sdir = self.internal_dir(stage_name)
        prefix = exp.Literal.string(_file_name_prefix(stage_name.rsplit(".", 1)[-1])).sql(dialect="duckdb")
        glob = exp.Literal.string(f"{glob_escape(sdir)}**/*").sql(dialect="duckdb")
        return f"""
            select
                {prefix} || substr(filename, {len(sdir) + 1}) AS name,
                size,
                md5(content) as md5,
                strftime(last_modified, '%a, %d %b %Y %H:%M:%S GMT') as last_modified
            from read_blob({glob})
        """

    def upload_file(self, source: str, directory: str, *, auto_compress: bool) -> dict[str, Any]:
        """Copy (and optionally gzip) a local file into an internal stage directory."""
        basename = os.path.basename(source)
        target_name = f"{basename}.gz" if auto_compress and not basename.endswith(".gz") else basename
        target = os.path.join(directory, target_name)
        os.makedirs(directory, exist_ok=True)

        if target_name != basename:
            with open(source, "rb") as fr, gzip.GzipFile(target, "wb", mtime=0) as fw:
                shutil.copyfileobj(fr, fw)
        else:
            shutil.copyfile(source, target)

        return {
            "source": basename,
            "target": target_name,
            "source_size": os.path.getsize(source),
            "target_size": os.path.getsize(target),
            "source_compression": "GZIP" if basename.endswith(".gz") else "NONE",
            "target_compression": "GZIP" if target_name.endswith(".gz") else "NONE",
            "status": "UPLOADED",
            "message": "",
        }
