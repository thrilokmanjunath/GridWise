"""Data-lake layout and file-system operations.

The lake root is either ``hdfs://...`` (HDFS mode) or ``file://...`` (local mode).
File-system calls go through Hadoop's ``FileSystem`` API via the Spark JVM gateway,
so exactly the same code path is used for HDFS and for the local file system.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession

from config.settings import Settings, get_settings

LAYERS = ("bronze", "silver", "gold")


@dataclass(frozen=True)
class LakePaths:
    root: str

    # Bronze: original files, byte-for-byte, plus a manifest per dataset
    def bronze_dataset(self, dataset_id: str) -> str:
        return f"{self.root}/bronze/dataset_id={dataset_id}"

    # Silver: validated long-format readings, rejected rows and the quality report
    def silver_readings(self, dataset_id: str) -> str:
        return f"{self.root}/silver/readings/dataset_id={dataset_id}"

    def silver_rejected(self, dataset_id: str) -> str:
        return f"{self.root}/silver/rejected/dataset_id={dataset_id}"

    def silver_quality(self, dataset_id: str) -> str:
        return f"{self.root}/silver/quality/dataset_id={dataset_id}"

    # Gold: analytical tables, one directory per dataset version
    def gold(self, dataset_id: str, table: str) -> str:
        return f"{self.root}/gold/dataset_id={dataset_id}/{table}"

    # Benchmark scratch area (copies of data in different layouts)
    def bench(self, name: str) -> str:
        return f"{self.root}/benchmarks/{name}"


def lake_paths(settings: Settings | None = None) -> LakePaths:
    return LakePaths((settings or get_settings()).lake_root)


class LakeFS:
    """Thin wrapper around org.apache.hadoop.fs.FileSystem."""

    def __init__(self, spark: SparkSession, uri: str):
        jvm = spark.sparkContext._jvm  # noqa: SLF001 - documented py4j gateway
        self._jvm = jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()  # noqa: SLF001
        self._fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(uri), conf)
        self._Path = jvm.org.apache.hadoop.fs.Path

    def exists(self, path: str) -> bool:
        return bool(self._fs.exists(self._Path(path)))

    def mkdirs(self, path: str) -> None:
        self._fs.mkdirs(self._Path(path))

    def delete(self, path: str, recursive: bool = True) -> None:
        if self.exists(path):
            self._fs.delete(self._Path(path), recursive)

    def copy_from_local(self, local_path: str, dest: str) -> None:
        # delSrc=False, overwrite=True
        self._fs.copyFromLocalFile(False, True, self._Path(local_path), self._Path(dest))

    def write_text(self, dest: str, text: str) -> None:
        out = self._fs.create(self._Path(dest), True)
        try:
            out.write(bytearray(text.encode("utf-8")))
        finally:
            out.close()

    def read_text(self, path: str) -> str:
        stream = self._fs.open(self._Path(path))
        try:
            reader = self._jvm.java.io.BufferedReader(self._jvm.java.io.InputStreamReader(stream, "UTF-8"))
            lines = []
            line = reader.readLine()
            while line is not None:
                lines.append(line)
                line = reader.readLine()
            return "\n".join(lines)
        finally:
            stream.close()

    def du(self, path: str) -> dict:
        """Size in bytes, file and directory counts (like ``hdfs dfs -count``)."""
        if not self.exists(path):
            return {"path": path, "bytes": 0, "files": 0, "dirs": 0, "exists": False}
        cs = self._fs.getContentSummary(self._Path(path))
        return {"path": path, "bytes": int(cs.getLength()), "files": int(cs.getFileCount()),
                "dirs": int(cs.getDirectoryCount()), "exists": True}

    def list_files(self, path: str, recursive: bool = True) -> list[dict]:
        if not self.exists(path):
            return []
        it = self._fs.listFiles(self._Path(path), recursive)
        out = []
        while it.hasNext():
            st = it.next()
            out.append({"path": st.getPath().toString(), "bytes": int(st.getLen()),
                        "replication": int(st.getReplication()), "block_size": int(st.getBlockSize())})
        return out

    def list_dir(self, path: str) -> list[str]:
        if not self.exists(path):
            return []
        return [st.getPath().toString() for st in self._fs.listStatus(self._Path(path))]

    def scheme(self) -> str:
        return str(self._fs.getScheme())

    def status(self) -> dict:
        """Capacity info (meaningful for HDFS; local FS reports the disk)."""
        st = self._fs.getStatus()
        return {"scheme": self.scheme(), "capacity_bytes": int(st.getCapacity()),
                "used_bytes": int(st.getUsed()), "remaining_bytes": int(st.getRemaining())}
