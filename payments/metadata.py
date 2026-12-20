import json
import re
from pathlib import Path
from urllib.parse import unquote, urlparse


def committed_files(root):
    root = root.resolve()
    metadata = root / "_spark_metadata"
    if not metadata.is_dir():
        raise FileNotFoundError(f"Missing Spark commit log: {metadata}")
    paths = set()
    batches = sorted(
        (
            p
            for p in metadata.iterdir()
            if re.fullmatch(r"[0-9]+(?:\.compact)?", p.name)
        ),
        key=lambda p: (int(p.stem), p.suffix == ".compact"),
    )
    for batch in batches:
        if batch.suffix == ".compact":
            paths.clear()
        for line in batch.read_text().splitlines()[1:]:
            item = json.loads(line)
            source = Path(unquote(urlparse(item["path"]).path))
            # Workers may mount the same landing volume at different absolute paths.
            relative = Path(source.parent.name, source.name)
            if not re.fullmatch(
                r"event_date=[0-9]{4}-[0-9]{2}-[0-9]{2}/[A-Za-z0-9_.-]+\.parquet",
                relative.as_posix(),
            ):
                raise ValueError("Unexpected Spark output partition")
            if item["action"] == "add":
                paths.add(relative)
            elif item["action"] in {"remove", "delete"}:
                paths.discard(relative)
            else:
                raise ValueError("Unknown Spark file action")
    return sorted(paths)


def upload_path(root, relative):
    file = (root / relative).resolve()
    if not file.is_relative_to(root.resolve()) or not re.fullmatch(
        r"[A-Za-z0-9_./= -]+", str(file)
    ):
        raise ValueError("Unsafe Parquet upload path")
    return file
