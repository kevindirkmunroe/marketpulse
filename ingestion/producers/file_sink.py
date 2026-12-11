import json
from datetime import datetime, timezone
from pathlib import Path


class FileSink:

    def __init__(self, directory):
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)

        timestamp = datetime.now(timezone.utc).strftime(
            "%Y%m%d_%H%M%S_%f"
        )

        self.path = directory / f"events_{timestamp}.jsonl"

        self.file = self.path.open(
            "a",
            encoding="utf-8"
        )

    def write(self, message):
        record = {
            "ingested_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "payload": message
        }

        self.file.write(json.dumps(record) + "\n")

    def close(self):
        self.file.close()
