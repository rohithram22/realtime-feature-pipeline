"""Write the event contract as a JSON Schema file, for documentation and for
other languages/teams that want to validate events without Python.

Run from the repo root:  python -m scripts.export_schema
"""
import json
from pathlib import Path

from common.schema import SCHEMA_VERSION, UserEvent

OUT = Path("docs/schema") / f"user_event.v{SCHEMA_VERSION}.json"

if __name__ == "__main__":
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(UserEvent.model_json_schema(), indent=2) + "\n")
    print(f"wrote {OUT}")