import sys

# Pretend package is missing so jsonschema doesn't spend time on a slow import.
sys.modules["rfc3987_syntax"] = None  # type: ignore[assignment]

pytest_plugins = ("cubedash.testutils.database",)
