"""Run inside the container with the checkout's pin file on stdin."""
import sys
from importlib.metadata import version

pins = [line.strip().split("==") for line in sys.stdin if line.strip()]
if not pins:
    sys.exit("Missing dependency pins")
for name, expected in pins:
    actual = version(name)
    if actual != expected:
        sys.exit(f"{name} expected {expected}, found {actual}")
    print(name, actual)
