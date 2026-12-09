"""Put the repo root on sys.path so `from src import ...` works under pytest
without any packaging step."""

import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
