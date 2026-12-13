# Lets the tests import server/*.py and instrument/*.py as plain modules.
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "server"), str(ROOT / "instrument"), str(ROOT / "tools")]
