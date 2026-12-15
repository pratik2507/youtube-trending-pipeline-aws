import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path += [str(ROOT / "src"), str(ROOT / "lambda" / "ingest"), str(ROOT / "scripts")]


@pytest.fixture(scope="session")
def spark():
    from run_local import session
    s = session()
    yield s
    s.stop()
