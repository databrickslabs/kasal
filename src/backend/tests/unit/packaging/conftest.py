"""Make the pip package (`packaging/kasal`) importable as `kasal` for these tests.

The package is not installed in the backend's environment: it is the wrapper
the wheel ships around the backend. CI runs pytest from `src/backend`, so the
repository's `packaging/` directory is put on `sys.path` here, for this test
package only.
"""

import sys
from pathlib import Path

_PACKAGING = Path(__file__).resolve().parents[5] / "packaging"

if str(_PACKAGING) not in sys.path:
    sys.path.insert(0, str(_PACKAGING))
