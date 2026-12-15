"""Static checks that Makefile recipes only call things that exist.

Run: python -m pytest tests/test_makefile_targets.py -q
"""

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
MAKEFILE = (ROOT / "Makefile").read_text()

sys.path.insert(0, str(ROOT / "scripts"))
import create_model_config as cmc  # noqa: E402


def test_every_referenced_script_exists():
    for script in set(re.findall(r"scripts/[\w./-]+\.(?:py|sh)", MAKEFILE)):
        assert (ROOT / script).is_file(), f"Makefile calls missing {script}"


def test_inspect_default_model_is_an_alias():
    defaults = set(re.findall(r"inspect_single_table\.py [^;]*--model ([\w.-]+)", MAKEFILE))
    assert defaults, "expected literal --model defaults in the inspect targets"
    for alias in defaults:
        assert alias in cmc.MODEL_MAP, f"inspect default '{alias}' is not a MODEL_MAP alias"


def test_create_config_only_passes_flags_the_script_accepts():
    recipe = MAKEFILE.split("\ncreate-config:", 1)[1].split("\ncreate-starter-configs:", 1)[0]
    source = (ROOT / "scripts" / "create_model_config.py").read_text()
    for flag in set(re.findall(r"CMD=\"\$\$CMD (--[\w-]+)", recipe)):
        assert f'"{flag}"' in source, f"create-config passes {flag}, which the script lacks"
