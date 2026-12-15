import json
import re
from pathlib import Path

INFRA = Path(__file__).resolve().parents[1] / "infra"
TEXT = (INFRA / "state_machine.asl.json").read_text()
STATES = json.loads(TEXT)["States"]


def test_every_stage_stops_the_run_and_alerts_on_failure():
    for name in ("IngestRegions", "BronzeToSilver", "SilverToGold", "UpdateCatalog"):
        assert STATES[name]["Catch"][-1]["Next"] == "NotifyFailure", name
    assert STATES[STATES["NotifyFailure"]["Next"]]["Type"] == "Fail"


def test_placeholders_match_the_template():
    block = (INFRA / "template.yaml").read_text().split("DefinitionSubstitutions:")[1].split("Policies:")[0]
    assert set(re.findall(r"\$\{(\w+)\}", TEXT)) == set(re.findall(r"^\s+(\w+):", block, re.M))
