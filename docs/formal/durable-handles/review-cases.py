"""Derive the review controls without modifying the original case bounds."""
from pathlib import Path
from csv import reader

root = Path(__file__).parent
for stem, template, witness, claim in [
    ("ProtocolLiveReply", "ProtocolLive", "none", "Wit_LiveTrigger"),
    ("ProtocolLiveDetach", "ProtocolLive", "none", "Wit_DetachTrigger"),
    ("ProtocolRefusal", "ProtocolMixed", "ProtocolRefusal", "Wit_PRefusal"),
    ("ProtocolBadRefusal", "ProtocolMixed", "PublishRefused", "Inv_CommitBoundary"),
    ("ProtocolLateCrash", "ProtocolOrdinary", "none", None),
]:
    text = (root / (template + ".cfg")).read_text()
    text = text.replace("SPECIFICATION ProtocolLiveSpec", "SPECIFICATION Spec")
    head, checks = text.split("INVARIANTS\n", 1)
    if template == "ProtocolOrdinary":
        head = head.replace("MaxCrash = 0", "MaxCrash = 1")
        assert 'MaxCrash = 1' in head
    if witness != "none":
        head = head.replace('Witness = "none"', f'Witness = "{witness}"')
        assert f'Witness = "{witness}"' in head
    if claim:
        checks = f"  {claim}\nCHECK_DEADLOCK FALSE\n"
    (root / (stem + ".cfg")).write_text(head + "INVARIANTS\n" + checks)

listed = set()
for path in root.glob("*Cases.tsv"):
    for row in reader(path.open(), delimiter="\t"):
        assert len(row) == 5 and row[0] not in listed
        listed.add(row[0])
        config = (root / (row[0] + ".cfg")).read_text()
        assert row[3] == "PASS" or row[3] in config.split()
assert listed == {p.stem for p in root.glob("*.cfg")}
print(len(listed), "unique cases")
