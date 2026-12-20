"""Generate only the activity scenario configurations from the case index."""
from pathlib import Path
from csv import reader

root = Path(__file__).parent
faults = dict(Upgrade="late", Missing="lostStart", Lookup="lookup", Sweep="sweep",
              BadAck="silentAck", NoReply="noNotice", Override="overwrite",
              OldLease="stale", WrongId="slotOnly", Reissue="reissue",
              LostKey="forget", LostWait="drop")
with (root / "ActivityCases.tsv").open() as cases:
    for case, module, mode, expected, _ in reader(cases, delimiter="\t"):
        name = case.removeprefix("Activity")
        fault = faults[name] if mode == "deliberate" else "none"
        spec = "Fair" if name == "Progress" else "Spec"
        if name == "Safety":
            checks = ("INVARIANTS TypeOK OnlyPending OneSchedule ContextIntact PruneSafe "
                      "HasOutcomePath WinnerKept NoStaleWrite NoCrossRun NoLeak")
        elif name == "Progress":
            checks = "PROPERTY Progress"
        else:
            checks = "INVARIANT " + expected
        (root / (case + ".cfg")).write_text(
            f'SPECIFICATION {spec}\nCONSTANT Fault = "{fault}"\n{checks}\nCHECK_DEADLOCK FALSE\n')
