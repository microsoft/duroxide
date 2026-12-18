"""Print an apply_patch input for the directed cases, or verify with --check.

Run in full-detach/. This does not touch the baseline, invoke TLC, or
generate any part of the interpreter. The alphabet enumerator is off:
these bounds refer to the pinned bytecode in HandleReplay.tla.
"""

from pathlib import Path
import sys


# Pin: (branch lengths, turns, batch size, purpose). Enumerate every
# deliverable batch and its order unless explicitly pinned below.
unchanged = {
    "Pair": (12, 0, 4, 2, "Child then activity; reverse detaches across status; drop, wait, take twice"),
    "Carry": (5, 2, 3, 1, "Activity uses carried seed while other branch takes carried claim"),
    "Delayed": (5, 0, 4, 1, "First child detach after dequeue, including first draw in a later turn"),
    "QueuesBA": (2, 11, 3, 2, "BA subscriptions before two marked starts and status; compare flag read"),
    "RaceC": (5, 0, 4, 2, "Child wait vs queue, lose and wait again or leave dequeue breadcrumb"),
    "RaceA": (5, 0, 4, 2, "Activity wait vs queue, lose and wait again or leave dequeue breadcrumb"),
    "ReleaseA": (3, 1, 3, 1, "Release in same group makes pending activity wait unknown on next poll"),
    "Quiet": (1, 5, 3, 1, "Drop only after queue delivery; no synthetic poll to observe set flag"),
    "Late": (6, 1, 3, 1, "AlreadyStarted after drain and after queue wait; both starts ordinary"),
    "LateIneligible": (6, 1, 3, 1, "Earlier eligibility errors outrank a closed detach window"),
    "Refuse": (5, 0, 3, 1, "Explicit child and mapped activity rejected around status; no seed or start"),
    "RefuseThenOwn": (6, 0, 3, 1, "Unsupported activity removed before child detach gets position one"),
}
changed = {
    "AddChild": (2, "Add child detach"),
    "AddActivity": (2, "Add activity detach"),
    "RemoveChild": (2, "Remove child detach"),
    "RemoveActivity": (2, "Remove activity detach"),
    "ChangeInput": (2, "Change child input with same handle"),
    "ChangeTag": (2, "Change activity tag with same handle"),
    "SwapIds": (4, "Swap detach order only, changing both ids"),
}
equivalent = {
    "MoveDetach": (3, "Move detach past status without changing compared fields"),
    "WaitOnly": (3, "Add one unrecorded pending wait and drop; observer differs, commands match"),
}
canaries = {
    "Reverse": ("Pair", "Replayed reversed ids and both successful takes"),
    "CarrySeed": ("Carry", "Replayed activity id with seed 3 and both takes"),
    "DropRetry": ("RaceA", "Replayed queue victory then activity wait and take"),
    "Late": ("Late", "Replayed two ordinary starts and two late errors"),
    "Eligibility": ("LateIneligible", "Both rejected late operations preserve the original eligibility error"),
    "Refuse": ("Refuse", "Replayed both refusals and only status and timer"),
    "QueueGroup": ("QueuesBA", "Replayed flag one after both queued messages and complete group"),
    "Mismatch": ("RemoveActivity", "Actual nondeterminism at recorded marked activity, not ghost mismatch"),
    "WaitOnly": ("WaitOnly", "Changed wait observation without engine error or new command"),
}
faults = {
    "LateFirst": ("LateIneligible", "Inv_EligibilityFirst", "Return AlreadyStarted before validating eligibility"),
    "WrongSeed": ("Pair", "Inv_ReplayIdentity", "Restore another seed before first replay poll"),
    "IgnoreMark": ("RemoveActivity", "Inv_G11", "Compare activity payload but silently accept removed mark"),
    "AppendMark": ("Pair", "Inv_SchedulePlace", "Move schedule to detach position"),
    "ScheduleOrdinal": ("Pair", "Inv_Ordinal", "Use schedule order instead of successful detach order"),
    "KeepDrop": ("RaceC", "Inv_NoDropCancel", "Leave consumed child future armed for cancellation"),
    "RecordAtBind": ("RaceA", "Inv_VisibleAtDetach", "Delay activity record until schedule binding"),
    "DrawOnError": ("Refuse", "Inv_SeedDiscipline", "Allocate seed before checking detach eligibility"),
    "KeepRefused": ("RefuseThenOwn", "Inv_Refused", "Retain unsupported pending activity start"),
    "MidGroup": ("QueuesBA", "Inv_SameValues", "Legacy poll on first queue before rest of mixed group"),
}

# Do not apply G9 equality of unchanged observations to intentionally
# different code. The G11 cases instead demand the matching engine result.
common = """TypeOK Inv_DetachBounds Inv_QuiescenceBelowCutoff
  Inv_SeededHandleUsable Inv_SpawnedHandleUsable Inv_NoDiscardedOutcome
  Inv_FoldMatchesUser Inv_TakeOnce Inv_SecondTakeUnknown Inv_OneReadRelease
  Inv_VisibleAtDetach Inv_NoDropCancel Inv_SeedDiscipline Inv_Ordinal
  Inv_SchedulePlace Inv_Refused Inv_LateOrdinary Inv_EligibilityFirst Inv_ClaimPath"""
same = """Inv_ReplayIdentity Inv_ReplayNeverDiverges Inv_SameObservation
  Inv_SameValues Inv_NoSilentDivergence"""
files = {}
manifest = []


def case(name, pin, purpose, *, witness="none", fault="none", expected="PASS"):
    mode = "comparison"
    if pin in unchanged:
        n, m, turns, batch, _ = unchanged[pin]
        checks = common + "\n  " + same
        if pin == "Quiet":
            checks += " Inv_NoTailTimer"
    else:
        n = (changed | equivalent)[pin][0]
        m, turns, batch = 0, 2, 0
        checks = common + "\n  " + ("Inv_G11" if pin in changed else
                                  "Inv_ReplayIdentity Inv_ReplayNeverDiverges Inv_UnrecordedEdit")
    if witness != "none":
        mode = "diagnostic"
        expected = "Wit_" + witness
        checks += "\n  " + expected
    if fault != "none":
        mode = "deliberate"
        witness = fault
        checks = "TypeOK " + expected  # isolate the named violation
    stem = "Replay" + name
    assert stem + ".cfg" not in files
    rule = "Legacy" if fault == "MidGroup" else "GroupBoundary"
    carried = "set" if pin == "Carry" else "none"
    batches = "QuietReplay" if pin == "Quiet" else "none"
    if name == "QuietClaim":
        batches, turns = "QuietClaim", 4
    pre = "BA" if pin == "QueuesBA" else "none"
    deferred = str(fault == "RecordAtBind").upper()
    files[stem + ".cfg"] = f"""SPECIFICATION Spec
CONSTANTS
  PollRule = "{rule}"
  ReleaseWakes = TRUE
  ReadPolicy = "KeepUntilRelease"
  Alphabet = {{}}
  Len1 = {n}
  Len2 = {m}
  Heads = {{"none"}}
  Pres = {{"{pre}"}}
  After = "timer"
  SeedsH = {{"{carried}"}}
  SeedsG = {{"none"}}
  MaxTurns = {turns}
  MaxBatch = {batch}
  Pin = "{pin}"
  BatchPin = "{batches}"
  QuiesCutoff = 8
  Witness = "{witness}"
  F_ReleasePollsNow = FALSE
  F_PollOnlyAfterSchedules = FALSE
  F_PermissiveReleaseMatch = FALSE
  F_ReleaseNoDefer = FALSE
  F_RecordAtBind = {deferred}
  F_SeedAtEventZero = FALSE
  F_FoldCancelOverwritesSettle = FALSE
  F_TakeDropsClaim = FALSE
  F_TakeNoRecheck = FALSE
INVARIANTS
  {checks}
CHECK_DEADLOCK FALSE
"""
    manifest.append("\t".join((stem, "HandleReplay", mode, expected, purpose)))


for pin, (*_, purpose) in unchanged.items():
    case(pin, pin, purpose)
case("QuietClaim", "Quiet", "Drop settled activity claim after dequeue; no release, cancellation or wake")
for pin in (changed | equivalent):
    if pin not in ("WaitOnly", "RemoveActivity"):  # separate, stricter trace checks
        case("Endpoint" + pin, pin, "Reach the predicted changed-program endpoint: " + pin,
             witness="ChangedEndpoint")
for pin, (_, purpose) in changed.items():
    case("G11" + pin, pin, purpose + "; fail replay at schedule")
for pin, (_, purpose) in equivalent.items():
    case("G11" + pin, pin, purpose)
for wit, (pin, purpose) in canaries.items():
    case("Witness" + wit, pin, purpose, witness=wit)
for fault, (pin, expected, purpose) in faults.items():
    case("Fault" + fault, pin, purpose, fault=fault, expected=expected)
files["ReplayCases.tsv"] = "\n".join(manifest) + "\n"

if sys.argv[1:] == ["--generate"]:
    for fname, text in files.items():
        Path(fname).write_text(text)
elif sys.argv[1:] == ["--check"]:
    assert {p.name for p in Path.cwd().glob("Replay*.cfg")} == set(files) - {"ReplayCases.tsv"}
    for fname, text in files.items():
        assert Path(fname).read_bytes() == text.encode(), fname
    print(len(manifest), "cases match generator")
elif not sys.argv[1:]:
    print("*** Begin Patch")
    for fname, text in files.items():
        print("*** Add File:", fname)
        for line in text.splitlines():
            print("+" + line)
    print("*** End Patch")
else:
    raise SystemExit("usage: python3 make-replay.py [--check|--generate]")
