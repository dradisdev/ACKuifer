"""Offline test of the D-11 lab results-page reader (app/scrapers/massdep_lab.py).

Synthetic pages in the lab's layout, modelled on real cases checked by eye on
2026-11-30. Proves:
  1. a compound reported only in the re-extraction (RE) counts (4 Toms Way-3: 534);
  2. J values are trace: left out of the total, kept as compounds;
  3. a value without J at the lab's own limit counts (1.78 at RL 1.78);
  4. E counts only when nothing else reports the compound, and marks an estimate
     (22 Toms Way-R-3: 737); otherwise the lowest-dilution reading wins;
  5. QC pages, field blanks and duplicates are not samples;
  6. two different values at the same dilution hold the sample;
  7. medium from the Matrix line.
Run: python3 tests/test_d11_lab_reader_offline.py
"""
import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("massdep_lab", ROOT / "app/scrapers/massdep_lab.py")
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)

passed = failed = 0


def check(label, cond):
    global passed, failed
    if cond:
        passed += 1
        print(f"  ok   {label}")
    else:
        failed += 1
        print(f"  FAIL {label}")


NAMES = {"PFHpA": "Perfluoroheptanoic Acid", "PFHxS": "Perfluorohexanesulfonic Acid",
         "PFOA": "Perfluorooctanoic Acid", "PFNA": "Perfluorononanoic Acid",
         "PFOS": "Perfluorooctanesulfonic Acid", "PFDA": "Perfluorodecanoic Acid"}


def page(lab_id, client, values, matrix="Dw", header="SAMPLE RESULTS", rl="1.87", dil="1"):
    lines = [f"Project Name: NANTUCKET SITE DISCOVERY Lab Number: {lab_id[:8]}", header,
             f"Lab ID: {lab_id} Date Collected: 03/13/24 12:03",
             f"Client ID: {client} Date Received: 03/14/24",
             f"Matrix: {matrix} Extraction Method: EPA 533",
             "Parameter Result Qualifier Units RL MDL Dilution Factor",
             "Perfluorobutanoic Acid (PFBA) 137 ng/l 1.87 0.625 1"]
    for name, v in values.items():
        units = "ng/g" if matrix.upper() == "SO" else "ng/l"
        lines.append(f"{NAMES[name]} ({name}) {v} {units} {rl} 0.625 {dil}")
    return "\n".join(lines)


print("1. re-extraction (4 Toms Way-3)")
pages = [page("L2413785-01", "4 TOMS WAY-3",
              {"PFHxS": "35.3", "PFOA": "258", "PFNA": "35.4", "PFOS": "66.3", "PFDA": "1.66 J"}),
         page("L2413785-01 RE", "4 TOMS WAY-3", {"PFHpA": "139"}, rl="50.0")]
locs, held = lab.lab_locations(pages)
check("one sample", len(locs) == 1 and not held)
check("total 534 (PFHpA from RE, PFDA J left out)", locs[0]["pfas6"] == 534.0)
check("PFDA kept as a trace value", locs[0]["compounds"]["PFDA"] == 1.66 and locs[0]["trace"] == {"PFDA"})
check("date and medium", locs[0]["sample_date"] == "2024-03-13" and locs[0]["medium"] == "drinking_water")

print("2/3. trace-only Non-detect; value at the lab's limit counts")
nd = {"PFHpA": "ND", "PFHxS": "ND", "PFOA": "0.92 J", "PFNA": "ND", "PFOS": "1.08 J", "PFDA": "ND"}
locs, _ = lab.lab_locations([page("L1-01", "5 LEWIS", nd)])
check("trace values only -> total 0", locs[0]["pfas6"] == 0.0 and locs[0]["trace"] == {"PFOA", "PFOS"})
at_rl = {"PFHpA": "ND", "PFHxS": "ND", "PFOA": "1.78", "PFNA": "ND", "PFOS": "ND", "PFDA": "ND"}
locs, _ = lab.lab_locations([page("L2-01", "14 OAK HOLLOW", at_rl, rl="1.78")])
check("1.78 at RL 1.78 without J counts", locs[0]["pfas6"] == 1.78)

print("4. E values")
e_only = {"PFHpA": "47.2", "PFHxS": "481 E", "PFOA": "89.3", "PFNA": "4.50", "PFOS": "115", "PFDA": "ND"}
locs, _ = lab.lab_locations([page("L2413783-01 RE", "22 TOMS WAY-R-3", e_only, rl="1.83")])
check("E only: lab's number kept (737)", locs[0]["pfas6"] == 737.0)
check("E only: lab estimate", locs[0]["lab_estimate"] is True)
first = {"PFHpA": "10", "PFHxS": "600 E", "PFOA": "20", "PFNA": "ND", "PFOS": "30", "PFDA": "ND"}
diluted = {"PFHpA": "ND", "PFHxS": "556", "PFOA": "ND", "PFNA": "ND", "PFOS": "ND", "PFDA": "ND"}
locs, _ = lab.lab_locations([page("L3-01", "22 TOMS WAY", first),
                             page("L3-01", "22 TOMS WAY", diluted, rl="18.7", dil="10")])
check("E replaced by the diluted re-run", locs[0]["compounds"]["PFHxS"] == 556.0)
check("other compounds from the lowest dilution", locs[0]["compounds"]["PFOA"] == 20.0)
check("total 10+556+20+30 = 616, not an estimate", locs[0]["pfas6"] == 616.0 and not locs[0]["lab_estimate"])

print("5. not samples")
blank = {n: "ND" for n in NAMES}
pages = [page("L4-01", "FRB-ACK-4", blank), page("L4-02", "FIELD BLANK", blank),
         page("L4-03", "GW DUPLICATE 1", blank), page("L4-04", "EQUIPMENT BLANK", blank),
         page("L4-05", "6 TOMS WAY", blank, header="SAMPLE RESULTS\nMethod Blank Analysis")]
locs, held = lab.lab_locations(pages)
check("blanks, duplicates and QC pages skipped", locs == [] and held == [])

print("6. conflicting readings held")
a = {"PFHpA": "5", "PFHxS": "ND", "PFOA": "ND", "PFNA": "ND", "PFOS": "ND", "PFDA": "ND"}
b = {"PFHpA": "7", "PFHxS": "ND", "PFOA": "ND", "PFNA": "ND", "PFOS": "ND", "PFDA": "ND"}
locs, held = lab.lab_locations([page("L5-01", "9 RAMOS", a), page("L5-01", "9 RAMOS", b)])
check("held, not stored", locs == [] and held and "PFHpA" in held[0][1])

print("6b. D-12: client ids the old parser dropped are kept")
some = {"PFHpA": "20.1", "PFHxS": "40", "PFOA": "50", "PFNA": "ND", "PFOS": "21.94", "PFDA": "ND"}
locs, _ = lab.lab_locations([page("L7-01", "18 SEIKINNOW", some), page("L7-02", "4 TOMS WAY_2", some),
                             page("L7-03", "8 BAYBERRY-RL", some)])
check("no road word, re-sample suffix and sample-point code all kept",
      sorted(l["well_id"] for l in locs) == ["18 SEIKINNOW", "4 TOMS WAY_2", "8 BAYBERRY-RL"])

print("7. medium")
locs, _ = lab.lab_locations([page("L6-01", "VDT-4FG-1", blank, matrix="WATER")])
check("WATER -> groundwater", locs[0]["medium"] == "groundwater")
locs, _ = lab.lab_locations([page("L6-02", "VDT-4FG-1 [0.5-0.75']", blank, matrix="SO", rl="0.195")])
check("SO -> soil", locs[0]["medium"] == "soil")
check("no lab pages -> has_lab_pages false", not lab.has_lab_pages(["Case Narrative", "SAMPLE RESULTS only"]))

print(f"\n{passed} passed, {failed} failed")
if failed:
    sys.exit(1)
print("ALL PASS")
