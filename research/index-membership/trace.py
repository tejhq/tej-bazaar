"""Debug helper: every parsed release event for some symbols or names, optionally one index."""
import sys
from pathlib import Path

from pipeline.indices.parse_release import parse_release
from pipeline.indices.releases import parse_release_index

raw = Path(sys.argv[1])
want = [w.upper() for w in sys.argv[2].split(",")]
idx = sys.argv[3] if len(sys.argv) > 3 else None
rs = {r.stem: r for r in parse_release_index((raw / "press-release.html").read_text())}
for t in sorted((raw / "txt").glob("*.txt"), key=lambda p: rs[p.stem].date if p.stem in rs else 0):
    r = rs.get(t.stem)
    for e in parse_release(t.read_text(errors="replace"), r.title if r else "", t.stem, r.date if r else None):
        if (e.symbol in want or any(w in e.name.upper() for w in want)) and (idx is None or e.index == idx):
            print(e.release_date, e.release, e.effective, e.index, e.action, e.symbol, e.name, e.kind, e.note)
