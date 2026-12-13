"""Debug helper: dump every parsed release event as TSV, to diff parser changes."""
import sys
from pathlib import Path

from pipeline.indices.parse_release import parse_release
from pipeline.indices.releases import parse_release_index

raw = Path(sys.argv[1])
rs = {r.stem: r for r in parse_release_index((raw / "press-release.html").read_text(errors="replace"))}
for t in sorted((raw / "txt").glob("*.txt")):
    r = rs.get(t.stem)
    for e in parse_release(t.read_text(errors="replace"), r.title if r else "", t.stem, r.date if r else None):
        print("\t".join(str(x) for x in (e.release, e.effective, e.index, e.action, e.symbol, e.name)))
