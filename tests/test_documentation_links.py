"""Every link between the guides leads to a page and a heading that are there."""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
_PAGES = [*sorted((_ROOT / "docs").glob("*.md")), _ROOT / "README.md", _ROOT / "CONTRIBUTING.md"]
_LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
_CODE = re.compile(r"^```.*?^```$", re.MULTILINE | re.DOTALL)


def test_links_between_the_guides_lead_somewhere() -> None:
    broken = []
    for page in _PAGES:
        for target in _LINK.findall(_CODE.sub("", page.read_text(encoding="utf-8"))):
            if re.match(r"[a-z]+:", target):
                continue
            name, _, heading = target.partition("#")
            linked = (page.parent / name).resolve() if name else page
            if not linked.exists() or (heading and heading not in _headings(linked)):
                broken.append(f"{page.relative_to(_ROOT)}: {target}")

    assert not broken, "\n" + "\n".join(broken)


def test_the_index_names_every_guide() -> None:
    linked = {
        target.partition("#")[0]
        for target in _LINK.findall((_ROOT / "docs/index.md").read_text(encoding="utf-8"))
    }

    assert not {page.name for page in (_ROOT / "docs").glob("*.md")} - linked - {"index.md"}


def _headings(page: Path) -> set[str]:
    """The anchors that GitHub makes of the headings."""
    text = _CODE.sub("", page.read_text(encoding="utf-8"))
    anchors: list[str] = []
    seen: Counter[str] = Counter()
    for title in re.findall(r"^#+ +(.+?) *$", text, flags=re.MULTILINE):
        slug = re.sub(r"[^\w\- ]", "", title.lower()).replace(" ", "-")
        anchors.append(f"{slug}-{seen[slug]}" if seen[slug] else slug)
        seen[slug] += 1
    return set(anchors)
