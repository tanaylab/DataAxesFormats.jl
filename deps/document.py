#!/usr/bin/env python3
"""
Inlines the SVG images of the generated HTML documentation, in the given directory. Each `<img>` of an SVG file of
`assets` is replaced by the file's `<svg>` element, which fills the space it is given.
"""

import re
import sys
from pathlib import Path

IMG_PATTERN = r'<img\s+src="(assets/[^"]+\.svg)"[^>]*/>'
SVG_PATTERN = r'<svg width="[^"]*" height="[^"]*"'


def _inline_svg_images(html_path: Path) -> None:
    # Replace the SVG images of the HTML file by their content, in place.
    html_content = html_path.read_text(encoding="utf-8")

    def replace_with_svg(img_match: re.Match) -> str:
        svg_path = html_path.parent / img_match.group(1)
        svg_content = svg_path.read_text(encoding="utf-8")
        return re.sub(SVG_PATTERN, '<svg width="100%" height="100%"', svg_content)

    new_content = re.sub(IMG_PATTERN, replace_with_svg, html_content)
    if new_content != html_content:
        html_path.write_text(new_content, encoding="utf-8")


def _main() -> None:
    for html_path in Path(sys.argv[1]).rglob("*.html"):
        _inline_svg_images(html_path)


_main()
