"""Builds styled HTML from the presentation guides, ready to print to PDF with a headless browser.

docs/SUNUM_REHBERI.md -> docs/build/SUNUM_REHBERI.html, docs/PRESENTATION_GUIDE.md -> docs/build/PRESENTATION_GUIDE.html.
Then (Windows): msedge --headless --no-pdf-header-footer --print-to-pdf=docs/<name>.pdf docs/build/<name>.html
(report/build_pdfs.sh does both). Needs the `markdown` package.
"""
import re
import sys
from pathlib import Path

import markdown

DOCS = Path(__file__).resolve().parents[1] / "docs"
BUILD = DOCS / "build"
BUILD.mkdir(exist_ok=True)

CSS = """
@page { size: A4; margin: 15mm 15mm 16mm 15mm; }
* { box-sizing: border-box; }
body { font-family: "Segoe UI", "Helvetica Neue", Arial, sans-serif; font-size: 10.6pt; line-height: 1.5;
       color: #0f172a; margin: 0; }
h1 { font-size: 25pt; line-height: 1.15; margin: 0 0 6pt 0; color: #0f172a; }
.cover { background: #257de0; color: white; padding: 22pt 24pt 20pt 24pt; border-radius: 10pt; margin-bottom: 16pt; }
.cover h1 { color: white; }
.cover p { color: #e4effc; font-size: 11.5pt; margin: 4pt 0 0 0; }
h2 { font-size: 17pt; color: #1859a8; margin: 0 0 8pt 0; padding: 0 0 5pt 0; border-bottom: 2.5pt solid #257de0;
     margin-top: 20pt; break-after: avoid; }
h2.first { margin-top: 6pt; }
h3 { font-size: 13pt; color: #0f172a; margin: 16pt 0 6pt 0; break-after: avoid; }
h3::before { content: ""; display: inline-block; width: 5pt; height: 13pt; background: #f47230; margin-right: 7pt;
             vertical-align: -2pt; border-radius: 1pt; }
p { margin: 5pt 0 7pt 0; }
ul, ol { margin: 4pt 0 8pt 0; padding-left: 17pt; }
li { margin: 2.5pt 0; }
strong { color: #0f172a; }
a { color: #1859a8; text-decoration: none; }
code { font-family: Consolas, "Courier New", monospace; font-size: 9.2pt; background: #eef1f5; padding: 0.5pt 3pt;
       border-radius: 3pt; }
pre { background: #eef1f5; padding: 8pt; border-radius: 6pt; font-size: 9pt; white-space: pre-wrap; }
pre code { background: none; padding: 0; }
table { border-collapse: collapse; width: 100%; margin: 6pt 0 10pt 0; font-size: 9.4pt; break-inside: avoid; }
th strong { color: white; }
th { background: #257de0; color: white; text-align: left; padding: 4.5pt 6pt; font-weight: 600; }
td { padding: 4pt 6pt; border-bottom: 0.6pt solid #e2e8f0; vertical-align: top; }
tr:nth-child(even) td { background: #f6f9fd; }
figure { margin: 8pt 0 12pt 0; text-align: center; break-inside: avoid; }
figure img { max-width: 100%; max-height: 118mm; }
blockquote { margin: 8pt 0; padding: 8pt 12pt; background: #fde8dc; border-left: 4pt solid #f47230;
             border-radius: 0 6pt 6pt 0; }
blockquote p { margin: 2pt 0; }
hr { display: none; }
"""


def blank_before_lists(text):
    """Python-Markdown needs an empty line before a list that follows a paragraph line (GitHub does not)."""
    out, prev = [], ""
    for line in text.splitlines():
        if re.match(r"^  - ", line):                   # nested items: Python-Markdown wants 4 spaces
            line = "  " + line
        is_item = bool(re.match(r"\s*(-|\d+\.) ", line))
        prev_item = bool(re.match(r"\s*(-|\d+\.) ", prev)) or prev.startswith("  ")
        if is_item and prev.strip() and not prev_item and not prev.startswith("|"):
            out.append("")
        out.append(line)
        prev = line
    return "\n".join(out)


def build(name):
    src = DOCS / f"{name}.md"
    text = src.read_text(encoding="utf-8")
    # image paths are relative to docs/, the HTML lives in docs/build/
    text = blank_before_lists(text)
    text = re.sub(r"\]\((figures/|\.\./)", lambda m: "](../" + m.group(1), text)
    html = markdown.markdown(text, extensions=["tables", "fenced_code", "sane_lists"])
    # a paragraph holding only an image becomes a figure
    html = re.sub(r"<p>(<img [^>]+>)</p>", r"<figure>\1</figure>", html)
    # the title and the line under it become the cover block
    html = re.sub(r"^<h1>(.*?)</h1>\s*<p>(.*?)</p>", r'<div class="cover"><h1>\1</h1><p>\2</p></div>', html, count=1,
                  flags=re.S)
    html = html.replace("<h2>", '<h2 class="first">', 1)
    # links to .md files inside the repo are useless in a PDF: keep the text only
    html = re.sub(r'<a href="(?!http)[^"]*">(.*?)</a>', r"\1", html)
    lang = "tr" if name == "SUNUM_REHBERI" else "en"
    out = BUILD / f"{name}.html"
    out.write_text(f'<!DOCTYPE html><html lang="{lang}"><head><meta charset="utf-8"><title>{name}</title>'
                   f"<style>{CSS}</style></head><body>{html}</body></html>", encoding="utf-8")
    print("wrote", out)


for n in sys.argv[1:] or ["SUNUM_REHBERI", "PRESENTATION_GUIDE"]:
    build(n)
