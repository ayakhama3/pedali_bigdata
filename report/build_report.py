"""Assemble report/src/*.html et l'imprime en PDF avec Chrome (pip install playwright). À lancer depuis la racine du projet."""
from pathlib import Path
from playwright.sync_api import sync_playwright
R = Path(__file__).parent
h = "".join((R / "src" / f).read_text(encoding="utf8") for f in ("a.html", "b.html", "c.html"))
h = h.replace("@@MC@@", (R / "preuves/mc_ls_extrait.txt").read_text(encoding="utf8"))
assert "@@" not in h
(R / "src/rapport.html").write_text(h, encoding="utf8")
with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome"); g = b.new_page(); g.goto((R / "src/rapport.html").resolve().as_uri())
    g.pdf(path=str(R / "rapport_pedali.pdf"), format="A4", prefer_css_page_size=True, print_background=True, display_header_footer=True, header_template="<span></span>",
          footer_template='<div style="font:7pt Segoe UI;width:100%;text-align:center;color:#666">Pedali.ma — page <span class="pageNumber"></span> / <span class="totalPages"></span></div>')
    b.close()
