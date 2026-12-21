"""Draw the sparkcheck icon (an orange rounded square with a white spark) at every size the extensions need.

    python scripts/make_icons.py      # needs Pillow; the PNGs are committed, so only run this to redesign
"""

from pathlib import Path

from PIL import Image, ImageDraw

ROOT = Path(__file__).resolve().parent.parent
ORANGE = (226, 90, 28, 255)  # Spark's orange
WHITE = (255, 255, 255, 255)


def draw(size: int) -> Image.Image:
    scale = 8  # draw large, then downsample for smooth edges
    s = size * scale
    img = Image.new("RGBA", (s, s), (0, 0, 0, 0))
    d = ImageDraw.Draw(img)
    d.rounded_rectangle([0, 0, s - 1, s - 1], radius=int(s * 0.22), fill=ORANGE)
    c, r, w = s / 2, s * 0.36, s * 0.085  # four-pointed spark
    d.polygon([(c, c - r), (c + w, c - w), (c + r, c), (c + w, c + w),
               (c, c + r), (c - w, c + w), (c - r, c), (c - w, c - w)], fill=WHITE)
    sr, sw, sx, sy = s * 0.12, s * 0.035, s * 0.75, s * 0.25  # small companion spark
    d.polygon([(sx, sy - sr), (sx + sw, sy - sw), (sx + sr, sy), (sx + sw, sy + sw),
               (sx, sy + sr), (sx - sw, sy + sw), (sx - sr, sy), (sx - sw, sy - sw)], fill=WHITE)
    return img.resize((size, size), Image.LANCZOS)


def main() -> None:
    browser = ROOT / "extensions" / "browser" / "icons"
    browser.mkdir(parents=True, exist_ok=True)
    for size in (16, 32, 48, 128):
        draw(size).save(browser / f"icon-{size}.png")
    vscode = ROOT / "extensions" / "vscode" / "images"
    vscode.mkdir(parents=True, exist_ok=True)
    draw(128).save(vscode / "icon.png")
    print("icons written")


if __name__ == "__main__":
    main()
