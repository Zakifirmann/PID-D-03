import json
import math
from pathlib import Path

from PIL import Image
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt


ROOT = Path(__file__).resolve().parents[1]
DATA = json.loads((ROOT / "slides_content.json").read_text(encoding="utf-8"))
SCALE = 13.333333 / 1600
BG = "F6F2E6"
PANEL = "E8ECDD"
PANEL2 = "315F45"
GREEN = "B9D47A"
MINT = "E8B95F"
WHITE = "FFF9EA"
MUTED = "586D5D"
LIGHT_MUTED = "D0D9BE"
BLUE = "B7D6AD"
GOLD = "DFA64D"
RED = "D98268"
BORDER = "A8B99A"
RULE = "CBD5C3"
DARK = "2D5A40"


def color(value):
    return RGBColor.from_string(value)


def px(value):
    return Inches(value * SCALE)


def add_rect(slide, x, y, width, height, fill=PANEL, rounded=True, outline=None):
    shape = slide.shapes.add_shape(
        MSO_SHAPE.ROUNDED_RECTANGLE if rounded else MSO_SHAPE.RECTANGLE,
        px(x), px(y), px(width), px(height),
    )
    effect_ref = shape._element.find(
        "{http://schemas.openxmlformats.org/presentationml/2006/main}style/"
        "{http://schemas.openxmlformats.org/drawingml/2006/main}effectRef"
    )
    if effect_ref is not None:
        effect_ref.set("idx", "0")
    shape.fill.solid()
    shape.fill.fore_color.rgb = color(fill)
    if outline:
        shape.line.color.rgb = color(outline)
        shape.line.width = Pt(1.2)
    else:
        shape.line.fill.background()
    return shape


def add_text(slide, x, y, width, height, value, size=18, fill=WHITE,
             bold=False, align=PP_ALIGN.LEFT, valign=MSO_ANCHOR.TOP,
             font_name="Segoe UI"):
    shape = slide.shapes.add_textbox(px(x), px(y), px(width), px(height))
    frame = shape.text_frame
    frame.clear()
    frame.word_wrap = True
    frame.margin_left = Pt(0)
    frame.margin_right = Pt(0)
    frame.margin_top = Pt(0)
    frame.margin_bottom = Pt(0)
    frame.vertical_anchor = valign
    paragraph = frame.paragraphs[0]
    paragraph.alignment = align
    paragraph.space_before = Pt(0)
    paragraph.space_after = Pt(0)
    run = paragraph.add_run()
    run.text = value
    run.font.name = font_name
    run.font.size = Pt(size * 0.6)
    run.font.bold = bold
    run.font.color.rgb = color(fill)
    shape.fill.background()
    shape.line.fill.background()
    return shape


def add_line(slide, x1, y1, x2, y2, fill=GREEN, width=2):
    shape = slide.shapes.add_connector(
        MSO_CONNECTOR.STRAIGHT, px(x1), px(y1), px(x2), px(y2)
    )
    shape.line.color.rgb = color(fill)
    shape.line.width = Pt(width * 0.6)
    return shape


def add_wavy_accent(slide, x, y, width, amplitude, cycles, fill):
    steps = 32
    points = [
        (
            x + width * index / steps,
            y + amplitude * math.sin(2 * math.pi * cycles * index / steps),
        )
        for index in range(steps + 1)
    ]
    for start, end in zip(points, points[1:]):
        add_line(slide, start[0], start[1], end[0], end[1], fill, 7)


def add_arrow(slide, x1, y, x2, fill=GREEN):
    add_line(slide, x1, y, x2 - 13, y, fill, 3)
    triangle = slide.shapes.add_shape(
        MSO_SHAPE.ISOSCELES_TRIANGLE, px(x2 - 19), px(y - 9), px(18), px(18)
    )
    triangle.rotation = 90
    triangle.fill.solid()
    triangle.fill.fore_color.rgb = color(fill)
    triangle.line.fill.background()


def add_circle(slide, x, y, diameter, fill):
    shape = slide.shapes.add_shape(
        MSO_SHAPE.OVAL, px(x), px(y), px(diameter), px(diameter)
    )
    shape.fill.solid()
    shape.fill.fore_color.rgb = color(fill)
    shape.line.fill.background()


def add_bullet(slide, x, y, width, value, size=20, text_color=WHITE):
    add_circle(slide, x, y + 7, 10, GREEN)
    add_text(slide, x + 25, y, width - 25, 53, value, size, text_color)


def add_picture_contained(slide, relative_path, x, y, width, height):
    path = ROOT / relative_path
    with Image.open(path) as image:
        image_width, image_height = image.size
    scale = min(width / image_width, height / image_height)
    target_width = image_width * scale
    target_height = image_height * scale
    slide.shapes.add_picture(
        str(path),
        px(x + (width - target_width) / 2),
        px(y + (height - target_height) / 2),
        width=px(target_width),
        height=px(target_height),
    )


def add_base(prs, section, title, number):
    slide = prs.slides.add_slide(prs.slide_layouts[6])
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = color(BG)
    add_rect(slide, 0, 0, 1600, 9, GOLD, rounded=False)
    add_text(slide, 70, 37, 600, 28, "PID  /  KELAS D  /  KELOMPOK 03", 17, DARK, True)
    add_text(slide, 920, 37, 610, 28, section.upper(), 16, DARK, True, PP_ALIGN.RIGHT)
    add_text(slide, 70, 91, 1460, 72, title, 38, DARK, True)
    add_line(slide, 70, 174, 1530, 174, RULE, 1)
    add_line(slide, 70, 850, 1530, 850, RULE, 1)
    add_text(slide, 70, 864, 600, 22, "SMART GREENHOUSE - END-TO-END DATA PLATFORM", 14, MUTED, True)
    add_text(slide, 1410, 862, 120, 24, f"{number:02d} / 12", 15, MUTED, True, PP_ALIGN.RIGHT)
    return slide


def add_stat_card(slide, x, value, label, description, width=455):
    add_rect(slide, x, 218, width, 180, PANEL)
    add_text(slide, x + 28, 245, width - 56, 48, f"{value} {label}", 28, DARK, True)
    add_text(slide, x + 28, 315, width - 56, 60, description, 19, MUTED)


def build_cover(prs):
    data = DATA
    slide = prs.slides.add_slide(prs.slide_layouts[6])
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = color("064B2B")
    add_rect(slide, 455, 70, 1090, 730, "E1FFD8", outline="B9DDAE")
    add_picture_contained(
        slide, "assets/reference/greenhouse-cover.png", 0, 35, 790, 830
    )
    add_wavy_accent(slide, 1395, 95, 145, 28, 1.5, "FFB83F")
    add_wavy_accent(slide, 20, 805, 165, 18, 2, "FFB83F")

    add_text(slide, 820, 112, 680, 30,
             "PROYEK AKHIR  /  PENGOLAHAN & INTEGRASI DATA", 18, DARK, True)
    add_text(slide, 820, 170, 700, 85, "SMART GREENHOUSE", 54, "4A8B62", True,
             font_name="Segoe Print")
    add_text(slide, 820, 260, 700, 90, "HIDROPONIK", 72, "4A8B62", True,
             font_name="Segoe Print")
    add_rect(slide, 820, 370, 290, 52, PANEL2)
    add_text(slide, 835, 379, 260, 34, data["topic"], 19, WHITE, True,
             PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE)
    add_text(slide, 1140, 380, 370, 32,
             f'{data["group"]}  |  {data["class"]}', 18, DARK, True)
    add_text(slide, 820, 455, 690, 78, data["description"], 22, MUTED)
    add_text(slide, 820, 548, 620, 30, "DISUSUN OLEH", 18, DARK, True)
    for index, member in enumerate(data["members"]):
        add_bullet(slide, 822, 590 + index * 47, 680, member, 17, DARK)


def build_scope(prs):
    d = DATA["slides"]["scope"]
    slide = add_base(prs, d["section"], d["title"], 2)
    for x, card, width in zip((70, 560, 1050), d["cards"], (455, 455, 480)):
        add_stat_card(slide, x, *card, width=width)
    add_rect(slide, 70, 430, 1460, 375, PANEL2)
    add_text(slide, 105, 463, 650, 32, "TUJUAN SISTEM", 18, MINT, True)
    for index, item in enumerate(d["goals"]):
        add_bullet(slide, 112, 510 + index * 67, 1000, item, 20)
    add_picture_contained(
        slide, "assets/reference/greenhouse-illustration.png", 1180, 465, 320, 315
    )


def build_architecture(prs):
    d = DATA["slides"]["architecture"]
    slide = add_base(prs, d["section"], d["title"], 3)
    for x, label in ((82, "Simulator\nPython"), (360, "MQTT\nMosquitto\nbridge to Kafka"),
                     (638, "Kafka\nKRaft"), (916, "Spark\nStreaming")):
        add_rect(slide, x, 240, 220, 90, PANEL2, outline=BORDER)
        add_text(slide, x + 8, 246, 204, 78, label, 18 if x == 360 else 20,
                 WHITE, True, PP_ALIGN.CENTER, MSO_ANCHOR.MIDDLE)
    for start, end in ((302, 360), (580, 638), (858, 916)):
        add_arrow(slide, start, 285, end)
    add_rect(slide, 638, 370, 220, 72, PANEL2)
    add_text(slide, 650, 378, 196, 25, "MongoDB - raw", 17, MINT, True, PP_ALIGN.CENTER)
    add_text(slide, 650, 405, 196, 22, "Kafka consumer", 14, LIGHT_MUTED,
             align=PP_ALIGN.CENTER)
    add_line(slide, 748, 330, 748, 360, BLUE, 3)
    add_rect(slide, 80, 515, 220, 72, PANEL2)
    add_text(slide, 90, 537, 200, 30, "MySQL - master", 18, MINT, True, PP_ALIGN.CENTER)
    add_rect(slide, 405, 515, 270, 72, PANEL2)
    add_text(slide, 415, 528, 250, 27, "Airflow + Pandas", 18, WHITE, True, PP_ALIGN.CENTER)
    add_text(slide, 415, 555, 250, 23, "ETL - data quality", 15, LIGHT_MUTED, align=PP_ALIGN.CENTER)
    add_rect(slide, 800, 515, 280, 72, PANEL2)
    add_text(slide, 810, 528, 260, 27, "PostgreSQL", 18, WHITE, True, PP_ALIGN.CENTER)
    add_text(slide, 810, 555, 260, 23, "star schema + serving", 15, LIGHT_MUTED, align=PP_ALIGN.CENTER)
    add_rect(slide, 1205, 515, 285, 72, PANEL2)
    add_text(slide, 1215, 528, 265, 27, "Grafana", 18, WHITE, True, PP_ALIGN.CENTER)
    add_text(slide, 1215, 555, 265, 23, "real-time + historis", 15, LIGHT_MUTED, align=PP_ALIGN.CENTER)
    add_line(slide, 748, 442, 575, 510, BLUE, 3)
    add_arrow(slide, 300, 550, 405, BLUE)
    add_arrow(slide, 675, 550, 800)
    add_arrow(slide, 1080, 550, 1205)
    add_line(slide, 1025, 330, 1025, 475, GREEN, 3)
    add_line(slide, 1025, 475, 940, 475, GREEN, 3)
    add_line(slide, 940, 475, 940, 508, GREEN, 3)
    add_rect(slide, 80, 660, 1410, 130, PANEL2)
    add_text(slide, 112, 683, 200, 25, "ALIRAN LIVE", 17, GREEN, True)
    add_text(slide, 112, 716, 1320, 31, d["live"], 20)
    add_text(slide, 112, 756, 140, 24, "ALIRAN BATCH", 15, BLUE, True)
    add_text(slide, 260, 754, 1200, 26, d["batch"], 17, LIGHT_MUTED)


def build_quality(prs):
    d = DATA["slides"]["quality"]
    slide = add_base(prs, d["section"], d["title"], 4)
    positions = ((70, 405), (505, 405), (940, 590))
    for x, (value, description), width in zip((70, 505, 940), d["cards"], (405, 405, 590)):
        add_rect(slide, x, 218, width, 142, PANEL)
        add_text(slide, x + 30, 245, width - 55, 42, value, 29, DARK, True)
        add_text(slide, x + 30, 295, width - 55, 50, description, 18, MUTED)
    add_rect(slide, 70, 398, 1460, 397, PANEL2)
    add_text(slide, 105, 425, 500, 30, "REKONSILIASI BACKFILL", 18, MINT, True)
    headers = (("Jenis data kotor", 105, 420), ("Disisipkan", 535, 250),
               ("Terdeteksi", 820, 250), ("Penanganan", 1085, 370))
    for label, x, width in headers:
        add_text(slide, x, 476, width, 30, label, 17, LIGHT_MUTED, True)
    for index, row in enumerate(d["rows"]):
        y = 516 + index * 58
        if index % 2 == 0:
            add_rect(slide, 95, y - 7, 1410, 52, "3B6C50")
        for value, (_, x, width) in zip(row, headers):
            add_text(slide, x, y, width, 35, value, 18, WHITE if x == 105 else MINT, x == 105)
    add_text(slide, 105, 765, 1300, 26, d["note"], 17, LIGHT_MUTED)


def build_signature(prs):
    d = DATA["slides"]["signature"]
    slide = add_base(prs, d["section"], d["title"], 5)
    add_rect(slide, 70, 220, 690, 200, PANEL)
    add_text(slide, 105, 248, 610, 28, "JENDELA EVALUASI", 18, DARK, True)
    add_text(slide, 105, 296, 610, 55, d["window"], 35, DARK, True)
    add_text(slide, 105, 350, 610, 35, d["min_samples"], 21, MUTED)
    add_rect(slide, 800, 220, 730, 200, PANEL)
    add_text(slide, 835, 248, 650, 28, "PENCEGAHAN PENGULANGAN", 18, DARK, True)
    add_text(slide, 835, 296, 650, 55, d["cooldown"], 35, DARK, True)
    add_text(slide, 835, 350, 650, 38, d["cooldown_scope"], 19, MUTED)
    for index, (label, action) in enumerate(d["rules"]):
        x, y = 70 + (index % 2) * 750, 470 + (index // 2) * 137
        fill = (BLUE, GOLD, GREEN, RED)[index]
        add_rect(slide, x, y, 700, 106, PANEL2)
        add_circle(slide, x + 22, y + 32, 26, fill)
        add_text(slide, x + 70, y + 19, 580, 30, label, 21, WHITE, True)
        add_text(slide, x + 70, y + 55, 580, 30, action, 21, fill, True)
    add_text(slide, 90, 777, 1410, 30, d["note"], 18, MUTED)


def build_batch(prs):
    d = DATA["slides"]["batch"]
    slide = add_base(prs, d["section"], d["title"], 6)
    for index, (title, description) in enumerate(d["steps"]):
        x = (78, 455, 832, 1209)[index]
        add_rect(slide, x, 225, 300, 165, PANEL2, outline=BORDER)
        add_text(slide, x + 24, 245, 80, 25, f"{index + 1:02d}", 18, GREEN, True)
        add_text(slide, x + 24, 282, 260, 38, title, 26, WHITE, True)
        add_text(slide, x + 24, 330, 260, 55, description, 17, LIGHT_MUTED)
        if index < 3:
            add_arrow(slide, x + 310, 307, (455, 832, 1209)[index])
    add_rect(slide, 70, 445, 690, 343, PANEL)
    add_text(slide, 105, 474, 500, 28, "STAR SCHEMA", 18, DARK, True)
    add_text(slide, 105, 518, 550, 45, "4 dimensi", 27, DARK, True)
    add_text(slide, 105, 560, 610, 32, d["dimensions"], 19, MUTED)
    add_text(slide, 105, 612, 550, 45, "3 fakta", 27, DARK, True)
    add_text(slide, 105, 654, 610, 32, d["facts"], 18, MUTED)
    add_text(slide, 105, 715, 600, 30, "Pemuatan idempoten ke warehouse PostgreSQL", 17, DARK, True)
    add_rect(slide, 800, 445, 730, 343, PANEL)
    add_text(slide, 835, 474, 600, 28, "HASIL PEMBERSIHAN", 18, DARK, True)
    for index, item in enumerate(d["cleaning"]):
        add_bullet(slide, 840, 526 + index * 54, 645, item, 18, DARK)


def build_dashboard(prs, key, number):
    d = DATA["slides"][key]
    slide = add_base(prs, d["section"], d["title"], number)
    add_rect(slide, 70, 215, 1095, 600, PANEL, rounded=False, outline=BORDER)
    add_picture_contained(slide, d["image"], 82, 227, 1071, 576)
    add_rect(slide, 1185, 215, 345, 600, PANEL, outline=BORDER)
    heading = (
        "PEMANTAUAN LIVE"
        if key == "realtime"
        else d["findings_period"]
    )
    add_text(slide, 1215, 250, 290, 32, heading, 19, DARK, True)
    if key == "historical":
        for index, finding in enumerate(d["findings"]):
            y = 300 + index * 205
            add_rect(slide, 1203, y, 309, 185, PANEL2, outline=BORDER)
            add_text(slide, 1220, y + 15, 275, 22,
                     f'TEMUAN #{finding["criterion"]}', 15, GREEN, True)
            add_text(slide, 1220, y + 42, 275, 43,
                     finding["value"], 30, WHITE, True)
            add_text(slide, 1220, y + 89, 275, 26,
                     finding["label"], 17, MINT, True)
            add_text(slide, 1220, y + 121, 275, 52,
                     finding["description"], 15, LIGHT_MUTED)
    else:
        for index, item in enumerate(d["items"]):
            add_bullet(slide, 1215, 305 + index * 95, 285, item, 17, DARK)
    footer = d["dashboard_period"] if key == "historical" else d["footer"]
    add_text(slide, 1215, 755, 280, 30, footer, 14 if key == "historical" else 17,
             DARK, True)


def build_validation(prs):
    d = DATA["slides"]["validation"]
    slide = add_base(prs, d["section"], d["title"], 9)
    for index, item in enumerate(d["demo_images"]):
        x = 70 + index * 750
        add_rect(slide, x, 225, 710, 500, PANEL, rounded=False, outline=BORDER)
        add_picture_contained(slide, item["path"], x + 12, 237, 686, 386)
        add_text(slide, x + 24, 642, 660, 60, item["label"], 21, DARK, True)
    add_rect(slide, 70, 755, 1460, 60, PANEL)
    add_text(slide, 105, 771, 1360, 30, d["note"], 17, MUTED)


def build_test_evidence(prs):
    d = DATA["slides"]["test_evidence"]
    slide = add_base(prs, d["section"], d["title"], 10)
    add_rect(slide, 70, 225, 850, 480, PANEL, rounded=False, outline=BORDER)
    add_picture_contained(slide, d["image"], 80, 235, 830, 460)
    add_rect(slide, 960, 225, 570, 480, PANEL)
    add_text(slide, 995, 258, 500, 35, "YANG DIVERIFIKASI", 18, DARK, True)
    for index, item in enumerate(d["items"]):
        add_bullet(slide, 995, 325 + index * 105, 490, item, 19, DARK)


def build_closing(prs):
    d = DATA["slides"]["closing"]
    slide = add_base(prs, d["section"], d["title"], 11)
    for index, (heading, description) in enumerate(d["takeaways"]):
        x, y, width, height = 70, 220 + index * 195, 945, 170
        add_rect(slide, x, y, width, height, PANEL, outline=BORDER)
        add_text(slide, x + 30, y + 26, width - 60, 35, heading, 19, DARK, True)
        add_text(slide, x + 30, y + 76, width - 60, height - 90, description, 23, DARK, True)
    add_picture_contained(
        slide, "assets/reference/farmer-harvest.png", 1080, 215, 450, 575
    )


def build_thanks(prs):
    slide = prs.slides.add_slide(prs.slide_layouts[6])
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = color("064B2B")
    add_rect(slide, 455, 55, 1090, 665, "E1FFD8", outline="B9DDAE")
    add_picture_contained(
        slide, "assets/reference/greenhouse-cover.png", 0, 40, 805, 820
    )
    add_wavy_accent(slide, 1395, 95, 145, 28, 1.5, "FFB83F")
    add_wavy_accent(slide, 20, 805, 165, 18, 2, "FFB83F")

    add_text(slide, 825, 130, 680, 125, "TERIMA KASIH", 80, "4A8B62", True,
             font_name="Segoe Print")
    add_text(slide, 825, 325, 680, 85, "PERTANYAAN &", 52, "4A8B62", True,
             font_name="Segoe Print")
    add_text(slide, 825, 420, 680, 100, "DISKUSI", 64, "4A8B62", True,
             font_name="Segoe Print")


def main():
    prs = Presentation()
    prs.slide_width = Inches(13.333333)
    prs.slide_height = Inches(7.5)
    build_cover(prs)
    build_scope(prs)
    build_architecture(prs)
    build_quality(prs)
    build_signature(prs)
    build_batch(prs)
    build_dashboard(prs, "realtime", 7)
    build_dashboard(prs, "historical", 8)
    build_validation(prs)
    build_test_evidence(prs)
    build_closing(prs)
    build_thanks(prs)
    prs.core_properties.title = f'{DATA["title"]} {DATA["subtitle"]} - {DATA["group"]}'
    prs.core_properties.subject = "Proyek Akhir Pengolahan dan Integrasi Data - Topik 3 Varian A"
    prs.core_properties.author = DATA["group"]
    prs.save(ROOT / "slides.pptx")
    print(f"Generated slides.pptx with {len(prs.slides)} editable slides")


if __name__ == "__main__":
    main()
