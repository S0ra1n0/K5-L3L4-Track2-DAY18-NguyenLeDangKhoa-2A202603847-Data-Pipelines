"""Build the Lab 18 offline guide from documents stored in this repository."""
from __future__ import annotations

from html import escape, unescape
import json
import os
from pathlib import Path
import re
import unicodedata

ROOT = Path(__file__).resolve().parents[2]
DAY = 18
PAGES = [
    ("start", "Bắt đầu", "README.md"),
    ("checkpoints", "Các checkpoint", "docs/CHECKPOINTS.md"),
    ("walkthrough", "Hướng dẫn từng bước", "docs/student_guide.md"),
    ("exercises", "Bài tập", "docs/exercises.md"),
    ("demo", "Mô phỏng minh họa", None),
    ("rubric", "Rubric và điểm", "docs/RUBRIC.md"),
    ("rules", "Quy định và FROZEN", "docs/RULES.md"),
    ("submit", "Đặt tên và nộp bài", "docs/SUBMISSION.md"),
    ("report", "Mẫu báo cáo", "report/individual/MSSV_HoTen.md"),
    ("references", "Giới hạn mô phỏng", "docs/references/README.md"),
]
MAPPED = {(ROOT / source).resolve(): key for key, title, source in PAGES if source}


def slug(text):
    text = unicodedata.normalize("NFKD", text.replace("đ", "d").replace("Đ", "D"))
    return re.sub(r"[^a-z0-9]+", "-", text.encode("ascii", "ignore").decode().lower()).strip("-")


def target(href, source):
    href = unescape(href)
    if href.startswith(("https://", "http://", "mailto:")):
        return escape(href, quote=True), True
    if href.startswith("#"):
        return href, False
    path = (source.parent / href.split("#")[0]).resolve()
    if path in MAPPED:
        return "#" + MAPPED[path], False
    if path.is_relative_to(ROOT):
        return escape(os.path.relpath(path, ROOT / "docs/guide").replace(os.sep, "/"), quote=True), False
    return "#start", False


def inline(text, source):
    saved = []
    def code(match):
        saved.append("<code>" + escape(match.group(1)) + "</code>")
        return f"\x00{len(saved) - 1}\x00"
    text = re.sub(r"`([^`]+)`", code, text)
    text = escape(text)
    def link(match):
        href, external = target(match.group(2), source)
        attributes = ' target="_blank" rel="noopener noreferrer"' if external else ""
        return f'<a href="{href}"{attributes}>{match.group(1)}</a>'
    text = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", link, text)
    text = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", text)
    text = re.sub(r"(?<!\*)\*([^*]+)\*(?!\*)", r"<em>\1</em>", text)
    text = re.sub(r"\x00(\d+)\x00", lambda m: saved[int(m.group(1))], text)
    return text


def markdown(text, source, key):
    lines, result, index, heading_count = text.splitlines(), [], 0, 0
    list_stack = []
    def close_lists():
        while list_stack:
            _, tag = list_stack.pop()
            result.append(f"</li></{tag}>")
    def special(line):
        return bool(re.match(r"\s*(?:#{1,6} |```|> |[-*] |\d+[.)] |\||---+$)", line))
    while index < len(lines):
        line = lines[index]
        stripped = line.strip()
        if not stripped:
            index += 1
            continue
        item = re.match(r"^(\s*)([-*]|\d+[.)])\s+(.*)$", line)
        if item:
            indent, marker, content = len(item.group(1)), item.group(2), item.group(3)
            tag = "ul" if marker in ("-", "*") else "ol"
            while list_stack and indent < list_stack[-1][0]:
                _, previous = list_stack.pop(); result.append(f"</li></{previous}>")
            if list_stack and indent == list_stack[-1][0] and list_stack[-1][1] != tag:
                _, previous = list_stack.pop(); result.append(f"</li></{previous}>")
            if not list_stack or indent > list_stack[-1][0]:
                start = f' start="{int(marker[:-1])}"' if tag == 'ol' else ''
                result.append(f"<{tag}{start}>"); list_stack.append((indent, tag))
            else:
                result.append("</li>")
            checkbox = re.match(r"\[([ xX])\]\s+(.*)", content)
            if checkbox:
                checked = " checked" if checkbox.group(1).lower() == "x" else ""
                content = f'<label class="check-label"><input type="checkbox"{checked}><span>{inline(checkbox.group(2), source)}</span></label>'
            else:
                content = inline(content, source)
            result.append("<li>" + content)
            index += 1
            continue
        close_lists()
        if stripped.startswith("```"):
            index += 1; code = []
            while index < len(lines) and not lines[index].strip().startswith("```"):
                code.append(lines[index]); index += 1
            code_text = escape("\n".join(code))
            result.append('<div class="codebox"><button class="copy" type="button" aria-live="polite">Sao chép</button><pre><code>' + code_text + '</code></pre></div>')
            index += 1
        elif re.match(r"^#{1,6} ", stripped):
            match = re.match(r"^(#{1,6}) (.+)", stripped)
            level, title = len(match.group(1)), match.group(2)
            heading_count += 1
            anchor = key + "-" + slug(title) + "-" + str(heading_count)
            result.append(f'<h{level} id="{anchor}">{inline(title, source)}</h{level}>')
            index += 1
        elif stripped.startswith("|"):
            rows = []
            while index < len(lines) and lines[index].strip().startswith("|"):
                cells = [cell.strip() for cell in lines[index].strip().strip("|").split("|")]
                if not all(re.fullmatch(r":?-+:?", cell) for cell in cells): rows.append(cells)
                index += 1
            result.append('<div class="table-wrap"><table>')
            for row_index, cells in enumerate(rows):
                tag = "th" if row_index == 0 else "td"
                if row_index == 0: result.append("<thead>")
                if row_index == 1: result.append("<tbody>")
                result.append("<tr>" + "".join(f'<{tag}' + (' scope="col"' if tag == 'th' else '') + '>' + inline(cell, source) + f'</{tag}>' for cell in cells) + "</tr>")
                if row_index == 0: result.append("</thead>")
            if len(rows)>1: result.append("</tbody>")
            result.append("</table></div>")
        elif stripped.startswith(">"):
            quote = []
            while index < len(lines) and lines[index].strip().startswith(">"):
                quote.append(lines[index].strip()[1:].strip()); index += 1
            result.append("<blockquote><p>" + inline(" ".join(quote), source) + "</p></blockquote>")
        elif re.fullmatch(r"---+", stripped):
            result.append("<hr>"); index += 1
        else:
            paragraph = [stripped]; index += 1
            while index < len(lines) and lines[index].strip() and not special(lines[index]):
                paragraph.append(lines[index].strip()); index += 1
            result.append("<p>" + inline(" ".join(paragraph), source) + "</p>")
    close_lists()
    return "\n".join(result)


def demo():
    note = '<p class="notice">Minh họa trong trình duyệt, không chạy bài Python và không tạo bằng chứng nộp bài. Kết quả kiểm chứng phải lấy từ code và pytest của bạn.</p>'
    return '''<h1>Crash rồi replay: dữ liệu thay đổi ra sao?</h1>
<p>Chọn thời điểm consumer dừng sau khi đã ghi sink nhưng chưa commit offset. Khi chạy lại, các thông điệp chưa commit được xử lý lại từ đầu. So sánh merge và append với cùng dữ liệu CDC được cấp.</p>
<div class="flow" aria-label="Luồng xử lý"><div><b>1. Đọc CDC</b><span>Nhận thông điệp chưa commit</span></div><div><b>2. Ghi sink</b><span>Merge hoặc append</span></div><div><b>3. Tiêm crash</b><span>Chưa commit offset</span></div><div><b>4. Replay</b><span>Đọc lại từ offset cũ</span></div></div>
<div class="controls"><label for="crash-after">Crash sau <output id="crash-value">4</output> thông điệp<input id="crash-after" type="range" min="1" max="14" value="4"></label></div>
<div class="metrics" aria-live="polite"><div class="metric"><small>Merge sau replay · số dòng</small><strong id="merge-count">5</strong><span id="merge-cod">2.650.000 đồng</span></div><div class="metric"><small>Append không crash · số dòng</small><strong id="baseline-count">12</strong><span id="baseline-cod">7.850.000 đồng</span></div><div class="metric"><small>Append sau replay · số dòng</small><strong id="append-count">16</strong><span id="append-cod">10.900.000 đồng</span></div></div>
<p id="replay-note">Replay 4 thông điệp làm append tăng 4 dòng.</p>
<h2>Cần đọc kết quả thế nào?</h2><p>Append không crash đã khác merge vì nó giữ lịch sử cập nhật và không xóa dòng cũ. Phần tăng thêm sau replay phải so với append không crash, không quy toàn bộ chênh lệch so với merge cho crash.</p>
<p>Trong bài Python, còn phải so SHA-256 và commit offset đúng thời điểm. Mô phỏng này chỉ minh họa số dòng và tổng COD; không thay thế kiểm tra đó.</p>''' + note


def main():
    nav, articles = [], []
    for index, (key, title, relative) in enumerate(PAGES, 1):
        nav.append(f'<a href="#{key}"><span class="number">{index:02}</span><span>{escape(title)}</span></a>')
        source = ROOT / relative if relative else None
        content = markdown(source.read_text(encoding="utf-8"), source, key) if source else demo()
        provenance = f'<div class="source">Nội dung từ <a href="../../{escape(relative, quote=True)}">{escape(relative)}</a></div>' if relative else ''
        articles.append(f'<article class="page" id="{key}" data-title="{escape(title, quote=True)}">{provenance}{content}<p class="page-end">Lab {DAY} · Hướng dẫn offline · Các ô checklist chỉ giúp tự theo dõi, không xác nhận điểm.</p></article>')
    data = {"day":DAY}
    if DAY == 18:
        data["events"] = [json.loads(line) for line in (ROOT/"lab/raw-data/logix_cod_events.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()]
    encoded = json.dumps(data, ensure_ascii=False).replace("<", "\\u003c")
    label = 'Data Pipelines'
    navigation = "\n".join(nav)
    sections = "\n".join(articles)
    html = f'''<!doctype html>
<html lang="vi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><meta name="color-scheme" content="light dark"><meta name="description" content="Hướng dẫn Lab {DAY} chạy hoàn toàn offline: checkpoint, bài tập, rubric, FROZEN và nộp bài."><title>Lab {DAY} — {label} · Hướng dẫn offline</title><link rel="stylesheet" href="styles.css"></head>
<body data-day="{DAY}"><a class="skip" href="#main">Bỏ qua mục lục</a><button id="dismiss-menu" class="scrim" type="button" aria-label="Đóng mục lục" tabindex="-1" hidden></button><div class="shell">
<aside class="rail" id="navigation"><div class="brand">K5 · TRACK 2 · DAY {DAY}</div><h2>{label}</h2><label for="search">Tìm trong hướng dẫn</label><input id="search" type="search" placeholder="Ví dụ: tên repo, FROZEN" autocomplete="off"><p id="search-status" aria-live="polite"></p><nav class="toc" aria-label="Mục lục bài lab">{navigation}</nav><div class="rail-footer"><button id="theme" type="button">Đổi giao diện</button><p>Không cần máy chủ hoặc Internet. Link tài liệu bên ngoài cần mạng khi mở.</p></div></aside>
<main id="main" tabindex="-1"><header class="toolbar"><div class="eyebrow">Hướng dẫn offline<br><span id="chapter">Bắt đầu</span></div><div class="toolbar-actions"><button id="menu" type="button" aria-controls="navigation" aria-expanded="false">Mục lục</button><button id="print" type="button">In tài liệu</button></div></header><noscript><p class="no-js">JavaScript đang tắt: toàn bộ nội dung vẫn đọc được bên dưới. Bật JavaScript để chuyển mục, tìm kiếm, sao chép lệnh và dùng mô phỏng.</p></noscript>{sections}<footer class="pager"><button id="prev" type="button">Mục trước</button><span id="position">1 / {len(PAGES)}</span><button id="next" type="button">Mục tiếp</button></footer></main></div>
<script id="demo-data" type="application/json">{encoded}</script><script src="app.js"></script></body></html>'''
    output = ROOT / "docs/guide/index.html"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(html + "\n", encoding="utf-8", newline="\n")
    print(f"Built {output}: {len(PAGES)} sections; all rendering assets are local")


if __name__ == "__main__":
    main()
