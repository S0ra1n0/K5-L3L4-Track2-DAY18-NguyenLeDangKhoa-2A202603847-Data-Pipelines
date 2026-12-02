(function () {
  "use strict";
  document.documentElement.classList.add("js");
  const pages = Array.from(document.querySelectorAll(".page"));
  const links = Array.from(document.querySelectorAll(".toc a"));
  const heading = document.getElementById("chapter");
  const scope = "lab" + document.body.dataset.day + ":" + location.pathname;
  let current = 0;
  function read(key) { try { return localStorage.getItem(scope + key); } catch (_) { return null; } }
  function save(key, value) { try { localStorage.setItem(scope + key, value); } catch (_) {} }
  function closeMenu(returnFocus) { const wasOpen = document.querySelector(".rail").classList.contains("open"); document.querySelector(".rail").classList.remove("open"); document.getElementById("menu").setAttribute("aria-expanded", "false"); document.getElementById("dismiss-menu").hidden = true; if (wasOpen && returnFocus) document.getElementById("menu").focus(); }
  function show(index, focus, updateHash) {
    current = Math.max(0, Math.min(pages.length - 1, index));
    pages.forEach((page, i) => { page.hidden = i !== current; });
    links.forEach((link, i) => { if (i === current) link.setAttribute("aria-current", "page"); else link.removeAttribute("aria-current"); });
    heading.textContent = pages[current].dataset.title;
    document.getElementById("position").textContent = (current + 1) + " / " + pages.length;
    document.getElementById("prev").disabled = current === 0;
    document.getElementById("next").disabled = current === pages.length - 1;
    if (updateHash) { try { history.pushState(null, "", "#" + pages[current].id); } catch (_) { location.hash = pages[current].id; } }
    if (focus) { const title = pages[current].querySelector("h1, h2"); title.setAttribute("tabindex", "-1"); title.focus({ preventScroll: true }); window.scrollTo(0, 0); }
    closeMenu();
  }
  function fromHash(focus) {
    let id = location.hash.slice(1); try { id = decodeURIComponent(id); } catch (_) {}
    const target = document.getElementById(id);
    const page = target && (target.classList.contains("page") ? target : target.closest(".page"));
    show(page ? pages.indexOf(page) : 0, focus, false);
    if (target && target !== page) target.scrollIntoView();
  }
  document.addEventListener("click", function (event) {
    const link = event.target.closest('a[href^="#"]');
    if (!link) return;
    const id = link.getAttribute("href").slice(1);
    const target = document.getElementById(id);
    if (!target) return;
    const page = target.classList.contains("page") ? target : target.closest(".page");
    if (!page) return;
    event.preventDefault();
    show(pages.indexOf(page), true, true);
    if (target !== page) { try { history.replaceState(null, "", "#" + id); } catch (_) {} target.scrollIntoView(); }
  });
  window.addEventListener("popstate", () => fromHash(true));
  window.addEventListener("hashchange", () => fromHash(true));
  document.getElementById("prev").onclick = () => show(current - 1, true, true);
  document.getElementById("next").onclick = () => show(current + 1, true, true);
  document.getElementById("menu").onclick = function () { const open = document.querySelector(".rail").classList.toggle("open"); this.setAttribute("aria-expanded", String(open)); document.getElementById("dismiss-menu").hidden = !open; if (open) document.getElementById("search").focus(); };
  document.getElementById("dismiss-menu").onclick = () => closeMenu(true);
  window.addEventListener("resize", () => { if (innerWidth > 720) closeMenu(false); });
  document.addEventListener("keydown", event => {
    if (event.key === "Escape") closeMenu(true);
    if (event.key === "Tab" && document.querySelector(".rail").classList.contains("open")) {
      const items = Array.from(document.querySelectorAll('.rail a, .rail button, .rail input')).filter(item => item.offsetParent !== null);
      if (event.shiftKey && document.activeElement === items[0]) { items[items.length - 1].focus(); event.preventDefault(); }
      else if (!event.shiftKey && document.activeElement === items[items.length - 1]) { items[0].focus(); event.preventDefault(); }
    }
  });
  const search = document.getElementById("search");
  const normalize = text => text.normalize("NFD").replace(/[\u0300-\u036f]/g, "").replace(/đ/g, "d").replace(/Đ/g, "D").toLowerCase();
  const searchable = pages.map(page => normalize(page.textContent));
  search.oninput = function () { const value = normalize(this.value.trim()); let count = 0; links.forEach((link, i) => { link.hidden = value !== "" && !searchable[i].includes(value); if (!link.hidden) count += 1; }); document.getElementById("search-status").textContent = value ? count + " mục có nội dung phù hợp" : ""; };
  function setTheme(value) { document.documentElement.dataset.theme = value; document.getElementById("theme").textContent = value === "dark" ? "Chuyển sang sáng" : "Chuyển sang tối"; }
  const storedTheme = read(":theme");
  setTheme(storedTheme === "dark" || storedTheme === "light" ? storedTheme : (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light"));
  document.getElementById("theme").onclick = () => { const value = document.documentElement.dataset.theme === "dark" ? "light" : "dark"; setTheme(value); save(":theme", value); };
  document.querySelectorAll(".page:not(#demo) .check-label input").forEach((box, i) => { const value = read(":check:" + i); if (value !== null) box.checked = value === "true"; box.onchange = () => save(":check:" + i, String(box.checked)); });
  document.querySelectorAll(".copy").forEach(button => {
    button.onclick = async function () {
      const text = this.closest(".codebox").querySelector("code").textContent;
      const fallback = () => { const field = document.createElement("textarea"); field.value = text; field.className = "sr-only"; document.body.appendChild(field); field.select(); const copied = document.execCommand("copy"); field.remove(); this.focus(); if (!copied) throw new Error("Copy unavailable"); };
      try { if (navigator.clipboard && navigator.clipboard.writeText) { try { await navigator.clipboard.writeText(text); } catch (_) { fallback(); } } else fallback(); this.textContent = "Đã sao chép"; }
      catch (_) { this.textContent = "Chọn lệnh để copy"; }
      setTimeout(() => { this.textContent = "Sao chép"; }, 2000);
    };
  });
  document.getElementById("print").onclick = () => window.print();
  const data = JSON.parse(document.getElementById("demo-data").textContent);
  const number = value => value.toLocaleString("vi-VN");
  const ordered = data.events.map((event, index) => ({ event, index })).sort((a, b) => ((a.event.value && a.event.value.lsn) || 1e9) - ((b.event.value && b.event.value.lsn) || 1e9) || a.index - b.index).map(item => item.event);
  const crash = document.getElementById("crash-after"); crash.max = ordered.length;
  function totals(messages, mode) {
    const rows = new Map(), deleted = new Map(), appended = [];
    messages.forEach(message => {
      const value = message.value;
      if (!value) return;
      if (mode === "append") { if (["c", "u", "r"].includes(value.op)) appended.push(value.after); return; }
      const key = message.key;
      if (value.op === "d") { deleted.set(key, Math.max(deleted.get(key) || -1, value.lsn)); const previous = rows.get(key); if (previous && previous.lsn <= value.lsn) rows.delete(key); }
      else if (["c", "u", "r"].includes(value.op) && value.lsn > (deleted.get(key) || -1)) { const previous = rows.get(key); if (!previous || previous.lsn <= value.lsn) rows.set(key, { row: value.after, lsn: value.lsn }); }
    });
    const output = mode === "append" ? appended : Array.from(rows.values()).map(value => value.row);
    return { count: output.length, cod: output.reduce((sum, row) => sum + row.cod_amount_vnd, 0) };
  }
  function drawReplay() {
    const count = Number(crash.value), replayed = ordered.slice(0, count).concat(ordered);
    const baseline = totals(ordered, "append"), append = totals(replayed, "append"), merge = totals(replayed, "merge");
    document.getElementById("crash-value").textContent = count;
    document.getElementById("merge-count").textContent = number(merge.count);
    document.getElementById("merge-cod").textContent = number(merge.cod) + " đồng";
    document.getElementById("baseline-count").textContent = number(baseline.count);
    document.getElementById("baseline-cod").textContent = number(baseline.cod) + " đồng";
    document.getElementById("append-count").textContent = number(append.count);
    document.getElementById("append-cod").textContent = number(append.cod) + " đồng";
    document.getElementById("replay-note").textContent = "Replay " + count + " thông điệp làm append tăng " + (append.count - baseline.count) + " dòng so với append không crash. Delete và tombstone không tạo dòng append.";
  }
  crash.oninput = drawReplay; drawReplay();
  fromHash(false);
}());
