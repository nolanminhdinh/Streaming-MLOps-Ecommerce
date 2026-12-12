// Biểu đồ SVG tự vẽ: cột chồng, đường, thanh ngang. Mỗi biểu đồ có tooltip, dùng được bàn phím và có bảng số.
import { h, fill, table } from './core.js';

const COLORS = { shopee: 'var(--shopee)', tiktok: 'var(--tiktok)' };
const LINES = ['var(--single)', 'var(--second)', '#00b894', '#f2a600', '#ee7fac', '#008a17', '#6a4ce2', '#ec4647'];
export const colorOf = (key, i = 0) => COLORS[key] ?? LINES[i % LINES.length];

const tip = document.getElementById('tip');
export function showTip(x, y, title, rows) {
  fill(tip, h('div', { class: 't' }, title), rows.map((r) => h('div', { class: 'r' }, r.color && h('i', { style: { background: r.color } }), h('b', {}, r.value), r.name)));
  tip.hidden = false;
  const box = tip.getBoundingClientRect();
  tip.style.left = Math.max(8, Math.min(innerWidth - box.width - 8, x + 14)) + 'px';
  tip.style.top = Math.max(8, y - box.height - 12) + 'px';
}
export const hideTip = () => { tip.hidden = true; };

function ticks(max, count = 4) {
  if (!(max > 0)) return [0, 1];
  const raw = max / count, power = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * power).find((s) => s >= raw);
  const list = [];
  for (let v = 0; v < max + step * 0.999; v += step) list.push(Number(v.toPrecision(12)));
  return list;
}

// Khung chung: vẽ lại khi đổi bề rộng, kèm nút chuyển sang bảng số.
function frame(height, draw, { legend, columns, rows, label }) {
  const box = h('div', { class: 'chart', role: 'img', 'aria-label': label });
  let width = 0;
  const observer = new ResizeObserver(([entry]) => {
    const next = Math.round(entry.contentRect.width);
    if (next > 40 && next !== width) { width = next; requestAnimationFrame(() => fill(box, draw(width, height))); }
  });
  observer.observe(box);
  const numbers = h('div', { hidden: true });
  const button = h('button', { class: 'link', type: 'button', onclick: () => {
    numbers.hidden = !numbers.hidden; box.hidden = !numbers.hidden;
    button.textContent = numbers.hidden ? 'Xem bảng số' : 'Xem biểu đồ';
    if (!numbers.hidden && !numbers.childNodes.length) numbers.append(h('div', { style: { maxHeight: height + 'px', overflow: 'auto' } }, table(columns, rows)));
  } }, 'Xem bảng số');
  return h('figure', { class: 'stack' }, box, numbers, h('div', { class: 'row between' }, legend ?? h('span'), button));
}

export const legend = (items, line) => h('div', { class: 'legend' }, items.map((i) => h('span', {}, h('i', { class: line ? 'line' : '', style: { background: i.color } }), i.name)));

function axes(width, height, pad, marks, y, format) {
  return marks.map((v) => h('g', {},
    h('line', { class: v === 0 ? 'axis-line' : 'grid-line', x1: pad.l, x2: width - pad.r, y1: y(v), y2: y(v) }),
    h('text', { x: pad.l - 8, y: y(v) + 4, 'text-anchor': 'end' }, format(v))));
}

/** Cột (chồng): data = [{ key, label, values: { seriesKey: number } }] */
export function columns(data, series, { height = 250, format, axis = format, label, every, extra, only = () => true }) {
  const total = (d) => series.reduce((sum, s) => sum + (d.values[s.key] ?? 0), 0);
  const draw = (width) => {
    const marks = ticks(Math.max(...data.map(total), 0)), top = marks.at(-1);
    const pad = { l: 12 + Math.max(...marks.map((m) => axis(m).length)) * 6.6, r: 4, t: 10, b: 26 };
    const band = (width - pad.l - pad.r) / data.length, bar = Math.min(24, Math.max(2, band * 0.68));
    const y = (v) => pad.t + (height - pad.t - pad.b) * (1 - v / top);
    const step = every ?? Math.max(1, Math.ceil(52 / band));
    const svg = h('svg', { height, viewBox: `0 0 ${width} ${height}` }, axes(width, height, pad, marks, y, axis));
    const plot = h('g', {});
    data.forEach((d, i) => {
      const x = pad.l + band * i + (band - bar) / 2;
      let base = 0;
      const parts = series.filter((s) => d.values[s.key] > 0);
      const group = h('g', { class: 'mark' }, parts.map((s, k) => {
        const from = y(base), to = y(base += d.values[s.key]);
        const last = k === parts.length - 1, gap = last || from - to < 4 ? 0 : 2, r = last ? Math.min(4, bar / 2, from - to) : 0;
        return h('path', { fill: s.color, d: `M${x},${from} V${to + gap + r} q0,${-r} ${r},${-r} H${x + bar - r} q${r},0 ${r},${r} V${from} Z` });
      }));
      const show = (event) => {
        plot.classList.add('dim'); group.style.opacity = 1;
        const box = hit.getBoundingClientRect();
        showTip(event.clientX || box.x + box.width / 2, event.clientY || box.y + 40, d.title ?? d.label,
          [...series.filter((s) => only(d, s)).map((s) => ({ color: s.color, value: format(d.values[s.key] ?? 0), name: s.name })),
            ...(series.filter((s) => only(d, s)).length > 1 ? [{ value: format(total(d)), name: 'Tổng' }] : []), ...(extra?.(d) ?? [])]);
      };
      const leave = () => { plot.classList.remove('dim'); group.style.opacity = ''; hideTip(); };
      const hit = h('rect', { class: 'hit', x: pad.l + band * i, y: pad.t, width: band, height: height - pad.t - pad.b, tabindex: data.length <= 40 ? 0 : null, onpointermove: show, onfocus: show, onpointerleave: leave, onblur: leave });
      plot.append(group);
      svg.append(hit);
      if (i % step === 0) svg.append(h('text', { x: pad.l + band * (i + 0.5), y: height - 7, 'text-anchor': 'middle' }, d.label));
    });
    svg.insertBefore(plot, svg.querySelector('.hit'));
    return svg;
  };
  return frame(height, draw, {
    label, legend: series.length > 1 ? legend(series) : null, rows: data,
    columns: [{ label: '', cell: (d) => d.title ?? d.label }, ...series.map((s) => ({ label: s.name, num: true, cell: (d) => (only(d, s) ? format(d.values[s.key] ?? 0) : '–') }))],
  });
}

/** Đường theo thời gian: series = [{ name, color, points: [[x, y]] }] */
export function lines(series, { height = 200, format, axis = format, xLabel, label, ref, start, end, area, gap = Infinity }) {
  const shown = series.map((s, i) => ({ ...s, color: s.color ?? colorOf(s.key, i) })).filter((s) => s.points.length);
  if (!shown.length) return h('p', { class: 'muted', style: { padding: '24px 0' } }, 'Chưa có số đo trong khoảng này.');
  const from = start ?? Math.min(...shown.map((s) => s.points[0][0])), to = end ?? Math.max(...shown.map((s) => s.points.at(-1)[0]));
  const stops = [...new Set(shown.flatMap((s) => s.points.map((p) => p[0])))].sort((a, b) => a - b);
  const draw = (width) => {
    const marks = ticks(Math.max(...shown.flatMap((s) => s.points.map((p) => p[1])), ref?.value ?? 0, 0)), top = marks.at(-1);
    const pad = { l: 12 + Math.max(...marks.map((m) => axis(m).length)) * 6.6, r: 8, t: ref ? 18 : 10, b: 26 };
    const x = (v) => pad.l + (width - pad.l - pad.r) * ((v - from) / (to - from || 1));
    const y = (v) => pad.t + (height - pad.t - pad.b) * (1 - v / top);
    const svg = h('svg', { height, viewBox: `0 0 ${width} ${height}` }, axes(width, height, pad, marks, y, axis));
    const count = Math.max(2, Math.floor((width - pad.l) / 110));
    for (let i = 0; i <= (to > from ? count : 0); i++) {
      const at = from + ((to - from) * i) / count;
      svg.append(h('text', { x: x(at), y: height - 7, 'text-anchor': i === 0 ? 'start' : i === count ? 'end' : 'middle' }, xLabel(at)));
    }
    if (ref) svg.append(h('line', { class: 'ref', x1: pad.l, x2: width - pad.r, y1: y(ref.value), y2: y(ref.value) }), h('text', { x: width - pad.r, y: y(ref.value) - 5, 'text-anchor': 'end' }, ref.label));
    for (const s of shown) {
      const runs = [];
      s.points.forEach((p, i) => { if (i === 0 || p[0] - s.points[i - 1][0] > gap) runs.push([]); runs.at(-1).push(p); });
      for (const run of runs) {
        const path = run.map((p, i) => `${i ? 'L' : 'M'}${x(p[0]).toFixed(1)},${y(p[1]).toFixed(1)}`).join('');
        if (area && shown.length === 1) svg.append(h('path', { d: `${path}L${x(run.at(-1)[0])},${y(0)}L${x(run[0][0])},${y(0)}Z`, fill: s.color, opacity: 0.1 }));
        svg.append(run.length > 1 ? h('path', { d: path, fill: 'none', stroke: s.color, 'stroke-width': 2, 'stroke-linejoin': 'round', 'stroke-linecap': 'round', 'stroke-dasharray': s.dash })
          : h('circle', { cx: x(run[0][0]), cy: y(run[0][1]), r: 3, fill: s.color }));
      }
    }
    const hair = h('line', { class: 'hair', y1: pad.t, y2: height - pad.b, visibility: 'hidden' });
    const dots = shown.map((s) => h('circle', { r: 4.5, fill: s.color, stroke: '#fff', 'stroke-width': 2, visibility: 'hidden' }));
    let index = stops.length - 1;
    const show = (clientY) => {
      const at = stops[index], box = svg.getBoundingClientRect();
      hair.setAttribute('x1', x(at)); hair.setAttribute('x2', x(at)); hair.setAttribute('visibility', 'visible');
      const rows = shown.map((s, i) => {
        const p = s.points.find((q) => q[0] === at);
        dots[i].setAttribute('visibility', p ? 'visible' : 'hidden');
        if (p) { dots[i].setAttribute('cx', x(at)); dots[i].setAttribute('cy', y(p[1])); }
        return p && { color: s.color, value: format(p[1]), name: s.name };
      }).filter(Boolean);
      if (ref) rows.push({ value: format(ref.value), name: ref.name ?? ref.label });
      showTip(box.x + x(at) * (box.width / width), clientY ?? box.y + 50, xLabel(at, true), rows);
    };
    const leave = () => { hideTip(); [hair, ...dots].forEach((n) => n.setAttribute('visibility', 'hidden')); };
    svg.append(hair, ...dots, h('rect', { class: 'hit', x: pad.l, y: 0, width: Math.max(0, width - pad.l), height: height - pad.b, tabindex: 0,
      onpointermove: (e) => {
        const box = svg.getBoundingClientRect(), at = from + (((e.clientX - box.x) * (width / box.width) - pad.l) / (width - pad.l - pad.r)) * (to - from);
        index = stops.reduce((best, v, i) => (Math.abs(v - at) < Math.abs(stops[best] - at) ? i : best), 0);
        show(e.clientY);
      },
      onfocus: () => show(), onblur: leave, onpointerleave: leave,
      onkeydown: (e) => { if (e.key === 'ArrowLeft' || e.key === 'ArrowRight') { e.preventDefault(); index = Math.min(stops.length - 1, Math.max(0, index + (e.key === 'ArrowLeft' ? -1 : 1))); show(); } } }));
    return svg;
  };
  return frame(height, draw, {
    label, legend: shown.length > 1 ? legend(shown, true) : null, rows: [...stops].reverse().slice(0, 300),
    columns: [{ label: '', cell: (at) => xLabel(at, true) }, ...shown.map((s) => ({ label: s.name, num: true, cell: (at) => { const p = s.points.find((q) => q[0] === at); return p ? format(p[1]) : '–'; } }))],
  });
}

export function bars(rows, { value, name, format, title, link }) {
  const max = Math.max(...rows.map(value), 0);
  return h('div', { class: 'bars' }, rows.map((r) => h(link ? 'a' : 'div', { title: title?.(r), href: link?.(r) }, h('span', { class: 'name' }, name(r)), h('span', { class: 'num' }, format(value(r))), h('span', { class: 'track' }, h('i', { style: { width: max ? `${(100 * value(r)) / max}%` : 0 } })))));
}

/** Một tổng chia thành các phần, có chú giải kèm số. parts = [{ name, value, color, ink }] */
export function split(parts, format) {
  const total = parts.reduce((s, p) => s + p.value, 0), used = parts.filter((p) => p.value > 0);
  return h('div', {},
    h('div', { class: 'split', role: 'img', 'aria-label': used.map((p) => `${p.name} ${format(p.value)}`).join(', ') },
      used.map((p) => { const share = (100 * p.value) / total; return h('span', { style: { flex: `${p.value} 1 0`, background: p.color, color: p.ink ?? '#fff', paddingLeft: share < 9 ? 0 : null }, title: `${p.name}: ${format(p.value)}` }, share >= 9 ? `${Math.round(share)}%` : ''); })),
    h('div', { class: 'legend' }, used.map((p) => h('span', {}, h('i', { style: { background: p.color } }), `${p.name}: ${format(p.value)}`))));
}
