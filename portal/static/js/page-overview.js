// Trang Tổng quan (#/tong-quan): doanh thu, đơn, tỷ lệ hủy theo kỳ và sàn, so với kỳ trước; doanh thu đổi vì đâu
// (phân rã theo số đơn, tỷ lệ giữ đơn, giá trị đơn) và các việc cần chú ý. API: /api/overview.
import { api, card, day, empty, fill, h, money, num, pct, productHref, segmented, skeleton, stamp, ticker } from './core.js';
import { bars, bridge, columns, diverging, heatmap, split } from './charts.js';
import { SERIES, change, readScope, scopeBar, scopeQuery, timeline, view } from './period.js';

// Các bước của vòng đời đơn là thứ tự, nên dùng một màu đậm dần; hủy và hoàn trả tách bằng xám.
const STAGE = { 'Chờ thanh toán': '#84b9f3', 'Đang xử lý': '#519ced', 'Đang giao': '#257de0', 'Đã giao': '#1b64be', 'Hoàn tất': '#0e3d7e', 'Hủy': '#8a91a5', 'Hoàn trả': '#b9bfce' };
const STOCK = [
  { key: 'CRITICAL', name: 'Dưới tồn an toàn', color: 'var(--bad-mark)' }, { key: 'REORDER', name: 'Dưới điểm đặt hàng', color: 'var(--warn-mark)', ink: '#191919' },
  { key: 'OK', name: 'Ổn định', color: '#0a7d1c' }, { key: 'NO_DEMAND_DATA', name: 'Thiếu dữ liệu nhu cầu', color: '#8a91a5' }];

const short = (v) => (v >= 1e9 ? `${(v / 1e9).toLocaleString('vi-VN')} tỷ` : v >= 1e6 ? `${(v / 1e6).toLocaleString('vi-VN')} tr` : num(v));
const kept = (t) => t.orders - t.cancelled;
// Chỉ số cộng được thì chồng theo sàn; tỷ lệ và trung bình không cộng được nên vẽ một cột chung.
const METRICS = [
  { key: 'revenue', name: 'Doanh thu', of: (t) => t.revenue, format: money, axis: short, sums: true, note: 'Số tiền người mua trả, không tính đơn hủy' },
  { key: 'orders', name: 'Số đơn', of: (t) => t.orders, format: num, sums: true, note: 'Gồm cả đơn hủy' },
  { key: 'units', name: 'Sản phẩm bán ra', of: (t) => Number(t.units), format: num, sums: true, note: 'Không tính đơn hủy' },
  { key: 'value', name: 'Giá trị mỗi đơn', of: (t) => (kept(t) ? t.revenue / kept(t) : null), format: money, axis: short, note: 'Doanh thu chia cho số đơn không hủy' },
  { key: 'cancel', name: 'Tỷ lệ hủy', of: (t) => (t.orders ? (100 * t.cancelled) / t.orders : null), format: pct, axis: (v) => num(v) + '%', invert: true, note: 'Đơn hủy chia cho tổng số đơn' }];
const chosen = { metric: 'revenue', goods: 'products', places: 'places' };
const LEVEL = { bad: ['!', 'Cần xử lý ngay'], warn: ['!', 'Cần chú ý'], info: ['i', 'Thông tin'] };

const shift = (r) => (r.before > 0 ? change(r.revenue, r.before, { short: true }) : 'mới');

export default async function render(root, signal, sub, detail, query) {
  readScope(query);
  const body = h('div', {}, skeleton()), note = h('p', {});
  let turn = 0, seen = null;
  const load = async (quiet) => {
    const mine = ++turn;
    if (!quiet) body.classList.add('loading');
    try {
      const data = await api('/api/overview?' + scopeQuery());
      if (signal.aborted || mine !== turn) return;
      const mark = JSON.stringify([data.current, data.attention, view]);
      if (!quiet || mark !== seen) draw(data);
      seen = mark;
    } finally { if (mine === turn) body.classList.remove('loading'); }
  };
  fill(root, h('div', { class: 'head' }, h('div', {}, h('h1', {}, 'Tình hình bán hàng'), note), scopeBar(() => load())), body);

  function draw(data) {
    if (data.empty) {
      note.textContent = '';
      return fill(body, empty('Kho chưa có đơn hàng', 'Nạp một tệp đơn hàng hoặc phát đơn mô phỏng để bắt đầu.', h('a', { class: 'btn main', href: '#/nap-du-lieu' }, 'Nạp dữ liệu')));
    }
    const { period, freshness: f } = data;
    note.textContent = `Từ ${day(period.start, true)} đến ${day(period.end, true)}, ngày có đơn gần nhất. ${data.previous.orders ? `So với ${day(period.prev_start)} đến ${day(period.prev_end)}.` : 'Chưa có kỳ trước để so sánh.'}`;
    fill(body, figures(data),
      // Không có kỳ trước thì hai mục so sánh này không có gì để nói.
      data.previous.orders > 0 && h('div', { class: 'grid g2' }, why(data), moved(data)),
      h('div', { class: 'grid g2' },
        ranking(data, 'goods', [['products', 'Sản phẩm'], ['categories', 'Ngành hàng']], 'Bán được gì'),
        ranking(data, 'places', [['places', 'Tỉnh, thành'], ['regions', 'Miền']], 'Bán cho ai')),
      h('div', { class: 'grid g2' }, card('Khách đặt hàng lúc nào', 'Tổng số đơn trong kỳ, giờ Việt Nam', heatmap(data.heat, num, 'đơn')), progress(data)),
      h('p', { class: 'muted small' }, `Kho có ${num(f.order_lines)} dòng hàng. Đơn mới nhất vào kho ${stamp(f.last_order_loaded_at)}. Data mart làm mới ${stamp(f.mart_refreshed_at)}. Ngày gần nhất đã xác nhận đủ dữ liệu: ${day(f.last_confirmed_day, true)}. Cùng nguồn số liệu với báo cáo Power BI.`));
  }

  // Dải chỉ số vừa là số tổng, vừa là nút chọn biểu đồ bên dưới.
  function figures(data) {
    const { current: c, previous: p } = data, steps = timeline(data), weekly = data.period.days > 100;
    const picks = h('div', { class: 'strip picks', role: 'group', 'aria-label': 'Chọn chỉ số để xem theo thời gian' }), chart = h('div', { class: 'fill' });
    const show = () => {
      const m = METRICS.find((x) => x.key === chosen.metric);
      fill(picks, METRICS.map((x) => h('button', { type: 'button', class: 'stat', 'aria-pressed': String(x === m), onclick: () => { chosen.metric = x.key; show(); [...picks.children][METRICS.indexOf(x)].focus(); } },
        h('span', { class: 'label' }, x.name), h('span', { class: 'value' }, x.format(x.of(c))),
        h('span', { class: 'delta' }, p.orders ? change(x.of(c) ?? 0, x.of(p) ?? 0, { invert: x.invert, points: x.key === 'cancel' }) : 'Kỳ trước không có số liệu'))));
      const one = [{ key: 'all', name: m.name, color: 'var(--single)' }], series = m.sums ? SERIES.filter((s) => !view.platform || s.key === view.platform) : one;
      const points = steps.map((d) => ({ ...d, values: m.sums ? { shopee: m.of(d.parts.shopee), tiktok: m.of(d.parts.tiktok) } : { all: m.of(d.total) ?? 0 } }));
      fill(chart, card(`${m.name} theo ${weekly ? 'tuần' : 'ngày'}`, m.note, columns(points, series, { height: 392, format: m.format, axis: m.axis ?? m.format, label: `${m.name} theo thời gian`,
        ghost: p.orders ? (d) => (d.before.orders ? m.of(d.before) : null) : undefined, ghostName: (d) => d.beforeName,
        extra: (d) => [m.key !== 'orders' && { value: num(d.total.orders), name: 'đơn' }, d.confirmed !== null && { value: d.confirmed ? 'Đã xác nhận' : 'Chưa xác nhận', name: 'đủ dữ liệu' }].filter(Boolean) })));
    };
    show();
    return h('div', {}, picks, h('div', { class: 'grid lead' }, chart, notices(data.attention)));
  }

  const notices = (items) => card('Cần chú ý', null, items.length ? h('ul', { class: 'notices' }, items.map((i) => h('li', { class: i.level },
    h('i', { 'aria-hidden': 'true' }, LEVEL[i.level][0]), h('div', {}, h('b', {}, h('span', { class: 'sr' }, LEVEL[i.level][1] + ': '), i.title), h('p', {}, i.detail, i.link && [' ', h('a', { href: i.link }, i.label)])))))
    : empty('Không có việc nào cần xử lý', 'Tồn kho, tỷ lệ hủy và dự báo đều bình thường.'));

  function why({ current: c, previous: p, drivers }) {
    if (!drivers) return card('Vì sao doanh thu thay đổi', null, h('p', { class: 'muted' }, 'Kỳ trước không có doanh thu để so sánh.'));
    const TEXT = {
      orders: [['Nhiều đơn hơn', 'Ít đơn hơn'], (d) => `${num(d.before)} → ${num(d.now)} đơn`],
      kept: [['Ít đơn bị hủy hơn', 'Nhiều đơn bị hủy hơn'], (d) => `hủy ${pct(100 - 100 * d.before)} → ${pct(100 - 100 * d.now)}`],
      value: [['Mỗi đơn giá trị cao hơn', 'Mỗi đơn giá trị thấp hơn'], (d) => `${money(d.before)} → ${money(d.now)}`] };
    let at = p.revenue;
    const steps = drivers.map((d) => {
      const [[up, down], describe] = TEXT[d.key], from = at;
      at += d.effect;
      return { name: d.effect >= 0 ? up : down, note: describe(d), from, to: at, text: `${d.effect >= 0 ? '+' : '−'}${money(Math.abs(d.effect))}`, tone: d.effect >= 0 ? 'up' : 'down' };
    });
    const diff = c.revenue - p.revenue;
    return card(`Vì sao doanh thu ${diff >= 0 ? 'tăng' : 'giảm'} ${money(Math.abs(diff))}`, 'Tách theo ba yếu tố, so với kỳ trước',
      bridge([{ name: 'Kỳ trước', from: 0, to: p.revenue, text: money(p.revenue) }, ...steps, { name: 'Kỳ này', from: 0, to: c.revenue, text: money(c.revenue) }]));
  }

  function moved({ movers }) {
    const rows = [...movers.up, ...movers.down.slice().reverse()];
    return card('Sản phẩm tăng, giảm mạnh nhất', 'Doanh thu so với kỳ trước', rows.length
      ? diverging(rows.map((r) => ({ name: r.name || r.sku, value: r.change, href: productHref(r.sku), title: `${r.sku}: ${money(r.before)} → ${money(r.revenue)}` })), money)
      : h('p', { class: 'muted' }, 'Không có sản phẩm nào thay đổi.'));
  }

  function ranking(data, slot, options, title) {
    const list = h('div', {});
    const show = () => {
      const rows = data[chosen[slot]];
      fill(list, rows.length ? bars(rows, { value: (r) => r.revenue, name: (r) => r.name ?? r.label ?? r.sku, format: money, side: data.previous.orders ? shift : undefined, link: chosen[slot] === 'products' ? (r) => productHref(r.sku) : chosen[slot] === 'categories' ? (r) => `#/san-pham?nganh=${encodeURIComponent(r.label)}` : undefined,
        title: (r) => (r.sku ? `${r.sku}: ${num(r.units)} sản phẩm` : `${r.label}: kỳ trước ${money(r.before)}`) }) : h('p', { class: 'muted' }, 'Không có đơn trong kỳ.'));
    };
    show();
    return card(title, segmented(title, options, chosen[slot], (v) => { chosen[slot] = v; show(); }), list);
  }

  function progress({ status, inventory }) {
    const stock = STOCK.map((s) => ({ ...s, value: inventory.by_status[s.key]?.skus ?? 0 }));
    const parts = status.map((s) => ({ name: s.label, value: s.orders, color: STAGE[s.label] ?? '#d5d9e4', ink: !STAGE[s.label] || ['Chờ thanh toán', 'Hoàn trả'].includes(s.label) ? '#191919' : '#fff' }));
    return h('div', { class: 'card stack' }, h('h2', {}, 'Đơn đang ở bước nào'), split(parts, num),
      h('h2', { style: { marginTop: '24px' } }, 'Tình trạng tồn kho'),
      inventory.evaluated_on ? split(stock, (v) => `${num(v)} SKU`) : h('p', { class: 'muted' }, 'Chưa có lần đánh giá tồn kho nào.'),
      inventory.evaluated_on && h('p', { class: 'small muted' }, `Đánh giá ngày ${day(inventory.evaluated_on, true)}. `, h('a', { href: '#/nghiep-vu' }, 'Xem đề xuất đặt hàng')));
  }

  await load();
  // Đơn mới vào kho thì số tự đổi; không vẽ lại khi người xem đang rê chuột hoặc đang dùng bàn phím trong trang.
  ticker(signal, () => (body.matches(':hover, :focus-within') ? null : load(true)), 30000);
}
