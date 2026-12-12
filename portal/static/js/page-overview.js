import { api, card, day, empty, fill, h, money, num, pct, productHref, segmented, stamp, stat } from './core.js';
import { bars, columns, split } from './charts.js';
import { PERIODS, PLATFORMS, SERIES, change, fillDays, scopeQuery, view, weekly } from './period.js';

// Các bước của vòng đời đơn là thứ tự, nên dùng một màu đậm dần; hủy và hoàn trả tách bằng xám.
const STAGE = { 'Chờ thanh toán': '#84b9f3', 'Đang xử lý': '#519ced', 'Đang giao': '#257de0', 'Đã giao': '#1b64be', 'Hoàn tất': '#0e3d7e', 'Hủy': '#8a91a5', 'Hoàn trả': '#b9bfce' };
const STOCK = [
  { key: 'CRITICAL', name: 'Nguy cấp', color: 'var(--bad-mark)' }, { key: 'REORDER', name: 'Cần đặt', color: 'var(--warn-mark)', ink: '#191919' },
  { key: 'OK', name: 'Ổn định', color: '#0a7d1c' }, { key: 'NO_DEMAND_DATA', name: 'Thiếu dữ liệu nhu cầu', color: '#8a91a5' }];

const short = (v) => (v >= 1e9 ? `${(v / 1e9).toLocaleString('vi-VN')} tỷ` : v >= 1e6 ? `${(v / 1e6).toLocaleString('vi-VN')} tr` : num(v));

export default async function render(root, signal) {
  const body = h('div', {});
  const note = h('p', {});
  const load = async () => {
    body.classList.add('loading');
    const data = await api('/api/overview?' + scopeQuery());
    if (signal.aborted) return;
    body.classList.remove('loading');
    draw(data);
  };
  fill(root, h('div', { class: 'head' }, h('div', {}, h('h1', {}, 'Tình hình bán hàng'), note),
    h('div', { class: 'row' }, segmented('Kỳ báo cáo', PERIODS, view.days, (v) => { view.days = v; load(); }), segmented('Sàn', PLATFORMS, view.platform, (v) => { view.platform = v; load(); }))), body);

  function draw(data) {
    if (data.empty) {
      note.textContent = '';
      return fill(body, empty('Kho chưa có đơn hàng', 'Nạp một tệp đơn hàng hoặc phát đơn mô phỏng để bắt đầu.', h('a', { class: 'btn main', href: '#/nap-du-lieu' }, 'Nạp dữ liệu')));
    }
    const { current: c, previous: p, period, freshness: f, inventory } = data;
    note.textContent = `Từ ${day(period.start, true)} đến ${day(period.end, true)}, ngày có đơn gần nhất. Kỳ trước: ${day(period.prev_start)} đến ${day(period.prev_end)}.`;
    const kept = c.orders - c.cancelled, keptBefore = p.orders - p.cancelled;
    const rate = c.orders ? (100 * c.cancelled) / c.orders : 0, rateBefore = p.orders ? (100 * p.cancelled) / p.orders : 0;
    const days = fillDays(data, 'revenue'), series = SERIES.filter((s) => !view.platform || s.key === view.platform);
    const group = view.days > 100;
    const hours = new Map(data.hours.map((r) => [r.hour, r.orders]));
    const stock = STOCK.map((s) => ({ ...s, value: inventory.by_status[s.key]?.skus ?? 0 }));
    const needed = (inventory.by_status.CRITICAL?.skus ?? 0) + (inventory.by_status.REORDER?.skus ?? 0);
    const other = data.status.filter((s) => !(s.label in STAGE));

    fill(body,
      h('div', { class: 'grid lead' },
        card(group ? 'Doanh thu theo tuần' : 'Doanh thu theo ngày', 'Số tiền người mua trả, không tính đơn hủy',
          columns(group ? weekly(days) : days, series, { height: 335, format: money, axis: short, label: 'Doanh thu theo thời gian và sàn',
            extra: (d) => [{ value: num(d.orders), name: 'đơn' }, ...(group ? [] : [{ value: d.confirmed ? 'Đã xác nhận' : 'Chưa xác nhận', name: 'đủ dữ liệu' }])] })),
        card('Doanh thu trong kỳ', null,
          h('div', {}, h('div', { class: 'hero-num' }, money(c.revenue)), h('p', { class: 'delta' }, change(c.revenue, p.revenue))),
          h('div', { class: 'side-stats', style: { marginTop: '16px' } },
            stat('Số đơn', num(c.orders), change(c.orders, p.orders)),
            stat('Giá trị mỗi đơn không hủy', money(kept ? c.revenue / kept : null), change(kept ? c.revenue / kept : 0, keptBefore ? p.revenue / keptBefore : 0)),
            stat('Tỷ lệ hủy', pct(rate), p.orders ? change(rate, rateBefore, { invert: true, points: true }) : 'Kỳ trước không có số liệu')))),
      h('div', { class: 'grid g2' },
        card('Sản phẩm bán chạy', 'Theo doanh thu, bấm để xem chi tiết', data.products.length ? bars(data.products, { value: (r) => r.revenue, name: (r) => r.name || r.sku, format: money, title: (r) => `${r.name} (${r.sku}): ${num(r.units)} sản phẩm`, link: (r) => productHref(r.sku) }) : h('p', { class: 'muted' }, 'Không có đơn trong kỳ.')),
        card('Tỉnh, thành mua nhiều', 'Theo doanh thu', data.regions.length ? bars(data.regions, { value: (r) => r.revenue, name: (r) => r.label, format: money, title: (r) => `${r.label}: ${num(r.orders)} đơn` }) : h('p', { class: 'muted' }, 'Không có đơn trong kỳ.'))),
      h('div', { class: 'grid g2' },
        card('Giờ đặt hàng', 'Số đơn theo giờ Việt Nam', columns([...Array(24).keys()].map((hour) => ({ label: `${hour}h`, title: `${hour} giờ đến ${hour + 1} giờ`, values: { n: hours.get(hour) ?? 0 } })), [{ key: 'n', name: 'đơn', color: 'var(--single)' }], { height: 190, format: num, every: 3, label: 'Số đơn theo giờ' })),
        h('div', { class: 'card stack' },
          h('h2', {}, 'Đơn đang ở đâu'),
          split([...data.status.filter((s) => s.label in STAGE).map((s) => ({ name: s.label, value: s.orders, color: STAGE[s.label], ink: ['Chờ thanh toán', 'Hoàn trả'].includes(s.label) ? '#191919' : '#fff' })), ...other.map((s) => ({ name: s.label, value: s.orders, color: '#d5d9e4', ink: '#191919' }))], num),
          h('h2', { style: { marginTop: '22px' } }, 'Sức khỏe tồn kho'),
          inventory.evaluated_on ? split(stock, (v) => `${num(v)} SKU`) : h('p', { class: 'muted' }, 'Chưa có lần đánh giá tồn kho nào.'),
          needed > 0 && h('p', {}, h('a', { href: '#/nghiep-vu' }, `Xem ${num(needed)} SKU cần đặt hàng`), h('span', { class: 'muted' }, ` · đánh giá ngày ${day(inventory.evaluated_on, true)}`)))),
      h('p', { class: 'muted small' }, `Kho có ${num(f.order_lines)} dòng hàng. Đơn mới nhất vào kho ${stamp(f.last_order_loaded_at)}. Data mart làm mới ${stamp(f.mart_refreshed_at)}. Ngày gần nhất đã xác nhận đủ dữ liệu: ${day(f.last_confirmed_day, true)}. Cùng nguồn số liệu với báo cáo Power BI.`));
  }
  await load();
}
