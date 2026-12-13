// Trang Sản phẩm (#/san-pham/<SKU>): bán, tồn, dự báo và đề xuất đặt hàng của một SKU; không chọn SKU thì hiện bảng
// so sánh mọi sản phẩm (page-catalog.js). API: /api/products, /api/product.
import { URGENCY_TONE, api, card, day, dec, fill, h, money, num, pct, platformName, productHref, stamp, stat, strip, table, tag } from './core.js';
import { bullet, columns, lines } from './charts.js';
import { SERIES, change, fillDays, readScope, scopeBar, scopeQuery, view, weekly } from './period.js';
import { productPicker } from './picker.js';
import catalog from './page-catalog.js';

const FORECAST = { key: 'forecast', name: 'Dự báo', color: '#a9b4d6' };

export default async function render(root, signal, wanted, detail, query) {
  if (!wanted) return catalog(root, signal, query);
  readScope(query);
  const { items } = await api('/api/products');
  if (signal.aborted) return;
  const sku = wanted;
  const body = h('div', {}), title = h('h1', {}, items.find((i) => i.sku === sku)?.name ?? sku), sub = h('p', {}, sku);
  let turn = 0;
  const load = async () => {
    const mine = ++turn;
    body.classList.add('loading');
    try {
      const data = await api(`/api/product?sku=${encodeURIComponent(sku)}&${scopeQuery()}`);
      if (!signal.aborted && mine === turn) draw(data);
    } catch (error) {
      if (!signal.aborted && mine === turn) fill(body, h('div', { class: 'note bad' }, error.message));
    } finally { if (mine === turn) body.classList.remove('loading'); }
  };
  const back = h('button', { class: 'link', type: 'button', style: { marginBottom: '6px' }, onclick: () => { if (history.length > 1) history.back(); else location.hash = '#/san-pham'; } }, '← Quay lại');
  fill(root,
    h('div', { class: 'head' }, h('div', { style: { flex: '1 1 420px' } }, back, title, sub),
      h('div', { style: { flex: '0 1 380px' } }, productPicker(items, { value: sku, label: 'Xem sản phẩm khác', onpick: (i) => { location.hash = productHref(i.sku); } }))),
    h('div', { style: { marginBottom: '18px' } }, scopeBar(load)), body);

  function draw(data) {
    const { product: p, current: c, previous: b, period, stock, plan, forecast } = data;
    title.textContent = p.name;
    sub.textContent = [p.sku, p.category, p.abc_class.length === 1 ? `nhóm ${p.abc_class}${p.xyz_class}` : 'chưa phân nhóm ABC', p.price && `giá bán ${num(p.price)} ₫`].filter(Boolean).join(' · ');
    const days = fillDays(data, 'units'), group = view.days > 100;
    // Dự báo tính cho tổng hai sàn, nên chỉ vẽ khi đang xem cả hai sàn.
    const ahead = view.platform || group ? [] : forecast.filter((f) => f.day > period.end);
    const series = [...SERIES.filter((s) => !view.platform || s.key === view.platform), ...(ahead.length ? [FORECAST] : [])];
    const bars = group ? weekly(days) : [...days, ...ahead.map((f) => ({ label: day(f.day), title: `${day(f.day, true)}, dự báo`, values: { forecast: f.units }, ahead: true }))];
    const last = stock.at(-1), target = plan?.reorder_point;

    fill(body,
      strip(
        { label: 'Doanh thu trong kỳ', value: money(c.revenue), sub: change(c.revenue, b.revenue) },
        { label: 'Số lượng bán', value: num(c.units), sub: change(c.units, b.units) },
        { label: 'Tỷ lệ hủy', value: c.orders ? pct((100 * c.cancelled) / c.orders) : '–', sub: c.orders ? `${num(c.cancelled)} trong ${num(c.orders)} đơn` : 'Không có đơn trong kỳ' },
        { label: 'Tồn hiện có', value: last ? num(last.on_hand) : 'Chưa có', sub: last ? `Cập nhật ${day(last.day, true)}${plan && plan.days_of_cover !== null ? `, đủ bán ${dec(plan.days_of_cover)} ngày` : ''}` : 'Chưa nạp tồn kho cho SKU này' },
        forecast.length ? { label: `Dự báo ${num(forecast.length)} ngày`, value: num(forecast.reduce((s, f) => s + f.units, 0)), sub: `Đến ${day(forecast.at(-1).day, true)}, mô hình v${forecast[0].version}` }
          : { label: 'Dự báo', value: 'Chưa có', sub: !items.find((i) => i.sku === p.sku)?.lines ? 'SKU này chưa bán lần nào' : h('a', { href: '#/mo-hinh/du-bao/' + encodeURIComponent(p.sku) }, 'Thử dự báo sản phẩm này') }),
      h('div', { class: 'grid lead' },
        card(group ? 'Lượng bán theo tuần' : 'Lượng bán theo ngày', view.platform && forecast.length ? 'Không tính đơn hủy. Chọn cả hai sàn để xem dự báo' : 'Không tính đơn hủy',
          !c.units && !ahead.length ? h('p', { class: 'muted' }, 'Không bán được sản phẩm nào trong kỳ.') : columns(bars, series, { height: 372, format: num, label: 'Lượng bán theo thời gian', only: (d, s) => Boolean(d.ahead) === (s === FORECAST),
            extra: (d) => (d.ahead ? [] : [{ value: num(d.orders), name: 'đơn' }, ...(group ? [] : [{ value: d.confirmed ? 'Đã xác nhận' : 'Chưa xác nhận', name: 'đủ dữ liệu' }])]) })),
        card('Đặt hàng', plan ? `Đánh giá ngày ${day(plan.evaluated_on)}` : null, plan ? h('div', { class: 'stack' },
          plan.on_hand !== null && bullet(plan),
          h('div', { class: 'row between', style: { alignItems: 'start' } }, stat('Nên đặt', plan.recommended_order_qty > 0 ? num(plan.recommended_order_qty) : plan.urgency in URGENCY_TONE ? 'Không cần' : 'Chưa tính được', plan.recommended_order_qty > 0 && plan.order_by_date ? `Đặt trước ${day(plan.order_by_date, true)}${plan.order_by_date < plan.evaluated_on ? ', đã quá hạn' : ''}` : null), tag(plan.urgency, URGENCY_TONE[plan.urgency])),
          h('p', { class: 'small' }, plan.reason),
          table([{ label: 'Thông số', cell: (r) => r[0] }, { label: 'Giá trị', num: true, cell: (r) => r[1] }], [
            ['Điểm đặt hàng', num(plan.reorder_point)], ['Tồn kho an toàn', num(plan.safety_stock)], ['Mức tồn mục tiêu', num(plan.order_up_to)], ['Thời gian chờ hàng', `${num(plan.lead_time_days)} ngày`], ['Mức phục vụ', pct(plan.service_level * 100)]]))
          : h('p', { class: 'muted' }, 'SKU này không nằm trong lần đánh giá tồn kho gần nhất.'))),
      h('div', { class: 'grid g2' },
        card('Tồn kho', 'Những ngày có cập nhật tồn', lines([{ name: 'Tồn kho', color: 'var(--single)', points: stock.map((s) => [Date.parse(s.day + 'T00:00:00Z') / 1000, s.on_hand]) }], {
          height: 300, dots: true, format: num, label: 'Tồn kho theo ngày', xLabel: (v, full) => day(new Date(Math.round(v / 86400) * 86400000).toISOString(), full), ref: target ? { value: target, label: `Điểm đặt hàng hiện tại: ${num(target)}`, name: 'Điểm đặt hàng' } : undefined })),
        card('Đơn gần nhất', null, table([
          { label: 'Mã đơn', cell: (r) => h('span', { class: 'id' }, r.order_id, h('span', { class: 'sub' }, platformName(r.platform))) },
          { label: 'Đặt lúc', cell: (r) => stamp(r.create_time) }, { label: 'Trạng thái', cell: (r) => r.status }, { label: 'SL', num: true, cell: (r) => num(r.quantity) }], data.orders, { none: 'Chưa có đơn nào.' }))));
  }
  await load();
}
