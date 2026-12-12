import { URGENCY_TONE, api, card, day, dec, fill, h, head, matches, money, num, productHref, segmented, stamp, stat, table, tag } from './core.js';

const URGENCY = Object.keys(URGENCY_TONE);
const NO_CLASS = 'Chưa phân nhóm';
// Giữ bộ lọc và cách sắp xếp khi người xem mở một sản phẩm rồi quay lại.
const filter = { scope: 'need', abc: '', text: '', order: {} };
const PAGES = [['Tồn kho', 'SKU nào sắp hết hoặc tồn đọng'], ['Dự báo AI', 'Nhu cầu 14 ngày tới, so với thực tế'], ['Đặt hàng nhà cung cấp', 'Đặt gì, bao nhiêu, trước ngày nào'], ['Đơn hàng từ các sàn', 'Doanh thu, tỷ lệ hủy, kênh bán'], ['Chi tiết SKU', 'Toàn bộ số liệu của một SKU'], ['Độ tin cậy dữ liệu', 'Dòng bị cách ly, ngày đã xác nhận, mô hình']];

const buys = (i) => i.recommended_order_qty > 0;
const COLUMNS = [
  { label: 'Sản phẩm', main: true, sort: (i) => i.product_name, cell: (i) => h('span', {}, h('a', { class: 'product', href: productHref(i.sku) }, i.product_name), h('span', { class: 'sub id' }, `${i.sku} · ${i.abc_class === NO_CLASS ? 'chưa phân nhóm' : `nhóm ${i.abc_class}${i.xyz_class}`}`), h('span', { class: 'sub narrow' }, i.reason), h('span', { class: 'phone' }, tag(i.urgency, URGENCY_TONE[i.urgency]))) },
  { label: 'Mức khẩn', wide: true, sort: (i) => { const at = URGENCY.indexOf(i.urgency); return at < 0 ? null : at; }, cell: (i) => tag(i.urgency, URGENCY_TONE[i.urgency]) },
  { label: 'Tồn', num: true, sort: (i) => i.on_hand, cell: (i) => num(i.on_hand) },
  { label: 'Điểm đặt', num: true, wide: true, sort: (i) => i.reorder_point, cell: (i) => num(i.reorder_point) },
  { label: 'Nên đặt', num: true, sort: (i) => i.recommended_order_qty, cell: (i) => h('b', {}, buys(i) ? num(i.recommended_order_qty) : '–') },
  { label: 'Đặt trước', wide: true, sort: (i) => (buys(i) ? i.order_by_date : null), cell: (i) => (buys(i) ? h('span', {}, day(i.order_by_date), i.order_by_date && i.order_by_date < i.evaluated_on && h('span', { class: 'sub' }, 'đã quá hạn')) : '–') },
  { label: 'Lý do', roomy: true, cell: (i) => h('span', { class: 'small' }, i.reason) }];

export default async function render(root, signal) {
  const data = await api('/api/business');
  if (signal.aborted) return;
  const need = data.items.filter(buys), now = data.items.filter((i) => i.urgency === 'Đặt ngay');
  const stale = data.items.filter((i) => i.inventory_age_days > 2).length;
  const list = h('div', {}), controls = h('div', { class: 'row', style: { alignItems: 'end' } }), count = h('p', { class: 'small muted', 'aria-live': 'polite', style: { margin: '12px 0 6px' } });

  const draw = () => {
    const pool = filter.scope === 'need' ? need : data.items, narrowed = Boolean(filter.abc || filter.text.trim());
    const fits = (i) => (!filter.abc || i.abc_class === filter.abc) && matches(filter.text, i.product_name, i.sku, i.category);
    const rows = pool.filter(fits), elsewhere = rows.length ? 0 : data.items.filter(fits).length;
    fill(count, `${narrowed ? `${num(rows.length)} trong ${num(pool.length)}` : num(rows.length)} SKU, đề xuất đặt ${num(rows.reduce((s, i) => s + i.recommended_order_qty, 0))} sản phẩm. `,
      narrowed && h('button', { class: 'link', type: 'button', onclick: () => { filter.abc = ''; filter.text = ''; tools(); draw(); } }, 'Bỏ lọc'));
    if (elsewhere) return fill(list, h('p', {}, `${num(elsewhere)} SKU khớp nhưng chưa cần đặt. `, h('button', { class: 'link', type: 'button', onclick: () => { filter.scope = 'all'; tools(); draw(); } }, 'Xem trong tất cả SKU')));
    fill(list, table(COLUMNS, rows, { order: filter.order, tall: 620, none: narrowed ? 'Không có SKU nào khớp bộ lọc.' : 'Không có SKU nào cần đặt.' }));
  };
  const tools = () => fill(controls,
    h('label', { class: 'field', style: { flex: '1 1 260px', maxWidth: '420px' } }, 'Tìm sản phẩm',
      h('input', { type: 'search', value: filter.text, placeholder: 'Tên, mã SKU hoặc ngành hàng', autocomplete: 'off', spellcheck: 'false', oninput: (e) => { filter.text = e.target.value; draw(); } })),
    h('div', { class: 'field' }, h('span', {}, 'Nhóm ABC'), segmented('Nhóm ABC', [['', 'Tất cả'], ['A', 'A'], ['B', 'B'], ['C', 'C'], ...(data.items.some((i) => i.abc_class === NO_CLASS) ? [[NO_CLASS, 'Chưa phân']] : [])], filter.abc, (v) => { filter.abc = v; draw(); })),
    h('div', { class: 'field' }, h('span', {}, 'Phạm vi'), segmented('Phạm vi', [['need', `Cần đặt (${num(need.length)})`], ['all', `Tất cả (${num(data.items.length)})`]], filter.scope, (v) => { filter.scope = v; draw(); })));

  fill(root,
    head('Đặt hàng nhà cung cấp', data.evaluated_on ? `Đề xuất ngày ${day(data.evaluated_on, true)}. Hệ thống đề xuất kèm lý do, người quản lý quyết định.` : 'Chưa có đề xuất nào.', h('a', { class: 'btn main', href: '/api/business/order.csv' }, 'Tải phiếu đặt hàng')),
    stale > 0 && h('div', { class: 'note warn' }, `${num(stale)} SKU có số tồn cũ hơn 2 ngày. Nên cập nhật tồn kho trước khi đặt. `, h('a', { href: '#/nap-du-lieu' }, 'Nạp tồn kho')),
    h('div', { class: 'grid g3' }, h('div', { class: 'card' }, stat('SKU cần đặt ngay', num(now.length), `trong ${num(data.items.length)} SKU được đánh giá`)), h('div', { class: 'card' }, stat('Tổng số lượng đề xuất', num(need.reduce((s, i) => s + i.recommended_order_qty, 0)), `cho ${num(need.length)} SKU`)), h('div', { class: 'card' }, stat('Giá trị theo giá bán', money(need.reduce((s, i) => s + (i.order_value ?? 0), 0)), 'Chưa phải giá vốn nhập hàng'))),
    h('div', { class: 'grid' }, card('Đề xuất', 'Bấm tiêu đề cột để sắp xếp, bấm tên để xem chi tiết', controls, count, list)),
    h('div', { class: 'grid g2' },
      card('Báo cáo Power BI', 'Dành cho nghiệp vụ chi tiết', h('div', { class: 'stack' }, h('p', {}, 'Cổng này cho cái nhìn tổng quát. Power BI dùng cùng data mart để phân tích sâu và tự động hóa theo nghiệp vụ. Mở tệp ', h('code', {}, 'powerbi/BaoCaoQuanLy/BaoCaoQuanLy.pbip'), ' bằng Power BI Desktop rồi bấm Refresh.'),
        table([{ label: 'Trang', cell: (p) => h('b', {}, p[0]) }, { label: 'Trả lời', cell: (p) => p[1] }], PAGES))),
      card('Data mart đã sẵn sàng cho Power BI', null, h('div', { class: 'stack' }, stat('Làm mới gần nhất', stamp(data.freshness.mart_refreshed_at), `Ngày gần nhất xác nhận đủ dữ liệu: ${day(data.freshness.last_confirmed_day, true)}`, true),
        table([{ label: 'Bắt đầu', cell: (m) => stamp(m.started_at) }, { label: 'Cách làm mới', cell: (m) => (m.mode === 'full' ? 'Toàn bộ' : 'Chỉ phần mới') }, { label: 'Mất', num: true, cell: (m) => `${dec(m.seconds, 2)} giây` }], data.mart.slice(0, 7))))));
  tools();
  draw();
}
