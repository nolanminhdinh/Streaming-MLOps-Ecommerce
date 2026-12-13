// Trang Đặt hàng (#/nghiep-vu): đề xuất đặt hàng nhà cung cấp cho từng SKU (từ data mart), lọc theo mức khẩn,
// chọn số lượng rồi tải phiếu đặt hàng CSV (/api/business/order.csv).
import { URGENCY_TONE, api, card, day, fill, h, head, matches, money, num, productHref, segmented, setQuery, strip, table, tag } from './core.js';
import { bullet, columns } from './charts.js';

const URGENCY = Object.keys(URGENCY_TONE);
const NO_CLASS = 'Chưa phân nhóm';
// Giữ bộ lọc, cách sắp xếp và phiếu đang soạn khi người xem mở một sản phẩm rồi quay lại.
const filter = { scope: 'need', abc: '', text: '', order: {} };
const draft = { day: null, picks: new Map() };
const LEVELS = [{ key: 'Đặt ngay', name: 'Đặt ngay', color: 'var(--bad-mark)' }, { key: 'Đặt trong tuần', name: 'Đặt trong tuần', color: 'var(--warn-mark)' }];

const advised = (i) => Math.round(i.recommended_order_qty ?? 0);

export default async function render(root, signal, sub, detail, query) {
  const data = await api('/api/business');
  if (signal.aborted) return;
  const { items, trend } = data, bySku = new Map(items.map((i) => [i.sku, i]));
  const need = items.filter((i) => advised(i) > 0), now = need.filter((i) => i.urgency === 'Đặt ngay');
  if (query.has('pham-vi')) filter.scope = query.get('pham-vi') === 'tat-ca' ? 'all' : 'need';
  // Lần đánh giá mới thì soạn lại phiếu từ đề xuất mới, không giữ số của hôm trước.
  const restart = () => { draft.day = data.evaluated_on; draft.picks = new Map(need.map((i) => [i.sku, advised(i)])); };
  if (draft.day !== data.evaluated_on) restart();

  const list = h('div', {}), controls = h('div', { class: 'row tools' }), count = h('p', { class: 'small muted', 'aria-live': 'polite' }), basket = h('div', { class: 'basket' });
  const total = () => {
    const picked = [...draft.picks].filter(([sku, quantity]) => bySku.has(sku) && quantity > 0);
    const link = '/api/business/order.csv?' + picked.map(([sku, quantity]) => 'chon=' + encodeURIComponent(`${sku}:${quantity}`)).join('&');
    fill(basket,
      h('p', { 'aria-live': 'polite' }, picked.length ? ['Phiếu đang soạn: ', h('b', {}, `${num(picked.length)} SKU`), ', ', h('b', {}, `${num(picked.reduce((s, [, q]) => s + q, 0))} sản phẩm`), ', khoảng ', h('b', {}, money(picked.reduce((s, [sku, q]) => s + q * (bySku.get(sku).price ?? 0), 0))), ' theo giá bán'] : 'Chưa chọn sản phẩm nào.'),
      h('div', { class: 'row' }, h('button', { class: 'btn', type: 'button', onclick: () => { restart(); draw(); } }, 'Về đề xuất ban đầu'),
        picked.length ? h('a', { class: 'btn main', href: link }, 'Tải phiếu đặt hàng') : h('button', { class: 'btn main', type: 'button', disabled: true }, 'Tải phiếu đặt hàng')));
  };
  const set = (sku, quantity) => { if (quantity > 0) draft.picks.set(sku, quantity); else draft.picks.delete(sku); total(); };

  const COLUMNS = [
    { label: 'Đặt', cell: (i) => h('input', { type: 'checkbox', checked: draft.picks.has(i.sku), 'aria-label': `Đưa ${i.product_name} vào phiếu`, onchange: (e) => {
      const box = e.target.closest('tr').querySelector('input[type=number]');
      if (e.target.checked && !(Number(box.value) > 0)) box.value = advised(i) || 1;
      set(i.sku, e.target.checked ? Math.round(Number(box.value)) : 0);
    } }) },
    { label: 'Sản phẩm', main: true, sort: (i) => i.product_name, cell: (i) => h('span', {}, h('a', { class: 'product', href: productHref(i.sku) }, i.product_name), h('span', { class: 'sub id' }, `${i.sku} · ${i.abc_class === NO_CLASS ? 'chưa phân nhóm' : `nhóm ${i.abc_class}${i.xyz_class}`}`), h('span', { class: 'compact' }, tag(i.urgency, URGENCY_TONE[i.urgency]))) },
    { label: 'Mức khẩn', roomy: true, sort: (i) => { const at = URGENCY.indexOf(i.urgency); return at < 0 ? null : at; }, cell: (i) => tag(i.urgency, URGENCY_TONE[i.urgency]) },
    { label: 'Tồn so với điểm đặt hàng', wide: true, sort: (i) => (i.reorder_point > 0 ? i.on_hand / i.reorder_point : null), cell: (i) => bullet(i) },
    { label: 'Đặt trước', wide: true, sort: (i) => (advised(i) ? i.order_by_date : null), cell: (i) => (advised(i) ? h('span', {}, day(i.order_by_date), i.order_by_date && i.order_by_date < i.evaluated_on && h('span', { class: 'sub' }, 'đã quá hạn')) : '–') },
    { label: 'Số lượng', num: true, sort: advised, cell: (i) => h('span', {}, h('input', { type: 'number', class: 'qty', min: '0', max: '1000000', step: '1', value: String(draft.picks.get(i.sku) ?? advised(i)), 'aria-label': `Số lượng đặt của ${i.product_name}`, oninput: (e) => {
      const quantity = Math.min(1000000, Math.max(0, Math.round(Number(e.target.value) || 0)));
      e.target.closest('tr').querySelector('input[type=checkbox]').checked = quantity > 0;
      set(i.sku, quantity);
    } }), h('span', { class: 'sub' }, advised(i) ? `đề xuất ${num(advised(i))}` : 'chưa cần đặt')) },
    { label: 'Lý do', roomy: true, cell: (i) => h('span', { class: 'small' }, i.reason) }];

  function draw() {
    const pool = filter.scope === 'need' ? need : items, narrowed = Boolean(filter.abc || filter.text.trim());
    const fits = (i) => (!filter.abc || i.abc_class === filter.abc) && matches(filter.text, i.product_name, i.sku, i.category);
    const rows = pool.filter(fits), elsewhere = rows.length ? 0 : items.filter(fits).length;
    fill(count, `${narrowed ? `${num(rows.length)} trong ${num(pool.length)}` : num(rows.length)} SKU. Bỏ chọn hoặc sửa số lượng trước khi tải phiếu. `,
      narrowed && h('button', { class: 'link', type: 'button', onclick: () => { filter.abc = ''; filter.text = ''; tools(); draw(); } }, 'Bỏ lọc'));
    total();
    if (elsewhere) return fill(list, h('p', {}, `${num(elsewhere)} SKU khớp nhưng chưa cần đặt. `, h('button', { class: 'link', type: 'button', onclick: () => { filter.scope = 'all'; tools(); draw(); } }, 'Xem trong tất cả SKU')));
    fill(list, table(COLUMNS, rows, { order: filter.order, tall: 640, none: narrowed ? 'Không có SKU nào khớp bộ lọc.' : 'Không có SKU nào cần đặt.' }));
  }
  const tools = () => fill(controls,
    h('label', { class: 'field', style: { flex: '1 1 260px', maxWidth: '420px' } }, 'Tìm sản phẩm',
      h('input', { type: 'search', value: filter.text, placeholder: 'Tên, mã SKU hoặc ngành hàng', autocomplete: 'off', spellcheck: 'false', oninput: (e) => { filter.text = e.target.value; draw(); } })),
    h('div', { class: 'field' }, h('span', {}, 'Nhóm ABC'), segmented('Nhóm ABC', [['', 'Tất cả'], ['A', 'A'], ['B', 'B'], ['C', 'C'], ...(items.some((i) => i.abc_class === NO_CLASS) ? [[NO_CLASS, 'Chưa phân']] : [])], filter.abc, (v) => { filter.abc = v; draw(); })),
    h('div', { class: 'field' }, h('span', {}, 'Phạm vi'), segmented('Phạm vi', [['need', `Cần đặt (${num(need.length)})`], ['all', `Tất cả (${num(items.length)})`]], filter.scope, (v) => { filter.scope = v; setQuery({ 'pham-vi': v === 'all' ? 'tat-ca' : '' }); draw(); })));

  // Hạn đặt hàng gom theo ngày; hạn đã qua dồn vào cột đầu để không kéo dài trục.
  const due = new Map();
  for (const i of need) {
    const key = !i.order_by_date ? 'Chưa rõ' : i.order_by_date < data.evaluated_on ? 'Quá hạn' : i.order_by_date;
    const slot = due.get(key) ?? { skus: 0, value: 0, names: [] };
    slot.skus++; slot.value += advised(i) * (i.price ?? 0); slot.names.push(i.product_name); due.set(key, slot);
  }
  const rank = (key) => (key === 'Quá hạn' ? '0' : key === 'Chưa rõ' ? '9' : key);
  const deadlines = [...due].sort(([a], [b]) => rank(a).localeCompare(rank(b))).map(([key, slot]) => ({ label: key.includes('-') ? day(key) : key, title: key.includes('-') ? `Đặt trước ${day(key, true)}` : key, values: { skus: slot.skus }, slot }));
  const history = [...new Set(trend.map((r) => r.day))].map((d) => ({ label: day(d), title: `Đánh giá ngày ${day(d, true)}`, values: Object.fromEntries(trend.filter((r) => r.day === d).map((r) => [r.urgency, r.skus])) }));
  const stale = items.filter((i) => i.inventory_age_days > 2).length, gone = need.filter((i) => i.on_hand <= 0).length;

  fill(root,
    head('Đặt hàng nhà cung cấp', data.evaluated_on ? `Đề xuất ngày ${day(data.evaluated_on, true)}. Hệ thống đề xuất kèm lý do, người quản lý quyết định đặt gì và bao nhiêu.` : 'Chưa có đề xuất nào.'),
    stale > 0 && h('div', { class: 'note warn' }, `${num(stale)} SKU có số tồn cũ hơn 2 ngày. Nên cập nhật tồn kho trước khi đặt. `, h('a', { href: '#/nap-du-lieu' }, 'Nạp tồn kho')),
    strip({ label: 'Cần đặt hàng', value: `${num(need.length)} SKU`, sub: `trong ${num(items.length)} SKU được đánh giá` }, { label: 'Phải đặt ngay', value: `${num(now.length)} SKU`, sub: 'sẽ hết trước khi lô mới về kịp' },
      { label: 'Đã hết hàng', value: `${num(gone)} SKU`, sub: 'trong số cần đặt' }, { label: 'Số lượng đề xuất', value: num(need.reduce((s, i) => s + advised(i), 0)), sub: `${money(need.reduce((s, i) => s + (i.order_value ?? 0), 0))} theo giá bán, chưa phải giá vốn` }),
    h('section', { class: 'card orders-card' }, controls, count, list, basket),
    h('div', { class: 'grid g2' },
      card('Hạn đặt hàng', 'Số SKU phải đặt trước mỗi ngày', deadlines.length ? columns(deadlines, [{ key: 'skus', name: 'SKU', color: 'var(--single)' }], { height: 210, format: num, every: 1, label: 'Số SKU theo hạn đặt hàng', extra: (d) => [{ value: money(d.slot.value), name: 'theo giá bán' }, ...d.slot.names.slice(0, 3).map((n) => ({ value: '', name: n }))] }) : h('p', { class: 'muted' }, 'Không có SKU nào cần đặt.')),
      card('Số SKU cần đặt qua các lần đánh giá', 'Mỗi ngày hệ thống đánh giá một lần', columns(history, LEVELS, { height: 210, format: num, every: 1, label: 'Số SKU cần đặt theo ngày đánh giá' }))));
  tools();
  draw();
}
