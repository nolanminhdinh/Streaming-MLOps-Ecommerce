// Bảng so sánh mọi sản phẩm (doanh thu hai kỳ, nhịp bán, tồn, dự báo), dùng trong trang Sản phẩm. API: /api/catalog.
import { URGENCY_TONE, api, fill, h, matches, money, num, pct, productHref, segmented, setQuery, skeleton, strip, table, tag, day } from './core.js';
import { spark } from './charts.js';
import { change, readScope, scopeBar, scopeQuery, view } from './period.js';

// Giữ bộ lọc và cách sắp xếp khi người xem mở một sản phẩm rồi quay lại.
const filter = { text: '', category: '', state: '', order: { by: 'Doanh thu', desc: true } };
const STATES = {
  '': ['Tất cả', () => true], 'can-dat': ['Cần đặt', (i) => i.urgency === 'Đặt ngay' || i.urgency === 'Đặt trong tuần'],
  'ton-nhieu': ['Tồn nhiều', (i) => i.days_of_cover > 90 && i.on_hand > 0], 'chua-ban': ['Không bán trong kỳ', (i) => !i.units] };
const rate = (i) => (i.orders ? (100 * i.cancelled) / i.orders : null);

const columns = (step, compared) => [
  { label: 'Sản phẩm', main: true, sort: (i) => i.name, cell: (i) => h('span', {}, h('a', { class: 'product', href: productHref(i.sku) }, i.name), h('span', { class: 'sub id' }, `${i.sku} · ${i.category}${i.abc_class.length === 1 ? ` · nhóm ${i.abc_class}${i.xyz_class}` : ''}`)) },
  { label: 'Nhịp bán', wide: true, cell: (i) => spark(i.spark, `Lượng bán của ${i.name} theo ${step === 1 ? 'ngày' : 'tuần'}, cao nhất ${num(Math.max(...i.spark))}`) },
  { label: 'Doanh thu', num: true, sort: (i) => i.revenue, cell: (i) => h('span', {}, h('b', {}, money(i.revenue)), h('span', { class: 'sub' }, i.before > 0 ? change(i.revenue, i.before, { short: true }) : i.revenue > 0 && compared ? 'mới bán' : '')) },
  { label: 'Đã bán', num: true, wide: true, sort: (i) => i.units, cell: (i) => num(i.units) },
  { label: 'Tỷ lệ hủy', num: true, roomy: true, sort: rate, cell: (i) => pct(rate(i)) },
  { label: 'Dự báo 7 ngày', num: true, wide: true, sort: (i) => i.forecast, cell: (i) => num(i.forecast) },
  { label: 'Tồn', num: true, sort: (i) => i.on_hand, cell: (i) => h('span', {}, num(i.on_hand), i.days_of_cover !== null && h('span', { class: 'sub' }, i.days_of_cover > 365 ? 'đủ hơn 1 năm' : `đủ ${num(i.days_of_cover)} ngày`)) },
  { label: 'Đặt hàng', roomy: true, sort: (i) => { const at = Object.keys(URGENCY_TONE).indexOf(i.urgency); return at < 0 ? null : at; }, cell: (i) => (i.urgency ? tag(i.urgency, URGENCY_TONE[i.urgency]) : h('span', { class: 'muted small' }, 'Chưa có tồn')) }];

export default async function render(root, signal, query) {
  readScope(query);
  if (query.has('tt') && query.get('tt') in STATES) { filter.state = query.get('tt'); filter.text = filter.category = ''; }
  if (query.has('nganh')) { filter.category = query.get('nganh'); filter.text = filter.state = ''; }
  const extra = () => ({ tt: filter.state, nganh: filter.category });
  const body = h('div', {}, skeleton()), note = h('p', {});
  let turn = 0;
  const load = async () => {
    const mine = ++turn;
    body.classList.add('loading');
    try { const data = await api('/api/catalog?' + scopeQuery()); if (!signal.aborted && mine === turn) draw(data); }
    finally { if (mine === turn) body.classList.remove('loading'); }
  };
  fill(root, h('div', { class: 'head' }, h('div', {}, h('h1', {}, 'Sản phẩm'), note), scopeBar(load, extra)), body);

  function draw({ items, period, bucket_days: step }) {
    note.textContent = `Từ ${day(period.start, true)} đến ${day(period.end, true)}. Bấm tên để xem chi tiết.`;
    const sold = items.filter((i) => i.units > 0), total = sold.reduce((s, i) => s + i.revenue, 0);
    // Số sản phẩm đứng đầu gộp lại đủ 80% doanh thu: cho biết doanh thu tập trung hay dàn trải.
    let sum = 0, core = 0;
    for (const i of sold) { if (sum >= total * 0.8) break; sum += i.revenue; core++; }
    const tools = h('div', { class: 'row tools' }), count = h('p', { class: 'small muted', 'aria-live': 'polite' }), list = h('div', {});
    const categories = [...new Set(items.map((i) => i.category))].sort((a, b) => a.localeCompare(b, 'vi'));
    const fits = (i) => (!filter.category || i.category === filter.category) && matches(filter.text, i.name, i.sku, i.category);
    const show = () => {
      setQuery({ ky: view.days, san: view.platform, ...extra() });
      const rows = items.filter((i) => fits(i) && STATES[filter.state][1](i)), narrowed = filter.text.trim() || filter.category || filter.state;
      fill(count, `${num(rows.length)} sản phẩm, doanh thu ${money(rows.reduce((s, i) => s + i.revenue, 0))}. `, narrowed && h('button', { class: 'link', type: 'button', onclick: () => { filter.text = filter.category = filter.state = ''; controls(); show(); } }, 'Bỏ lọc'));
      fill(list, table(columns(step, items.some((i) => i.before > 0)), rows, { order: filter.order, tall: 720, none: 'Không có sản phẩm nào khớp bộ lọc.' }));
    };
    const controls = () => fill(tools,
      h('label', { class: 'field', style: { flex: '1 1 240px', maxWidth: '360px' } }, 'Tìm sản phẩm', h('input', { type: 'search', value: filter.text, placeholder: 'Tên hoặc mã SKU', autocomplete: 'off', spellcheck: 'false', oninput: (e) => { filter.text = e.target.value; show(); } })),
      h('label', { class: 'field', style: { flex: '0 1 220px' } }, 'Ngành hàng', h('select', { onchange: (e) => { filter.category = e.target.value; show(); } }, h('option', { value: '' }, 'Tất cả'), categories.map((c) => h('option', { value: c, selected: c === filter.category }, c)))),
      h('div', { class: 'field' }, h('span', {}, 'Tình trạng'), segmented('Tình trạng', Object.entries(STATES).map(([key, [name, test]]) => [key, key ? `${name} (${num(items.filter(test).length)})` : name]), filter.state, (v) => { filter.state = v; show(); })));
    fill(body,
      strip({ label: 'Sản phẩm có bán trong kỳ', value: num(sold.length), sub: `trong ${num(items.length)} sản phẩm của kho` },
        { label: 'Tạo ra 80% doanh thu', value: `${num(core)} sản phẩm`, sub: sold.length ? `${pct((100 * core) / sold.length, 0)} số sản phẩm có bán` : '' },
        { label: 'Cần đặt hàng', value: num(items.filter(STATES['can-dat'][1]).length), sub: 'tồn đã xuống dưới điểm đặt hàng' },
        { label: 'Tồn nhiều', value: num(items.filter(STATES['ton-nhieu'][1]).length), sub: 'đủ bán hơn 90 ngày' }),
      h('section', { class: 'card' }, tools, count, list));
    controls();
    show();
  }
  await load();
}
