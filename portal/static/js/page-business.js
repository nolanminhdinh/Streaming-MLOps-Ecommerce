// Trang Đặt hàng (#/nghiep-vu): đề xuất đặt hàng nhà cung cấp cho từng SKU (từ data mart).
// Bố cục danh sách – chi tiết: bên trái là danh sách để chọn SKU và sửa số lượng; bên phải giải thích
// vì sao hệ thống đề xuất (điểm đặt hàng, số lượng) bằng lời và từng bước tính. Cuối cùng tải phiếu CSV
// (/api/business/order.csv). Màn hình hẹp thì khung giải thích nằm dưới danh sách.
import { URGENCY_TONE, api, card, day, dec, fill, h, head, matches, money, num, productHref, segmented, setQuery, strip, table, tag } from './core.js';
import { bullet, columns } from './charts.js';

const NO_CLASS = 'Chưa phân nhóm';
// Giữ bộ lọc, cách sắp xếp, SKU đang xem và phiếu đang soạn khi người xem mở một sản phẩm rồi quay lại.
const filter = { scope: 'need', abc: '', text: '', order: {}, current: null };
const draft = { day: null, picks: new Map() };
const LEVELS = [{ key: 'Đặt ngay', name: 'Đặt ngay', color: 'var(--bad-mark)' }, { key: 'Đặt trong tuần', name: 'Đặt trong tuần', color: 'var(--warn-mark)' }];
const STACKED = '(max-width: 1279px)';

const advised = (i) => Math.round(i.recommended_order_qty ?? 0);
const picked = (i) => draft.picks.get(i.sku) ?? 0;
// "Thiếu dữ liệu nhu cầu" không có màu riêng trong bảng dùng chung, nên hiện nhãn xám.
const tone = (u) => URGENCY_TONE[u] ?? '';
const noDemand = (i) => i.action_status === 'NO_DEMAND_DATA' || i.demand_source === 'no_demand_data';
// Số ngày giữa hai ngày "YYYY-MM-DD" (tính theo lịch, không theo giờ máy).
const dayNumber = (v) => { const [y, m, d] = String(v).slice(0, 10).split('-').map(Number); return Date.UTC(y, m - 1, d) / 864e5; };
const late = (i) => (i.order_by_date && i.evaluated_on ? dayNumber(i.evaluated_on) - dayNumber(i.order_by_date) : null);
// Nhu cầu mỗi ngày: số nhỏ hơn 1 giữ hai chữ số thập phân để không hiện thành 0.
const rate = (v) => dec(v, Math.abs(v ?? 0) < 1 ? 2 : 1);
const source = (i) => (i.demand_source === 'ai_forecast' ? `theo dự báo AI${i.model ? ` (mô hình ${i.model})` : ''}` : `theo trung bình bán lịch sử, ${rate(i.avg_daily_demand)} sản phẩm/ngày`);

// Hạn đặt hàng viết thành chữ: "trễ 3 ngày", "hôm nay", "còn 2 ngày".
function deadline(i) {
  const gap = late(i);
  if (gap === null) return null;
  if (gap > 0) return h('span', { class: 'sub due bad' }, `trễ ${num(gap)} ngày`);
  if (gap === 0) return h('span', { class: 'sub due warn' }, 'hạn hôm nay');
  return h('span', { class: 'sub due' }, `còn ${num(-gap)} ngày`);
}

export default async function render(root, signal, sub, detail, query) {
  const data = await api('/api/business');
  if (signal.aborted) return;
  const { items, trend } = data, bySku = new Map(items.map((i) => [i.sku, i]));
  const need = items.filter((i) => advised(i) > 0), now = need.filter((i) => i.urgency === 'Đặt ngay');
  if (query.has('pham-vi')) filter.scope = query.get('pham-vi') === 'tat-ca' ? 'all' : 'need';
  // Lần đánh giá mới thì soạn lại phiếu từ đề xuất mới, không giữ số của hôm trước.
  const restart = () => { draft.day = data.evaluated_on; draft.picks = new Map(need.map((i) => [i.sku, advised(i)])); };
  if (draft.day !== data.evaluated_on) restart();

  const list = h('div', {}), controls = h('div', { class: 'row tools' }), count = h('p', { class: 'small muted', 'aria-live': 'polite' });
  const basket = h('div', { class: 'basket', role: 'region', 'aria-label': 'Phiếu đặt hàng đang soạn' });
  const why = h('aside', { class: 'why', 'aria-label': 'Lý do đề xuất', tabindex: '-1' });
  const all = h('input', { type: 'checkbox', 'aria-label': 'Chọn hoặc bỏ chọn mọi SKU đang hiện có đề xuất', onclick: (e) => e.stopPropagation(), onchange: (e) => {
    for (const i of shown) if (advised(i) > 0) set(i.sku, e.target.checked ? (picked(i) || advised(i)) : 0, false);
    shown.forEach((i) => refresh(i.sku));
    total();
  } });
  let shown = [];
  let panel = {};   // các ô trong khung giải thích cần cập nhật khi số lượng đổi

  // ───────── Phiếu đang soạn ─────────
  function total() {
    const lines = [...draft.picks].filter(([sku, quantity]) => bySku.has(sku) && quantity > 0);
    const edited = items.filter((i) => picked(i) !== advised(i)).length;
    const link = '/api/business/order.csv?' + lines.map(([sku, quantity]) => 'chon=' + encodeURIComponent(`${sku}:${quantity}`)).join('&');
    fill(basket,
      h('div', { class: 'basket-text', 'aria-live': 'polite' }, lines.length
        ? [h('b', {}, `${num(lines.length)} SKU`), ' · ', h('b', {}, `${num(lines.reduce((s, [, q]) => s + q, 0))} sản phẩm`), ' · khoảng ', h('b', {}, money(lines.reduce((s, [sku, q]) => s + q * (bySku.get(sku).price ?? 0), 0))), ' theo giá bán',
          edited > 0 && h('span', { class: 'sub' }, `${num(edited)} SKU đã sửa so với đề xuất`)]
        : 'Phiếu đang trống. Tích chọn sản phẩm hoặc nhập số lượng.'),
      h('div', { class: 'row' }, h('button', { class: 'btn', type: 'button', disabled: edited === 0, onclick: () => { restart(); draw(); } }, 'Về đề xuất ban đầu'),
        lines.length ? h('a', { class: 'btn main', href: link }, 'Tải phiếu đặt hàng (CSV)') : h('button', { class: 'btn main', type: 'button', disabled: true }, 'Tải phiếu đặt hàng (CSV)')));
    const can = shown.filter((i) => advised(i) > 0), on = can.filter((i) => picked(i) > 0).length;
    all.checked = can.length > 0 && on === can.length;
    all.indeterminate = on > 0 && on < can.length;
    all.disabled = can.length === 0;
  }

  // Đổi số lượng của một SKU ở mọi nơi đang hiện nó: dòng trong danh sách, khung giải thích, phiếu.
  function set(sku, quantity, update = true) {
    const value = Math.min(1000000, Math.max(0, Math.round(Number(quantity) || 0)));
    if (value > 0) draft.picks.set(sku, value); else draft.picks.delete(sku);
    if (!update) return;
    refresh(sku);
    total();
  }

  const hint = (i) => {
    const a = advised(i), q = picked(i);
    if (a === 0 && q === 0) return noDemand(i) ? 'chưa tính được' : 'chưa cần đặt';
    if (q === a) return `đề xuất ${num(a)}`;
    return [h('span', { class: 'edited' }, a ? `đã sửa, đề xuất ${num(a)}` : 'tự thêm'), ' · ',
      h('button', { class: 'link', type: 'button', onclick: (e) => { e.stopPropagation(); set(i.sku, a); } }, a ? 'khôi phục' : 'bỏ')];
  };

  function refresh(sku) {
    const i = bySku.get(sku), row = list.querySelector(`tr[data-key="${CSS.escape(sku)}"]`);
    if (row) {
      const box = row.querySelector('input[type=checkbox]'), qty = row.querySelector('input.qty');
      box.checked = picked(i) > 0;
      if (document.activeElement !== qty) qty.value = String(picked(i));
      fill(row.querySelector('.hint'), hint(i));
      row.classList.toggle('off', picked(i) === 0);
    }
    if (sku === filter.current && panel.qty) {
      if (document.activeElement !== panel.qty) panel.qty.value = String(picked(i));
      fill(panel.value, worth(i));
      fill(panel.state, inBasket(i));
    }
  }

  // ───────── Danh sách ─────────
  const COLUMNS = [
    { label: all, cell: (i) => h('input', { type: 'checkbox', checked: picked(i) > 0, 'aria-label': `Đưa ${i.product_name} vào phiếu`, onchange: (e) => set(i.sku, e.target.checked ? (advised(i) || 1) : 0) }) },
    { label: 'Sản phẩm', main: true, sort: (i) => i.product_name, cell: (i) => h('span', {}, h('b', { class: 'name' }, i.product_name),
      h('span', { class: 'sub id' }, `${i.sku} · ${i.abc_class === NO_CLASS ? 'chưa phân nhóm' : `nhóm ${i.abc_class}${i.xyz_class ?? ''}`}`),
      h('span', { class: 'line-tag' }, tag(i.urgency, tone(i.urgency))),
      // Điện thoại ẩn cột hạn đặt, nên hạn hiện ngay dưới tên.
      advised(i) > 0 && i.order_by_date && h('span', { class: 'phone' }, `Đặt trước ${day(i.order_by_date)}`, late(i) > 0 ? `, trễ ${num(late(i))} ngày` : '')) },
    { label: 'Tồn so với điểm đặt', wide: true, sort: (i) => (i.reorder_point > 0 ? i.on_hand / i.reorder_point : null), cell: (i) => bullet(i) },
    { label: 'Đặt trước', wide: true, sort: (i) => (advised(i) ? i.order_by_date : null), cell: (i) => (advised(i) && i.order_by_date ? h('span', {}, day(i.order_by_date), deadline(i)) : h('span', { class: 'muted' }, '–')) },
    { label: 'Số lượng', num: true, sort: picked, cell: (i) => h('span', {}, h('input', { type: 'number', class: 'qty', min: '0', max: '1000000', step: '1', inputmode: 'numeric', value: String(picked(i)), 'aria-label': `Số lượng đặt của ${i.product_name}`,
      oninput: (e) => set(i.sku, e.target.value), onchange: (e) => { e.target.value = String(picked(i)); } }), h('span', { class: 'sub hint' }, hint(i))) }];

  function choose(sku, { scroll = false } = {}) {
    filter.current = sku;
    for (const row of list.querySelectorAll('tr.on')) row.classList.remove('on');
    const row = list.querySelector(`tr[data-key="${CSS.escape(sku)}"]`);
    row?.classList.add('on');
    row?.scrollIntoView({ block: 'nearest' });
    explain();
    if (scroll && matchMedia(STACKED).matches) why.scrollIntoView({ behavior: 'smooth', block: 'start' });
  }

  // Phím ↑ ↓ chuyển sản phẩm khi con trỏ đang ở một dòng của danh sách.
  list.addEventListener('keydown', (e) => {
    if (!['ArrowDown', 'ArrowUp'].includes(e.key) || !e.target.matches('tr.pick')) return;
    const next = e.key === 'ArrowDown' ? e.target.nextElementSibling : e.target.previousElementSibling;
    if (!next) return;
    e.preventDefault();
    next.focus();
    choose(next.dataset.key);
  });

  function draw() {
    const pool = filter.scope === 'need' ? need : items, narrowed = Boolean(filter.abc || filter.text.trim());
    const fits = (i) => (!filter.abc || i.abc_class === filter.abc) && matches(filter.text, i.product_name, i.sku, i.category);
    shown = pool.filter(fits);
    const elsewhere = shown.length ? 0 : items.filter(fits).length;
    fill(count, `${narrowed ? `${num(shown.length)} trong ${num(pool.length)}` : num(shown.length)} SKU. Bấm một dòng để xem lý do; dùng phím ↑ ↓ để chuyển nhanh. `,
      narrowed && h('button', { class: 'link', type: 'button', onclick: () => { filter.abc = ''; filter.text = ''; tools(); draw(); } }, 'Bỏ lọc'));
    if (!shown.some((i) => i.sku === filter.current)) filter.current = shown[0]?.sku ?? null;
    total();
    if (elsewhere) fill(list, h('p', {}, `${num(elsewhere)} SKU khớp nhưng chưa cần đặt. `, h('button', { class: 'link', type: 'button', onclick: () => { filter.scope = 'all'; tools(); draw(); } }, 'Xem trong tất cả SKU')));
    else fill(list, table(COLUMNS, shown, { order: filter.order, tall: 'var(--desk-h)', key: (i) => i.sku, selected: (i) => i.sku === filter.current,
      onpick: (i) => { if (i.sku !== filter.current) choose(i.sku, { scroll: true }); }, none: narrowed ? 'Không có SKU nào khớp bộ lọc.' : 'Không có SKU nào cần đặt.' }));
    for (const row of list.querySelectorAll('tr[data-key]')) row.classList.toggle('off', picked(bySku.get(row.dataset.key)) === 0);
    explain();
  }

  const tools = () => fill(controls,
    h('label', { class: 'field', style: { flex: '1 1 260px', maxWidth: '420px' } }, 'Tìm sản phẩm',
      h('input', { type: 'search', value: filter.text, placeholder: 'Tên, mã SKU hoặc ngành hàng', autocomplete: 'off', spellcheck: 'false', oninput: (e) => { filter.text = e.target.value; draw(); } })),
    h('div', { class: 'field' }, h('span', {}, 'Nhóm ABC'), segmented('Nhóm ABC', [['', 'Tất cả'], ['A', 'A'], ['B', 'B'], ['C', 'C'], ...(items.some((i) => i.abc_class === NO_CLASS) ? [[NO_CLASS, 'Chưa phân']] : [])], filter.abc, (v) => { filter.abc = v; draw(); })),
    h('div', { class: 'field' }, h('span', {}, 'Phạm vi'), segmented('Phạm vi', [['need', `Cần đặt (${num(need.length)})`], ['all', `Tất cả (${num(items.length)})`]], filter.scope, (v) => { filter.scope = v; setQuery({ 'pham-vi': v === 'all' ? 'tat-ca' : '' }); draw(); })));

  // ───────── Khung giải thích ─────────
  const worth = (i) => (picked(i) > 0 ? ['Thành tiền khoảng ', h('b', {}, money(picked(i) * (i.price ?? 0))), ` theo giá bán ${money(i.price)}/sản phẩm.`] : 'Sản phẩm này chưa có trong phiếu.');
  const inBasket = (i) => (picked(i) === advised(i) ? (advised(i) ? tag('Đúng đề xuất', 'ok') : null) : tag(picked(i) ? 'Đã sửa số lượng' : 'Đã bỏ khỏi phiếu', 'warn'));

  // Câu kết luận bằng lời, đọc trước khi xem phép tính.
  function verdict(i) {
    const stock = i.on_hand ?? 0, rop = Math.round(i.reorder_point ?? 0), ss = Math.round(i.safety_stock ?? 0), gap = late(i);
    if (noDemand(i)) return h('div', { class: 'note verdict' }, 'Sản phẩm chưa có lịch sử bán và chưa có dự báo, nên hệ thống không tự đề xuất. Nếu vẫn muốn nhập, hãy tự điền số lượng.');
    const state = { CRITICAL: `Tồn hiện có ${num(stock)}${stock <= 0 ? ' (đã hết hàng)' : ''}, thấp hơn cả mức tồn an toàn ${num(ss)}.`,
      REORDER: `Tồn hiện có ${num(stock)} đã chạm điểm đặt hàng ${num(rop)}.`,
      OK: `Tồn hiện có ${num(stock)} còn trên điểm đặt hàng ${num(rop)}, chưa cần đặt.` }[i.action_status] ?? i.reason;
    const timing = advised(i) > 0 && i.order_by_date && [
      stock > 0 && i.projected_stockout_date ? ` Với khoảng ${rate(i.avg_daily_demand)} sản phẩm bán mỗi ngày, hàng dự kiến hết vào ${day(i.projected_stockout_date, true)}.` : '',
      ` Hàng mới về sau ${num(i.lead_time_days)} ngày nên phải đặt trước ${day(i.order_by_date, true)}`,
      gap > 0 ? `, đã trễ ${num(gap)} ngày: đặt càng sớm càng bớt ngày thiếu hàng.` : gap === 0 ? ', tức là hôm nay.' : `, còn ${num(-gap)} ngày.`];
    return h('div', { class: `note verdict ${tone(i.urgency)}` }, state, timing);
  }

  // Thanh chia phần: nhu cầu lúc chờ hàng + tồn an toàn = điểm đặt; + dự trữ 7 ngày = mức mục tiêu; vạch đen là tồn hiện có.
  function parts(i) {
    const stock = Math.max(0, i.on_hand ?? 0), rop = Math.round(i.reorder_point ?? 0), ss = Math.round(i.safety_stock ?? 0), target = Math.round(i.order_up_to ?? 0);
    const pieces = [{ name: 'Nhu cầu lúc chờ hàng', value: rop - ss, color: 'var(--single)' }, { name: 'Tồn an toàn', value: ss, color: 'var(--brand-soft)' }, { name: 'Dự trữ thêm 7 ngày', value: target - rop, color: 'var(--sky)' }].filter((p) => p.value > 0);
    const max = Math.max(target, stock, 1), at = (v) => `${(100 * v) / max}%`;
    const text = `${pieces.map((p) => `${p.name} ${num(p.value)}`).join(', ')}; tồn hiện có ${num(stock)}`;
    return h('figure', { class: 'parts' },
      h('div', { class: 'parts-bar', role: 'img', 'aria-label': text, title: text }, pieces.map((p) => h('i', { style: { width: at(p.value), background: p.color } })),
        h('b', { style: { left: `min(${at(stock)}, calc(100% - 2px))` } })),
      h('figcaption', {}, pieces.map((p) => h('span', {}, h('i', { style: { background: p.color } }), `${p.name} ${num(p.value)}`)), h('span', { class: 'mark' }, h('i', {}), `Tồn hiện có ${num(stock)}`)));
  }

  // Một dòng của phép tính: dấu, tên (kèm giải thích nhỏ), giá trị.
  const step = (op, name, value, note, strong) => [h('span', { class: 'op' + (strong ? ' total' : '') }, op), h('span', { class: strong ? 'total' : '' }, name), h('span', { class: 'v' + (strong ? ' total' : '') }, value), note && h('small', {}, note)];

  function explain() {
    panel = {};
    const i = bySku.get(filter.current);
    if (!i) return fill(why, h('p', { class: 'muted' }, 'Chọn một sản phẩm trong danh sách để xem vì sao hệ thống đề xuất.'));
    const stock = i.on_hand ?? 0, rop = Math.round(i.reorder_point ?? 0), ss = Math.round(i.safety_stock ?? 0), target = Math.round(i.order_up_to ?? 0), a = advised(i);
    const level = `mức phục vụ ${num((i.service_level ?? 0) * 100)}%${i.abc_class && i.abc_class !== NO_CLASS ? ` cho nhóm ${i.abc_class}` : ''}`;
    const lead = `${num(i.lead_time_days)} ngày chờ hàng${i.lead_time_defaulted ? ' (chưa khai báo, dùng mặc định)' : ''}`;
    const index = shown.findIndex((x) => x.sku === i.sku);
    const qty = h('input', { type: 'number', class: 'qty big', min: '0', max: '1000000', step: '1', inputmode: 'numeric', value: String(picked(i)), 'aria-label': `Số lượng đặt của ${i.product_name}`,
      oninput: (e) => set(i.sku, e.target.value), onchange: (e) => { e.target.value = String(picked(i)); } });
    const quick = (text, value) => h('button', { class: 'btn tiny', type: 'button', onclick: () => { set(i.sku, value); qty.value = String(picked(i)); } }, text);
    const minimum = Math.max(0, rop - stock);
    panel = { qty, value: h('p', { class: 'small' }, worth(i)), state: h('span', {}, inBasket(i)) };

    fill(why,
      h('div', { class: 'why-head' },
        h('div', {}, h('h2', {}, i.product_name), h('p', { class: 'small muted id' }, `${i.sku} · ${i.category ?? 'chưa rõ ngành hàng'} · ${i.abc_class === NO_CLASS ? 'chưa phân nhóm' : `nhóm ${i.abc_class}${i.xyz_class ?? ''}`}`)),
        tag(i.urgency, tone(i.urgency))),
      verdict(i),
      !noDemand(i) && [
        h('h3', {}, 'Khi nào cần đặt: điểm đặt hàng'),
        parts(i),
        h('div', { class: 'calc' },
          step('', `Nhu cầu trong ${lead}`, num(rop - ss), source(i)),
          step('+', 'Tồn an toàn', num(ss), `Phòng khi bán nhiều hơn dự kiến; ${level}, độ dao động ${rate(i.sigma_daily)} sản phẩm/ngày.`),
          step('=', 'Điểm đặt hàng', num(rop), `Tồn hiện có ${num(stock)} ${stock <= rop ? '≤' : '>'} ${num(rop)}: ${stock <= rop ? 'cần đặt thêm.' : 'chưa cần đặt.'}`, true)),
        h('h3', {}, a > 0 ? 'Đặt bao nhiêu: số lượng đề xuất' : 'Khi tồn chạm điểm đặt hàng'),
        h('div', { class: 'calc' },
          step('', 'Điểm đặt hàng', num(rop)),
          step('+', 'Dự trữ thêm 7 ngày bán', num(target - rop), `Khoảng ${rate(i.avg_daily_demand)} sản phẩm/ngày × 7, để không phải đặt lại ngay sau khi hàng về.`),
          step('=', 'Mức tồn mục tiêu', num(target), null, true),
          a > 0 && [step('−', 'Tồn hiện có', num(stock)), step('=', 'Đề xuất đặt', num(a), null, true)]),
        a === 0 && h('p', { class: 'small muted' }, `Khi tồn giảm xuống ${num(rop)}, hệ thống sẽ đề xuất đặt đủ lên ${num(target)}.`)],
      h('h3', {}, 'Số lượng đưa vào phiếu'),
      h('div', { class: 'qtybox' }, qty, panel.state),
      h('div', { class: 'row quick' }, a > 0 && quick(`Theo đề xuất (${num(a)})`, a), a > 0 && minimum > 0 && minimum < a && quick(`Chỉ đủ điểm đặt (${num(minimum)})`, minimum),
        picked(i) > 0 && quick('Bỏ khỏi phiếu', 0)),
      panel.value,
      h('dl', { class: 'facts' },
        h('div', {}, h('dt', {}, 'Tồn kho cập nhật'), h('dd', { class: i.inventory_age_days > 2 ? 'warn-text' : '' }, i.inventory_age_days > 0 ? `${num(i.inventory_age_days)} ngày trước` : 'hôm nay')),
        h('div', {}, h('dt', {}, 'Thời gian chờ hàng'), h('dd', {}, `${num(i.lead_time_days)} ngày${i.lead_time_defaulted ? ' (mặc định)' : ''}`)),
        h('div', {}, h('dt', {}, 'Dự báo bán 7 ngày tới'), h('dd', {}, i.forecast_next_7d === null || i.forecast_next_7d === undefined ? 'chưa có' : num(i.forecast_next_7d))),
        h('div', {}, h('dt', {}, 'Giá bán'), h('dd', {}, money(i.price)))),
      h('div', { class: 'row between why-nav' },
        h('a', { href: productHref(i.sku) }, 'Xem bán hàng và dự báo của sản phẩm →'),
        h('div', { class: 'row' },
          h('button', { class: 'btn tiny', type: 'button', disabled: index <= 0, 'aria-label': 'Sản phẩm trước', onclick: () => choose(shown[index - 1].sku) }, '↑ Trước'),
          h('button', { class: 'btn tiny', type: 'button', disabled: index < 0 || index >= shown.length - 1, 'aria-label': 'Sản phẩm sau', onclick: () => choose(shown[index + 1].sku) }, 'Sau ↓'))),
      h('button', { class: 'link back', type: 'button', onclick: () => list.querySelector('tr.on')?.focus() }, '↑ Về danh sách'));
  }

  // ───────── Hai biểu đồ phía dưới (giữ như cũ) ─────────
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
    h('section', { class: 'card orders-card' }, controls, count, h('div', { class: 'desk' }, h('div', { class: 'desk-list' }, list), why), basket),
    h('div', { class: 'grid g2' },
      card('Hạn đặt hàng', 'Số SKU phải đặt trước mỗi ngày', deadlines.length ? columns(deadlines, [{ key: 'skus', name: 'SKU', color: 'var(--single)' }], { height: 210, format: num, every: 1, label: 'Số SKU theo hạn đặt hàng', extra: (d) => [{ value: money(d.slot.value), name: 'theo giá bán' }, ...d.slot.names.slice(0, 3).map((n) => ({ value: '', name: n }))] }) : h('p', { class: 'muted' }, 'Không có SKU nào cần đặt.')),
      card('Số SKU cần đặt qua các lần đánh giá', 'Mỗi ngày hệ thống đánh giá một lần', columns(history, LEVELS, { height: 210, format: num, every: 1, label: 'Số SKU cần đặt theo ngày đánh giá' }))));
  tools();
  draw();
}
