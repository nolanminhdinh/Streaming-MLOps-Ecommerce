// Tiện ích dùng chung: gọi API, dựng DOM an toàn (chỉ textContent), định dạng kiểu Việt Nam.

let session = null;

async function ensureSession(refresh = false) {
  if (!session || refresh) session = await (await fetch('/api/session')).json();
  return session;
}

export async function api(path, { method = 'GET', body, form } = {}) {
  const send = async () => {
    const headers = {};
    if (method !== 'GET') headers['X-Portal-Token'] = (await ensureSession()).token;
    if (body !== undefined) headers['Content-Type'] = 'application/json';
    return fetch(path, { method, headers, body: form ?? (body === undefined ? undefined : JSON.stringify(body)) });
  };
  let response;
  try {
    response = await send();
    // Cổng khởi động lại thì mã phiên đổi: lấy mã mới rồi thử lại đúng một lần.
    if (response.status === 403 && method !== 'GET') { await ensureSession(true); response = await send(); }
  } catch {
    throw new Error('Mất kết nối tới cổng điều hành. Kiểm tra dịch vụ portal đã chạy chưa.');
  }
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw Object.assign(new Error(data.error || data.data?.detail || `Lỗi ${response.status}`), { status: response.status, data });
  return data;
}

export const grafanaUrl = async () => (await ensureSession()).grafana;

export function h(tag, attrs = {}, ...children) {
  const svg = ['svg', 'g', 'path', 'rect', 'line', 'circle', 'text', 'polyline'].includes(tag);
  const node = svg ? document.createElementNS('http://www.w3.org/2000/svg', tag) : document.createElement(tag);
  for (const [key, value] of Object.entries(attrs ?? {})) {
    if (value === undefined || value === null || value === false) continue;
    if (key.startsWith('on')) node.addEventListener(key.slice(2), value);
    else if (key === 'class') node.setAttribute('class', value);
    else if (key === 'style' && typeof value === 'object') Object.assign(node.style, value);
    else if (key in node && !svg && typeof value !== 'string') node[key] = value;
    else node.setAttribute(key, value === true ? '' : value);
  }
  node.append(...children.flat(Infinity).filter((c) => c !== null && c !== undefined && c !== false));
  return node;
}

export const $ = (selector, root = document) => root.querySelector(selector);
export const fill = (node, ...children) => { node.replaceChildren(...children.flat(Infinity).filter(Boolean)); return node; };

// ───────── Định dạng ─────────
const vi = (options) => new Intl.NumberFormat('vi-VN', options);
const whole = vi({ maximumFractionDigits: 0 }), one = vi({ maximumFractionDigits: 1 }), two = vi({ maximumFractionDigits: 2 });
const missing = (v) => v === null || v === undefined || Number.isNaN(Number(v));

export const num = (v) => (missing(v) ? '–' : whole.format(v));
export const dec = (v, digits = 1) => (missing(v) ? '–' : (digits === 2 ? two : one).format(v));
// Nhãn trục cho số nhỏ: giữ hai chữ số có nghĩa để các vạch không cùng hiện 0.
export const fine = (v) => (v === 0 ? '0' : v.toLocaleString('vi-VN', Math.abs(v) < 1 ? { maximumSignificantDigits: 2 } : { maximumFractionDigits: 1 }));
export const pct = (v, digits = 1) => (missing(v) ? '–' : dec(v, digits) + '%');
export function money(v) {
  if (missing(v)) return '–';
  const size = Math.abs(v);
  if (size >= 1e9) return two.format(v / 1e9) + ' tỷ ₫';
  if (size >= 1e6) return one.format(v / 1e6) + ' triệu ₫';
  if (size >= 1e3) return whole.format(v / 1e3) + ' nghìn ₫';
  return whole.format(v) + ' ₫';
}
export function seconds(v) {
  if (missing(v)) return '–';
  if (v === 0) return '0 giây';
  if (v < 1) return num(v * 1000) + ' ms';
  if (v < 90) return dec(v) + ' giây';
  if (v < 5400) return num(v / 60) + ' phút';
  if (v < 172800) return num(v / 3600) + ' giờ';
  return num(v / 86400) + ' ngày';
}
// Chuỗi "YYYY-MM-DD" là ngày nghiệp vụ: tách tay để trình duyệt không hiểu thành 0 giờ UTC.
export const day = (v, year = false) => { if (!v) return '–'; const [y, m, d] = String(v).slice(0, 10).split('-'); return `${d}/${m}${year ? '/' + y : ''}`; };
export const toDate = (v) => (typeof v === 'number' ? new Date(v * 1000) : new Date(v));
export const clock = (v) => (v ? toDate(v).toLocaleTimeString('vi-VN', { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '–');
export const stamp = (v) => { if (!v) return 'chưa có'; const t = toDate(v), p = (n) => String(n).padStart(2, '0'); return `${p(t.getDate())}/${p(t.getMonth() + 1)} ${p(t.getHours())}:${p(t.getMinutes())}`; };
export const ago = (v) => (v ? seconds(Math.max(0, (Date.now() - toDate(v)) / 1000)) + ' trước' : 'chưa có');
export const platformName = (p) => ({ shopee: 'Shopee', tiktok: 'TikTok Shop', inventory: 'Tồn kho' }[p] ?? p ?? 'Không rõ');
export const algorithmName = (a) => ({ naive: 'Naive', seasonal_naive: 'Seasonal Naive', moving_average: 'Trung bình trượt', ridge: 'Ridge', lightgbm: 'LightGBM' }[String(a).toLowerCase()] ?? a ?? '–');

// ───────── Thành phần nhỏ ─────────
export const tag = (text, tone = '') => h('span', { class: `tag ${tone}` }, text);
export const card = (title, side, ...body) => h('section', { class: 'card' }, title && h('header', {}, h('h2', {}, title), side && (typeof side === 'string' ? h('span', {}, side) : side)), ...body);
export const stat = (label, value, sub, word) => h('div', { class: 'stat' }, h('div', { class: 'label' }, label), h('div', { class: 'value' + (word ? ' word' : '') }, value), sub && h('div', { class: 'delta' }, sub));
// Một dải số liệu trong cùng một khung. items = [{ label, value, sub, word }]
export const strip = (...items) => h('div', { class: 'strip' }, items.filter(Boolean).map((i) => stat(i.label, i.value, i.sub, i.word)));
export const skeleton = () => h('div', { class: 'skeleton', role: 'status', 'aria-label': 'Đang tải' }, h('i', { style: { width: '320px', height: '34px' } }), h('i', { style: { height: '104px' } }), h('div', {}, h('i', { style: { height: '400px' } }), h('i', { style: { height: '400px' } })));
export const empty = (title, text, ...actions) => h('div', { class: 'empty' }, h('b', {}, title), text, actions.length > 0 && h('div', { class: 'row', style: { justifyContent: 'center', marginTop: '12px' } }, actions));
export const head = (title, text, ...actions) => h('div', { class: 'head' }, h('div', {}, h('h1', {}, title), text && h('p', {}, text)), actions.length > 0 && h('div', { class: 'row' }, actions));

// Tìm không phân biệt hoa thường và dấu tiếng Việt: "noi chien" khớp "Nồi chiên".
const fold = (text) => String(text ?? '').normalize('NFD').replace(/\p{M}/gu, '').replace(/đ/gi, 'd').toLowerCase();
export const matches = (search, ...texts) => { const all = fold(texts.join(' ')); return fold(search).split(/\s+/).every((word) => all.includes(word)); };

// Bộ lọc nằm trên địa chỉ trang để tải lại, quay lại hoặc gửi liên kết vẫn đúng màn hình đang xem.
export function setQuery(values) {
  const url = new URLSearchParams();
  for (const [key, value] of Object.entries(values)) if (value !== '' && value !== null && value !== undefined) url.set(key, value);
  const text = url.toString();
  history.replaceState(null, '', location.hash.split('?')[0] + (text ? '?' + text : ''));
}

export const productHref = (sku) => '#/san-pham/' + encodeURIComponent(sku);
export const URGENCY_TONE = { 'Đặt ngay': 'bad', 'Đặt trong tuần': 'warn', 'Chưa cần đặt': 'ok' };

// Giá trị trống luôn nằm cuối, dù xếp tăng hay giảm.
function compare(x, y, desc) {
  const gone = (v) => v === null || v === undefined;
  if (gone(x) || gone(y)) return gone(x) - gone(y);
  return (desc ? -1 : 1) * (typeof x === 'string' ? x.localeCompare(y, 'vi', { numeric: true }) : x - y);
}

// Cột có `sort` (hàm lấy giá trị so sánh) thì bấm tiêu đề để sắp xếp. Truyền `order` để giữ lựa chọn khi dựng lại bảng.
// `key(row)` gắn mã cho từng dòng (data-key) để trang cập nhật đúng một dòng mà không vẽ lại cả bảng.
// `tall` là chiều cao tối đa của khung cuộn: số (px) hoặc chuỗi CSS như 'calc(100vh - 200px)'.
export function table(columns, rows, { onpick, selected, none = 'Chưa có dữ liệu', order = {}, tall, key } = {}) {
  if (!rows.length) return h('p', { class: 'muted' }, none);
  const kind = (c) => [c.num && 'num', c.wide && 'wide', c.roomy && 'roomy', c.main && 'main'].filter(Boolean).join(' ') || null;
  const titles = h('tr', {}), body = h('tbody', {});
  const arrange = (c, index) => {
    order.desc = c.label === order.by ? !order.desc : Boolean(c.num);
    order.by = c.label;
    draw();
    titles.children[index].firstChild.focus();
  };
  const draw = () => {
    const by = columns.find((c) => c.sort && c.label === order.by);
    fill(titles, columns.map((c, i) => h('th', { class: kind(c), 'aria-sort': c === by ? (order.desc ? 'descending' : 'ascending') : null }, !c.sort ? c.label
      : h('button', { type: 'button', onclick: () => arrange(c, i) }, c.label, h('i', { 'aria-hidden': 'true' }, c !== by ? '↕' : order.desc ? '↓' : '↑')))));
    fill(body, (by ? [...rows].sort((a, b) => compare(by.sort(a), by.sort(b), order.desc)) : rows).map((row) => h('tr', {
      class: [onpick && 'pick', selected?.(row) && 'on'].filter(Boolean).join(' ') || null, tabindex: onpick ? 0 : null, 'data-key': key?.(row),
      onclick: onpick && (() => onpick(row)), onkeydown: onpick && ((e) => { if (e.key === 'Enter') onpick(row); }),
    }, columns.map((c) => h('td', { class: kind(c) }, c.cell(row) ?? '–')))));
  };
  draw();
  return h('div', { class: tall ? 'scroll tall' : 'scroll', style: tall && { maxHeight: typeof tall === 'number' ? tall + 'px' : tall } }, h('table', {}, h('thead', {}, titles), body));
}

export function segmented(label, options, value, onchange) {
  const group = h('div', { class: 'seg', role: 'group', 'aria-label': label });
  const draw = () => fill(group, options.map(([key, text]) => h('button', { type: 'button', 'aria-pressed': String(key === value), onclick: () => { if (key !== value) { value = key; draw(); onchange(key); } } }, text)));
  draw();
  return group;
}

export function tabs(items, current, onchange) {
  const bar = h('div', { class: 'tabs', role: 'tablist' });
  const draw = () => fill(bar, items.map(([key, text]) => h('button', { type: 'button', role: 'tab', 'aria-selected': String(key === current), onclick: () => { if (key !== current) { current = key; draw(); onchange(key); } } }, text)));
  draw();
  return bar;
}

export function toast(text, bad = false) {
  const node = h('div', { class: bad ? 'bad' : '' }, text);
  $('#toasts').append(node);
  setTimeout(() => node.remove(), bad ? 9000 : 5000);
}

// Nút chạy tác vụ: khóa trong lúc chờ, báo lỗi bằng câu máy chủ trả về.
export function action(text, run, { main, danger, tiny } = {}) {
  const button = h('button', { type: 'button', class: ['btn', main && 'main', danger && 'danger', tiny && 'tiny'].filter(Boolean).join(' ') }, text);
  button.addEventListener('click', async () => {
    button.disabled = true;
    try { await run(button); } catch (error) { toast(error.message, true); } finally { button.disabled = false; }
  });
  return button;
}

export function dialog(title, build) {
  const box = h('dialog', { 'aria-label': title });
  const close = () => box.close();
  box.append(h('div', {}, h('div', { class: 'row between' }, h('h2', {}, title), h('button', { class: 'btn tiny', type: 'button', onclick: close }, 'Đóng')), build(close)));
  box.addEventListener('close', () => box.remove());
  document.body.append(box);
  box.showModal();
  return close;
}

export async function copy(text) {
  try { await navigator.clipboard.writeText(text); toast('Đã chép'); } catch { toast('Trình duyệt chặn sao chép. Hãy bôi đen rồi chép tay.', true); }
}

// Mỗi trang đăng ký việc lặp qua đây; rời trang là dừng hết.
export function ticker(signal, run, ms) {
  let busy = false;
  const go = async () => {
    if (busy || signal.aborted || document.hidden) return;
    busy = true;
    try { await run(); } catch (error) { if (!signal.aborted) console.warn(error); } finally { busy = false; }
  };
  const id = setInterval(go, ms);
  signal.addEventListener('abort', () => clearInterval(id));
  return go();
}

export const hideTipOnScroll = (hide) => addEventListener('scroll', hide, { passive: true, capture: true });
