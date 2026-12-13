// Trang Giám sát (#/giam-sat): chỉ số Prometheus, dashboard Grafana vẽ lại trên cổng, cảnh báo và ô truy vấn PromQL.
// API: /api/monitoring/*.
import { action, ago, algorithmName, api, card, clock, dec, fill, fine, grafanaUrl, h, head, num, seconds, segmented, skeleton, stamp, stat, table, tabs, tag, ticker } from './core.js';
import { lines, split } from './charts.js';

const LEVELS = { 'Nguy cấp': ['var(--bad-mark)', '#fff'], 'Cần đặt': ['var(--warn-mark)', '#191919'], 'Ổn định': ['#0a7d1c', '#fff'] };

const TABS = [['chi-so', 'Chỉ số chính'], ['grafana', 'Dashboard Grafana'], ['canh-bao', 'Cảnh báo'], ['truy-van', 'Truy vấn Prometheus']];
const RANGES = [['15m', '15 phút'], ['1h', '1 giờ'], ['6h', '6 giờ'], ['24h', '24 giờ'], ['7d', '7 ngày']];
const GAP = { '15m': 60, '1h': 120, '6h': 480, '24h': 2400, '7d': 14400 };
let range = '1h';

const unit = (u) => ({ s: seconds, '/s': (v) => dec(v, 2) + '/giây', reqps: (v) => dec(v, 2) + '/giây', percentunit: (v) => dec(v * 100) + '%', d: (v) => num(v) + ' ngày', x: (v) => dec(v) + ' lần' }[u] ?? ((v) => dec(v, 2)));
const axis = (u) => ({ s: (v) => (v !== 0 && v < 1 ? num(v * 1000) + ' ms' : dec(v) + ' s'), percentunit: (v) => dec(v * 100) + '%' }[u] ?? fine);
const xLabel = (at, full) => (full || ['24h', '7d'].includes(range) ? stamp(at) : clock(at).slice(0, 5));
const plot = (panel, data, height) => lines(panel.series.map((s) => ({ name: s.name, points: s.points })), {
  height, format: unit(panel.unit), axis: axis(panel.unit), xLabel, label: panel.title, start: data.start, end: data.end, gap: GAP[range],
  ref: panel.threshold ? { value: panel.threshold, label: panel.threshold_label } : undefined });

function withRange(root, signal, path, draw) {
  const body = h('div', {}), updated = h('span', { class: 'small muted' });
  const load = async () => {
    body.classList.add('loading');
    try {
      const data = await api(`${path}?range=${range}`);
      if (signal.aborted) return;
      fill(body, draw(data)); updated.textContent = `Cập nhật ${clock(Date.now() / 1000)}, tự làm mới mỗi 15 giây`;
    } finally { body.classList.remove('loading'); }
  };
  fill(root, h('div', { class: 'row between', style: { marginBottom: '16px' } }, segmented('Khoảng thời gian', RANGES, range, (v) => { range = v; load(); }), updated), body);
  // Không vẽ lại khi người xem đang rê chuột trên biểu đồ.
  return ticker(signal, () => (body.matches(':hover') && body.childNodes.length ? null : load()), 15000);
}

// Trị số hiện tại đứng trước biểu đồ: nhìn là biết đang tốt hay xấu, rồi mới đọc diễn biến.
function latest(p) {
  const main = p.series[0]?.points ?? [];
  if (!main.length) return null;
  const now = main.at(-1)[1], peak = Math.max(...main.map((x) => x[1])), good = now < p.threshold;
  return h('div', { class: 'reading' }, h('b', {}, unit(p.unit)(now)), p.threshold ? tag(good ? 'Trong ngưỡng' : 'Vượt ngưỡng', good ? 'ok' : 'bad') : null, h('span', { class: 'small muted' }, `${p.series.length > 1 ? `${p.series[0].name}. ` : ''}Cao nhất trong khoảng xem: ${unit(p.unit)(peak)}`));
}

async function metrics(root, signal) {
  const tiles = h('div', { class: 'tiles', role: 'group', 'aria-label': 'Trạng thái dịch vụ' }), charts = h('div', {});
  fill(root, tiles, charts);
  ticker(signal, async () => {
    const { services } = await api('/api/services');
    if (!signal.aborted) fill(tiles, services.map((s) => h(s.link ? 'a' : 'div', { class: s.ok ? '' : 'down', href: s.link, target: s.link ? '_blank' : null, rel: s.link ? 'noopener' : null, title: s.note + (s.link ? '. Bấm để mở' : '') },
      h('span', { class: `dot ${s.ok ? 'ok' : 'bad'}` }), s.name, s.ok ? h('span', { class: 'sr' }, 'hoạt động') : h('small', {}, `Sự cố${s.error ? `: ${s.error}` : ''}`))));
  }, 20000);
  await withRange(charts, signal, '/api/monitoring/panels', (data) => h('div', { class: 'grid g2' }, data.panels.map((p) => card(p.title, p.note, latest(p), plot(p, data, 180)))));
}

async function grafana(root, signal) {
  const link = await grafanaUrl();
  await withRange(root, signal, '/api/monitoring/dashboard', (data) => h('div', {},
    h('p', { class: 'small muted', style: { marginBottom: '16px' } }, 'Các panel của dashboard Grafana trong dự án, vẽ lại từ cùng truy vấn Prometheus. ', h('a', { href: link, target: '_blank', rel: 'noopener' }, 'Mở Grafana'), ' để chỉnh sửa dashboard, cần đăng nhập.'),
    data.sections.map((s) => h('section', { style: { marginBottom: '26px' } }, h('h2', { style: { marginBottom: '12px' }, title: 'Trong Grafana: ' + s.source }, s.title), s.note && h('p', { class: 'small muted', style: { margin: '-8px 0 12px' } }, s.note),
      group(s.panels.filter((p) => p.type === 'stat'), (found) => (found.length === 6 ? 'grid g3' : 'grid fit'), reading),
      group(s.panels.filter((p) => p.type !== 'stat'), () => 'grid fit wide', (p) => card(p.title, null, p.type === 'share' ? share(p) : plot(p, data, 180)))))));
}

const group = (panels, shape, draw) => panels.length > 0 && h('div', { class: shape(panels) }, panels.map(draw));

// Một ô số: giá trị có nghĩa riêng (0/1, -1) hiện bằng chữ, nhãn mô hình hiện tên thuật toán.
function reading(p) {
  const shown = (x) => {
    const v = x?.points.at(-1)?.[1], info = /^(\w+) \((\w+) (v\d+)\)$/.exec(x?.name ?? '');
    if (v === undefined) return ['Chưa có', true];
    if (info) return [`${algorithmName(info[1])} ${info[3]} (${info[2]})`, true];
    return p.mappings[v] ? [p.mappings[v], true] : [unit(p.unit)(v), false];
  };
  return h('div', { class: 'card', title: 'Trong Grafana: ' + p.source }, (p.series.length ? p.series : [null]).map((x) => { const [text, word] = shown(x); return stat(p.series.length > 1 ? `${p.title}: ${x.name}` : p.title, text, p.note, word); }));
}

function share(p) {
  const parts = p.series.map((x) => ({ name: x.name, value: x.points.at(-1)?.[1] ?? 0, color: LEVELS[x.name]?.[0] ?? '#8a91a5', ink: LEVELS[x.name]?.[1] }));
  return parts.some((x) => x.value > 0) ? split(parts, (v) => `${num(v)} SKU`) : h('p', { class: 'muted' }, 'Chưa có số đo.');
}

function alerts(root, signal) {
  const TONE = { firing: ['Đang báo', 'bad'], pending: ['Chờ xác nhận', 'warn'], inactive: ['Bình thường', 'ok'] };
  return ticker(signal, async () => {
    const data = await api('/api/monitoring/alerts');
    if (signal.aborted) return;
    const firing = data.rules.filter((r) => r.state === 'firing');
    fill(root, h('div', { class: `note ${firing.length ? 'bad' : 'ok'}`, style: { marginBottom: '18px' } }, firing.length ? [h('b', {}, `${firing.length} cảnh báo đang bật: `), firing.map((r) => r.summary).join('; ') + '.'] : 'Không có cảnh báo nào đang bật.'),
      h('div', { class: 'grid' }, card(`${data.rules.length} luật cảnh báo`, 'Prometheus xét lại mỗi 15 giây', table([
        { label: 'Trạng thái', cell: (r) => tag(...(TONE[r.state] ?? [r.state, ''])) },
        { label: 'Nội dung', cell: (r) => h('span', {}, r.summary ?? r.name, h('span', { class: 'sub' }, r.name)) },
        { label: 'Điều kiện', cell: (r) => h('code', {}, r.query) }, { label: 'Kéo dài', num: true, cell: (r) => seconds(r.for) },
        { label: 'Bật từ', cell: (r) => (r.active_since ? stamp(r.active_since) : '–') }], data.rules))),
      h('div', { class: 'grid g2' },
        card('Nguồn đang thu chỉ số', null, table([{ label: 'Nguồn', cell: (t) => h('span', {}, t.job, h('span', { class: 'sub' }, t.url)) }, { label: 'Trạng thái', cell: (t) => tag(t.health === 'up' ? 'Thu được' : 'Mất', t.health === 'up' ? 'ok' : 'bad') }, { label: 'Lần gần nhất', cell: (t) => ago(t.last_scrape) }], data.targets)),
        card('Lịch sử cảnh báo', 'Ghi bởi bộ nhận nội bộ', table([{ label: 'Bắt đầu', cell: (a) => stamp(a.started_at) }, { label: 'Nội dung', cell: (a) => a.summary ?? a.name }, { label: 'Kết quả', cell: (a) => (a.status === 'resolved' ? tag('Đã hết', 'ok') : tag('Đã bật', 'bad')) }], data.history.slice(0, 10), { none: 'Chưa có cảnh báo nào được gửi.' }))));
  }, 15000);
}

async function explorer(root) {
  const { names } = await api('/api/monitoring/metrics');
  const result = h('div', {}), box = h('input', { id: 'promql', list: 'metric-names', value: 'ecommerce_model_info', spellcheck: 'false', 'aria-label': 'Biểu thức PromQL', style: { fontFamily: 'Consolas, monospace' } });
  const run = async () => {
    const data = await api('/api/monitoring/query?expr=' + encodeURIComponent(box.value));
    fill(result, table([{ label: 'Nhãn', cell: (r) => { const { __name__: name, ...rest } = r.labels; return h('span', {}, name && h('b', {}, name + ' '), h('span', { class: 'sub' }, Object.entries(rest).map(([k, v]) => `${k}="${v}"`).join(', '))); } }, { label: 'Giá trị', num: true, cell: (r) => r.value }], data.rows, { none: 'Truy vấn hợp lệ nhưng chưa có dữ liệu.' }));
  };
  const SAMPLES = [['Mô hình đang phục vụ', 'ecommerce_model_info'], ['Dịch vụ còn sống', 'up'], ['Yêu cầu/giây theo endpoint', 'sum by (endpoint) (rate(ecommerce_api_requests_total[5m]))'], ['Số dự báo theo nguồn', 'ecommerce_predictions_total'], ['Tỷ lệ drift', 'ecommerce_data_drift_ratio']];
  const button = action('Chạy', run, { main: true });
  box.addEventListener('keydown', (e) => { if (e.key === 'Enter') button.click(); });
  fill(root, card('Truy vấn PromQL', 'Chỉ đọc', h('div', { class: 'stack' }, h('div', { style: { display: 'grid', gridTemplateColumns: 'minmax(0,1fr) auto', gap: '10px' } }, box, button), h('datalist', { id: 'metric-names' }, names.map((n) => h('option', { value: n }))),
    h('div', { class: 'row' }, SAMPLES.map(([t, q]) => h('button', { class: 'btn tiny', type: 'button', onclick: () => { box.value = q; button.click(); } }, t))), result)));
  await run();
}

export default async function render(root, signal, sub) {
  const body = h('div', {});
  let local = null;
  const open = (key) => {
    local?.abort(); local = new AbortController(); signal.addEventListener('abort', () => local.abort());
    fill(body, skeleton());
    Promise.resolve({ 'chi-so': metrics, grafana, 'canh-bao': alerts, 'truy-van': explorer }[key](body, local.signal)).catch((e) => fill(body, h('div', { class: 'note bad' }, e.message)));
  };
  const current = TABS.some(([k]) => k === sub) ? sub : 'chi-so';
  fill(root, head('Giám sát hệ thống', 'Prometheus thu chỉ số mỗi 10 giây và xét luật cảnh báo. Trang này đọc trực tiếp từ Prometheus.'), tabs(TABS, current, open), body);
  open(current);
}
