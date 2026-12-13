// Trang Luồng dữ liệu (#/luong-du-lieu): Kafka -> MinIO -> ETL -> kho theo thời gian thực (lag, tệp chờ, các mẻ ETL,
// đơn vừa vào kho), xem thử tệp trong kho thô, và bật/tắt bộ phát đơn mô phỏng. API: /api/flow, /api/lake/object, /api/simulator/*.
import { action, ago, api, card, clock, day, dec, dialog, empty, fill, h, head, money, num, platformName, productHref, seconds, stamp, table, tag, ticker, toast } from './core.js';
import { bars, columns, lines, split } from './charts.js';

const PARTS = [
  { key: 'valid', name: 'Hợp lệ', color: '#257de0' }, { key: 'duplicates', name: 'Bản trùng', color: '#f2a600' }, { key: 'rejected', name: 'Bị cách ly', color: 'var(--bad-mark)' }];
// Công cụ chạy ở từng bước: tên tệp trong static/logo, tên hiển thị.
const TOOLS = {
  source: [['shopee', 'Shopee'], ['tiktok', 'TikTok Shop']], queue: [['kafka', 'Apache Kafka']], lake: [['minio', 'MinIO'], ['parquet', 'Apache Parquet']],
  check: [['python', 'Python'], ['pandas', 'pandas']], store: [['postgresql', 'PostgreSQL']] };
const logo = (file) => h('img', { class: 'logo', src: `/static/logo/${file}.svg`, alt: '' });
const titled = (step, text) => h('span', { class: 'titled' }, logo(TOOLS[step][0][0]), h('span', { class: 'sr' }, TOOLS[step][0][1] + ': '), text);
const form = { rate: 3, minutes: 5, faults: true };

export async function openObject(name) {
  const data = await api('/api/lake/object?name=' + encodeURIComponent(name));
  dialog(name.startsWith('raw/') ? 'Tệp trong kho thô' : 'Dòng bị cách ly', () => h('div', { class: 'stack' },
    h('p', { class: 'small muted', style: { overflowWrap: 'anywhere' } }, data.name),
    h('p', {}, `${num(data.total_rows)} dòng, ${dec(data.bytes / 1024)} KB${data.total_rows > data.rows.length ? `. Hiển thị ${data.rows.length} dòng đầu` : ''}.`),
    h('div', { style: { maxHeight: '52vh', overflow: 'auto' } }, table(data.columns.map((c) => ({ label: c, cell: (r) => (typeof r[c] === 'object' && r[c] ? JSON.stringify(r[c]) : String(r[c] ?? '–')) })), data.rows))));
}

function simulator(sim, refresh) {
  if (sim.running) {
    const left = Math.max(0, sim.ends_at - Date.now() / 1000);
    return h('div', { class: 'row between note ok' },
      h('div', {}, h('b', {}, `Đang phát đơn mô phỏng: ${num(sim.sent)} đơn đã vào Kafka`), h('p', { class: 'small' }, `Tốc độ ${dec(sim.rate)} đơn/giây, còn ${seconds(left)}. Mã lượt ${sim.tag}.${sim.faults ? ` Đã chèn ${num(sim.invalid)} đơn lỗi và gửi lại ${num(sim.resent)} đơn.` : ''}`)),
      action('Dừng phát', async () => { await api('/api/simulator/stop', { method: 'POST', body: {} }); toast('Đang dừng. Worker xử lý nốt phần đã gửi.'); refresh(); }, { danger: true }));
  }
  const rate = h('select', { id: 'sim-rate', onchange: (e) => { form.rate = Number(e.target.value); } }, [[1, '1 đơn/giây, dễ theo dõi'], [3, '3 đơn/giây, ngày thường'], [7.5, '7,5 đơn/giây, giờ flash sale'], [12, '12 đơn/giây, ngày đôi']].map(([v, t]) => h('option', { value: String(v), selected: v === form.rate }, t)));
  const minutes = h('select', { id: 'sim-min', onchange: (e) => { form.minutes = Number(e.target.value); } }, [1, 2, 5, 10, 30].map((v) => h('option', { value: String(v), selected: v === form.minutes }, `${v} phút`)));
  const faults = h('input', { type: 'checkbox', id: 'sim-fault', checked: form.faults, onchange: (e) => { form.faults = e.target.checked; } });
  return h('div', { class: 'card' }, h('div', { class: 'row between', style: { alignItems: 'end' } },
    h('div', { style: { flex: '1 1 260px' } }, h('h2', {}, 'Phát đơn mô phỏng'), h('p', { class: 'small muted' }, sim.error || 'Sinh đơn hai sàn và tồn kho rồi gửi vào Kafka thật, giống hệ thống nguồn. Dữ liệu được giữ lại trong kho.')),
    h('label', { class: 'field' }, 'Tốc độ', rate), h('label', { class: 'field' }, 'Thời gian', minutes),
    h('label', { class: 'check small', style: { maxWidth: '210px' } }, faults, 'Chèn khoảng 4% đơn lỗi và gửi lại 4% đơn, để xem cách ly và khử trùng'),
    action('Bắt đầu phát', async () => { await api('/api/simulator/start', { method: 'POST', body: form }); toast('Đã bắt đầu. Đơn đầu tiên vào kho sau khoảng 30 đến 45 giây.'); refresh(); }, { main: true })));
}

export default async function render(root, signal) {
  const pipe = h('div', { class: 'pipe' }), control = h('div', {}), live = h('div', { class: 'grid g2' }), batches = h('div', {}), lists = h('div', { class: 'grid orders' });
  fill(root, head('Dữ liệu đang chạy', 'Mỗi đơn đi từ sàn vào Kafka, được lưu nguyên bản ở kho thô, kiểm định rồi vào kho dữ liệu. Số liệu tự cập nhật mỗi 3 giây.'), control, pipe, live, batches, lists);
  // Trang vẽ lại mỗi 3 giây; giữ nguyên phần tử ảnh để logo không phải tải lại và không nháy.
  const marks = Object.fromEntries(Object.entries(TOOLS).map(([step, tools]) => [step, {
    icons: h('span', { class: 'logos' }, tools.map(([file]) => logo(file))), names: h('p', { class: 'tools' }, tools.map(([, name]) => name).join(' · ')) }]));
  let lastControl = null, lastRun = null, lastObject = null;

  const refresh = async () => {
    const data = await api('/api/flow');
    if (signal.aborted) return;
    const sim = data.simulator, mark = sim.running ? `run${sim.sent}${Math.floor(Date.now() / 5000)}` : `idle${sim.error ?? ''}`;
    if (mark !== lastControl) { lastControl = mark; fill(control, simulator(sim, refresh)); }
    if (data.loading) return fill(pipe, h('p', { class: 'muted' }, 'Đang đọc trạng thái Kafka, kho thô và kho dữ liệu…'));
    draw(data);
  };

  function draw({ kafka, worker, etl, orders, freshness, throughput, simulator: sim }) {
    const topic = kafka?.['ecom.orders.raw'], stock = kafka?.['inventory.logs'], last = worker?.last_etl, rate = throughput.at(-1)?.rate ?? 0;
    // Các mẻ có thể cách nhau nhiều ngày; khi đó nhãn phải có cả ngày.
    const shown = etl?.slice(-24) ?? [], spread = new Set(shown.map((r) => day(r.completed_at))).size > 1, when = spread ? stamp : (v) => clock(v).slice(0, 5);
    pipe.classList.toggle('moving', rate > 0 || sim.running);
    const stage = (step, name, ok, value, ...notes) => h('div', {}, h('div', { class: 'mark' }, marks[step].icons, typeof ok === 'string' ? tag(ok, ok === 'Đang gửi' ? 'ok' : '') : tag(ok === null ? 'Không rõ' : ok ? 'Tốt' : 'Sự cố', ok === null ? '' : ok ? 'ok' : 'bad')), h('h3', {}, name), marks[step].names, h('div', { class: 'value' }, value), notes.map((n) => h('p', { class: 'small muted' }, n)));
    const counted = last ? last.clean_records + (last.duplicates_removed ?? 0) + last.quarantined_records : 0;
    fill(pipe,
      stage('source', 'Nguồn đơn hàng', rate > 0 || sim.running ? 'Đang gửi' : 'Đang nghỉ', `${dec(rate)} /giây`, 'Bản tin đơn hàng, đo theo offset', `Tồn kho: ${num(stock?.total)} snapshot`),
      stage('queue', 'Hàng đợi sự kiện', topic ? true : null, num(topic?.total), 'bản tin đơn đã nhận', topic ? (topic.lag ? `${num(topic.lag)} bản tin đang chờ ghi` : 'Không còn bản tin chờ') : 'Chưa đọc được'),
      stage('lake', 'Kho thô (Data Lake)', worker ? true : null, num(worker?.objects_total), 'tệp Parquet đã qua ETL', worker?.pending_objects ? `${num(worker.pending_objects)} tệp đang chờ` : 'Không có tệp chờ'),
      stage('check', 'Kiểm định (ETL)', worker ? worker.healthy : null, last ? `${num(last.clean_records)}/${num(last.raw_records)}` : '–', 'dòng hợp lệ ở mẻ gần nhất', last ? (counted === last.raw_records ? 'Đối soát cân bằng' : 'Đối soát lệch') : ''),
      stage('store', 'Kho dữ liệu', freshness ? true : null, num(freshness?.order_lines), 'dòng hàng', `Dòng mới nhất ${ago(freshness?.last_order_loaded_at)}`));

    fill(live,
      card(titled('queue', 'Tốc độ nhận đơn'), '10 phút gần nhất', throughput.length > 1
        ? lines([{ name: 'bản tin/giây', color: 'var(--single)', points: throughput.map((p) => [p.at, p.rate]) }], { height: 190, area: true, format: (v) => dec(v, 2), axis: dec, xLabel: clock, label: 'Bản tin mỗi giây' })
        : empty('Đang thu mẫu', 'Biểu đồ hiện sau khoảng 30 giây xem trang này.')),
      card(titled('store', 'Độ trễ vào kho theo từng mẻ'), 'Từ lúc nhận đến khi vào kho, p95', etl?.some((r) => r.p95 !== null)
        ? columns(etl.filter((r) => r.p95 !== null).slice(-24).map((r) => ({ label: when(r.completed_at), title: stamp(r.completed_at), values: { p95: r.p95 }, rows: r.raw })), [{ key: 'p95', name: 'p95', color: 'var(--single)' }], { height: 190, format: seconds, axis: (v) => num(v) + ' s', label: 'Độ trễ p95 theo mẻ', extra: (d) => [{ value: num(d.rows), name: 'dòng trong mẻ' }] })
        : h('p', { class: 'muted' }, 'Chưa có mẻ nào có số đo.')));

    if (etl && etl.at(-1)?.run_id !== lastRun) {
      lastRun = etl.at(-1)?.run_id;
      fill(batches, h('div', { class: 'grid lead' },
        card(titled('check', 'Kết quả kiểm định từng mẻ'), 'Mỗi dòng thô thuộc đúng một nhóm', columns(etl.slice(-24).map((r) => ({ label: when(r.completed_at), title: stamp(r.completed_at), values: r })), PARTS, { height: 285, format: num, label: 'Dòng hợp lệ, trùng và bị cách ly theo mẻ' })),
        card('Đối soát', `${num(etl.length)} mẻ gần nhất`, reasons(etl))));
    }
    const newest = worker?.recent_objects?.[0]?.name + orders?.[0]?.order_id + orders?.[0]?.loaded_at;
    if (newest !== lastObject) {
      lastObject = newest;
      fill(lists,
        card(titled('store', 'Đơn vừa vào kho'), null, orders?.length ? table([
          { label: 'Mã đơn', wide: true, cell: (r) => h('span', { class: 'id' }, r.order_id, h('span', { class: 'sub' }, platformName(r.platform))) },
          { label: 'Sản phẩm', cell: (r) => h('span', {}, h('a', { class: 'product', href: productHref(r.sku) }, r.product_name || r.sku), h('span', { class: 'sub' }, `${num(r.quantity)} × ${r.sku}`), h('span', { class: 'sub phone id' }, `${platformName(r.platform)} ${r.order_id}`)) },
          { label: 'Tiền', num: true, cell: (r) => money(r.amount) }, { label: 'Vào kho', num: true, cell: (r) => clock(r.loaded_at) }], orders) : empty('Chưa có đơn', 'Phát đơn mô phỏng để xem.')),
        card(titled('lake', 'Tệp mới ở kho thô'), 'Bấm để xem nội dung', table([
          { label: 'Ghi lúc', cell: (r) => `${r.written_at.slice(6, 8)}/${r.written_at.slice(4, 6)} ${r.written_at.slice(9, 11)}:${r.written_at.slice(11, 13)}:${r.written_at.slice(13)}` },
          { label: 'Sàn', cell: (r) => platformName(r.platform) }, { label: 'Số dòng', num: true, cell: (r) => num(r.rows) }], worker?.recent_objects?.slice(0, 11) ?? [], { onpick: (r) => openObject(r.name).catch((e) => toast(e.message, true)) })));
    }
  }

  function reasons(etl) {
    const totals = {};
    for (const run of etl) for (const e of run.errors) totals[e.label] = (totals[e.label] ?? 0) + e.rows;
    const rows = Object.entries(totals).sort((a, b) => b[1] - a[1]), last = etl.findLast((r) => r.quarantine_object);
    const sum = (key) => etl.reduce((s, r) => s + r[key], 0), raw = sum('raw');
    return h('div', { class: 'stack' },
      h('p', {}, h('b', {}, `${num(raw)} dòng thô`), raw === sum('valid') + sum('duplicates') + sum('rejected') ? ' đều có kết quả, không dòng nào bị mất.' : ' không khớp tổng ba nhóm. Cần kiểm tra lineage của từng mẻ.'),
      split(PARTS.map((p) => ({ name: p.name, value: sum(p.key), color: p.color, ink: p.key === 'duplicates' ? '#191919' : '#fff' })), num),
      h('h3', { style: { marginTop: '20px' } }, 'Lý do bị cách ly'),
      rows.length ? bars(rows.slice(0, 6), { value: (r) => r[1], name: (r) => r[0], format: (v) => `${num(v)} dòng` }) : h('p', { class: 'muted' }, 'Không có dòng nào bị loại.'),
      last && h('button', { class: 'link', type: 'button', onclick: () => openObject(last.quarantine_object).catch((e) => toast(e.message, true)) }, `Xem các dòng bị cách ly lúc ${stamp(last.completed_at)}`));
  }
  await ticker(signal, refresh, 3000);
}
