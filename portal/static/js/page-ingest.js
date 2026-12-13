// Trang Nạp dữ liệu (#/nap-du-lieu), ba cách đưa dữ liệu vào pipeline (đều qua Kafka):
//   - Tải tệp lên: xem trước -> ghép cột -> chạy thử bằng mã ETL -> gửi -> theo dõi lô;
//   - Lấy từ API: tạo kết nối kéo định kỳ;
//   - Nhận từ hệ thống ngoài: khóa API và ví dụ lệnh curl gửi vào /api/v1/ingest.
import { $, action, api, ago, card, copy, day, dialog, empty, fill, h, head, money, num, platformName, stamp, stat, table, tabs, tag, ticker, toast } from './core.js';

const TABS = [['tep', 'Tải tệp lên'], ['api', 'Lấy từ API'], ['day', 'Nhận từ hệ thống ngoài']];
const KIND_NAMES = { shopee: 'Đơn hàng Shopee', tiktok: 'Đơn hàng TikTok Shop', inventory: 'Tồn kho' };
const SOURCES = { file: 'Tệp', connector: 'API', push: 'Hệ thống ngoài' };

const stepBar = (stages, batch) => {
  const order = [['kafka', 'Kafka', 'đã nhận'], ['lake', batch.kind === 'inventory' ? 'Đã đọc' : 'Kho thô', 'đã lưu'], ['warehouse', 'Kho dữ liệu', 'đã xử lý xong']];
  const now = order.findIndex(([k]) => !stages[k]);
  return h('div', { class: 'steps' }, order.map(([key, name, done], i) => h('div', { class: stages[key] ? 'done' : i === now ? 'now' : '' }, h('b', {}, name), h('span', { class: 'muted small' }, stages[key] ? done : i === now ? 'đang chờ' : 'chưa tới'))));
};

/** Theo dõi một lô cho tới khi vào kho; dùng chung cho tệp và API. */
export function follow(id, node, signal) {
  let finished = false;
  const run = async () => {
    if (finished) return;
    const b = await api('/api/ingest/batches/' + id);
    if (signal.aborted) return;
    finished = b.status === 'error' || b.stages.warehouse;
    const expected = b.expected;
    fill(node, h('div', { class: 'stack' }, h('div', { class: 'row between' }, h('b', {}, `Lô ${b.id}`), tag(b.status === 'error' ? 'Gửi lỗi' : finished ? 'Hoàn tất' : 'Đang xử lý', b.status === 'error' ? 'bad' : finished ? 'ok' : 'warn')),
      stepBar(b.stages, b), b.error && h('div', { class: 'note bad' }, b.error),
      b.status !== 'error' && h('p', {}, `Gửi ${num(b.acked)} bản tin. Vào kho ${num(b.in_warehouse ?? 0)} dòng${b.rejected ? `, cách ly ${num(b.rejected)} dòng` : ''}.`, !finished && h('span', { class: 'muted' }, ' Pipeline xử lý theo chu kỳ 30 giây, thường mất dưới một phút.')),
      finished && expected && b.kind !== 'inventory' && h('p', { class: 'small muted' }, b.in_warehouse === expected.valid && b.rejected === expected.rejected ? 'Khớp với kết quả kiểm tra trước khi gửi.' : `Kiểm tra trước khi gửi dự kiến ${num(expected.valid)} dòng hợp lệ, ${num(expected.duplicates)} trùng, ${num(expected.rejected)} bị cách ly.`),
      b.rejected_rows?.length > 0 && table([{ label: 'Mã đơn', cell: (r) => r.order_id }, { label: 'SKU', cell: (r) => r.sku }, { label: 'Lý do cách ly', cell: (r) => r.labels.join('; ') }], b.rejected_rows)));
  };
  return ticker(signal, run, 4000);
}

// ───────── Tải tệp ─────────
function filePage(root, signal) {
  const work = h('div', { class: 'stack' });
  let aborter = null;
  const start = () => {
    aborter?.abort();
    const input = h('input', { type: 'file', id: 'file', accept: '.csv,.tsv,.txt,.xlsx,.xlsm,.json,.jsonl,.ndjson', onchange: () => input.files[0] && read(input.files[0]) });
    const zone = h('label', { class: 'drop', for: 'file' }, h('b', {}, 'Chọn tệp hoặc kéo thả vào đây'), h('span', { class: 'muted' }, 'CSV, Excel, JSON. Tối đa 10 MB và 5.000 dòng.'), input);
    for (const name of ['dragover', 'dragleave', 'drop']) zone.addEventListener(name, (e) => { e.preventDefault(); zone.classList.toggle('over', name === 'dragover'); });
    zone.addEventListener('drop', (e) => e.dataTransfer.files[0] && read(e.dataTransfer.files[0]));
    fill(work, zone, h('p', { class: 'small muted' }, 'Chưa có tệp? Tải tệp mẫu, mỗi tệp đơn có 12 dòng và một dòng lỗi cố ý: ', ['shopee', 'tiktok', 'inventory'].map((k, i) => [i > 0 && ', ', h('a', { href: `/api/ingest/template/${k}.csv`, download: `mau-${k}.csv` }, KIND_NAMES[k].toLowerCase())]), '.'));
  };
  const read = async (file) => {
    fill(work, h('p', { class: 'muted' }, `Đang đọc ${file.name}…`));
    try {
      const form = new FormData();
      form.append('file', file);
      mapping(await api('/api/ingest/preview', { method: 'POST', form }));
    } catch (error) { start(); toast(error.message, true); }
  };

  function mapping(info) {
    let kind = info.detected ?? 'shopee', zone = 'vn';
    const chosen = Object.fromEntries(Object.entries(info.kinds).map(([k, v]) => [k, { ...v.mapping }]));
    const fields = h('div', { class: 'map' }), more = h('div', { class: 'map' }), result = h('div', { class: 'stack' });
    const select = (f) => h('label', { class: 'field' }, f.label + (f.required ? '' : ''), h('select', { id: 'map-' + f.field, onchange: (e) => { chosen[kind][f.field] = e.target.value; fill(result); } },
      h('option', { value: '' }, f.required ? 'Chọn cột…' : 'Không có'), info.columns.map((c) => h('option', { value: c, selected: chosen[kind][f.field] === c }, c))));
    const draw = () => {
      fill(fields, info.kinds[kind].fields.filter((f) => f.required).map(select));
      fill(more, info.kinds[kind].fields.filter((f) => !f.required).map(select));
      fill(result);
    };
    const request = () => ({ upload: info.upload, kind, mapping: chosen[kind], timezone: zone });
    const check = async () => {
      const r = await api('/api/ingest/check', { method: 'POST', body: request() });
      fill(result, review(r, async () => {
        const batch = await api('/api/ingest/publish', { method: 'POST', body: request() });
        toast(`Đã gửi ${num(batch.total)} bản tin vào Kafka.`);
        aborter = new AbortController();
        signal.addEventListener('abort', () => aborter.abort());
        const node = h('div', { class: 'card' }, 'Đang theo dõi…');
        fill(work, node, h('div', { class: 'row' }, h('button', { class: 'btn', type: 'button', onclick: start }, 'Nạp tệp khác'), h('a', { class: 'btn', href: '#/luong-du-lieu' }, 'Xem luồng dữ liệu')));
        follow(batch.id, node, aborter.signal);
      }));
      result.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
    };
    fill(work, h('div', { class: 'row between' }, h('div', {}, h('b', {}, info.name), h('span', { class: 'muted' }, ` · ${num(info.rows)} dòng, ${info.columns.length} cột`)), h('button', { class: 'btn tiny', type: 'button', onclick: start }, 'Chọn tệp khác')),
      card('Ghép cột', info.detected ? `Nhận ra cấu trúc ${KIND_NAMES[info.detected]}` : 'Chưa nhận ra cấu trúc, hãy chọn loại dữ liệu',
        h('div', { class: 'map', style: { marginBottom: '16px' } },
          h('label', { class: 'field' }, 'Loại dữ liệu', h('select', { id: 'kind', onchange: (e) => { kind = e.target.value; draw(); } }, Object.entries(KIND_NAMES).map(([k, t]) => h('option', { value: k, selected: k === kind }, t)))),
          h('label', { class: 'field' }, 'Giờ trong tệp là', h('select', { id: 'tz', onchange: (e) => { zone = e.target.value; fill(result); } }, h('option', { value: 'vn' }, 'Giờ Việt Nam'), h('option', { value: 'utc' }, 'Giờ UTC')))),
        fields, h('details', { style: { margin: '16px 0' } }, h('summary', {}, 'Cột không bắt buộc'), h('div', { style: { marginTop: '12px' } }, more)),
        h('div', { class: 'row between' }, h('p', { class: 'small muted', style: { maxWidth: '62ch' } }, 'Chỉ các cột được ghép mới được gửi đi. Tên, số điện thoại, địa chỉ người mua bị bỏ lại.'), action('Kiểm tra dữ liệu', check, { main: true }))), result);
    draw();
  }

  const review = (r, send) => card('Kết quả kiểm tra', 'Chạy bằng chính bộ kiểm định của pipeline, chưa gửi gì',
    h('div', { class: 'grid g4' }, stat('Sẽ vào kho', num(r.valid), r.updates ? `${num(r.new)} dòng mới, ${num(r.updates)} dòng cập nhật` : 'Tất cả là dòng mới'), stat('Bị cách ly', num(r.rejected), 'Giữ lại kèm lý do, không vào kho'), stat('Trùng trong tệp', num(r.duplicates), 'Giữ bản mới nhất'),
      r.date_from ? stat('Doanh thu', money(r.revenue), `${num(r.orders)} đơn, từ ${day(r.date_from, true)} đến ${day(r.date_to, true)}`) : stat('SKU', num(r.skus))),
    r.masked_ids > 0 && h('div', { class: 'note bad', style: { marginBottom: '14px' } }, `${num(r.masked_ids)} dòng có mã đơn bị che bằng dấu *. Nhiều đơn khác nhau sẽ trùng mã nên không thể nạp tệp này. Hãy dùng tệp xuất có mã đơn đầy đủ.`),
    r.reasons.length > 0 && h('div', { class: 'stack', style: { marginBottom: '16px' } }, table([{ label: 'Lý do cách ly', cell: (x) => x.label }, { label: 'Số dòng', num: true, cell: (x) => num(x.rows) }], r.reasons),
      h('details', {}, h('summary', {}, `Xem ${num(r.problems.length)} dòng cụ thể`), h('div', { style: { maxHeight: '300px', overflow: 'auto', marginTop: '10px' } }, table([{ label: 'Dòng', num: true, cell: (x) => num(x.row) }, { label: 'Mã', cell: (x) => x.order_id ?? 'trống' }, { label: 'Lý do', cell: (x) => x.labels.join('; ') }], r.problems)))),
    h('div', { class: 'row between' }, h('p', { class: 'muted small' }, r.rejected ? 'Dòng lỗi vẫn được gửi và lưu ở vùng cách ly để tra cứu.' : 'Mọi dòng đều đạt.'), r.masked_ids === 0 && action(`Đẩy ${num(r.total)} dòng vào hệ thống`, send, { main: true })));

  fill(root, work);
  start();
}

// ───────── Lấy từ API ─────────
function connectorForm(done) {
  return dialog('Kết nối API mới', (close) => {
    const input = (id, label, hint, attrs = {}) => h('label', { class: 'field' }, label, h('input', { id: 'c-' + id, name: id, autocomplete: 'off', ...attrs }), hint && h('small', {}, hint));
    const result = h('div', { class: 'stack' });
    const form = h('form', { style: { display: 'grid', gap: '14px' }, onsubmit: (e) => e.preventDefault() },
      h('div', { class: 'row small' }, 'Chưa có API? Điền thử API mẫu: ', ['shopee', 'tiktok'].map((p) => h('button', { class: 'btn tiny', type: 'button', onclick: () => { $('#c-name').value = `API mẫu ${platformName(p)}`; $('#c-url').value = `http://localhost:8060/mock/${p}/orders?limit=5`; $('#c-kind').value = p; $('#c-records_path').value = 'data.orders'; $('#c-interval').value = 30; } }, platformName(p)))),
      h('div', { class: 'map' }, input('name', 'Tên kết nối', null, { placeholder: 'Ví dụ: Shopee gian hàng chính' }), h('label', { class: 'field' }, 'Loại dữ liệu', h('select', { id: 'c-kind' }, Object.entries(KIND_NAMES).map(([k, t]) => h('option', { value: k }, t)))), input('interval', 'Lấy lại sau mỗi (giây)', null, { type: 'number', min: 10, max: 86400, value: '60' })),
      input('url', 'Địa chỉ API', 'Phương thức GET, trả về JSON.', { type: 'url', required: true, placeholder: 'https://…' }),
      h('div', { class: 'map' }, input('auth_header', 'Tên header xác thực', 'Bỏ trống nếu API không cần.', { placeholder: 'Authorization' }), input('auth_value', 'Giá trị header', 'Chỉ lưu trên máy này, không hiện lại.', { type: 'password', placeholder: 'Bearer …' }), input('records_path', 'Đường dẫn tới danh sách', 'Bỏ trống để tự tìm.', { placeholder: 'data.orders' }), input('since_param', 'Tham số “chỉ lấy từ lúc”', 'Gửi kèm thời điểm lần lấy trước.', { placeholder: 'update_time_from' })),
      result);
    const read = () => ({ ...Object.fromEntries(['name', 'kind', 'url', 'auth_header', 'auth_value', 'records_path', 'since_param'].map((k) => [k, $('#c-' + k).value])), interval: Number($('#c-interval').value) });
    form.append(h('div', { class: 'row' }, action('Thử kết nối', async () => {
      fill(result);
      try {
        const r = await api('/api/connectors/test', { method: 'POST', body: read() });
        fill(result, h('div', { class: `note ${r.missing.length ? 'bad' : 'ok'}` }, r.missing.length ? `Nhận ${num(r.records)} bản ghi nhưng thiếu trường: ${r.missing.map((m) => `${m.label} (${m.field})`).join(', ')}.` : `Nhận ${num(r.records)} bản ghi: ${num(r.check.valid)} hợp lệ, ${num(r.check.rejected)} sẽ bị cách ly.`),
          r.sample.length > 0 && table(Object.keys(r.sample[0]).map((c) => ({ label: c, cell: (x) => String(x[c] ?? '–') })), r.sample.slice(0, 3)));
      } catch (error) { fill(result, h('div', { class: 'note bad' }, error.message)); }
    }), action('Lưu và bật', async () => {
      const item = await api('/api/connectors', { method: 'POST', body: read() });
      await api(`/api/connectors/${item.id}/start`, { method: 'POST', body: {} });
      close(); toast(`Đã bật “${item.name}”.`); done();
    }, { main: true })));
    return form;
  });
}

function apiPage(root, signal) {
  const list = h('div', { class: 'stack' });
  const load = async () => {
    const { connectors } = await api('/api/connectors');
    if (signal.aborted) return;
    const call = (c, name) => async () => { await api(`/api/connectors/${c.id}${name === 'delete' ? '' : '/' + name}`, { method: name === 'delete' ? 'DELETE' : 'POST', body: name === 'delete' ? undefined : {} }); load(); };
    fill(list, connectors.length ? table([
      { label: 'Kết nối', cell: (c) => h('span', {}, h('b', {}, c.name), h('span', { class: 'sub', style: { overflowWrap: 'anywhere' } }, c.url)) },
      { label: 'Dữ liệu', cell: (c) => h('span', {}, KIND_NAMES[c.kind], h('span', { class: 'sub' }, `mỗi ${num(c.interval)} giây`)) },
      { label: 'Trạng thái', cell: (c) => h('span', {}, tag(!c.enabled ? 'Tạm dừng' : c.last_ok === false ? 'Lỗi' : 'Đang lấy', !c.enabled ? '' : c.last_ok === false ? 'bad' : 'ok'), h('span', { class: 'sub' }, `${c.last_message}${c.last_run_at ? ' · ' + ago(c.last_run_at) : ''}`)) },
      { label: 'Đã gửi', num: true, cell: (c) => num(c.published) },
      { label: '', cell: (c) => h('div', { class: 'row' }, action(c.enabled ? 'Tạm dừng' : 'Bật', call(c, c.enabled ? 'stop' : 'start'), { tiny: true }), action('Xóa', async () => { if (confirm(`Xóa kết nối “${c.name}”? Dữ liệu đã lấy vẫn giữ trong kho.`)) await call(c, 'delete')(); }, { tiny: true, danger: true })) },
    ], connectors) : empty('Chưa có kết nối nào', 'Khai báo địa chỉ API của sàn hoặc phần mềm bán hàng. Cổng gọi định kỳ và chỉ gửi đơn mới hoặc đơn vừa thay đổi.'));
  };
  fill(root, card('Kết nối đang có', action('Thêm kết nối', () => connectorForm(load), { main: true }), list), h('p', { class: 'small muted' }, 'Khi cổng khởi động lại, mọi kết nối ở trạng thái tạm dừng để bạn chủ động bật.'));
  return ticker(signal, load, 4000);
}

// ───────── Nhận từ ngoài ─────────
async function pushPage(root) {
  const { api_key: key } = await api('/api/connectors');
  let shown = key;
  const code = h('pre', {}), keyBox = h('code', {});
  const sample = () => `curl -X POST http://localhost:8060/api/v1/ingest/shopee \\\n  -H "X-API-Key: ${shown}" \\\n  -H "Content-Type: application/json" \\\n  -d '{"records": [{"order_sn": "DON-001", "item_sku": "KT-KF94-10", "quantity": 2,\n       "order_status": "READY_TO_SHIP", "create_time": "${new Date().toISOString().slice(0, 19)}Z",\n       "original_price": 55000, "total_order_value": 110000, "buyer_total_amount": 102500}]}'`;
  const draw = () => { keyBox.textContent = shown; code.textContent = sample(); };
  draw();
  fill(root, h('div', { class: 'grid g2' },
    card('Khóa API', null, h('div', { class: 'stack' }, h('p', {}, 'Phần mềm bán hàng hoặc sàn gửi đơn thẳng vào đây, kèm khóa trong header ', h('code', {}, 'X-API-Key'), '.'), h('p', { style: { overflowWrap: 'anywhere' } }, keyBox), h('div', { class: 'row' }, action('Chép khóa', () => copy(shown), { tiny: true }), action('Đổi khóa', async () => { if (!confirm('Đổi khóa? Hệ thống đang dùng khóa cũ sẽ bị từ chối.')) return; shown = (await api('/api/key/rotate', { method: 'POST', body: {} })).api_key; draw(); toast('Đã đổi khóa.'); }, { tiny: true, danger: true })),
      table([{ label: 'Đường dẫn', cell: (r) => h('code', {}, `/api/v1/ingest/${r}`) }, { label: 'Nhận', cell: (r) => KIND_NAMES[r] }], ['shopee', 'tiktok', 'inventory']), h('p', { class: 'small muted' }, 'Dùng đúng tên trường của sàn. Mỗi lần gửi tối đa 1.000 bản ghi. Cổng chỉ mở trên máy này; muốn nhận từ máy khác cần đặt sau một máy chủ có HTTPS.'))),
    card('Gọi thử', action('Chép lệnh', () => copy(sample()), { tiny: true }), code)));
}

export default async function render(root, signal, sub) {
  const body = h('div', {}), history = h('div', {});
  let local = null;
  const open = (key) => {
    local?.abort();
    local = new AbortController();
    signal.addEventListener('abort', () => local.abort());
    fill(body);
    Promise.resolve({ tep: filePage, api: apiPage, day: pushPage }[key](body, local.signal)).catch((e) => fill(body, h('div', { class: 'note bad' }, e.message)));
  };
  const current = TABS.some(([k]) => k === sub) ? sub : 'tep';
  fill(root, head('Nạp dữ liệu', 'Dữ liệu từ mọi nguồn đi cùng một đường: Kafka, kho thô, kiểm định, kho dữ liệu. Gửi lại dữ liệu cũ là an toàn, hệ thống cập nhật chứ không nhân đôi.'), tabs(TABS, current, open), body, history);
  open(current);
  await ticker(signal, async () => {
    const { batches } = await api('/api/ingest/batches');
    fill(history, batches.length > 0 && card('Các lần nạp gần đây', 'Bấm để xem đã đi tới đâu', table([
      { label: 'Thời điểm', cell: (b) => stamp(b.created_at) }, { label: 'Nguồn', cell: (b) => h('span', {}, b.label, h('span', { class: 'sub' }, `${SOURCES[b.source]} · ${KIND_NAMES[b.kind]}`)) },
      { label: 'Bản tin', num: true, cell: (b) => num(b.total) }, { label: 'Gửi Kafka', cell: (b) => tag({ sent: 'Đã nhận đủ', sending: 'Đang gửi', error: 'Lỗi' }[b.status], { sent: 'ok', sending: 'warn', error: 'bad' }[b.status]) }, { label: 'Mã lô', cell: (b) => h('code', {}, b.id) },
    ], batches.slice(0, 10), { onpick: (b) => { const own = new AbortController(), node = h('div', {}, 'Đang đọc…'); dialog('Chi tiết lần nạp', () => node); node.closest('dialog').addEventListener('close', () => own.abort()); follow(b.id, node, own.signal); } })));
  }, 8000);
}
