// Trang Mô hình AI (#/mo-hinh), bốn tab: mô hình đang phục vụ và sai số thực tế; thí nghiệm và phiên bản
// (triển khai có cổng chất lượng); huấn luyện thử và kiểm tra drift; thử dự báo một SKU. API: /api/models*, /api/jobs*.
import { action, ago, algorithmName, api, card, clock, day, dec, dialog, empty, fill, h, head, num, pct, productHref, seconds, segmented, skeleton, stamp, stat, strip, table, tabs, tag, ticker, toast } from './core.js';
import { columns, lines } from './charts.js';
import { productPicker } from './picker.js';

const TABS = [['phuc-vu', 'Đang phục vụ'], ['phien-ban', 'Thí nghiệm và phiên bản'], ['huan-luyen', 'Huấn luyện và drift'], ['du-bao', 'Thử dự báo']];
const ALGORITHMS = ['seasonal_naive', 'moving_average', 'ridge', 'lightgbm'];
const biasText = (b) => (b === null || b === undefined ? '–' : `${b > 0 ? '+' : ''}${dec(b, 2)}%`);

// ───────── Đang phục vụ ─────────
async function servingTab(root, signal) {
  const load = async () => {
    const d = await api('/api/models');
    if (signal.aborted) return;
    const m = d.metadata ?? {}, r = d.ready.data ?? {}, b = d.batch ?? {}, drift = d.drift;
    const live = d.live_error.filter((x) => x.wape !== null), own = live.some((x) => x.serving);
    const at = (v) => Date.parse(v + 'T00:00:00Z') / 1000, { sold, ahead } = d.demand;
    const mean = (rows) => rows.reduce((s, x) => s + Number(x.units), 0) / rows.length;
    const issues = d.issues ?? [], late = live.reduce((s, x) => s + Number(x.made_late ?? 0), 0), t = d.training ?? {};
    const sparse = issues.length > 0 && issues.length <= 3 && live.filter((x) => x.serving).length <= issues.length;
    const SOURCE = { portal: 'Cổng điều hành', cli: 'Dòng lệnh', unknown: 'Không xác định' };
    fill(root,
      !d.ready.ok && h('div', { class: 'note bad', style: { marginBottom: '16px' } }, 'API dự báo chưa sẵn sàng: chưa nạp được mô hình hoặc chưa đọc được lịch sử.'),
      r.history_stale && h('div', { class: 'note warn', style: { marginBottom: '16px' } }, `Lịch sử đã xác nhận dừng ở ${day(r.history_end, true)}, cũ ${num(r.history_age_days)} ngày. Mô hình vẫn dự báo nhưng dựa trên dữ liệu cũ. Nạp thêm đơn để có ngày mới được xác nhận.`),
      strip({ label: 'Phiên bản', value: `v${m.version ?? '–'} · ${algorithmName(m.champion_algorithm)}`, sub: `${m.stage ?? ''}, đăng ký ${stamp(m.registered_at)}`, word: true },
        { label: 'Sai số khi đánh giá (WAPE)', value: pct(m.metrics?.cv_wape, 2), sub: 'Tổng sai số chia tổng lượng bán, walk-forward 3 fold' },
        { label: 'Độ lệch dự báo', value: biasText(b.cv_bias), sub: b.cv_bias < 0 ? 'Thiên về dự báo thiếu' : 'Thiên về dự báo thừa' },
        { label: 'Nguồn dự báo', value: m.model_source === 'mlflow_registry' ? 'MLflow Registry' : 'Công thức dự phòng', sub: `Học trên ${m.training_data_origin === 'warehouse_live' ? 'ngày đã xác nhận đủ dữ liệu' : m.training_data_origin}`, word: true }),
      h('div', { class: 'grid' }, card('Nhu cầu toàn hệ thống', 'Tổng sản phẩm mỗi ngày', sold.length + ahead.length ? h('div', {},
        lines([{ name: 'Đã bán', color: 'var(--single)', points: sold.map((x) => [at(x.day), Number(x.units)]) }, { name: 'Dự báo', color: 'var(--second)', points: ahead.map((x) => [at(x.day), x.units]), dash: '6 4' }],
          { height: 250, format: num, gap: 86400 * 1.5, dots: true, label: 'Tổng nhu cầu đã bán và dự báo', xLabel: (v, full) => day(new Date(Math.round(v / 86400) * 86400000).toISOString(), full) }),
        h('p', { class: 'small muted', style: { marginTop: '8px' } }, 'Chỗ đường bị ngắt là ngày chưa xác nhận đủ dữ liệu hoặc không có đơn.',
          m.champion_algorithm === 'moving_average' && sold.length > 0 && ahead.length > 0 && mean(ahead) < mean(sold) / 2 && ' Trung bình trượt tính cả những ngày không có đơn, nên đường dự báo nằm thấp hơn những ngày có bán.')) : h('p', { class: 'muted' }, 'Chưa có số liệu.'))),
      h('div', { class: 'grid g2' },
        card('Sai số sau khi triển khai', 'WAPE theo ngày, dự báo trước 1 ngày', live.length
          ? h('div', {}, columns(live.map((x) => ({ label: `${day(x.day)} · v${x.version}`, title: `${day(x.day, true)}, ${algorithmName(x.algorithm)} v${x.version}`, values: { w: x.wape }, x })), [{ key: 'w', name: 'WAPE', color: 'var(--single)' }], { height: 200, every: live.length > 6 ? undefined : 1, format: (v) => pct(v), axis: (v) => num(v) + '%', label: 'WAPE thực tế theo ngày', extra: (q) => [{ value: num(q.x.actual), name: 'bán thực tế' }, { value: num(q.x.predicted), name: 'đã dự báo' }, { value: num(q.x.scored), name: 'SKU được chấm' }] }),
            h('p', { class: 'small muted' }, !own && `Phiên bản ${m.version ?? ''} chưa có ngày nào chấm được; các cột là kết quả của phiên bản trước. `, sparse && `Phiên bản ${m.version} mới phát dự báo ở ${issues.length} mốc lịch sử (${issues.map((x) => day(x.history_end)).join(', ')}), nên mỗi mốc chỉ cho một ngày tầm 1 ngày; từ nay mỗi ngày mới được xác nhận sẽ thêm một cột. `, late > 0 && `${num(late)} dòng là dự báo làm bù: được tạo sau khi ngày đó đã qua (mô hình chỉ thấy lịch sử trước ngày phát). `, 'Chỉ chấm ngày đã xác nhận đủ dữ liệu. Ngày nguồn chỉ chạy một phần có sai số rất cao.'))
          : empty('Chưa chấm được ngày nào', 'Cần một ngày đã xác nhận nằm trong khoảng dự báo.')),
        card('Dự báo theo lô gần nhất', b.snapshot_at_vn ? stamp(b.snapshot_at_vn) : null, table([{ label: '', cell: (x) => x[0] }, { label: '', num: true, cell: (x) => x[1] }], [
          ['Khoảng dự báo', `${day(b.forecast_from)} đến ${day(b.forecast_to, true)}`], ['SKU dùng mô hình', num(b.skus_model)], ['SKU dùng công thức dự phòng vì thiếu lịch sử', num(b.skus_heuristic)], ['SKU lỗi', num(b.skus_failed)], ['Lịch sử đến ngày', day(b.history_end, true)], ['Số đặc trưng đầu vào', num(m.input_feature_count)]]))),
      h('div', { class: 'grid g2' },
        card('Lượt huấn luyện của phiên bản này', t.started_at ? stamp(t.started_at) : null, h('div', {},
          t.source === 'unknown' ? h('p', { class: 'muted' }, 'Không tìm thấy lượt huấn luyện tạo ra run này (có thể run được tạo trước khi cổng lưu tác vụ, hoặc MLflow chưa trả lời).')
            : table([{ label: '', cell: (x) => x[0] }, { label: '', num: true, cell: (x) => x[1] }], [
              ['Chạy từ', SOURCE[t.source] ?? t.source], ['Lịch sử học', `${day(t.history_start, true)} đến ${day(t.history_end, true)}`], ['Số ngày lịch sử', num(t.available_history_days)],
              ['Số SKU', num(t.sku_count)], ['Số dòng huấn luyện', num(t.row_count)], ['Tốt nhất trong lượt', algorithmName(t.best_model)]]),
          t.cli && t.source !== 'cli' && h('p', { class: 'small muted', style: { marginTop: '8px' } }, `Trạng thái huấn luyện trên Grafana và ở /training/status là lượt chạy bằng dòng lệnh lúc ${stamp(t.cli.finished_at)} (lịch sử đến ${day(t.cli.history_end, true)}), không phải lượt tạo ra phiên bản đang phục vụ. Lượt chạy từ cổng không ghi đè tệp trạng thái đó.`))),
        card('Sai số theo tầm dự báo', `Phiên bản ${m.version ?? '–'}, mọi ngày đã chấm được`, (d.horizons ?? []).length
          ? h('div', {}, table([{ label: 'Dự báo trước', cell: (x) => `${x.horizon} ngày` }, { label: 'SKU-ngày chấm', num: true, cell: (x) => num(x.scored) }, { label: 'WAPE', num: true, cell: (x) => pct(x.wape) }, { label: 'Độ lệch', num: true, cell: (x) => biasText(x.bias) }, { label: 'Trong đó làm bù', num: true, cell: (x) => num(x.made_late) }], d.horizons),
            h('p', { class: 'small muted', style: { marginTop: '8px' } }, 'Dự báo càng xa thì sai số thường càng lớn. “Làm bù” là dự báo tạo sau khi ngày mục tiêu đã qua, nên chưa phải sai số của dự báo đưa ra trước.'))
          : empty('Chưa chấm được dự báo nào', 'Cần ngày mục tiêu đã xác nhận đủ dữ liệu.'))),
      h('div', { class: 'row between card' }, h('p', { class: 'small muted', style: { maxWidth: '70ch' } }, 'Nạp lại buộc API đọc manifest và tải lại đúng phiên bản hiện tại từ Registry. Không đổi mô hình.'), action('Nạp lại mô hình', async () => { const x = await api('/api/models/reload', { method: 'POST', body: {} }); toast(`API đã nạp phiên bản ${x.data.version}.`); load(); })));
  };
  await load();
}

// ───────── Thí nghiệm và phiên bản ─────────
const confirmText = 'TRIỂN KHAI';
async function deployDialog(target, label, done) {
  const check = await api('/api/models/check?' + new URLSearchParams(target));
  dialog(`Đưa ${label} vào phục vụ`, (close) => {
    const typed = h('input', { id: 'confirm', autocomplete: 'off' }), reason = h('textarea', { id: 'reason' });
    return h('div', { class: 'stack' },
      h('p', {}, `Thay phiên bản ${check.current.version} (${algorithmName(check.current.champion_algorithm)}, WAPE ${pct(check.current.metrics?.cv_wape, 2)}) bằng ${algorithmName(check.run.algorithm)}, WAPE ${pct(check.run.wape, 2)}.`),
      h('p', { class: 'small muted' }, 'Hai số này đo trên khoảng ngày khác nhau nên không so trực tiếp được.', check.peer && ` So trong cùng lượt: ${algorithmName(check.peer.algorithm)} đạt ${pct(check.peer.wape, 2)}.`),
      h('ul', { class: 'checks' }, check.checks.map((c) => h('li', { class: c.ok ? '' : 'no' }, h('span', {}, c.label, (c.detail || (!c.ok && c.blocking)) && h('small', {}, c.detail || 'Điều kiện bắt buộc'))))),
      !check.allowed ? h('div', { class: 'note bad' }, 'Không thể triển khai vì chưa đạt điều kiện bắt buộc.') : h('div', { class: 'stack' },
        !check.passed && h('div', { class: 'note warn stack' }, h('p', {}, 'Mô hình chưa đạt cổng chất lượng. Muốn vẫn triển khai, hãy ghi lý do; lý do được lưu vào nhật ký.'), h('label', { class: 'field' }, 'Lý do', reason)),
        h('label', { class: 'field' }, `Gõ ${confirmText} để xác nhận`, typed),
        h('p', { class: 'small muted' }, 'Nếu API không nạp được phiên bản mới, hệ thống tự quay về phiên bản cũ. Sau khi đổi, dự báo 14 ngày được tạo lại tự động.'),
        action('Đưa vào phục vụ', async () => {
          const x = await api('/api/models/deploy', { method: 'POST', body: { ...target, confirm: typed.value, reason: reason.value } }).catch((e) => { if (e.data?.status === 'failed') throw new Error(`Triển khai không thành công, phiên bản cũ ${e.data.restored ? 'đã được khôi phục' : 'CẦN KIỂM TRA LẠI'}. ${e.data.error}`); throw e; });
          close(); toast(`Phiên bản ${x.to_version} đang phục vụ.`); done();
        }, { main: true })));
  });
}

async function registryTab(root, signal) {
  const load = async () => {
    const d = await api('/api/models/registry');
    if (signal.aborted) return;
    const pick = (target, label) => action('Đưa vào phục vụ', () => deployDialog(target, label, load), { tiny: true });
    fill(root,
      h('div', { class: 'grid' }, card('Phiên bản trong Registry', 'Phiên bản cũ được giữ lại để quay về khi cần', table([
        { label: 'Phiên bản', cell: (v) => h('b', {}, `v${v.version}`) }, { label: 'Thuật toán', cell: (v) => algorithmName(v.algorithm) }, { label: 'WAPE', num: true, cell: (v) => pct(v.wape, 2) },
        { label: 'Đăng ký', cell: (v) => stamp(v.created_at) }, { label: 'Trạng thái', cell: (v) => (v.serving ? tag('Đang phục vụ', 'ok') : tag(v.stage === 'Archived' ? 'Lưu trữ' : v.stage ?? 'Chưa xếp')) },
        { label: '', cell: (v) => (v.serving ? '' : pick({ version: v.version }, `phiên bản ${v.version}`)) }], d.versions, { selected: (v) => v.serving }))),
      h('h2', { style: { margin: '26px 0 12px' } }, 'Các lượt huấn luyện'),
      d.groups.length ? d.groups.slice(0, 4).map((g) => h('div', { class: 'grid' }, card(`Lượt ${stamp(g.started_at)}`, `${g.experiment === 'demand-forecasting-portal' ? 'Chạy từ cổng này' : 'Chạy từ dòng lệnh'}${g.comparable ? '' : ', giao thức cũ nên không so được'}`, table([
        { label: 'Thuật toán', cell: (r) => h('span', {}, h('b', {}, algorithmName(r.algorithm)), r.run_id === g.best_run_id && [' ', tag('Tốt nhất lượt', 'ok')]) },
        { label: 'WAPE', main: true, cell: (r) => h('span', { class: 'meter' }, h('i', { style: { width: `${(60 * (r.wape ?? 0)) / Math.max(...g.runs.map((x) => x.wape ?? 0), 1)}%` } }), pct(r.wape, 2)) }, { label: 'Độ lệch', num: true, cell: (r) => biasText(r.bias) }, { label: 'MAE', num: true, cell: (r) => dec(r.mae, 2) }, { label: 'RMSE', num: true, cell: (r) => dec(r.rmse, 2) }, { label: 'Dòng chấm', num: true, cell: (r) => num(r.scored_rows) },
        { label: '', cell: (r) => (g.comparable && !d.versions.some((v) => v.run_id === r.run_id) ? pick({ run_id: r.run_id }, `${algorithmName(r.algorithm)} của lượt này`) : h('span', { class: 'small muted' }, d.versions.filter((v) => v.run_id === r.run_id).map((v) => `Đã là v${v.version}`).join(', '))) }], g.runs)))) : empty('Chưa có lượt huấn luyện', 'Chạy một lượt ở mục Huấn luyện và drift.'),
      card('Nhật ký thay đổi mô hình', 'Mọi thao tác từ cổng này', table([{ label: 'Thời điểm', cell: (a) => stamp(a.at) }, { label: 'Thao tác', cell: (a) => ({ deploy: 'Triển khai', rollback: 'Đổi phiên bản', reload: 'Nạp lại' }[a.action]) }, { label: 'Từ → đến', cell: (a) => `${a.from_version ? 'v' + a.from_version + ' → ' : ''}${a.to_version ? 'v' + a.to_version : '–'}` }, { label: 'Kết quả', cell: (a) => tag(a.status === 'succeeded' ? 'Thành công' : 'Không thành công', a.status === 'succeeded' ? 'ok' : 'bad') }, { label: 'Ghi chú', cell: (a) => a.error ?? a.reason ?? '' }], d.audit, { none: 'Chưa có thay đổi nào.' })));
  };
  await load();
}

// ───────── Huấn luyện và drift ─────────
async function jobsTab(root, signal) {
  const picks = new Set(ALGORITHMS), running = h('div', {}), list = h('div', {}), driftBox = h('div', {});
  const publish = h('input', { type: 'checkbox', id: 'drift-publish', checked: true });
  fill(root, running, h('div', { class: 'grid g2' },
    card('Huấn luyện thử', 'Không đổi mô hình đang phục vụ', h('div', { class: 'stack' }, h('p', {}, 'Học lại trên các ngày đã xác nhận đủ dữ liệu, chấm bằng walk-forward 3 fold rồi ghi kết quả vào MLflow. Naive luôn chạy kèm để làm mốc so sánh.'),
      h('div', { class: 'row' }, ALGORITHMS.map((a) => h('label', { class: 'check' }, h('input', { type: 'checkbox', id: 'alg-' + a, checked: true, onchange: (e) => (e.target.checked ? picks.add(a) : picks.delete(a)) }), algorithmName(a)))),
      h('div', { class: 'row' }, action('Bắt đầu huấn luyện', async () => { await api('/api/jobs/start/train', { method: 'POST', body: { models: [...picks, 'naive'] } }); toast('Đã bắt đầu huấn luyện.'); refresh(); }, { main: true })))),
    card('Kiểm tra drift', 'So 7 ngày gần nhất với 28 ngày trước đó', h('div', { class: 'stack' }, driftBox, h('label', { class: 'check small' }, publish, 'Cập nhật kết quả lên Prometheus và Grafana (bản cũ được lưu lại)'), h('div', { class: 'row' }, action('Chạy kiểm tra', async () => { await api('/api/jobs/start/drift', { method: 'POST', body: { publish: publish.checked } }); toast('Đang dựng lại đặc trưng và so sánh phân phối.'); refresh(); }, { main: true }))))), list);

  const drawDrift = async () => {
    const { drift: d } = await api('/api/models');
    const rows = Object.entries(d?.features_evaluated ?? {}).sort((a, b) => b[1].ks_statistic - a[1].ks_statistic);
    const daily = d?.daily ?? [], spikes = daily.filter((x) => x.spike && x.window === 'reference');
    fill(driftBox, !d ? h('p', { class: 'muted' }, 'Chưa có lần kiểm tra nào.') : h('div', { class: 'stack' },
      h('div', { class: 'row between' }, stat('Đặc trưng thay đổi phân phối', `${num(d.number_of_drifted_features)}/${num(d.number_of_features)}`, `Kiểm tra ${ago(d.evaluated_at)}${d.current_window ? `, cửa sổ ${day(d.current_window[0])} đến ${day(d.current_window[1])}` : ''}`), tag(d.dataset_drift_detected ? 'Có drift' : 'Không có drift', d.dataset_drift_detected ? 'warn' : 'ok')),
      !d.provenance_known && h('div', { class: 'note warn small' }, 'Kết quả này không ghi nguồn dữ liệu nên không dùng để kết luận. Hãy chạy lại kiểm tra.'),
      daily.length > 0 && h('div', {}, h('p', { class: 'small', style: { margin: '4px 0 6px' } }, 'Số đơn mỗi ngày của hai cửa sổ đã so'),
        columns(daily.map((x) => ({ label: day(x.day), title: `${day(x.day, true)}${x.spike ? ', cao bất thường' : ''}`, values: { [x.window]: Number(x.orders) }, x })),
          [{ key: 'reference', name: 'Cửa sổ tham chiếu', color: 'var(--second)' }, { key: 'current', name: 'Cửa sổ hiện tại', color: 'var(--single)' }],
          { height: 170, format: num, label: 'Số đơn mỗi ngày trong hai cửa sổ drift', extra: (q) => [{ value: num(q.x.units), name: 'sản phẩm bán' }] }),
        h('p', { class: 'small muted', style: { marginTop: '6px' } }, spikes.length
          ? `Cửa sổ tham chiếu có ${spikes.length} ngày số đơn từ 2 lần mức thường trở lên (${spikes.map((x) => day(x.day)).join(', ')}). Các đặc trưng trung bình trượt và độ lệch chuẩn trượt rất nhạy với những ngày này, nên kết quả drift có thể do đột biến (thử tải, khuyến mãi) chứ chưa chắc do hành vi mua thay đổi. Xem lại nguyên nhân trước khi huấn luyện lại.`
          : 'Cửa sổ tham chiếu không có ngày đột biến về số đơn. Số liệu lấy theo kho hiện tại.')),
      h('details', {}, h('summary', {}, 'Chi tiết từng đặc trưng'), h('div', { style: { marginTop: '8px' } }, table([{ label: 'Đặc trưng', cell: (r) => h('code', {}, r[0]) }, { label: 'KS', num: true, cell: (r) => dec(r[1].ks_statistic, 2) }, { label: 'p-value', num: true, cell: (r) => (r[1].p_value < 0.001 ? '< 0,001' : r[1].p_value.toLocaleString('vi-VN', { maximumFractionDigits: 3 })) }, { label: 'TB trước', num: true, cell: (r) => dec(r[1].ref_mean, 2) }, { label: 'TB nay', num: true, cell: (r) => dec(r[1].curr_mean, 2) }, { label: '', cell: (r) => (r[1].drift_detected ? 'Đổi' : '') }], rows)))));
  };

  let before = null;
  const STATUS = { running: ['Đang chạy', 'warn'], succeeded: ['Xong', 'ok'], failed: ['Lỗi', 'bad'], cancelled: ['Đã dừng', ''], interrupted: ['Gián đoạn', 'bad'] };
  const name = (j) => (j.kind === 'train' ? 'Huấn luyện thử' : 'Kiểm tra drift');
  const refresh = async () => {
    const { jobs } = await api('/api/jobs');
    if (signal.aborted) return;
    const now = jobs.find((j) => j.status === 'running');
    if (now) {
      const log = await api('/api/jobs/' + now.id);
      fill(running, card(`${name(now)} đang chạy, ${seconds(Date.now() / 1000 - now.started_at)}`, action('Dừng', async () => { await api('/api/jobs/cancel', { method: 'POST', body: {} }); refresh(); }, { tiny: true, danger: true }), h('pre', {}, log.lines.slice(-12).join('\n') || 'Đang chuẩn bị vùng làm việc…')), h('div', { style: { height: '18px' } }));
    } else fill(running);
    const mark = JSON.stringify(jobs.map((j) => [j.id, j.status]));
    if (mark !== before) {
      if (before && !now) drawDrift();
      before = mark;
      fill(list, card('Các lần chạy', 'Bấm để xem nhật ký', table([{ label: 'Bắt đầu', cell: (j) => stamp(j.started_at) }, { label: 'Tác vụ', cell: name }, { label: 'Trạng thái', cell: (j) => tag(...STATUS[j.status]) }, { label: 'Thời gian', num: true, cell: (j) => (j.finished_at ? seconds(j.finished_at - j.started_at) : '–') }, { label: 'Kết quả', cell: (j) => j.message }], jobs, {
        none: 'Chưa có lần chạy nào.', onpick: async (j) => { const log = await api('/api/jobs/' + j.id); dialog(`Nhật ký ${name(j).toLowerCase()}`, () => h('pre', {}, log.lines.join('\n') || 'Không có nhật ký.')); } })));
    }
  };
  await Promise.all([drawDrift(), ticker(signal, refresh, 3000)]);
}

// ───────── Thử dự báo ─────────
async function predictTab(root, signal, wanted) {
  const items = (await api('/api/products')).items.filter((i) => i.lines > 0);
  if (signal.aborted) return;
  if (!items.length) return fill(root, empty('Chưa có sản phẩm nào', 'Cần có đơn hàng trong kho để dự báo.'));
  const result = h('div', {});
  let sku = items.find((i) => i.sku === wanted)?.sku ?? items[0].sku, days = 14, turn = 0;
  const run = async () => {
    const mine = ++turn;
    result.classList.add('loading');
    try {
      const d = await api('/api/models/predict', { method: 'POST', body: { sku, days } });
      if (!signal.aborted && mine === turn) draw(d);
    } catch (error) {
      if (!signal.aborted && mine === turn) fill(result, h('div', { class: 'note bad' }, error.message));
    } finally { if (mine === turn) result.classList.remove('loading'); }
  };
  const draw = (d) => {
    const at = (v) => Date.parse(v + 'T00:00:00Z') / 1000, forecast = d.forecast.map((f) => [at(f.date), f.predicted_demand ?? f.predicted_quantity]);
    const history = d.history.map((x) => [at(x.day), Number(x.units)]), model = d.model_source === 'mlflow_registry';
    fill(result, card(d.product_name, h('a', { class: 'small', href: productHref(d.sku) }, 'Xem chi tiết sản phẩm'),
      h('p', { class: 'small muted id', style: { marginBottom: '14px' } }, d.sku),
      h('div', { class: 'grid g3' }, stat('Tổng nhu cầu dự báo', num(d.total_predicted_demand), `${day(d.from_date)} đến ${day(d.to_date, true)}, ${num(d.total_predicted_demand / forecast.length)} mỗi ngày`), stat('Mô hình', model ? `v${d.model_version}` : 'Công thức dự phòng', model ? 'Từ MLflow Registry' : 'SKU chưa đủ lịch sử cho mô hình'), stat('Lịch sử dùng', d.history_source === 'warehouse' ? 'Kho dữ liệu' : d.history_source, `Đến ${day(d.history_end, true)}, chỉ ngày đã xác nhận`, true)),
      lines([{ name: 'Đã bán', color: 'var(--single)', points: history }, { name: 'Dự báo', color: 'var(--second)', points: forecast, dash: '6 4' }], { height: 260, format: num, gap: 86400 * 1.5, label: 'Lượng bán và dự báo', xLabel: (v, full) => day(new Date(Math.round(v / 86400) * 86400000).toISOString(), full) }),
      h('p', { class: 'small muted', style: { marginTop: '10px' } }, 'Chỗ đường bị ngắt là ngày chưa xác nhận đủ dữ liệu. Naive và Trung bình trượt chỉ dựa trên mức bán gần đây nên đường dự báo gần như nằm ngang.')));
  };
  fill(root, h('div', { class: 'card row', style: { alignItems: 'end', gap: '14px 20px', marginBottom: '18px' } },
    h('div', { style: { flex: '1 1 300px', maxWidth: '560px' } }, productPicker(items, { value: sku, label: 'Sản phẩm', onpick: (i) => { sku = i.sku; run(); } })),
    h('div', { class: 'field' }, h('span', {}, 'Dự báo cho'), segmented('Số ngày dự báo', [[7, '7 ngày'], [14, '14 ngày'], [30, '30 ngày']], days, (v) => { days = v; run(); }))), result);
  await run();
}

export default async function render(root, signal, sub, detail) {
  const body = h('div', {});
  let local = null;
  const open = (key) => {
    local?.abort(); local = new AbortController(); signal.addEventListener('abort', () => local.abort());
    fill(body, skeleton());
    Promise.resolve({ 'phuc-vu': servingTab, 'phien-ban': registryTab, 'huan-luyen': jobsTab, 'du-bao': predictTab }[key](body, local.signal, detail)).catch((e) => fill(body, h('div', { class: 'note bad' }, e.message)));
  };
  const current = TABS.some(([k]) => k === sub) ? sub : 'phuc-vu';
  fill(root, head('Mô hình dự báo nhu cầu', 'Huấn luyện và đổi mô hình do người vận hành quyết định. Hệ thống kiểm tra điều kiện, ghi nhật ký và tự quay về bản cũ khi có lỗi.'), tabs(TABS, current, open), body);
  open(current);
}
