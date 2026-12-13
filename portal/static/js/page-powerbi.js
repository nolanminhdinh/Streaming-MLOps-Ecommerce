// Trang Power BI (#/power-bi): đường dẫn tệp báo cáo PBIP, các trang của báo cáo, và lịch sử làm mới data mart mà Power BI đọc.
import { action, api, card, copy, day, dec, fill, h, head, num, stamp, strip, table } from './core.js';
import { columns } from './charts.js';

const FILE = 'powerbi/BaoCaoQuanLy/BaoCaoQuanLy.pbip';
const PAGES = [['Tồn kho', 'SKU nào sắp hết hoặc tồn đọng'], ['Dự báo AI', 'Nhu cầu 14 ngày tới, so với thực tế'], ['Đặt hàng nhà cung cấp', 'Đặt gì, bao nhiêu, trước ngày nào'], ['Đơn hàng từ các sàn', 'Doanh thu, tỷ lệ hủy, kênh bán'], ['Chi tiết SKU', 'Toàn bộ số liệu của một SKU'], ['Độ tin cậy dữ liệu', 'Dòng bị cách ly, ngày đã xác nhận, mô hình']];

export default async function render(root, signal) {
  const data = await api('/api/business');
  if (signal.aborted) return;
  const runs = [...data.mart].reverse();
  fill(root, head('Báo cáo Power BI', 'Cổng này cho cái nhìn tổng quát hằng ngày. Power BI dùng cùng data mart để phân tích sâu theo nghiệp vụ.'),
    strip({ label: 'Data mart làm mới gần nhất', value: stamp(data.freshness.mart_refreshed_at), word: true, sub: 'Tự chạy sau mỗi chu kỳ của pipeline' },
      { label: 'Ngày gần nhất đủ dữ liệu', value: day(data.freshness.last_confirmed_day, true), word: true, sub: 'Đã xác nhận, dùng để huấn luyện và chấm sai số' },
      { label: 'Dòng hàng trong kho', value: num(data.freshness.order_lines), word: true, sub: `Dòng mới nhất ${stamp(data.freshness.last_order_loaded_at)}` }),
    h('div', { class: 'grid g2' },
      card('Mở báo cáo', null, h('div', { class: 'stack' },
        h('ol', { class: 'howto' }, h('li', {}, 'Mở tệp dưới đây bằng Power BI Desktop.'), h('li', {}, 'Bấm Refresh để lấy số mới nhất từ data mart. Hệ thống phải đang chạy.'), h('li', {}, 'Khi lưu, chọn “Don’t upgrade” để giữ định dạng dự án.')),
        h('div', { class: 'row' }, h('code', { class: 'path' }, FILE), action('Chép đường dẫn', () => copy(FILE), { tiny: true })),
        h('p', { class: 'small muted' }, 'Làm mới theo lịch và cảnh báo tự động cần Power BI Service; dự án chưa cấu hình phần này.'))),
      card('Sáu trang của báo cáo', null, table([{ label: 'Trang', cell: (p) => h('b', {}, p[0]) }, { label: 'Trả lời câu hỏi', cell: (p) => p[1] }], PAGES))),
    h('div', { class: 'grid' }, card('Thời gian làm mới data mart', `${num(runs.length)} lần gần nhất`, columns(runs.map((m) => ({ label: stamp(m.finished_at).slice(6), title: `${stamp(m.started_at)}, ${m.mode === 'full' ? 'làm mới toàn bộ' : 'chỉ phần mới'}`, values: { s: m.seconds ?? 0 } })), [{ key: 's', name: 'thời gian chạy', color: 'var(--single)' }], { height: 180, format: (v) => `${dec(v, 2)} giây`, axis: (v) => `${dec(v)} s`, label: 'Thời gian làm mới data mart' }))));
}
