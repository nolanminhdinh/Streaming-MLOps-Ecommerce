// Điểm vào của giao diện cổng điều hành (ứng dụng một trang, không cần Internet).
// Đọc địa chỉ sau dấu # (ví dụ #/mo-hinh/thu-nghiem) để chọn trang cần vẽ, dựng menu bên trái,
// và cứ 20 giây kiểm tra trạng thái các dịch vụ (/api/services) để cập nhật ô trạng thái và số cạnh tên trang.
import { $, api, dialog, fill, h, hideTipOnScroll, num, seconds, skeleton, table, tag, ticker, toast } from './core.js';
import { hideTip } from './charts.js';
import overview from './page-overview.js';
import flow from './page-flow.js';
import ingest from './page-ingest.js';
import monitor from './page-monitor.js';
import models from './page-models.js';
import business from './page-business.js';
import product from './page-product.js';
import powerbi from './page-powerbi.js';
import { finder } from './finder.js';

const icon = (...paths) => () => h('svg', { viewBox: '0 0 24 24', 'aria-hidden': 'true' }, paths.map((d) => h('path', { d })));
// Danh sách trang: id là đường dẫn sau #/, render là hàm vẽ trang (mỗi trang một tệp page-*.js).
const PAGES = [
  { id: 'tong-quan', name: 'Tổng quan', group: 'Kinh doanh', render: overview, icon: icon('M4 20V10M10 20V4M16 20v-7M21 20H3') },
  { id: 'san-pham', name: 'Sản phẩm', group: 'Kinh doanh', render: product, icon: icon('M4 8l8-4 8 4v8l-8 4-8-4zM4 8l8 4 8-4M12 12v8') },
  { id: 'nghiep-vu', name: 'Đặt hàng', group: 'Kinh doanh', render: business, icon: icon('M3 4h2l2.500 11h10l2.500-8H6M9 20h.01M16 20h.01'), badge: 'SKU cần đặt hàng' },
  { id: 'power-bi', name: 'Power BI', group: 'Kinh doanh', render: powerbi, icon: icon('M4 4h16v12H4zM9 20h6M12 16v4M8 12v-2M12 12V7M16 12V9') },
  { id: 'luong-du-lieu', name: 'Luồng dữ liệu', group: 'Dữ liệu', render: flow, icon: icon('M3 7h12l-3-3M21 17H9l3 3') },
  { id: 'nap-du-lieu', name: 'Nạp dữ liệu', group: 'Dữ liệu', render: ingest, icon: icon('M12 15V3M8 7l4-4 4 4M4 15v5h16v-5') },
  { id: 'giam-sat', name: 'Giám sát', group: 'Vận hành', render: monitor, icon: icon('M3 12h4l3-8 4 16 3-8h4'), badge: 'cảnh báo đang bật' },
  { id: 'mo-hinh', name: 'Mô hình AI', group: 'Vận hành', render: models, icon: icon('M3 17l6-7 4 4 8-9M21 5h-5M21 5v5M3 21h18') },
];

let leaving = null;

const decode = (part) => { try { return decodeURIComponent(part); } catch { return part; } };

let current = null, badges = {};
// Vẽ menu bên trái theo nhóm, đánh dấu trang đang xem và số cần chú ý (badge).
function drawNav() {
  const groups = [...new Set(PAGES.map((p) => p.group))];
  fill($('#nav'), groups.map((group) => h('div', { role: 'group', 'aria-label': group }, h('span', { class: 'group', 'aria-hidden': 'true' }, group),
    PAGES.filter((p) => p.group === group).map((p) => h('a', { href: '#/' + p.id, 'aria-current': p === current ? 'page' : null }, p.icon(), p.name,
      badges[p.id] > 0 && h('b', { class: 'badge', title: `${num(badges[p.id])} ${p.badge}` }, num(badges[p.id]), h('span', { class: 'sr' }, ' ' + p.badge)))))));
}

// Đổi trang theo địa chỉ: hủy các việc lặp của trang cũ, đóng hộp thoại, rồi gọi hàm vẽ trang mới.
// Địa chỉ dạng #/<trang>/<mục con>/<chi tiết>?<bộ lọc>.
async function route() {
  const [path, search = ''] = location.hash.replace(/^#\/?/, '').split('?');
  const [id, sub, detail] = path.split('/').map(decode);
  const page = PAGES.find((p) => p.id === id) ?? PAGES[0];
  leaving?.abort();
  leaving = new AbortController();
  document.querySelectorAll('dialog').forEach((d) => d.close());
  hideTip();
  current = page;
  drawNav();
  document.title = `${page.name} · Cổng điều hành bán hàng`;
  const root = h('div', { class: 'page' }, skeleton());
  $('#page').replaceChildren(root);
  scrollTo(0, 0);
  try {
    await page.render(root, leaving.signal, sub, detail, new URLSearchParams(search));
  } catch (error) {
    if (!leaving.signal.aborted) fill(root, h('h1', {}, page.name), h('div', { class: 'note bad' }, error.message), h('button', { class: 'btn', type: 'button', onclick: route }, 'Tải lại trang này'));
  }
}

let services = null;
// Hỏi trạng thái dịch vụ, cập nhật ô trạng thái ở góc trên và số cạnh tên trang.
async function checkHealth() {
  const button = $('#health');
  try {
    const data = await api('/api/services');
    services = data.services;
    if (JSON.stringify(data.badges) !== JSON.stringify(badges)) { badges = data.badges; drawNav(); }
    const down = services.filter((s) => !s.ok);
    fill(button, h('span', { class: `dot ${down.length ? 'bad' : 'ok'}` }), h('span', {}, down.length ? `${down.length} dịch vụ có sự cố` : `${services.length} dịch vụ hoạt động`));
  } catch (error) {
    services = null;
    fill(button, h('span', { class: 'dot bad' }), h('span', {}, 'Mất kết nối tới cổng'));
  }
}

$('#health').addEventListener('click', async () => {
  await checkHealth();
  if (!services) return toast('Không đọc được trạng thái dịch vụ.', true);
  dialog('Trạng thái dịch vụ', () => table([
    { label: 'Dịch vụ', cell: (s) => h('span', {}, h('b', {}, s.name), h('span', { class: 'sub' }, s.note)) },
    { label: 'Trạng thái', cell: (s) => tag(s.ok ? 'Hoạt động' : `Sự cố${s.error ? ` (${s.error})` : ''}`, s.ok ? 'ok' : 'bad') },
    { label: 'Phản hồi', num: true, cell: (s) => (s.ms === undefined ? '–' : seconds(s.ms / 1000)) },
    { label: 'Mở riêng', cell: (s) => s.link && h('a', { href: s.link, target: '_blank', rel: 'noopener' }, 'Mở') },
  ], services));
});

$('#find').addEventListener('click', finder);
addEventListener('keydown', (e) => { if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') { e.preventDefault(); finder(); } });
addEventListener('hashchange', route);
hideTipOnScroll(hideTip);
route();
ticker(new AbortController().signal, checkHealth, 20000);
