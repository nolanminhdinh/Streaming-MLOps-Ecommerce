import { $, api, dialog, fill, h, hideTipOnScroll, seconds, table, tag, ticker, toast } from './core.js';
import { hideTip } from './charts.js';
import overview from './page-overview.js';
import flow from './page-flow.js';
import ingest from './page-ingest.js';
import monitor from './page-monitor.js';
import models from './page-models.js';
import business from './page-business.js';
import product from './page-product.js';

const icon = (...paths) => () => h('svg', { viewBox: '0 0 24 24', 'aria-hidden': 'true' }, paths.map((d) => h('path', { d })));
const PAGES = [
  { id: 'tong-quan', name: 'Tổng quan', render: overview, icon: icon('M4 20V10M10 20V4M16 20v-7M21 20H3') },
  { id: 'luong-du-lieu', name: 'Luồng dữ liệu', render: flow, icon: icon('M3 7h12l-3-3M21 17H9l3 3') },
  { id: 'nap-du-lieu', name: 'Nạp dữ liệu', render: ingest, icon: icon('M12 15V3M8 7l4-4 4 4M4 15v5h16v-5') },
  { id: 'giam-sat', name: 'Giám sát', render: monitor, icon: icon('M3 12h4l3-8 4 16 3-8h4') },
  { id: 'mo-hinh', name: 'Mô hình AI', render: models, icon: icon('M12 3l8 4.500v9L12 21l-8-4.500v-9zM12 12l8-4.500M12 12v9M12 12L4 7.500') },
  { id: 'nghiep-vu', name: 'Đặt hàng, Power BI', render: business, icon: icon('M4 7h16v13H4zM9 7V4h6v3M4 12h16') },
  { id: 'san-pham', name: 'Chi tiết sản phẩm', render: product, parent: 'tong-quan' },
];

let leaving = null;

const decode = (part) => { try { return decodeURIComponent(part); } catch { return part; } };

async function route() {
  const [id, sub, detail] = location.hash.replace(/^#\/?/, '').split('/').map(decode);
  const page = PAGES.find((p) => p.id === id) ?? PAGES[0];
  leaving?.abort();
  leaving = new AbortController();
  document.querySelectorAll('dialog').forEach((d) => d.close());
  hideTip();
  fill($('#nav'), PAGES.filter((p) => !p.parent).map((p) => h('a', { href: '#/' + p.id, 'aria-current': p === page ? 'page' : p.id === page.parent ? 'true' : null }, p.icon(), p.name)));
  document.title = `${page.name} · Cổng điều hành bán hàng`;
  const root = h('div', { class: 'stack' }, h('p', { class: 'muted' }, 'Đang tải…'));
  $('#page').replaceChildren(root);
  scrollTo(0, 0);
  try {
    await page.render(root, leaving.signal, sub, detail);
  } catch (error) {
    if (!leaving.signal.aborted) fill(root, h('h1', {}, page.name), h('div', { class: 'note bad' }, error.message), h('button', { class: 'btn', type: 'button', onclick: route }, 'Tải lại trang này'));
  }
}

let services = null;
async function checkHealth() {
  const button = $('#health');
  try {
    services = (await api('/api/services')).services;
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

addEventListener('hashchange', route);
hideTipOnScroll(hideTip);
route();
ticker(new AbortController().signal, checkHealth, 20000);
