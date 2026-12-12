// Tìm nhanh (Ctrl+K): nhảy tới trang, tab hoặc sản phẩm bằng vài chữ, không cần nhớ nó nằm ở đâu.
import { api, fill, h, matches, num, productHref } from './core.js';

const PLACES = [
  ['Tổng quan bán hàng', 'doanh thu đơn hàng tỷ lệ hủy tỉnh thành ngành hàng', '#/tong-quan'], ['Danh sách sản phẩm', 'sku tồn nhiều không bán', '#/san-pham'],
  ['Đặt hàng nhà cung cấp', 'đề xuất phiếu điểm đặt hàng tồn kho', '#/nghiep-vu'], ['Báo cáo Power BI', 'data mart pbip refresh', '#/power-bi'],
  ['Luồng dữ liệu', 'kafka minio etl pipeline phát đơn mô phỏng', '#/luong-du-lieu'], ['Nạp dữ liệu', 'tải tệp csv excel json api tồn kho', '#/nap-du-lieu'],
  ['Giám sát: chỉ số chính', 'prometheus độ trễ dịch vụ', '#/giam-sat'], ['Giám sát: dashboard Grafana', 'panel', '#/giam-sat/grafana'], ['Giám sát: cảnh báo', 'luật alert', '#/giam-sat/canh-bao'], ['Giám sát: truy vấn Prometheus', 'promql', '#/giam-sat/truy-van'],
  ['Mô hình AI: đang phục vụ', 'wape sai số phiên bản', '#/mo-hinh'], ['Mô hình AI: thí nghiệm và phiên bản', 'mlflow registry triển khai', '#/mo-hinh/phien-ban'], ['Mô hình AI: huấn luyện và drift', 'train', '#/mo-hinh/huan-luyen'], ['Mô hình AI: thử dự báo', 'predict', '#/mo-hinh/du-bao']]
  .map(([name, words, href]) => ({ name, words, href, kind: 'Trang' }));

let open = null;
export function finder() {
  if (open) return open.close();
  let goods = [], shown = [], active = 0;
  const input = h('input', { type: 'text', role: 'combobox', 'aria-label': 'Tìm trang hoặc sản phẩm', 'aria-expanded': 'true', 'aria-controls': 'finder-list', autocomplete: 'off', spellcheck: 'false', placeholder: 'Tìm trang hoặc sản phẩm' });
  const list = h('ul', { id: 'finder-list', role: 'listbox', 'aria-label': 'Kết quả' });
  const box = h('dialog', { class: 'finder', 'aria-label': 'Tìm nhanh' }, h('div', {}, input, list, h('p', { class: 'small muted' }, 'Phím lên, xuống để chọn. Enter để mở. Esc để đóng.')));
  const go = (item) => { box.close(); location.hash = item.href; };
  const point = (i, scroll = true) => {
    active = Math.max(0, Math.min(shown.length - 1, i));
    [...list.querySelectorAll('[role=option]')].forEach((node, at) => {
      node.setAttribute('aria-selected', String(at === active));
      if (at === active) { input.setAttribute('aria-activedescendant', node.id); if (scroll) node.scrollIntoView({ block: 'nearest' }); }
    });
  };
  const draw = () => {
    const text = input.value.trim();
    shown = [...PLACES.filter((p) => matches(text, p.name, p.words)).slice(0, text ? 5 : 20), ...(text ? goods.filter((g) => matches(text, g.name, g.sku)).slice(0, 8) : [])];
    fill(list, shown.length ? shown.map((item, i) => h('li', { role: 'option', id: `finder-${i}`, onclick: () => go(item), onpointermove: () => { if (active !== i) point(i, false); } }, h('b', {}, item.name), h('span', {}, item.kind))) : h('li', { class: 'none' }, 'Không tìm thấy.'));
    point(0);
  };
  input.addEventListener('input', draw);
  input.addEventListener('keydown', (e) => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); point(active + (e.key === 'ArrowDown' ? 1 : -1)); }
    else if (e.key === 'Enter' && shown[active]) { e.preventDefault(); go(shown[active]); }
  });
  box.addEventListener('click', (e) => { if (e.target === box) box.close(); });
  box.addEventListener('close', () => { box.remove(); open = null; });
  document.body.append(box);
  open = box;
  box.showModal();
  draw();
  api('/api/products').then(({ items }) => {
    goods = items.map((i) => ({ name: i.name, sku: i.sku, href: productHref(i.sku), kind: `${i.sku} · bán ${num(i.units)} trong 30 ngày` }));
    if (box.isConnected && input.value.trim()) draw();
  }).catch(() => {});
}
