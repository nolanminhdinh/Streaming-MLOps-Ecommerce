// Ô chọn sản phẩm: gõ tên (có dấu hoặc không dấu) hoặc mã SKU. Nhiều SKU trùng tên nên luôn hiện mã kèm theo.
import { fill, h, matches, num } from './core.js';

const LIMIT = 40;
let serial = 0;

export function productPicker(items, { value, label, onpick }) {
  const id = `picker${++serial}`;
  let chosen = items.find((i) => i.sku === value) ?? null, shown = [], active = 0;
  const input = h('input', { id, type: 'text', role: 'combobox', autocomplete: 'off', spellcheck: 'false', 'aria-autocomplete': 'list', 'aria-expanded': 'false', 'aria-controls': id + '-list', placeholder: 'Gõ tên sản phẩm hoặc mã SKU' });
  const list = h('ul', { id: id + '-list', role: 'listbox', 'aria-label': label, hidden: true });
  const rest = () => { input.value = chosen ? chosen.name : value ?? ''; };

  const close = () => { list.hidden = true; input.setAttribute('aria-expanded', 'false'); input.removeAttribute('aria-activedescendant'); };
  const choose = (item) => { chosen = item; rest(); close(); onpick(item); };
  const point = (index, scroll = true) => {
    active = Math.max(0, Math.min(shown.length - 1, index));
    const options = [...list.querySelectorAll('[role=option]')];
    options.forEach((node, i) => node.setAttribute('aria-selected', String(i === active)));
    if (!options[active]) return;
    input.setAttribute('aria-activedescendant', options[active].id);
    // Cuộn riêng danh sách; scrollIntoView sẽ kéo theo cả trang.
    const top = options[active].offsetTop, bottom = top + options[active].offsetHeight;
    if (scroll && top < list.scrollTop) list.scrollTop = top - 5;
    else if (scroll && bottom > list.scrollTop + list.clientHeight) list.scrollTop = bottom - list.clientHeight + 5;
  };
  const open = (text) => {
    const found = items.filter((i) => matches(text, i.name, i.sku));
    shown = found.slice(0, LIMIT);
    fill(list, shown.map((item, i) => h('li', { role: 'option', id: `${id}-${i}`, 'aria-selected': 'false', onclick: () => choose(item), onpointermove: () => { if (i !== active) point(i, false); } },
      h('b', {}, item.name), h('span', {}, `${item.sku} · ${item.units ? `bán ${num(item.units)} trong 30 ngày` : '30 ngày qua chưa bán'}`))),
      !found.length && h('li', { class: 'none' }, 'Không có sản phẩm nào khớp.'),
      found.length > LIMIT && h('li', { class: 'none' }, `Còn ${num(found.length - LIMIT)} sản phẩm khác. Gõ thêm để thu hẹp.`));
    list.hidden = false;
    input.setAttribute('aria-expanded', 'true');
    list.scrollTop = 0;
    point(text ? 0 : Math.max(0, shown.indexOf(chosen)));
  };

  // Giữ tiêu điểm ở ô nhập khi bấm hoặc kéo thanh cuộn của danh sách.
  list.addEventListener('mousedown', (e) => e.preventDefault());
  input.addEventListener('focus', () => { input.select(); open(''); });
  input.addEventListener('click', () => { if (list.hidden) open(''); });
  input.addEventListener('input', () => open(input.value));
  input.addEventListener('blur', () => { close(); rest(); });
  input.addEventListener('keydown', (e) => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') { e.preventDefault(); if (list.hidden) open(''); else point(active + (e.key === 'ArrowDown' ? 1 : -1)); }
    else if (e.key === 'Enter' && !list.hidden) { e.preventDefault(); if (shown[active]) choose(shown[active]); }
    else if (e.key === 'Escape' && !list.hidden) { e.preventDefault(); close(); rest(); }
  });
  rest();
  return h('div', { class: 'field picker' }, h('label', { for: id }, label), h('div', {}, input, list));
}
