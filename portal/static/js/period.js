// Kỳ báo cáo và sàn đang chọn, dùng chung cho Tổng quan và Chi tiết sản phẩm để hai trang cùng một phạm vi số liệu.
import { day, h, segmented, setQuery } from './core.js';

export const view = { days: 30, platform: '' };
export const PERIODS = [[7, '7 ngày'], [30, '30 ngày'], [90, '90 ngày'], [365, '1 năm']];
export const PLATFORMS = [['', 'Cả hai sàn'], ['shopee', 'Shopee'], ['tiktok', 'TikTok Shop']];
export const SERIES = [{ key: 'shopee', name: 'Shopee', color: 'var(--shopee)' }, { key: 'tiktok', name: 'TikTok Shop', color: 'var(--tiktok)' }];
export const scopeQuery = () => `days=${view.days}${view.platform ? `&platform=${view.platform}` : ''}`;

export function readScope(query) {
  const days = Number(query.get('ky'));
  if (PERIODS.some(([d]) => d === days)) view.days = days;
  if (query.has('san') && PLATFORMS.some(([p]) => p === query.get('san'))) view.platform = query.get('san');
}

// Hai bộ chọn kỳ và sàn dùng chung ở mọi trang bán hàng; `extra` là bộ lọc riêng của trang, cũng ghi lên địa chỉ.
export function scopeBar(onchange, extra = () => ({})) {
  const write = () => setQuery({ ky: view.days, san: view.platform, ...extra() });
  const pick = (key) => (value) => { view[key] = value; write(); onchange(); };
  write();
  return h('div', { class: 'row' }, segmented('Kỳ báo cáo', PERIODS, view.days, pick('days')), segmented('Sàn', PLATFORMS, view.platform, pick('platform')));
}

export function change(now, before, { invert = false, points = false, short = false } = {}) {
  if (!before && !points) return 'Kỳ trước không có số liệu';
  const diff = points ? now - before : (100 * (now - before)) / before;
  const good = invert ? diff <= 0 : diff >= 0;
  return h('span', {}, h('b', { class: Math.abs(diff) < 0.05 ? '' : good ? 'up' : 'down' }, `${diff >= 0 ? '▲' : '▼'} ${Math.abs(diff).toLocaleString('vi-VN', { maximumFractionDigits: 1 })}${points ? ' điểm' : '%'}`), short ? '' : ' so với kỳ trước');
}

// Ngày không có đơn vẫn chiếm một ô trên trục, để khoảng trống dữ liệu nhìn thấy được.
export function fillDays(data, field) {
  const out = [], found = new Map(), confirmed = new Set(data.confirmed_days.map(String));
  for (const r of data.daily) { const d = found.get(r.day) ?? {}; d[r.platform] = r[field]; d.orders = (d.orders ?? 0) + r.orders; found.set(r.day, d); }
  const [y, m, d] = data.period.start.split('-').map(Number);
  for (let i = 0; i < data.period.days; i++) {
    const key = new Date(Date.UTC(y, m - 1, d + i)).toISOString().slice(0, 10), v = found.get(key) ?? {};
    out.push({ key, label: day(key), title: day(key, true), values: { shopee: v.shopee ?? 0, tiktok: v.tiktok ?? 0 }, orders: v.orders ?? 0, confirmed: confirmed.has(key) });
  }
  return out;
}

export function weekly(days) {
  const out = [];
  for (let i = 0; i < days.length; i += 7) {
    const part = days.slice(i, i + 7), sum = (pick) => part.reduce((s, d) => s + pick(d), 0);
    out.push({ key: part[0].key, label: part[0].label, title: `${part[0].title} đến ${part.at(-1).title}`, orders: sum((d) => d.orders),
      values: { shopee: sum((d) => d.values.shopee), tiktok: sum((d) => d.values.tiktok) } });
  }
  return out;
}

// Gộp số theo ngày (hoặc theo tuần khi kỳ dài) kèm cùng vị trí của kỳ trước, để mọi chỉ số vẽ từ một nguồn.
export function timeline(data) {
  const { start, prev_start: earlier, days } = data.period, step = days > 100 ? 7 : 1, confirmed = new Set(data.confirmed_days);
  const index = (from, date) => Math.round((Date.parse(date) - Date.parse(from)) / 86400000);
  const at = (from, i) => new Date(Date.parse(from) + i * 86400000).toISOString().slice(0, 10);
  const blank = () => ({ revenue: 0, orders: 0, cancelled: 0, units: 0 });
  const add = (into, row) => { for (const key of Object.keys(into)) into[key] += row[key]; };
  const out = [];
  for (let i = 0; i < days; i += step) {
    const key = at(start, i), last = at(start, Math.min(days, i + step) - 1), old = at(earlier, i);
    out.push({ key, label: day(key), title: step === 1 ? day(key, true) : `${day(key, true)} đến ${day(last, true)}`, parts: { shopee: blank(), tiktok: blank() }, total: blank(), before: blank(),
      beforeName: step === 1 ? `kỳ trước (${day(old)})` : `kỳ trước (tuần từ ${day(old)})`, confirmed: step === 1 ? confirmed.has(key) : null });
  }
  for (const row of data.daily) { const b = out[Math.floor(index(start, row.day) / step)]; add(b.parts[row.platform], row); add(b.total, row); }
  for (const row of data.daily_before) add(out[Math.floor(index(earlier, row.day) / step)].before, row);
  return out;
}
