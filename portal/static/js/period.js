// Kỳ báo cáo và sàn đang chọn, dùng chung cho Tổng quan và Chi tiết sản phẩm để hai trang cùng một phạm vi số liệu.
import { day, h } from './core.js';

export const view = { days: 30, platform: '' };
export const PERIODS = [[7, '7 ngày'], [30, '30 ngày'], [90, '90 ngày'], [365, '1 năm']];
export const PLATFORMS = [['', 'Cả hai sàn'], ['shopee', 'Shopee'], ['tiktok', 'TikTok Shop']];
export const SERIES = [{ key: 'shopee', name: 'Shopee', color: 'var(--shopee)' }, { key: 'tiktok', name: 'TikTok Shop', color: 'var(--tiktok)' }];
export const scopeQuery = () => `days=${view.days}${view.platform ? `&platform=${view.platform}` : ''}`;

export function change(now, before, { invert = false, points = false } = {}) {
  if (!before && !points) return 'Kỳ trước không có số liệu';
  const diff = points ? now - before : (100 * (now - before)) / before;
  const good = invert ? diff <= 0 : diff >= 0;
  return h('span', {}, h('b', { class: Math.abs(diff) < 0.05 ? '' : good ? 'up' : 'down' }, `${diff >= 0 ? '▲' : '▼'} ${Math.abs(diff).toLocaleString('vi-VN', { maximumFractionDigits: 1 })}${points ? ' điểm' : '%'}`), ' so với kỳ trước');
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
