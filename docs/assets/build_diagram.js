// Dựng sơ đồ kiến trúc (SVG) theo phong cách mẫu: nền tối, các tầng khung nét đứt, nhãn tiêu đề dạng viên thuốc.
// Logo công cụ lấy từ simple-icons (CC0); Power BI, tệp, tồn kho... là biểu tượng tự vẽ.
// Chạy: npm install simple-icons@16 (một lần, ở thư mục chứa script), rồi node build_diagram.js kien-truc-he-thong.svg
// Ảnh PNG trong README là ảnh chụp tệp SVG này bằng Chrome headless (tỉ lệ 1,5).
const fs = require('fs');
const si = require('simple-icons');
const out = process.argv[2];

const W = 1600, FONT = "'Segoe UI', 'Helvetica Neue', Arial, sans-serif";
const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const parts = [];
const add = (s) => parts.push(s);

// ───── Biểu tượng (khung 24x24) ─────
const brand = (key, color) => ({ path: si[key].path, color: color ?? '#' + si[key].hex });
const ICONS = {
  shopee: brand('siShopee'), tiktok: brand('siTiktok', '#111111'), python: brand('siPython'), kafka: brand('siApachekafka', '#111111'),
  minio: brand('siMinio'), postgres: brand('siPostgresql'), pandas: brand('siPandas'), parquet: brand('siApacheparquet'),
  mlflow: brand('siMlflow'), fastapi: brand('siFastapi'), prometheus: brand('siPrometheus'), grafana: brand('siGrafana'),
  docker: brand('siDocker'), sklearn: brand('siScikitlearn'),
  // Tự vẽ
  box: { raw: '<path d="M12 2 3 6.5v11L12 22l9-4.5v-11L12 2Z" fill="none" stroke="#8B5CF6" stroke-width="1.8" stroke-linejoin="round"/><path d="M3 6.5 12 11l9-4.5M12 11v11" fill="none" stroke="#8B5CF6" stroke-width="1.8" stroke-linejoin="round"/>' },
  file: { raw: '<path d="M6 2h8l5 5v15H6z" fill="#21A366"/><path d="M14 2v5h5" fill="#9FDCBB"/><path d="M8.5 11h7M8.5 14h7M8.5 17h7M12 11v6" stroke="#fff" stroke-width="1.3"/>' },
  api: { raw: '<path d="M8 4c-2 0-3 1-3 3v2.5c0 1.2-.8 2-2 2.5 1.2.5 2 1.3 2 2.5V17c0 2 1 3 3 3M16 4c2 0 3 1 3 3v2.5c0 1.2.8 2 2 2.5-1.2.5-2 1.3-2 2.5V17c0 2-1 3-3 3" fill="none" stroke="#0EA5E9" stroke-width="2" stroke-linecap="round"/><circle cx="9" cy="12" r="1.3" fill="#0EA5E9"/><circle cx="12" cy="12" r="1.3" fill="#0EA5E9"/><circle cx="15" cy="12" r="1.3" fill="#0EA5E9"/>' },
  portal: { raw: '<rect x="1" y="1" width="22" height="22" rx="5" fill="#768CCE"/><path d="M5 16h3.5l2.8-8.5 2.8 11.3 2.5-6.3H19" fill="none" stroke="#fff" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>' },
  powerbi: { raw: '<rect x="4" y="11" width="4.2" height="10" rx="1.2" fill="#F2C811"/><rect x="9.9" y="6.5" width="4.2" height="14.5" rx="1.2" fill="#E8B200"/><rect x="15.8" y="2.5" width="4.2" height="18.5" rx="1.2" fill="#C99700"/>' },
  cart: { raw: '<path d="M2 3h3l2.4 11.2a1.5 1.5 0 0 0 1.5 1.2h8.6a1.5 1.5 0 0 0 1.5-1.1L21 7H6" fill="none" stroke="#F97316" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/><circle cx="9.5" cy="20" r="1.6" fill="#F97316"/><circle cx="17" cy="20" r="1.6" fill="#F97316"/>' },
  bell: { raw: '<path d="M6 16V11a6 6 0 0 1 12 0v5l1.8 2.2H4.2Z" fill="#F59E0B"/><path d="M10 20.2a2.2 2.2 0 0 0 4 0" fill="none" stroke="#F59E0B" stroke-width="2" stroke-linecap="round"/><circle cx="12" cy="3.6" r="1.4" fill="#F59E0B"/>' },
  table: { raw: '<rect x="3" y="4" width="18" height="16" rx="2" fill="none" stroke="#14B8A6" stroke-width="1.8"/><path d="M3 9h18M3 14.5h18M9 4v16M15 4v16" stroke="#14B8A6" stroke-width="1.5"/>' },
  calendar: { raw: '<rect x="3" y="5" width="18" height="16" rx="2.5" fill="none" stroke="#6366F1" stroke-width="1.8"/><path d="M3 10h18M8 3v4M16 3v4" stroke="#6366F1" stroke-width="1.8" stroke-linecap="round"/><path d="m7.5 15 3 2.5 6-6" fill="none" stroke="#6366F1" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/>' },
  drift: { raw: '<path d="M2 17c3 0 3.5-9 7-9s3.5 9 7 9" fill="none" stroke="#94A3B8" stroke-width="1.8"/><path d="M8 17c3 0 3.5-11 7-11s3.5 11 7 11" fill="none" stroke="#EC4899" stroke-width="1.8"/><path d="M2 20h20" stroke="#64748B" stroke-width="1.4"/>' },
  layers: { raw: '<path d="M12 3 2.5 8 12 13l9.5-5Z" fill="#F59E0B"/><path d="m2.5 12 9.5 5 9.5-5" fill="none" stroke="#FBBF24" stroke-width="1.8" stroke-linejoin="round"/><path d="m2.5 16 9.5 5 9.5-5" fill="none" stroke="#FCD34D" stroke-width="1.8" stroke-linejoin="round"/>' },
  shield: { raw: '<path d="M12 2.5 4 5.5v6c0 5 3.4 8.6 8 10 4.6-1.4 8-5 8-10v-6Z" fill="#EF4444"/><path d="M12 8v5M12 16.2v.3" stroke="#fff" stroke-width="2.2" stroke-linecap="round"/>' },
};

function glyph(name, x, y, size) {
  const icon = ICONS[name];
  const body = icon.raw ?? `<path d="${icon.path}" fill="${icon.color}"/>`;
  return `<svg x="${x}" y="${y}" width="${size}" height="${size}" viewBox="0 0 24 24">${body}</svg>`;
}

// Ô biểu tượng có nhãn bên dưới (giống các biểu tượng trong mẫu).
function tile(cx, y, icon, label, sub, { size = 66 } = {}) {
  add(`<rect x="${cx - size / 2}" y="${y}" width="${size}" height="${size}" rx="16" fill="#F8FAFC" filter="url(#shadow)"/>`);
  add(glyph(icon, cx - size * 0.3, y + size * 0.2, size * 0.6));
  add(`<text x="${cx}" y="${y + size + 24}" text-anchor="middle" class="label">${esc(label)}</text>`);
  (Array.isArray(sub) ? sub : sub ? [sub] : []).forEach((line, i) =>
    add(`<text x="${cx}" y="${y + size + 44 + i * 17}" text-anchor="middle" class="sub">${esc(line)}</text>`));
}

// Tầng: khung nét đứt bo góc + nhãn viên thuốc ở giữa cạnh trên.
function section(x, y, w, h, color, title) {
  add(`<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="26" fill="#0B0D12" stroke="${color}" stroke-width="2" stroke-dasharray="3 7" stroke-linecap="round"/>`);
  const pw = title.length * 12.6 + 64;
  add(`<rect x="${x + w / 2 - pw / 2}" y="${y - 22}" width="${pw}" height="44" rx="22" fill="#111827" stroke="${color}" stroke-width="2"/>`);
  add(`<text x="${x + w / 2}" y="${y + 8}" text-anchor="middle" class="pill" fill="${color}">${esc(title)}</text>`);
}

// Khung con có thanh tiêu đề (giống "Raw Data Store", "Transform" trong mẫu).
function panel(x, y, w, h, color, fill, title) {
  add(`<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="14" fill="${fill}" stroke="${color}" stroke-width="2"/>`);
  if (title) {
    add(`<rect x="${x + 18}" y="${y + 16}" width="${w - 36}" height="34" rx="6" fill="#0B0D12" fill-opacity="0.55" stroke="${color}" stroke-width="1.4"/>`);
    add(`<text x="${x + w / 2}" y="${y + 39}" text-anchor="middle" class="ptitle">${esc(title)}</text>`);
  }
}

// Thẻ bước xử lý (giống "Batch Processing" trong mẫu).
function chip(x, y, w, color, icon, text) {
  add(`<rect x="${x}" y="${y}" width="${w}" height="40" rx="8" fill="#0F2A33" stroke="${color}" stroke-width="1.4"/>`);
  add(glyph(icon, x + 12, y + 9, 22));
  add(`<text x="${x + 44}" y="${y + 26}" class="chip">${esc(text)}</text>`);
}

// Mũi tên nét đứt; points = [[x,y],...] đi theo đường gấp khúc.
function arrow(points, { label, lx, ly, anchor = 'middle' } = {}) {
  const d = points.map(([x, y], i) => `${i ? 'L' : 'M'}${x} ${y}`).join(' ');
  add(`<path d="${d}" fill="none" stroke="#E5E7EB" stroke-width="2.2" stroke-dasharray="7 6" marker-end="url(#head)"/>`);
  if (label) add(`<text x="${lx}" y="${ly}" text-anchor="${anchor}" class="note">${esc(label)}</text>`);
}

// ───── Bố cục ─────
const X0 = 50, SW = W - 100;
const C = { src: '#60A5FA', ing: '#34D399', store: '#C084FC', ml: '#F472B6', use: '#FB923C' };

// Tiêu đề
add(`<text x="${W / 2}" y="62" text-anchor="middle" class="title">Hệ thống dữ liệu luồng và MLOps dự báo nhu cầu hàng hóa</text>`);
add(`<text x="${W / 2}" y="94" text-anchor="middle" class="subtitle">Đơn hàng Shopee và TikTok Shop -> Kafka -> Bronze / Silver / Gold -> dự báo nhu cầu -> đề xuất đặt hàng</text>`);

// 1. Nguồn dữ liệu
let y = 150;
section(X0, y, SW, 210, C.src, 'NGUỒN DỮ LIỆU');
const srcs = [['shopee', 'Đơn Shopee', 'mô phỏng theo mẫu ẩn danh'], ['tiktok', 'Đơn TikTok Shop', 'mô phỏng theo mẫu ẩn danh'],
  ['box', 'Nhật ký tồn kho', 'tồn đầu ngày theo SKU'], ['file', 'Tệp CSV / Excel', 'nạp tay trên cổng'],
  ['api', 'API đối tác', 'kéo định kỳ hoặc nhận đẩy'], ['python', 'Bộ giả lập', 'sinh đơn theo nhịp ngày']];
srcs.forEach(([icon, label, sub], i) => tile(X0 + SW * (i + 0.5) / srcs.length, y + 40, icon, label, sub));

// 2. Thu nhận dữ liệu
y = 430;
section(X0, y, SW, 270, C.ing, 'THU NHẬN DỮ LIỆU');
panel(90, y + 36, 760, 210, '#34D399', '#0E2420', 'Luồng thời gian thực');
tile(260, y + 96, 'python', 'Producer', 'gắn mã lượt chạy vào mã đơn');
tile(640, y + 96, 'kafka', 'Apache Kafka', 'ecom.orders.raw · inventory.logs');
arrow([[305, y + 129], [594, y + 129]], { label: 'sự kiện JSON', lx: 450, ly: y + 119 });
panel(910, y + 36, 600, 210, '#F97316', '#2A1A0E', 'Nạp theo lô hoặc theo yêu cầu');
tile(1340, y + 96, 'portal', 'Cổng điều hành', 'nạp tệp · kéo API · nhận đẩy');
tile(1080, y + 96, 'shield', 'Kiểm tra trước khi gửi', 'dùng lại luật của ETL');
arrow([[1294, y + 129], [1126, y + 129]]);
arrow([[1034, y + 129], [680, y + 129]], { label: 'cũng đi qua Kafka', lx: 760, ly: y + 152 });

// Đường từ nguồn xuống thu nhận
arrow([[410, 150 + 210], [410, 430 - 24]]);
arrow([[1190, 150 + 210], [1190, 430 - 24]]);

// 3. Lưu trữ và xử lý
y = 770;
section(X0, y, SW, 330, C.store, 'LƯU TRỮ VÀ XỬ LÝ');
panel(90, y + 40, 300, 260, '#F59E0B', '#2A1D0C', 'Bronze · Kho thô');
tile(240, y + 100, 'minio', 'MinIO', ['Parquet, chia thư mục', 'theo ngày giờ Việt Nam']);
add(`<text x="240" y="${y + 272}" text-anchor="middle" class="sub">quarantine/: bản ghi lỗi kèm lý do</text>`);
panel(440, y + 40, 520, 260, '#14B8A6', '#0C2224', 'Biến đổi (pipeline-worker, chu kỳ 30 giây)');
chip(470, y + 104, 460, '#2DD4BF', 'shield', '1. Kiểm tra hợp đồng dữ liệu, cách ly bản ghi lỗi');
chip(470, y + 152, 460, '#2DD4BF', 'table', '2. Định danh đơn: cập nhật trạng thái hay xung đột mã');
chip(470, y + 200, 460, '#2DD4BF', 'pandas', '3. Chuẩn hóa, tính tiền, gắn ngày nghiệp vụ');
chip(470, y + 248, 460, '#2DD4BF', 'calendar', '4. Upsert theo khóa, checkpoint chỉ tiến khi thành công');
panel(1010, y + 40, 230, 260, '#818CF8', '#141836', 'Silver · Kho tích hợp');
tile(1125, y + 100, 'postgres', 'PostgreSQL', ['schema public', 'mô hình hình sao']);
panel(1290, y + 40, 230, 260, '#FBBF24', '#2A220C', 'Gold · Lớp báo cáo');
tile(1405, y + 100, 'layers', 'Data mart', ['bi: view quyết định', 'mart: bảng vật lý']);
arrow([[390, y + 170], [436, y + 170]]);
arrow([[960, y + 170], [1006, y + 170]]);
arrow([[1240, y + 170], [1286, y + 170]]);
// Kafka -> MinIO (đơn) và Kafka -> PostgreSQL (tồn kho)
add(`<path d="M640 650 V740" fill="none" stroke="#E5E7EB" stroke-width="2.2" stroke-dasharray="7 6"/>`);
arrow([[640, 740], [240, 740], [240, y + 36]], { label: 'đơn hàng (consumer -> MinIO)', lx: 430, ly: 732 });
arrow([[640, 740], [1125, 740], [1125, y + 36]], { label: 'tồn kho (consumer ghi thẳng vào kho)', lx: 900, ly: 732 });

// 4. MLOps
y = 1170;
section(X0, y, SW, 250, C.ml, 'MLOps · HỌC MÁY VÀ PHỤC VỤ');
const ml = [['table', 'Đặc trưng', ['lag, rolling', 'chỉ ngày đã xác nhận']], ['sklearn', 'Huấn luyện', ['Naive · Trung bình trượt', 'Ridge · LightGBM']],
  ['mlflow', 'MLflow', ['theo dõi thí nghiệm', 'Registry phiên bản']], ['fastapi', 'API dự báo', ['FastAPI', '/predict · /ready']],
  ['calendar', 'Dự báo theo lô', ['14 ngày cho mọi SKU', 'ghi lại vào kho']], ['drift', 'Kiểm tra drift', ['KS-test và PSI', 'so 7 với 28 ngày']]];
const mx = (i) => 170 + i * 252;
ml.forEach(([icon, label, sub], i) => tile(mx(i), y + 46, icon, label, sub));
for (let i = 0; i < 4; i++) arrow([[mx(i) + 48, y + 79], [mx(i + 1) - 48, y + 79]]);
add(`<text x="${W / 2}" y="${y + 222}" text-anchor="middle" class="note">Walk-forward 3 fold, so với Naive · triển khai qua cổng chất lượng, tự quay về bản cũ khi lỗi · huấn luyện, triển khai và kiểm tra drift do người vận hành kích hoạt</text>`);
arrow([[1125, 770 + 300], [1125, 1130], [170, 1130], [170, y + 42]], { label: 'lịch sử bán theo ngày', lx: 640, ly: 1122 });
arrow([[mx(4), y + 46], [mx(4), 1148], [1180, 1148], [1180, 770 + 304]], { label: 'dự báo', lx: 1260, ly: 1140 });

// 5. Sử dụng dữ liệu
y = 1490;
section(X0, y, SW, 205, C.use, 'SỬ DỤNG DỮ LIỆU');
const use = [['powerbi', 'Power BI', ['6 trang báo cáo', 'tồn kho, dự báo, đặt hàng']], ['portal', 'Cổng điều hành', ['một trang cho dữ liệu,', 'giám sát và mô hình']],
  ['cart', 'Đề xuất đặt hàng', ['điểm đặt hàng theo', 'mức phục vụ A/B/C']], ['prometheus', 'Prometheus', ['số đo pipeline và API', 'luật cảnh báo']],
  ['grafana', 'Grafana', ['bảng giám sát', 'hệ thống']], ['bell', 'Cảnh báo', ['Alertmanager', 'gửi về bộ nhận nội bộ']]];
use.forEach(([icon, label, sub], i) => tile(X0 + SW * (i + 0.5) / use.length, y + 46, icon, label, sub));
arrow([[1405, 770 + 300], [1405, 1100], [1575, 1100], [1575, 1448], [1300, 1448], [1300, y - 4]], { label: 'bảng mart cho Power BI và cổng điều hành', lx: 1565, ly: 1440, anchor: 'end' });
arrow([[W / 2, 1170 + 250], [W / 2, y - 24]]);

// Chân sơ đồ
y = 1750;
add(glyph('docker', 560, y - 22, 30));
add(`<text x="600" y="${y}" class="foot">Toàn bộ chạy bằng Docker Compose: 14 dịch vụ chạy nền trên một máy</text>`);

const H = 1790;
const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" font-family="${FONT}">
<defs>
  <marker id="head" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M1 1 9 5 1 9" fill="none" stroke="#E5E7EB" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></marker>
  <filter id="shadow" x="-20%" y="-20%" width="140%" height="150%"><feDropShadow dx="0" dy="4" stdDeviation="5" flood-color="#000" flood-opacity="0.45"/></filter>
  <style>
    .title { font-size: 34px; font-weight: 700; fill: #F8FAFC; }
    .subtitle { font-size: 17px; fill: #94A3B8; }
    .pill { font-size: 21px; font-weight: 600; letter-spacing: 0.5px; }
    .label { font-size: 16px; font-weight: 600; fill: #F1F5F9; }
    .sub { font-size: 13px; fill: #94A3B8; }
    .ptitle { font-size: 15px; font-weight: 600; fill: #F8FAFC; }
    .chip { font-size: 14px; fill: #E2E8F0; }
    .note { font-size: 13px; fill: #CBD5E1; font-style: italic; }
    .foot { font-size: 15px; fill: #94A3B8; }
  </style>
</defs>
<rect width="${W}" height="${H}" fill="#050608"/>
${parts.join('\n')}
</svg>
`;
fs.writeFileSync(out, svg, 'utf8');
console.log('wrote', out, svg.length, 'bytes');
