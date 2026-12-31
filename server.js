// =========================================================================
// 龍星餐廳 POS v62 — 零相依 Node.js 區網熱備援 ＋ 雙主機遠端靜默列印伺服器
// 執行方式：雙擊「啟動區網伺服器.bat」或於終端機執行 node server.js
// 功能：
//   1. 直接提供同資料夾內的 index.html（iOS Safari 同源連線，徹底避開 HTTPS→HTTP 封鎖）
//   2. 平時有外網時每 20 秒自動鏡像 Firebase 至 longxing_db.json（熱備援）
//   3. 斷網期間提供全店多台 iPhone / iPad 即時同步（SSE 推送 + 逐筆合併防覆蓋）
//   4. 外網恢復時自動偵測，支援差異預覽、雙邊自動備份與安全三方合併回傳 Firebase
//   5. 遠端自動列印：接收 iPhone / iPad（走 Firebase 或區網）送來的出單，免彈窗直接送印櫃檯 USB 印表機
// =========================================================================
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const os = require('os');
const { execFile } = require('child_process');

const PORT = Number(process.env.PORT || 3000);
const DB_PATH = path.join(__dirname, 'longxing_db.json');
const CFG_PATH = path.join(__dirname, 'longxing_lan_config.json');
const BACKUP_DIR = path.join(__dirname, 'backups');
const PRINT_TMP_DIR = path.join(os.tmpdir(), 'longxing_pos_print');

const DEFAULT_DB = {
  version: 1,
  orders: [],
  deletedOrders: {},
  menu: null,
  poolSplit: {},
  poolSplitMeta: {},
  meta: {
    ordersUpdatedAt: 0,
    menuUpdatedAt: 0,
    poolSplitUpdatedAt: 0,
    lastMirrorAt: null,
    lastMergeToFbAt: null
  },
  dirty: {
    orders: false,
    menu: false,
    poolSplit: false
  }
};

function loadJson(filePath, fallback) {
  try {
    if (fs.existsSync(filePath)) {
      return JSON.parse(fs.readFileSync(filePath, 'utf8'));
    }
  } catch (e) {
    console.error(`[讀取失敗] ${filePath}:`, e.message);
  }
  return JSON.parse(JSON.stringify(fallback));
}

function saveJsonAtomic(filePath, obj) {
  const tmp = `${filePath}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify(obj, null, 2), 'utf8');
  fs.renameSync(tmp, filePath);
}

const RAW_HOST = (os.hostname() || 'pc').toLowerCase().replace(/[^a-z0-9_-]/g, '').slice(0, 24) || 'counter';
const IS_MANAGER_PC = RAW_HOST === 'desktop-qu3rncm';
const DEFAULT_CFG = IS_MANAGER_PC ? {
  agentId: 'manager',
  agentName: '經理室印表機',
  fbUrl: 'https://longxing-pos-5d8ba-default-rtdb.asia-southeast1.firebasedatabase.app/',
  cloudUrl: 'https://pinchun0314.github.io/longxing-pos/',
  printerName: '',
  printOffsetXMm: -2.5,
  mirrorEnabled: false,
  peerPrinters: [{ agentId: 'counter', agentName: '櫃檯印表機', url: 'http://192.168.4.52:3000' }]
} : {
  agentId: RAW_HOST,
  agentName: '櫃檯印表機',
  fbUrl: 'https://longxing-pos-5d8ba-default-rtdb.asia-southeast1.firebasedatabase.app/',
  cloudUrl: 'https://pinchun0314.github.io/longxing-pos/',
  printerName: '',
  printOffsetXMm: -2.5,
  mirrorEnabled: true,
  peerPrinters: [{ agentId: 'manager', agentName: '經理室印表機', url: 'http://192.168.4.62:3000' }]
};
let cfg = loadJson(CFG_PATH, DEFAULT_CFG);
if (!cfg.agentId) cfg.agentId = DEFAULT_CFG.agentId;
if (!cfg.agentName) cfg.agentName = DEFAULT_CFG.agentName;
if (!cfg.fbUrl) cfg.fbUrl = DEFAULT_CFG.fbUrl;
if (!cfg.cloudUrl) cfg.cloudUrl = DEFAULT_CFG.cloudUrl;
if (cfg.mirrorEnabled === undefined) cfg.mirrorEnabled = DEFAULT_CFG.mirrorEnabled;
if (!Array.isArray(cfg.peerPrinters)) cfg.peerPrinters = DEFAULT_CFG.peerPrinters;
let db = (() => {
  const loaded = loadJson(DB_PATH, DEFAULT_DB);
  return {
    ...DEFAULT_DB,
    ...loaded,
    orders: Array.isArray(loaded.orders) ? loaded.orders : [],
    deletedOrders: (loaded.deletedOrders && typeof loaded.deletedOrders === 'object') ? loaded.deletedOrders : {},
    poolSplit: (loaded.poolSplit && typeof loaded.poolSplit === 'object') ? loaded.poolSplit : {},
    poolSplitMeta: (loaded.poolSplitMeta && typeof loaded.poolSplitMeta === 'object') ? loaded.poolSplitMeta : {},
    meta: { ...DEFAULT_DB.meta, ...(loaded.meta || {}) },
    dirty: { ...DEFAULT_DB.dirty, ...(loaded.dirty || {}) }
  };
})();

let fbOnline = false;
let fbLastCheckAt = null;
let fbLastError = '';
let detectedPrinter = cfg.printerName || '';
const sseClients = new Set();
const processedPrintJobs = new Set();
let printChain = Promise.resolve();

function getLanIps() {
  const nets = os.networkInterfaces();
  const ips = [];
  for (const name of Object.keys(nets)) {
    for (const net of nets[name] || []) {
      if (net.family === 'IPv4' && !net.internal) {
        ips.push(net.address);
      }
    }
  }
  return ips;
}

function getDirtySummary() {
  const d = db.dirty || {};
  const parts = [];
  if (d.orders) parts.push('訂位訂單');
  if (d.menu) parts.push('菜單／估清');
  if (d.poolSplit) parts.push('水池拆分');
  return {
    hasDirty: parts.length > 0,
    orders: !!d.orders,
    menu: !!d.menu,
    poolSplit: !!d.poolSplit,
    labels: parts
  };
}

function buildStatusPayload() {
  return {
    ok: true,
    port: PORT,
    agentId: cfg.agentId,
    agentName: cfg.agentName,
    lanIps: getLanIps().map(ip => `http://${ip}:${PORT}`),
    fbUrl: cfg.fbUrl || '',
    cloudUrl: cfg.cloudUrl || '',
    printerName: cfg.printerName || detectedPrinter || '(Windows 預設印表機)',
    supportsCopies: true,
    peerPrinters: (cfg.peerPrinters || []).map(p => ({ agentId: p.agentId, agentName: p.agentName || p.agentId, url: p.url })),
    fbOnline,
    fbLastCheckAt,
    fbLastError,
    fbLastMirrorAt: db.meta.lastMirrorAt || null,
    lastMergeToFbAt: db.meta.lastMergeToFbAt || null,
    version: db.version || 1,
    ordersCount: Array.isArray(db.orders) ? db.orders.length : 0,
    dirty: getDirtySummary(),
    clients: sseClients.size,
    serverTime: new Date().toLocaleTimeString('zh-TW', { hour12: false })
  };
}

function broadcastEvent(eventName, payload) {
  const msg = `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const res of sseClients) {
    try { res.write(msg); } catch (e) { sseClients.delete(res); }
  }
}

// ==================== Windows 靜默列印引擎（免彈窗、支援 105mm/110mm 置中與自動分頁） ====================
function findHeadlessBrowser() {
  const candidates = [
    'C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe',
    'C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe',
    'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe',
    'C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe'
  ];
  return candidates.find(p => fs.existsSync(p)) || '';
}

function execFileAsync(cmd, args, timeoutMs = 25000) {
  return new Promise((resolve, reject) => {
    execFile(cmd, args, { timeout: timeoutMs, windowsHide: true, maxBuffer: 10 * 1024 * 1024 }, (err, stdout, stderr) => {
      if (err) {
        err.stdout = stdout;
        err.stderr = stderr;
        return reject(err);
      }
      resolve({ stdout: String(stdout || ''), stderr: String(stderr || '') });
    });
  });
}

const VIRTUAL_PRINTER_RE = /(onenote|microsoft print to pdf|microsoft xps|adobe pdf|fax|send to)/i;

async function detectWindowsPrinters() {
  if (process.platform !== 'win32') return { printers: [], defaultPrinter: '' };
  try {
    const ps = `Get-CimInstance Win32_Printer | Select-Object Name, Default, PortName, Local, WorkOffline | ConvertTo-Json -Compress`;
    const { stdout } = await execFileAsync('powershell.exe', ['-NoProfile', '-ExecutionPolicy', 'Bypass', '-Command', ps], 8000);
    const parsed = JSON.parse(stdout.trim() || '[]');
    const arr = (Array.isArray(parsed) ? parsed : [parsed]).filter(Boolean);
    const winDef = arr.find(p => p.Default) || null;
    const isRealLocal = (p) => p && p.Name && !p.Name.startsWith('\\\\') && !VIRTUAL_PRINTER_RE.test(p.Name);
    const isUsbPort = (p) => p && /^USB/i.test(String(p.PortName || ''));

    // 智慧優先順序：1. 本機實體預設印表機 → 2. USB 埠實體印表機（自動避開失效的 \\網路共用印表機）→ 3. 其他本機實體印表機 → 4. Windows 預設
    let picked = '';
    if (winDef && isRealLocal(winDef) && !winDef.WorkOffline) {
      picked = winDef.Name;
    } else {
      const usbOnline = arr.find(p => isRealLocal(p) && isUsbPort(p) && !p.WorkOffline);
      const usbAny = arr.find(p => isRealLocal(p) && isUsbPort(p));
      const localAny = arr.find(p => isRealLocal(p) && !p.WorkOffline) || arr.find(p => isRealLocal(p));
      picked = (usbOnline || usbAny || localAny || winDef)?.Name || '';
    }
    if (!cfg.printerName && picked) detectedPrinter = picked;
    return { printers: arr, defaultPrinter: picked || winDef?.Name || '' };
  } catch (e) {
    return { printers: [], defaultPrinter: '' };
  }
}

function buildStandaloneReceiptHtml(job) {
  const widthMm = Number(job.widthMm) === 110 ? 110 : (Number(job.widthMm) || 95);
  // 內部以 396px 排版確保粗框與大字體絕不撐爆右邊界，列印時再等比精準縮放至實體寬度(95mm / 110mm)
  const pxW = widthMm === 110 ? 416 : 396;
  return `<!DOCTYPE html>
<html lang="zh-TW">
<head>
<meta charset="UTF-8" />
<style>
  * { box-sizing: border-box; }
  html, body {
    margin: 0; padding: 0; background: #fff; color: #000;
    font-family: "Microsoft JhengHei", "Noto Sans TC", "PingFang TC", sans-serif;
    width: ${pxW}px; overflow-x: hidden;
  }
  .receipt-108, .cold-slip {
    --ps: 1.42;
    width: ${pxW}px !important; max-width: ${pxW}px !important;
    background: #fff; color: #000;
    padding: 8px 6px; box-shadow: none !important; margin: 0 !important;
    font-family: "Microsoft JhengHei", "Noto Sans TC", sans-serif;
    overflow: hidden;
  }
  .receipt-108.print-size-sm { --ps: 1.18; }
  .receipt-108.print-size-md { --ps: 1.34; }
  .receipt-108.print-size-lg { --ps: 1.42; }
  .r108-head { text-align: center; border-bottom: 1px solid #000; padding-bottom: 2px; margin-bottom: 3px; }
  .r108-title { font-size: 12px; font-weight: 800; line-height: 1.15; color: #000; }
  .r108-info { width: 100%; border-collapse: collapse; margin-bottom: 6px; }
  .r108-info th, .r108-info td { border: 1.5px solid #000; padding: 4px 5px; vertical-align: middle; color: #000; }
  .r108-info th { width: 1%; white-space: nowrap; background: #f1f5f9; text-align: center; font-size: calc(17px * var(--ps)); font-weight: 900; padding: 4px 6px; }
  .r108-info td { font-size: calc(20px * var(--ps)); font-weight: 900; line-height: 1.25; text-align: center; }
  .r108-info td.r108-info-note { text-align: left; }
  .r108-datetime { font-size: calc(19.5px * var(--ps)); font-weight: 900; line-height: 1.25; }
  .r108-customer { font-size: calc(22px * var(--ps)); font-weight: 900; line-height: 1.2; }
  .r108-table-emph { background: #000 !important; color: #fff !important; padding: 2px 8px; border-radius: 3px; font-size: calc(22px * var(--ps)); font-weight: 900; display: inline-block; margin-right: 4px; }
  .r108-dishes { width: 100%; border-collapse: collapse; table-layout: auto; margin-bottom: 7px; }
  .r108-dishes th, .r108-dishes td { border: 1.5px solid #000; padding: 5px 4px; vertical-align: top; color: #000; }
  .r108-dishes th { background: #f1f5f9; font-weight: 900; font-size: calc(16.5px * var(--ps)); white-space: nowrap; }
  .r108-dishes th.col-tight { font-size: calc(12.5px * var(--ps)); padding: 4px 2px; text-align: center; }
  .r108-dishes .col-name { font-size: calc(20px * var(--ps)); font-weight: 900; line-height: 1.28; word-break: break-word; }
  .r108-dish-note { font-size: calc(16.5px * var(--ps)); font-weight: 800; line-height: 1.25; margin-top: 2px; }
  .r108-total-tag { font-size: calc(16.5px * var(--ps)); font-weight: 900; }
  .platter-sub-paren { font-size: 0.78em; font-weight: 800; }
  .r108-market-blank { white-space: nowrap; }
  .r108-market-line { display: inline-block; width: 4.5em; border-bottom: 1.5px solid #000; vertical-align: baseline; margin: 0 1px; }
  .r108-market-tag { font-size: 0.5em; font-weight: 800; vertical-align: baseline; }
  .r108-dishes td.col-tight { width: 1%; white-space: nowrap; text-align: center; padding: 5px 2px; font-size: calc(16.5px * var(--ps)); font-weight: 900; line-height: 1.28; }
  .r108-dishes td.col-amt { font-size: calc(13.5px * var(--ps)); padding: 5px 2px; text-align: right; letter-spacing: -0.4px; }
  .r108-subqty { font-size: calc(15px * var(--ps)); font-weight: 900; }
  .r108-extra { border: 1.5px solid #000; min-height: 82px; padding: 5px 6px; color: #000; }
  .r108-extra-title { font-size: calc(17px * var(--ps)); font-weight: 900; margin-bottom: 3px; }
  .r108-extra-body { font-size: calc(18px * var(--ps)); font-weight: 800; white-space: pre-wrap; line-height: 1.3; }
  .cold-slip-head { display: flex; justify-content: space-between; align-items: baseline; border-bottom: 1.5px solid #000; padding-bottom: 2px; margin-bottom: 4px; font-weight: 800; font-size: 13px; }
  .cold-slip-page-tag { font-size: 12px; font-weight: 800; }
  .cold-cust-card { margin-bottom: 8px; }
  .cold-cust-table { width: 100%; border-collapse: collapse; border: 2px solid #000; color: #000; }
  .cold-cust-table th, .cold-cust-table td { border: 1.5px solid #000; padding: 5px 6px; vertical-align: middle; line-height: 1.28; }
  .cold-cust-table th { background: #f1f5f9; font-size: 17px; font-weight: 900; text-align: center; white-space: nowrap; width: 1%; }
  .cold-cust-table td.cold-val-name { font-size: 20px; font-weight: 900; }
  .cold-cust-table td.cold-val-meta { font-size: 17.5px; font-weight: 900; }
  .cold-cust-table td.cold-val-dish { font-size: 18.5px; font-weight: 900; word-break: break-word; }
  .cold-cust-table td.cold-val-qty { font-size: 18px; font-weight: 900; text-align: right; white-space: nowrap; width: 1%; }
  .cold-dish-note { font-size: 15px; font-weight: 800; margin-top: 2px; }
</style>
</head>
<body>${job.html || ''}</body>
</html>`;
}

async function printHtmlSilently(job) {
  if (process.platform !== 'win32') {
    throw new Error('靜默列印僅支援 Windows 櫃檯電腦');
  }
  const browser = findHeadlessBrowser();
  if (!browser) throw new Error('找不到 Edge 或 Chrome 瀏覽器，無法繪製出單');

  fs.mkdirSync(PRINT_TMP_DIR, { recursive: true });
  const jobId = String(job.id || `job_${Date.now()}`).replace(/[^a-zA-Z0-9_-]/g, '');
  const htmlPath = path.join(PRINT_TMP_DIR, `${jobId}.html`);
  const pngPath = path.join(PRINT_TMP_DIR, `${jobId}.png`);
  const profileDir = path.join(PRINT_TMP_DIR, 'headless_profile');

  const widthMm = Number(job.widthMm) === 110 ? 110 : (Number(job.widthMm) || 95);
  const pxW = widthMm === 110 ? 416 : 396;
  fs.writeFileSync(htmlPath, buildStandaloneReceiptHtml(job), 'utf8');

  try {
    // 1. 以 3 倍解析度（約 288 DPI）繪製清晰出單圖檔
    await execFileAsync(browser, [
      '--headless=new',
      '--disable-gpu',
      '--no-sandbox',
      '--hide-scrollbars',
      `--user-data-dir=${profileDir}`,
      `--window-size=${pxW},4200`,
      '--force-device-scale-factor=3',
      `--screenshot=${pngPath}`,
      'file:///' + htmlPath.replace(/\\/g, '/')
    ], 20000);

    if (!fs.existsSync(pngPath)) throw new Error('出單圖檔繪製失敗');

    // 2. 透過 Windows 內建 .NET PrintDocument 裁切實際高度、水平置中並自動跨頁列印至目標印表機
    const targetPrinter = (job.printerName || cfg.printerName || detectedPrinter || '').trim();
    const targetWidthHundredthIn = (widthMm / 25.4 * 100).toFixed(2);
    const offsetXMm = Number.isFinite(Number(job.offsetXMm)) ? Number(job.offsetXMm) : (Number.isFinite(Number(cfg.printOffsetXMm)) ? Number(cfg.printOffsetXMm) : -2.5);
    const offsetXHundredthIn = (offsetXMm / 25.4 * 100).toFixed(2);
    const escPs = (s) => String(s || '').replace(/'/g, "''");
    const dryRunPdf = job.dryRunPdfPath ? escPs(job.dryRunPdfPath) : '';
    const copies = dryRunPdf ? 1 : Math.max(1, Math.min(20, Math.round(Number(job.copies) || 1)));

    const psScript = `
Add-Type -AssemblyName System.Drawing
$src = [System.Drawing.Bitmap]::FromFile('${escPs(pngPath)}')
try {
  $w = $src.Width
  $h = $src.Height
  $lastY = 40
  for ($y = $h - 1; $y -ge 0; $y -= 4) {
    $found = $false
    for ($x = 0; $x -lt $w; $x += 8) {
      $c = $src.GetPixel($x, $y)
      if ($c.R -lt 250 -or $c.G -lt 250 -or $c.B -lt 250) { $found = $true; break }
    }
    if ($found) { $lastY = [Math]::Min($h, $y + 36); break }
  }
  $cropped = $src.Clone([System.Drawing.Rectangle]::new(0, 0, $w, $lastY), $src.PixelFormat)
  $pd = New-Object System.Drawing.Printing.PrintDocument
  $pd.DocumentName = '龍星餐廳出單'
  $pd.PrintController = New-Object System.Drawing.Printing.StandardPrintController
  ${dryRunPdf ? `
  $pd.PrinterSettings.PrinterName = 'Microsoft Print to PDF'
  $pd.PrinterSettings.PrintToFile = $true
  $pd.PrinterSettings.PrintFileName = '${dryRunPdf}'
  ` : (targetPrinter ? `$pd.PrinterSettings.PrinterName = '${escPs(targetPrinter)}'` : '')}
  if (-not $pd.PrinterSettings.IsValid) {
    throw "找不到印表機：$($pd.PrinterSettings.PrinterName)"
  }
  $usedPrinter = $pd.PrinterSettings.PrinterName
  $targetW = [double]${targetWidthHundredthIn}
  $offsetX = [double]${offsetXHundredthIn}
  $scale = $targetW / $cropped.Width
  $script:yOff = 0

  $pd.add_PrintPage({
    param($sender, $ev)
    $ev.Graphics.InterpolationMode = [System.Drawing.Drawing2D.InterpolationMode]::HighQualityBicubic
    $pageW = $ev.PageBounds.Width
    $pageH = $ev.PageBounds.Height
    $marginY = 39.4
    $availH = [Math]::Max(100, $pageH - ($marginY * 2))
    $slicePx = [int][Math]::Floor($availH / $scale)
    $remainPx = $cropped.Height - $script:yOff
    $drawPx = [Math]::Min($slicePx, $remainPx)
    $drawH = $drawPx * $scale
    $drawX = [Math]::Max(0, (($pageW - $targetW) / 2.0) + $offsetX)

    $srcRect = [System.Drawing.RectangleF]::new(0, $script:yOff, $cropped.Width, $drawPx)
    $dstRect = [System.Drawing.RectangleF]::new($drawX, $marginY, $targetW, $drawH)
    $ev.Graphics.DrawImage($cropped, $dstRect, $srcRect, [System.Drawing.GraphicsUnit]::Pixel)

    $script:yOff += $drawPx
    $ev.HasMorePages = ($script:yOff -lt $cropped.Height)
  })
  for ($copyIdx = 1; $copyIdx -le ${copies}; $copyIdx++) {
    $script:yOff = 0
    $pd.Print()
  }
  $cropped.Dispose()
  Write-Output ("PRINTED_OK:" + $usedPrinter)
} finally {
  $src.Dispose()
}
`;
    const { stdout } = await execFileAsync('powershell.exe', ['-NoProfile', '-ExecutionPolicy', 'Bypass', '-Command', psScript], 30000 + copies * 5000);
    const m = stdout.match(/PRINTED_OK:(.*)/);
    const usedPrinter = m ? m[1].trim() : (targetPrinter || '預設印表機');
    console.log(`[遠端列印成功] ${job.title || jobId} × ${copies}張 → ${usedPrinter} (${widthMm}mm 置中)`);
    return { ok: true, printer: usedPrinter, copies, printedAt: new Date().toLocaleTimeString('zh-TW', { hour12: false }) };
  } finally {
    try { fs.unlinkSync(htmlPath); } catch (e) {}
    try { fs.unlinkSync(pngPath); } catch (e) {}
  }
}

function enqueuePrintJob(job) {
  const run = printChain.then(() => printHtmlSilently(job));
  printChain = run.catch(() => {});
  return run;
}

function forwardPrintToPeer(peerUrl, job) {
  return new Promise((resolve, reject) => {
    let u;
    try { u = new URL('/api/print-job', peerUrl); } catch (e) { return reject(new Error('第二台主機網址格式無效')); }
    const payload = JSON.stringify({ ...job, targetAgentId: '' });
    const mod = u.protocol === 'https:' ? https : http;
    const req = mod.request({
      hostname: u.hostname,
      port: u.port || (u.protocol === 'https:' ? 443 : 80),
      path: u.pathname,
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(payload) }
    }, (res) => {
      let raw = '';
      res.setEncoding('utf8');
      res.on('data', c => raw += c);
      res.on('end', () => {
        try {
          const j = JSON.parse(raw || '{}');
          if (res.statusCode >= 200 && res.statusCode < 300 && j.ok) return resolve(j);
          reject(new Error(j.error || `遠端主機 HTTP ${res.statusCode}`));
        } catch (e) {
          reject(new Error(`遠端主機回應異常 (${res.statusCode})`));
        }
      });
    });
    req.setTimeout(25000, () => req.destroy(new Error('轉發至另一台主機逾時')));
    req.on('error', reject);
    req.write(payload);
    req.end();
  });
}

// ==================== 合併演算法（與前端共用規則） ====================
function pruneDeleted(delMap) {
  const out = {};
  const cutoff = Date.now() - 30 * 24 * 3600 * 1000;
  for (const [id, ts] of Object.entries(delMap || {})) {
    const n = Number(ts || 0);
    if (n >= cutoff) out[id] = n;
  }
  return out;
}

function mergeOrdersData(baseOrders, baseDeleted, incomingOrders, incomingDeleted) {
  const del = pruneDeleted({ ...(baseDeleted || {}) });
  for (const [id, ts] of Object.entries(incomingDeleted || {})) {
    del[id] = Math.max(Number(del[id] || 0), Number(ts || 0));
  }
  const map = new Map();
  for (const o of (baseOrders || [])) {
    if (!o || !o.id) continue;
    map.set(o.id, o);
  }
  for (const o of (incomingOrders || [])) {
    if (!o || !o.id) continue;
    const prev = map.get(o.id);
    if (!prev) {
      map.set(o.id, o);
    } else {
      const prevTs = Number(prev.updatedAt || 0);
      const nextTs = Number(o.updatedAt || 0);
      if (nextTs >= prevTs) map.set(o.id, o);
    }
  }
  const merged = [];
  for (const [id, o] of map.entries()) {
    const delTs = Number(del[id] || 0);
    const ordTs = Number(o.updatedAt || 0);
    if (delTs > 0 && delTs >= ordTs) continue;
    merged.push(o);
  }
  return { orders: merged, deletedOrders: del };
}

function mergeMenuData(baseMenu, incomingMenu) {
  if (!incomingMenu || !Array.isArray(incomingMenu.menu)) return baseMenu;
  if (!baseMenu || !Array.isArray(baseMenu.menu)) return incomingMenu;
  const baseDishMap = new Map(baseMenu.menu.map(d => [d.id, d]));
  const mergedDishes = incomingMenu.menu.map(d => {
    const prev = baseDishMap.get(d.id);
    if (!prev) return d;
    const prevAvTs = Number(prev.availUpdatedAt || 0);
    const nextAvTs = Number(d.availUpdatedAt || 0);
    if (prevAvTs > nextAvTs) {
      return { ...d, available: prev.available, availUpdatedAt: prevAvTs };
    }
    return d;
  });
  return {
    ...incomingMenu,
    menu: mergedDishes,
    categories: Array.isArray(incomingMenu.categories) ? incomingMenu.categories : baseMenu.categories,
    platterPlates: Array.isArray(incomingMenu.platterPlates) && incomingMenu.platterPlates.length
      ? incomingMenu.platterPlates
      : (baseMenu.platterPlates || [])
  };
}

function mergePoolSplitData(baseMap, baseMeta, incMap, incMeta) {
  const outMap = { ...(baseMap || {}) };
  const outMeta = { ...(baseMeta || {}) };
  const keys = new Set([...Object.keys(outMap), ...Object.keys(incMap || {})]);
  for (const k of keys) {
    const bTs = Number(outMeta[k] || 0);
    const iTs = Number((incMeta || {})[k] || 0);
    if (Object.prototype.hasOwnProperty.call(incMap || {}, k)) {
      if (!Object.prototype.hasOwnProperty.call(outMap, k) || iTs >= bTs) {
        outMap[k] = !!incMap[k];
        outMeta[k] = Math.max(bTs, iTs);
      }
    }
  }
  return { poolSplit: outMap, poolSplitMeta: outMeta };
}

// ==================== Firebase HTTPS 工具 ====================
function normalizeFbBase(url) {
  return String(url || '').trim().replace(/\/+$/, '');
}

function fbPathRequest(method, relPath, bodyObj = null, timeoutMs = 8000) {
  return new Promise((resolve, reject) => {
    const base = normalizeFbBase(cfg.fbUrl);
    if (!base) return reject(new Error('尚未設定 Firebase URL'));
    const fullUrl = `${base}/longxing_pos/${relPath}.json`;
    let u;
    try { u = new URL(fullUrl); } catch (e) { return reject(new Error('Firebase URL 格式無效')); }
    const mod = u.protocol === 'http:' ? http : https;
    const payload = bodyObj !== null ? JSON.stringify(bodyObj) : null;
    const req = mod.request({
      hostname: u.hostname,
      port: u.port || (u.protocol === 'http:' ? 80 : 443),
      path: u.pathname + u.search,
      method,
      headers: payload ? {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(payload)
      } : {}
    }, (res) => {
      let raw = '';
      res.setEncoding('utf8');
      res.on('data', chunk => raw += chunk);
      res.on('end', () => {
        if (res.statusCode >= 200 && res.statusCode < 300) {
          try { resolve(raw ? JSON.parse(raw) : null); }
          catch (e) { resolve(null); }
        } else {
          reject(new Error(`Firebase HTTP ${res.statusCode}: ${raw.slice(0, 100)}`));
        }
      });
    });
    req.setTimeout(timeoutMs, () => {
      req.destroy(new Error('連線逾時'));
    });
    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
}

function fbRequest(method, key, bodyObj = null, timeoutMs = 8000) {
  return fbPathRequest(method, encodeURIComponent(key), bodyObj, timeoutMs);
}

// ==================== Firebase 雲端列印佇列輪詢（每 3 秒檢查） ====================
let fbPrintBusy = false;
async function pollFirebasePrintQueue() {
  if (fbPrintBusy || !normalizeFbBase(cfg.fbUrl)) return;
  fbPrintBusy = true;
  try {
    const queue = await fbRequest('GET', 'printQueue', null, 5000);
    if (!queue || typeof queue !== 'object') return;
    const now = Date.now();
    for (const [id, job] of Object.entries(queue)) {
      if (!job || typeof job !== 'object') continue;
      const age = now - Number(job.createdAt || 0);
      // 超過 1 小時的舊紀錄自動清理，保持雲端乾淨
      if (age > 3600 * 1000) {
        fbPathRequest('DELETE', `printQueue/${encodeURIComponent(id)}`).catch(() => {});
        continue;
      }
      if (job.status !== 'pending' || processedPrintJobs.has(id)) continue;
      // 僅認領指定給本機 agentId（或舊版未指定且本機為 counter / 啟用鏡像的主機）的列印單
      const targetId = String(job.targetAgentId || '').trim();
      if (targetId) {
        if (targetId !== cfg.agentId) continue;
      } else if (cfg.agentId !== 'counter' && !cfg.mirrorEnabled) {
        continue;
      }
      // 超過 10 分鐘未印的過期佇列避免誤印舊單
      if (age > 10 * 60 * 1000) {
        fbPathRequest('PATCH', `printQueue/${encodeURIComponent(id)}`, { status: 'expired' }).catch(() => {});
        continue;
      }

      processedPrintJobs.add(id);
      console.log(`[收到雲端遠端出單][${cfg.agentName}] ${job.title || id} (${job.widthMm || 95}mm)`);
      await fbPathRequest('PATCH', `printQueue/${encodeURIComponent(id)}`, {
        status: 'printing',
        agentId: cfg.agentId,
        agentName: cfg.agentName,
        startedAt: Date.now()
      }).catch(() => {});

      try {
        const res = await enqueuePrintJob({ ...job, id });
        await fbPathRequest('PATCH', `printQueue/${encodeURIComponent(id)}`, {
          status: 'done',
          agentId: cfg.agentId,
          agentName: cfg.agentName,
          printer: res.printer,
          printedAt: res.printedAt,
          doneAt: Date.now()
        }).catch(() => {});
      } catch (err) {
        console.error(`[遠端列印失敗][${cfg.agentName}] ${id}:`, err.message);
        await fbPathRequest('PATCH', `printQueue/${encodeURIComponent(id)}`, {
          status: 'error',
          agentId: cfg.agentId,
          agentName: cfg.agentName,
          error: err.message || String(err),
          doneAt: Date.now()
        }).catch(() => {});
      }
    }
  } catch (e) {
    // 斷網期間靜默跳過，由區網 /api/print-job 接手
  } finally {
    fbPrintBusy = false;
  }
}

async function sendPrinterHeartbeat() {
  if (!normalizeFbBase(cfg.fbUrl)) return;
  const payload = {
    agentId: cfg.agentId,
    agentName: cfg.agentName || cfg.agentId,
    onlineAt: Date.now(),
    printerName: cfg.printerName || detectedPrinter || 'Windows 預設印表機',
    supportsCopies: true,
    lanIps: getLanIps().map(ip => `http://${ip}:${PORT}`)
  };
  try {
    await fbPathRequest('PUT', `printerAgents/${encodeURIComponent(cfg.agentId)}`, payload, 5000);
    if (cfg.mirrorEnabled || cfg.agentId === 'counter') {
      await fbRequest('PUT', 'printerAgent', payload, 5000).catch(() => {});
    }
  } catch (e) {}
}

async function fetchFirebaseAll() {
  const [orders, deletedOrders, menu, poolSplitObj] = await Promise.all([
    fbRequest('GET', 'orders'),
    fbRequest('GET', 'deletedOrders').catch(() => null),
    fbRequest('GET', 'menu'),
    fbRequest('GET', 'poolSplit').catch(() => null)
  ]);
  return {
    orders: Array.isArray(orders) ? orders : [],
    deletedOrders: (deletedOrders && typeof deletedOrders === 'object') ? deletedOrders : {},
    menu: (menu && typeof menu === 'object') ? menu : null,
    poolSplit: (poolSplitObj && typeof poolSplitObj === 'object' && poolSplitObj.map) ? poolSplitObj.map : (poolSplitObj && typeof poolSplitObj === 'object' && !Array.isArray(poolSplitObj) ? poolSplitObj : {}),
    poolSplitMeta: (poolSplitObj && typeof poolSplitObj === 'object' && poolSplitObj.meta) ? poolSplitObj.meta : {}
  };
}

let mirrorBusy = false;
async function checkAndMirrorFirebase(forcePull = false) {
  if (mirrorBusy || !normalizeFbBase(cfg.fbUrl)) return;
  mirrorBusy = true;
  const prevOnline = fbOnline;
  try {
    const dirty = getDirtySummary();
    if (dirty.hasDirty && !forcePull) {
      await fbRequest('GET', 'orders', null, 5000);
      fbOnline = true;
      fbLastError = '';
      fbLastCheckAt = new Date().toLocaleTimeString('zh-TW', { hour12: false });
      if (!prevOnline) {
        console.log(`[外網恢復] 偵測到 Firebase 可連線，等待人工確認合併回傳`);
        broadcastEvent('status', buildStatusPayload());
      }
    } else {
      const remote = await fetchFirebaseAll();
      fbOnline = true;
      fbLastError = '';
      fbLastCheckAt = new Date().toLocaleTimeString('zh-TW', { hour12: false });

      const prevStr = JSON.stringify({ o: db.orders, d: db.deletedOrders, m: db.menu, p: db.poolSplit });
      if (remote.orders.length > 0 || db.orders.length === 0) {
        db.orders = remote.orders;
      }
      db.deletedOrders = pruneDeleted(remote.deletedOrders);
      if (remote.menu && Array.isArray(remote.menu.menu)) {
        db.menu = remote.menu;
      }
      if (remote.poolSplit && typeof remote.poolSplit === 'object') {
        db.poolSplit = remote.poolSplit;
        db.poolSplitMeta = remote.poolSplitMeta || {};
      }
      db.meta.lastMirrorAt = fbLastCheckAt;
      const nextStr = JSON.stringify({ o: db.orders, d: db.deletedOrders, m: db.menu, p: db.poolSplit });
      if (prevStr !== nextStr) {
        db.version = (db.version || 1) + 1;
        saveJsonAtomic(DB_PATH, db);
        broadcastEvent('update', { version: db.version, source: 'firebase-mirror', status: buildStatusPayload() });
      } else {
        saveJsonAtomic(DB_PATH, db);
        if (!prevOnline) broadcastEvent('status', buildStatusPayload());
      }
    }
    sendPrinterHeartbeat();
  } catch (e) {
    fbOnline = false;
    fbLastError = e.message || String(e);
    fbLastCheckAt = new Date().toLocaleTimeString('zh-TW', { hour12: false });
    if (prevOnline) {
      console.log(`[外網斷線] Firebase 無法連線 (${fbLastError})，區網主機持續待命`);
      broadcastEvent('status', buildStatusPayload());
    }
  } finally {
    mirrorBusy = false;
  }
}

function orderSummary(o) {
  return {
    id: o.id,
    date: o.date || '',
    time: o.time || '',
    name: o.name || '(未命名)',
    tablesCount: Number(o.tablesCount || 1),
    tables: Array.isArray(o.tables) ? o.tables : [],
    itemsCount: Array.isArray(o.items) ? o.items.length : 0,
    updatedAt: Number(o.updatedAt || 0)
  };
}

function orderCoreEqual(a, b) {
  const strip = (o) => {
    const c = { ...o };
    delete c.updatedAt;
    return JSON.stringify(c);
  };
  return strip(a) === strip(b);
}

async function computeMergePreview() {
  const remote = await fetchFirebaseAll();
  const fbMap = new Map(remote.orders.map(o => [o.id, o]));
  const lanMap = new Map((db.orders || []).map(o => [o.id, o]));
  const lanDel = db.deletedOrders || {};
  const fbDel = remote.deletedOrders || {};

  const onlyInLan = [];
  const onlyInFb = [];
  const updatedInLan = [];
  const updatedInFb = [];
  const deletedInLan = [];
  const conflicts = [];

  for (const [id, lanO] of lanMap.entries()) {
    const fbO = fbMap.get(id);
    if (!fbO) {
      const fbDelTs = Number(fbDel[id] || 0);
      if (fbDelTs > Number(lanO.updatedAt || 0)) {
        conflicts.push({ id, lan: orderSummary(lanO), fb: null, reason: '雲端已刪除，但區網有更新' });
      } else {
        onlyInLan.push(orderSummary(lanO));
      }
    } else if (!orderCoreEqual(lanO, fbO)) {
      const lTs = Number(lanO.updatedAt || 0);
      const fTs = Number(fbO.updatedAt || 0);
      if (lTs > fTs) {
        updatedInLan.push({ id, lan: orderSummary(lanO), fb: orderSummary(fbO) });
      } else if (fTs > lTs) {
        updatedInFb.push({ id, lan: orderSummary(lanO), fb: orderSummary(fbO) });
      } else {
        conflicts.push({ id, lan: orderSummary(lanO), fb: orderSummary(fbO), reason: '兩邊內容不同（無較新時間戳）' });
      }
    }
  }

  for (const [id, fbO] of fbMap.entries()) {
    if (!lanMap.has(id)) {
      const lanDelTs = Number(lanDel[id] || 0);
      if (lanDelTs > 0 && lanDelTs >= Number(fbO.updatedAt || 0)) {
        deletedInLan.push(orderSummary(fbO));
      } else {
        onlyInFb.push(orderSummary(fbO));
      }
    }
  }

  return {
    ok: true,
    fbCount: remote.orders.length,
    lanCount: db.orders.length,
    onlyInLan,
    onlyInFb,
    updatedInLan,
    updatedInFb,
    deletedInLan,
    conflicts,
    dirty: getDirtySummary(),
    remote
  };
}

function ensureBackupDir() {
  if (!fs.existsSync(BACKUP_DIR)) fs.mkdirSync(BACKUP_DIR, { recursive: true });
}

async function executeMergeToFirebase(options = {}) {
  const preview = await computeMergePreview();
  const remote = preview.remote;

  ensureBackupDir();
  const stamp = new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19);
  const fbBackupPath = path.join(BACKUP_DIR, `fb_before_merge_${stamp}.json`);
  const lanBackupPath = path.join(BACKUP_DIR, `lan_before_merge_${stamp}.json`);
  saveJsonAtomic(fbBackupPath, remote);
  saveJsonAtomic(lanBackupPath, db);

  const choices = options.choices || {};
  const mergedResult = mergeOrdersData(remote.orders, remote.deletedOrders, db.orders, db.deletedOrders);

  const fbMap = new Map(remote.orders.map(o => [o.id, o]));
  const lanMap = new Map((db.orders || []).map(o => [o.id, o]));
  const finalMap = new Map(mergedResult.orders.map(o => [o.id, o]));
  for (const [id, pick] of Object.entries(choices)) {
    if (pick === 'lan' && lanMap.has(id)) {
      finalMap.set(id, { ...lanMap.get(id), updatedAt: Date.now() });
      delete mergedResult.deletedOrders[id];
    } else if (pick === 'fb') {
      if (fbMap.has(id)) {
        finalMap.set(id, fbMap.get(id));
        delete mergedResult.deletedOrders[id];
      } else {
        finalMap.delete(id);
      }
    }
  }
  const finalOrders = Array.from(finalMap.values());
  const finalDeleted = pruneDeleted(mergedResult.deletedOrders);
  const finalPool = mergePoolSplitData(remote.poolSplit, remote.poolSplitMeta, db.poolSplit, db.poolSplitMeta);

  const pushMenu = options.pushMenu !== undefined ? !!options.pushMenu : !!db.dirty.menu;
  let finalMenu = remote.menu || db.menu;
  if (pushMenu && db.menu) {
    finalMenu = mergeMenuData(remote.menu, db.menu);
  }

  await fbRequest('PUT', 'orders', finalOrders);
  await fbRequest('PUT', 'deletedOrders', finalDeleted);
  await fbRequest('PUT', 'poolSplit', { map: finalPool.poolSplit, meta: finalPool.poolSplitMeta });
  if (pushMenu && finalMenu) {
    await fbRequest('PUT', 'menu', finalMenu);
  }

  db.orders = finalOrders;
  db.deletedOrders = finalDeleted;
  db.poolSplit = finalPool.poolSplit;
  db.poolSplitMeta = finalPool.poolSplitMeta;
  if (finalMenu) db.menu = finalMenu;
  db.dirty = { orders: false, menu: false, poolSplit: false };
  db.meta.lastMergeToFbAt = new Date().toLocaleTimeString('zh-TW', { hour12: false });
  db.meta.lastMirrorAt = db.meta.lastMergeToFbAt;
  db.version = (db.version || 1) + 1;
  saveJsonAtomic(DB_PATH, db);

  broadcastEvent('update', { version: db.version, source: 'merge-complete', status: buildStatusPayload() });

  return {
    ok: true,
    totalOrders: finalOrders.length,
    preservedFromFb: preview.onlyInFb.length,
    addedFromLan: preview.onlyInLan.length,
    pushedMenu: pushMenu,
    backupFiles: [path.basename(fbBackupPath), path.basename(lanBackupPath)]
  };
}

// ==================== HTTP 請求處理 ====================
function readBody(req) {
  return new Promise((resolve, reject) => {
    let raw = '';
    req.on('data', chunk => {
      raw += chunk;
      if (raw.length > 25 * 1024 * 1024) reject(new Error('Payload too large'));
    });
    req.on('end', () => resolve(raw));
    req.on('error', reject);
  });
}

function sendJson(res, status, obj) {
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store'
  });
  res.end(JSON.stringify(obj));
}

const server = http.createServer(async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,PUT,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }

  const urlObj = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const pathname = urlObj.pathname;

  // 1. 提供主網頁（支援 iOS Safari 同源開啟，徹底避開 HTTPS→HTTP 封鎖）
  if (pathname === '/' || pathname === '/index.html') {
    const candidates = ['index.html', 'longxing_pos.html'];
    const found = candidates.map(n => path.join(__dirname, n)).find(p => fs.existsSync(p));
    if (found) {
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-store'
      });
      return res.end(fs.readFileSync(found));
    }
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    return res.end('找不到 index.html，請將 index.html 放在與 server.js 相同的資料夾中。');
  }

  // 2. SSE 即時推送頻道
  if (pathname === '/api/events') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      'Connection': 'keep-alive'
    });
    res.write(`event: status\ndata: ${JSON.stringify(buildStatusPayload())}\n\n`);
    sseClients.add(res);
    const keepAlive = setInterval(() => {
      try { res.write(': ping\n\n'); } catch (e) { clearInterval(keepAlive); sseClients.delete(res); }
    }, 20000);
    req.on('close', () => {
      clearInterval(keepAlive);
      sseClients.delete(res);
    });
    return;
  }

  // 3. 狀態與印表機清單
  if (pathname === '/api/status' && req.method === 'GET') {
    return sendJson(res, 200, buildStatusPayload());
  }
  if (pathname === '/api/printers' && req.method === 'GET') {
    const info = await detectWindowsPrinters();
    return sendJson(res, 200, { ok: true, ...info, selected: cfg.printerName || info.defaultPrinter });
  }

  // 4. 區網直接遠端列印（支援本機印表機、轉發至第 2 台區網主機，或兩台同時印！）
  if (pathname === '/api/print-job' && req.method === 'POST') {
    try {
      const job = JSON.parse(await readBody(req) || '{}');
      if (!job.html) return sendJson(res, 400, { ok: false, error: '缺少列印內容' });
      const targetId = String(job.targetAgentId || '').trim();
      if (targetId && targetId !== cfg.agentId && targetId !== '__all__') {
        const peer = (cfg.peerPrinters || []).find(p => p.agentId === targetId && p.url);
        if (!peer) return sendJson(res, 404, { ok: false, error: `找不到指定區網印表機：${targetId}` });
        const r = await forwardPrintToPeer(peer.url, job);
        return sendJson(res, 200, { ...r, agentName: peer.agentName || peer.agentId });
      }
      if (targetId === '__all__') {
        const tasks = [
          enqueuePrintJob({ ...job, id: job.id || `lan_${Date.now()}` }).then(r => ({ agentName: cfg.agentName, ...r }))
        ];
        for (const peer of (cfg.peerPrinters || [])) {
          if (peer && peer.url) {
            tasks.push(forwardPrintToPeer(peer.url, job).then(r => ({ agentName: peer.agentName || peer.agentId, ...r })));
          }
        }
        const results = await Promise.all(tasks);
        return sendJson(res, 200, { ok: true, printer: results.map(r => `${r.agentName}(${r.printer})`).join('、'), results });
      }
      const result = await enqueuePrintJob({ ...job, id: job.id || `lan_${Date.now()}` });
      return sendJson(res, 200, { ...result, agentName: cfg.agentName });
    } catch (e) {
      return sendJson(res, 500, { ok: false, error: e.message || '列印失敗' });
    }
  }

  // 5. 伺服器設定（同步 Firebase URL / Cloud URL / 印表機名稱）
  if (pathname === '/api/config') {
    if (req.method === 'GET') return sendJson(res, 200, cfg);
    if (req.method === 'POST') {
      try {
        const body = JSON.parse(await readBody(req) || '{}');
        let changed = false;
        if (typeof body.fbUrl === 'string' && body.fbUrl.trim() && body.fbUrl.trim() !== cfg.fbUrl) {
          cfg.fbUrl = body.fbUrl.trim();
          changed = true;
        }
        if (typeof body.cloudUrl === 'string' && body.cloudUrl.trim() && body.cloudUrl.trim() !== cfg.cloudUrl) {
          cfg.cloudUrl = body.cloudUrl.trim();
          changed = true;
        }
        if (typeof body.printerName === 'string' && body.printerName.trim() !== cfg.printerName) {
          cfg.printerName = body.printerName.trim();
          changed = true;
        }
        if (changed) {
          saveJsonAtomic(CFG_PATH, cfg);
          checkAndMirrorFirebase(false);
        }
        return sendJson(res, 200, { ok: true, cfg, status: buildStatusPayload() });
      } catch (e) {
        return sendJson(res, 400, { ok: false, error: e.message });
      }
    }
  }

  // 6. 一次拉取完整資料包
  if (pathname === '/api/bundle' && req.method === 'GET') {
    return sendJson(res, 200, {
      version: db.version,
      orders: db.orders,
      deletedOrders: db.deletedOrders,
      menu: db.menu,
      poolSplit: db.poolSplit,
      poolSplitMeta: db.poolSplitMeta,
      status: buildStatusPayload()
    });
  }

  // 7. 立即觸發檢查外網／熱備援鏡像
  if (pathname === '/api/mirror-now' && req.method === 'POST') {
    await checkAndMirrorFirebase(false);
    return sendJson(res, 200, buildStatusPayload());
  }

  // 8. 復網差異預覽與安全合併回傳 Firebase
  if (pathname === '/api/merge-preview' && req.method === 'GET') {
    try {
      const preview = await computeMergePreview();
      delete preview.remote;
      return sendJson(res, 200, preview);
    } catch (e) {
      return sendJson(res, 502, { ok: false, error: e.message || '無法連線 Firebase' });
    }
  }

  if (pathname === '/api/merge-to-firebase' && req.method === 'POST') {
    try {
      const body = JSON.parse(await readBody(req) || '{}');
      const result = await executeMergeToFirebase(body);
      return sendJson(res, 200, result);
    } catch (e) {
      return sendJson(res, 502, { ok: false, error: e.message || '合併回傳失敗' });
    }
  }

  // 9. 相容原有 /api/orders、/api/menu、/api/poolSplit 讀寫（逐筆合併）
  if (pathname.startsWith('/api/')) {
    const key = pathname.replace('/api/', '').split('/')[0];
    if (req.method === 'GET') {
      if (key === 'orders') return sendJson(res, 200, db.orders);
      if (key === 'deletedOrders') return sendJson(res, 200, db.deletedOrders);
      if (key === 'menu') return sendJson(res, 200, db.menu);
      if (key === 'poolSplit') return sendJson(res, 200, { map: db.poolSplit, meta: db.poolSplitMeta });
      return sendJson(res, 404, { ok: false, error: 'Unknown key' });
    }

    if (req.method === 'POST' || req.method === 'PUT') {
      try {
        const payload = JSON.parse(await readBody(req) || 'null');
        if (key === 'orders') {
          const incOrders = Array.isArray(payload) ? payload : (Array.isArray(payload?.orders) ? payload.orders : []);
          const incDel = (!Array.isArray(payload) && payload?.deletedOrders) ? payload.deletedOrders : {};
          const merged = mergeOrdersData(db.orders, db.deletedOrders, incOrders, incDel);
          db.orders = merged.orders;
          db.deletedOrders = merged.deletedOrders;
          db.meta.ordersUpdatedAt = Date.now();
          db.dirty.orders = true;
        } else if (key === 'deletedOrders' && payload && typeof payload === 'object') {
          const merged = mergeOrdersData(db.orders, db.deletedOrders, [], payload);
          db.orders = merged.orders;
          db.deletedOrders = merged.deletedOrders;
          db.dirty.orders = true;
        } else if (key === 'menu' && payload && Array.isArray(payload.menu)) {
          db.menu = mergeMenuData(db.menu, payload);
          db.meta.menuUpdatedAt = Date.now();
          db.dirty.menu = true;
        } else if (key === 'poolSplit' && payload && typeof payload === 'object') {
          const incMap = payload.map || payload;
          const incMeta = payload.meta || {};
          const merged = mergePoolSplitData(db.poolSplit, db.poolSplitMeta, incMap, incMeta);
          db.poolSplit = merged.poolSplit;
          db.poolSplitMeta = merged.poolSplitMeta;
          db.meta.poolSplitUpdatedAt = Date.now();
          db.dirty.poolSplit = true;
        } else {
          return sendJson(res, 400, { ok: false, error: 'Invalid payload' });
        }

        db.version = (db.version || 1) + 1;
        saveJsonAtomic(DB_PATH, db);
        broadcastEvent('update', { version: db.version, key, status: buildStatusPayload() });
        return sendJson(res, 200, { ok: true, version: db.version, status: buildStatusPayload() });
      } catch (e) {
        return sendJson(res, 400, { ok: false, error: e.message });
      }
    }
  }

  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not Found');
});

server.listen(PORT, '0.0.0.0', async () => {
  const pInfo = await detectWindowsPrinters();
  const ips = getLanIps();
  console.log('==============================================================');
  console.log(`  龍星餐廳 POS v62 — [${cfg.agentName}] 區網熱備援＋遠端列印主機已啟動！`);
  console.log('==============================================================');
  if (ips.length) {
    ips.forEach(ip => console.log(`  📱 本機區網網址： http://${ip}:${PORT}`));
  } else {
    console.log(`  📱 本機測試網址： http://localhost:${PORT}`);
  }
  console.log(`  🏷️  主機識別代號： ${cfg.agentId}（${cfg.agentName}）`);
  console.log(`  🖨️  目標印表機： ${cfg.printerName || detectedPrinter || '(Windows 預設印表機)'}`);
  const realList = (pInfo.printers || []).filter(p => !VIRTUAL_PRINTER_RE.test(p.Name || ''));
  if (realList.length) {
    console.log('  📋 本機偵測到的實體／網路印表機：');
    realList.forEach(p => console.log(`     - ${p.Name} [埠:${p.PortName || '?'}]${p.Default ? ' (系統預設)' : ''}${p.WorkOffline ? ' [離線]' : ''}`));
  }
  console.log(`  ☁️  Firebase 連線： ${cfg.fbUrl || '(尚未設定)'}`);
  console.log(`  📡 資料庫熱備援： ${cfg.mirrorEnabled ? '開啟（主伺服器）' : '關閉（純遠端列印從機）'}`);
  console.log('==============================================================');

  if (cfg.mirrorEnabled) {
    checkAndMirrorFirebase(false);
    setInterval(() => checkAndMirrorFirebase(false), 20000);
  }
  if (IS_MANAGER_PC && cfg.agentId === 'manager' && normalizeFbBase(cfg.fbUrl)) {
    fbPathRequest('DELETE', `printerAgents/${encodeURIComponent(RAW_HOST)}`, null, 5000).catch(() => {});
  }
  sendPrinterHeartbeat();
  setInterval(() => pollFirebasePrintQueue(), 3000);
  setInterval(() => sendPrinterHeartbeat(), 25000);
});
