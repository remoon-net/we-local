import { existsSync } from 'node:fs';
import { chromium } from 'playwright';

const url = process.argv[2];
if (!url) {
  console.error('usage: node run.mjs <page-url>');
  process.exit(2);
}

const candidates = [
  process.env.PLAYWRIGHT_CHROMIUM_EXECUTABLE,
  '/usr/bin/google-chrome',
  '/usr/bin/chromium',
].filter(Boolean);
const executablePath = candidates.find((p) => existsSync(p));

const launchOptions = {
  headless: true,
  args: [
    '--disable-features=WebRtcHideLocalIpsWithMdns',
    '--disable-dev-shm-usage',
    '--no-sandbox',
  ],
};
if (executablePath) {
  launchOptions.executablePath = executablePath;
}
const browser = await chromium.launch(launchOptions);

let page;
const logs = [];
let finished = false;
const watchdog = setTimeout(async () => {
  if (finished) return;
  let phase = '';
  try {
    phase = await Promise.race([
      page.evaluate(() => window.__wellnetPhase || ''),
      new Promise((_, rej) => setTimeout(() => rej(new Error('eval timeout')), 1000)),
    ]);
  } catch (_) {}
  console.log('__RESULT__' + JSON.stringify({
    result: { ok: false, error: 'e2e watchdog timeout' },
    phase,
    logs,
  }));
  try {
    await Promise.race([
      browser.close(),
      new Promise((_, rej) => setTimeout(() => rej(new Error('close timeout')), 2000)),
    ]);
  } catch (_) {
    try { browser.process()?.kill('SIGKILL'); } catch (_) {}
  }
  process.exit(1);
}, 55000);
try {
  page = await browser.newPage();
  page.on('console', (msg) => logs.push(`[console.${msg.type()}] ${msg.text()}`));
  page.on('pageerror', (err) => logs.push(`[pageerror] ${err.message}`));
  page.on('crash', () => logs.push('[crash] page crashed'));

  await page.goto(url, { waitUntil: 'domcontentloaded', timeout: 30000 });
  await page.waitForFunction(() => typeof window.__wellnetResult === 'string', null, { timeout: 45000 });

  const resultJSON = await page.evaluate(() => window.__wellnetResult);
  const phase = await page.evaluate(() => window.__wellnetPhase || '');
  const result = JSON.parse(resultJSON);
  console.log('__RESULT__' + JSON.stringify({ result, phase, logs }));
  process.exitCode = result.ok ? 0 : 1;
} catch (err) {
  let phase = '';
  try {
    phase = await page.evaluate(() => window.__wellnetPhase || '');
  } catch (_) {}
  console.log('__RESULT__' + JSON.stringify({
    result: { ok: false, error: String((err && err.stack) || err) },
    phase,
    logs,
    error: String((err && err.message) || err),
  }));
  process.exitCode = 1;
} finally {
  finished = true;
  clearTimeout(watchdog);
  await browser.close();
}
