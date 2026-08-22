// UI tests for the demo dashboard, driven through a real browser.
//
// WHY THIS EXISTS, and why the API tests were not enough.
//
// cmd/quell-ui serves dbwatch's demo/web_ui.html unmodified. That page ships
// with `let API_URL = 'http://localhost:8000'` — the platform's address — so
// served from anywhere else it loads, renders, and then polls a host that is not
// answering. It draws as "Disconnected" over an empty board, which in front of
// an audience reads as a detector that found nothing rather than as a wrong
// port. When that happened, the API tests passed and curl passed. Only a browser
// could see it.
//
// So every assertion here is about what a viewer SEES.
//
// Hermetic: no database, no capture, no pipeline. Two committed findings are
// posted straight to the server, which is started on a free port and torn down
// at the end. Nightly rather than per-commit — it needs a browser download.
//
//   node scripts/ui_test.js            (expects `npx playwright` available)
//
'use strict';

const { spawn, spawnSync } = require('child_process');
const path = require('path');
const fs = require('fs');
const net = require('net');

const ROOT = path.resolve(__dirname, '..');

let failures = 0;
let checks = 0;

function check(name, ok, detail) {
  checks++;
  if (ok) {
    console.log(`  ok    ${name}`);
  } else {
    failures++;
    console.log(`  FAIL  ${name}`);
    if (detail !== undefined) console.log(`        ${detail}`);
  }
}

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const { port } = srv.address();
      srv.close(() => resolve(port));
    });
    srv.on('error', reject);
  });
}

async function waitFor(fn, what, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      if (await fn()) return true;
    } catch { /* not ready */ }
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise(r => setTimeout(r, 200));
  }
}

async function main() {
  const uiPath = process.env.QUELL_UI_HTML ||
    path.join(process.env.HOME, 'personal/greg/dbwatch/demo/web_ui.html');

  if (!fs.existsSync(uiPath)) {
    console.log(`SKIP: dashboard not found at ${uiPath}`);
    console.log('Set QUELL_UI_HTML to dbwatch\'s demo/web_ui.html.');
    // A skip is not a pass. The nightly job treats 2 as "could not run".
    process.exit(2);
  }

  console.log('building cmd/quell-ui');
  const build = spawnSync('go', ['build', '-o', path.join(ROOT, '.ui-test-bin'), './cmd/quell-ui'],
    { cwd: ROOT, stdio: 'inherit' });
  if (build.status !== 0) { console.log('build failed'); process.exit(1); }

  const port = await freePort();
  const base = `http://127.0.0.1:${port}`;
  const server = spawn(path.join(ROOT, '.ui-test-bin'),
    ['-addr', `127.0.0.1:${port}`, '-ui', uiPath],
    { cwd: ROOT, stdio: ['ignore', 'pipe', 'pipe'] });

  let serverLog = '';
  server.stdout.on('data', d => { serverLog += d; });
  server.stderr.on('data', d => { serverLog += d; });

  const stop = () => { try { server.kill(); } catch {} fs.rmSync(path.join(ROOT, '.ui-test-bin'), { force: true }); };
  process.on('exit', stop);

  await waitFor(async () => (await fetch(`${base}/incidents`)).ok, 'the server to listen');

  // --- the empty board, first. A negative control: if the page renders the
  // --- same whether or not anything was ingested, every assertion below is
  // --- meaningless.
  const { chromium } = require('playwright');
  const browser = await chromium.launch();
  const page = await browser.newPage();

  console.log('\nempty board (negative control)');
  await page.goto(base, { waitUntil: 'networkidle' });
  const emptyText = await page.locator('body').innerText();
  check('reports Live with nothing ingested', /Live/.test(emptyText),
    'a board that cannot connect looks identical to a board with no findings');
  check('says no incidents', /No incidents/i.test(emptyText),
    emptyText.slice(0, 120));

  // --- ingest three real findings -----------------------------------------
  //
  // gap.json is a below-threshold verdict that ALSO carries an unexplained
  // collapse: the stream saw 1000 deletions while the table went from 2000 rows
  // to none, so 1000 rows left with no event to explain them. It is the shape
  // that before+after sampling produces and a before-sample alone cannot, and
  // the dashboard has to show it as more than an all-clear.
  for (const f of ['finding.json', 'below-threshold.json', 'gap.json']) {
    const body = fs.readFileSync(path.join(ROOT, 'testdata/ui', f));
    const res = await fetch(`${base}/ingest`, { method: 'POST', body });
    if (!res.ok) { console.log(`ingest ${f} failed: ${res.status}`); process.exit(1); }
  }

  console.log('\nboard with two findings');
  await page.goto(base, { waitUntil: 'networkidle' });
  // Report what the board actually shows on timeout. "Timed out waiting to
  // connect" is a misleading diagnosis when the board connected and had nothing
  // to draw, or when the page's own JS threw on a malformed response.
  try {
    await waitFor(async () => /Live/.test(await page.locator('body').innerText()), 'the board to connect');
  } catch (e) {
    const shown = (await page.locator('body').innerText()).replace(/\s+/g, ' ').slice(0, 200);
    const errs = (await page.context().pages()[0].evaluate(() => window.__uiErrors || []).catch(() => [])) || [];
    throw new Error(`${e.message}\n        board shows: ${shown}\n        page errors: ${errs.length}`);
  }
  const text = await page.locator('body').innerText();

  // THE REGRESSION THIS FILE EXISTS FOR. "Disconnected" is what a wrong API
  // origin looks like, and it looks like an all-clear.
  check('connection reads Live, not Disconnected', /Live/.test(text) && !/Disconnected/.test(text));

  check('both findings are listed', (text.match(/ui-fixture/g) || []).length >= 2,
    `saw ${(text.match(/ui-fixture/g) || []).length} occurrences`);
  check('the destructive finding is HIGH', /HIGH/.test(text));
  check('its headline names the share', /95\.0% of a single relation/.test(text));
  check('the below-threshold one is not raised as HIGH',
    /below the 60% reporting threshold/.test(text));

  // --- a gap must not read as an all-clear --------------------------------
  //
  // The verdict is "below threshold" and the severity is not INFO, because
  // rows left that nothing accounts for. A viewer scanning the board has to be
  // able to tell this apart from ordinary quiet.
  // Read the per-row severity pills, NOT the page text.
  //
  // /MEDIUM/ over the body was the first version of this check and it was
  // vacuous: the stat strip renders CRITICAL / HIGH / MEDIUM / OPEN / TOTAL as
  // counter LABELS, so the word is on the page whether or not any incident is
  // medium. Proven by mutation -- removing the gap-to-MEDIUM rule entirely left
  // this check passing. The pill on the row is what a viewer actually reads,
  // and it renders truncated ("MEDI"), which is itself why matching page text
  // felt easier and was wrong.
  const pills = await page.locator('.sev-pill').allInnerTexts();
  check('the collapse is on the board as medium, not INFO',
    pills.some(p => /^MED/i.test(p)),
    `a below-threshold verdict with unexplained rows was drawn as an all-clear; pills: ${JSON.stringify(pills)}`);
  check('and says rows left with nothing to explain them',
    /no event to explain them/.test(text),
    'the gap is the reason this is not silence, and it is not on screen');

  // --- the detail panel ----------------------------------------------------
  //
  // Stop here if the list is empty. Everything below clicks a row, and a click
  // on a row that is not there fails as a Playwright timeout -- fifty retries
  // and a stack trace, for a cause the checks above already named plainly.
  // Counting `.incident-list > div` is not enough: the empty state leaves hidden
  // divs behind, so the count is non-zero while nothing is clickable. Ask what a
  // viewer would look at instead.
  const rows = await page.locator('.incident-list > div').filter({ hasText: /./ })
    .locator('visible=true').count();
  if (rows === 0 || /No incidents/i.test(text)) {
    console.log('\n  no incidents on the board — skipping the detail and signal checks.');
    console.log(`  ${checks - failures}/${checks} checks passed before that point`);
    await browser.close();
    stop();
    process.exit(1);
  }

  console.log('\nincident detail');
  await page.locator('.incident-list > div').first().click();
  await page.waitForTimeout(400);
  const detail = await page.locator('.detail').innerText();

  check('opens with the recovery point', /Restore to immediately before commit/.test(detail),
    'this is the sentence the product exists to produce');
  check('says destruction was seen, not when it began',
    /where destruction was SEEN, not where it began/.test(detail));
  check('actor is blank rather than guessed', !/unknown_user|postgres@|replicator/.test(detail));

  // --- signals: the discriminators, as attributes --------------------------
  console.log('\nsignals tab');
  await page.locator('.detail-tab', { hasText: 'Signals' }).click();
  await page.waitForTimeout(400);
  const signals = await page.locator('#tab-signals').innerText();

  check('the destroyed relation is a signal', /quell\.relation_destruction/.test(signals));
  check('names the relation', /qw\.events/.test(signals));
  // The whole "attributes, not vetoes" decision, visible: a rejected benign
  // pattern is shown WITH its reasoning rather than discarded.
  check('rejected benign patterns are shown', /delete-then-refill/.test(signals));
  check('and say why they were rejected', /not matched|not applicable/.test(signals));

  // --- the substitution, asserted directly ---------------------------------
  console.log('\nserved page');
  const html = await (await fetch(base + (await (await fetch(base, { redirect: 'manual' })).headers.get('location') || '/'))).text();
  check('API origin is relative, not the platform default',
    /let API_URL = ''/.test(html) && !/let API_URL = 'http:\/\/localhost:8000'/.test(html),
    'the page would poll the platform instead of this server');
  check('server warned about nothing at startup', !/WARNING/.test(serverLog), serverLog.slice(0, 200));

  await browser.close();
  stop();

  console.log(`\n${checks - failures}/${checks} checks passed`);
  if (checks === 0) { console.log('NOTHING WAS CHECKED — this result is meaningless.'); process.exit(1); }
  process.exit(failures ? 1 : 0);
}

main().catch(err => { console.error(err); process.exit(1); });
