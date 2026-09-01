// Records the dashboard, through a real browser, while the demo runs beside it.
//
// The browser half of a demo recording. It does not drive the demo -- it watches
// the board the way a viewer does, and it CLICKS THROUGH the incident the way
// the runbook tells you to, so the recording carries the talk track rather than
// a static list.
//
// It synchronises on the board rather than on a timer: it waits for the beats to
// appear. A recording that assumed the demo takes ninety seconds would be a
// recording that silently truncates the day the machine is slow.
//
//   node scripts/record-dashboard.js <base-url> <out-dir> [expected-incidents]
//
// Writes one .webm into <out-dir>. Exits non-zero if the board never filled,
// because a video of an empty dashboard is worse than no video: it looks like
// the product found nothing.
'use strict';

const { chromium } = require('playwright');
const fs = require('fs');
const path = require('path');

const BASE = process.argv[2] || 'http://localhost:8000';
const OUT = process.argv[3] || '.';
const WANT = Number(process.argv[4] || 2);

// Generous, because it is a failure timeout and not a pace. The demo builds a
// database first and that is minutes on a cold machine.
const DEADLINE_MS = 8 * 60 * 1000;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function main() {
  fs.mkdirSync(OUT, { recursive: true });

  const browser = await chromium.launch();
  const context = await browser.newContext({
    viewport: { width: 1440, height: 900 },
    recordVideo: { dir: OUT, size: { width: 1440, height: 900 } },
    // The dashboard stamps a fresh URL each start and the demo posts as it goes;
    // a cached page would record a board that never updates.
    bypassCSP: true,
  });
  const page = await context.newPage();

  await page.goto(BASE, { waitUntil: 'domcontentloaded' });

  // A beat of empty board on purpose. "Nothing yet" is the first frame of the
  // story -- it is what makes beat 2 staying silent legible as a RESULT rather
  // than as the recording not having started.
  await sleep(4000);

  const rows = () => page.locator('.incident-list > div').filter({ hasText: /./ }).locator('visible=true');

  const started = Date.now();
  let seen = 0;
  while (Date.now() - started < DEADLINE_MS) {
    const n = await rows().count().catch(() => 0);
    if (n > seen) {
      seen = n;
      console.log(`  board now shows ${n} incident(s)`);
      // Let a viewer read each arrival before the next one lands.
      await sleep(2500);
    }
    if (seen >= WANT) break;
    await sleep(500);
  }

  if (seen < WANT) {
    console.error(`the board showed ${seen} incident(s), expected ${WANT}: ` +
      `recording a dashboard that never filled would look like a detector that found nothing`);
    await context.close();
    await browser.close();
    process.exit(1);
  }

  await sleep(2500);

  // The click-through the runbook asks for: open the finding, then Signals, so
  // the recording shows the reasoning rather than only the verdict.
  //
  // The IN-PLACE REWRITE specifically, not rows().first(). The first row is
  // whichever beat landed first -- an INFO from a quiet beat -- and the panel
  // worth filming is the one where two detectors are visible at once.
  try {
    const target = page.locator('.incident-list > div')
      .filter({ hasText: /rewritten in place/ }).first();
    const opened = (await target.count()) > 0 ? target : rows().first();
    await opened.click({ timeout: 15000 });
    await sleep(3500);
    await page.locator('.detail-tab', { hasText: 'Signals' }).click({ timeout: 15000 });
    await sleep(5000);
  } catch (err) {
    // Not fatal. A recording of the board is still worth having, and saying so
    // beats failing the whole run over a panel that did not open.
    console.error(`  could not open the incident detail: ${err.message}`);
  }

  await context.close(); // flushes the video
  await browser.close();

  const files = fs.readdirSync(OUT).filter((f) => f.endsWith('.webm'));
  if (files.length === 0) {
    console.error('playwright wrote no video file');
    process.exit(1);
  }
  const named = path.join(OUT, 'dashboard.webm');
  fs.renameSync(path.join(OUT, files[0]), named);
  const kb = Math.round(fs.statSync(named).size / 1024);
  console.log(`  dashboard.webm written, ${kb} kB`);
}

main().catch((err) => { console.error(err); process.exit(1); });
