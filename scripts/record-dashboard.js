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

// Time to leave each incident on screen. Long enough to read the title and the
// detector that raised it, which is all a viewer needs from one beat.
const DWELL_MS = 4000;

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

  // OPEN EACH INCIDENT AS IT ARRIVES, and dwell.
  //
  // It used to wait for every beat and click once at the end, so the detail
  // panel -- half the screen -- sat empty for most of the recording and each
  // incident popped in with no time to register. A viewer with no presenter
  // could not follow it.
  //
  // Elapsed times are logged per beat because the narration script is written
  // against them: a script whose timings are guessed does not line up with the
  // film it is for.
  const t0 = Date.now();
  const at = () => ((Date.now() - t0) / 1000).toFixed(1);
  const started = Date.now();
  let seen = 0;
  while (Date.now() - started < DEADLINE_MS) {
    const n = await rows().count().catch(() => 0);
    if (n > seen) {
      // Open the newest -- it is the beat that just happened.
      for (let i = seen; i < n; i++) {
        const row = rows().nth(i);
        try {
          await row.click({ timeout: 10000 });
          const title = (await row.innerText().catch(() => '')).split('\n')[0];
          console.log(`  ${at()}s  incident ${i + 1}: ${title}`);
          // Signals is where the detector is named, which is the point.
          await page.locator('button:has-text("Signals")').click({ timeout: 5000 }).catch(() => {});
          await sleep(DWELL_MS);
        } catch (err) {
          console.error(`  could not open incident ${i + 1}: ${err.message}`);
        }
      }
      seen = n;
    }
    if (seen >= WANT) break;
    await sleep(400);
  }

  if (seen < WANT) {
    console.error(`the board showed ${seen} incident(s), expected ${WANT}: ` +
      `recording a dashboard that never filled would look like a detector that found nothing`);
    await context.close();
    await browser.close();
    process.exit(1);
  }

  // END ON THE STRONGEST FRAME.
  //
  // The loop walks rows by index, and the list reorders as newer incidents
  // arrive at the top -- so it finished on whichever quiet INFO happened to sit
  // at the last index. The final seconds of a recording are what a viewer
  // remembers; they should hold the newest finding, not a beat that said
  // nothing.
  try {
    await rows().first().click({ timeout: 10000 });
    await page.locator('button:has-text("Signals")').click({ timeout: 5000 }).catch(() => {});
    const title = (await rows().first().innerText().catch(() => '')).replace(/\n/g, ' ');
    console.log(`  ${at()}s  closing on: ${title.slice(0, 80)}`);
  } catch (err) {
    console.error(`  could not open the newest incident: ${err.message}`);
  }
  await sleep(DWELL_MS * 2);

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
