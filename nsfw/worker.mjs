import fs from 'fs';
import path from 'path';
import readline from 'readline';
import {createRequire} from 'module';
import {pathToFileURL} from 'url';
import * as tf from '@tensorflow/tfjs';
import {getThreadsCount, setThreadsCount, setWasmPaths} from '@tensorflow/tfjs-backend-wasm';
import * as nsfw from 'nsfwjs';
import sharp from 'sharp';

const err = (...a) => fs.writeSync(2, a.map(String).join(' ') + '\n');
console.log = err;
console.info = err;
console.warn = err;

function emit(obj) {
  fs.writeSync(1, JSON.stringify(obj) + '\n');
}

const require = createRequire(import.meta.url);
const wasmFile = require.resolve('@tensorflow/tfjs-backend-wasm/dist/tfjs-backend-wasm.wasm');
setWasmPaths(pathToFileURL(path.dirname(wasmFile) + path.sep).href);
tf.enableProdMode();
setThreadsCount(1); // ponytail: 4 threads lose on 224 MobileNet and steal cores from sharp
await tf.setBackend('wasm');
await tf.ready();

const model = await nsfw.load();

const BATCH = 8;
const SIZE = 224 * 224 * 3;
const FLUSH_MS = 50; // ponytail: burst becomes one predict; a hung download does not hold the rest
const CLASSES = ['Drawing', 'Hentai', 'Neutral', 'Porn', 'Sexy'];

async function predictProbs(buffers) {
  const bytes = new Uint8Array(buffers.length * SIZE);
  for (let i = 0; i < buffers.length; i++) {
    if (buffers[i].length !== SIZE) throw new Error('bad image');
    bytes.set(buffers[i], i * SIZE);
  }
  const out = tf.tidy(() => model.model.predict(tf.tensor4d(bytes, [buffers.length, 224, 224, 3]).toFloat().div(255)));
  try {
    return await out.data();
  } finally {
    out.dispose();
  }
}

async function selfCheck() {
  const px = new Uint8Array(SIZE);
  for (let i = 0; i < px.length; i += 64) px[i] = i & 255;
  const t = tf.tensor3d(px, [224, 224, 3]);
  const via = await model.classify(t);
  t.dispose();
  const rows = await predictProbs([px]);
  const idx = CLASSES.indexOf(via[0].className);
  if (idx < 0 || Math.abs(rows[idx] - via[0].probability) > 1e-3) throw new Error('batch predict != classify');
}

try {
  await selfCheck();
  await predictProbs(Array.from({length: BATCH}, () => new Uint8Array(SIZE)));
} catch (e) {
  emit({ready: false, error: String(e.message || e)});
  process.exit(1);
}

const simd = await tf.env().getAsync('WASM_HAS_SIMD_SUPPORT');
const mt = await tf.env().getAsync('WASM_HAS_MULTITHREAD_SUPPORT');
emit({ready: true, simd, mt, threads: getThreadsCount()});

const POOL = 20; // ponytail: 20 at once, next pool starts even if these are still downloading
const MAX_INFLIGHT = POOL * 2;

const NOT_IMAGE = /\.(mp4|webm|mov|mkv|avi|m4v)(?:$|\?)/i;

async function download(url) {
  if (NOT_IMAGE.test(url)) throw new Error('not an image');
  const res = await fetch(url, {headers: {'User-Agent': 'Mozilla/5.0'}, signal: AbortSignal.timeout(30000)});
  if (!res.ok) throw new Error('image ' + res.status);
  const type = (res.headers.get('content-type') || '').toLowerCase();
  const len = Number(res.headers.get('content-length') || 0);
  if ((type && !type.includes('image/') && !type.includes('octet-stream')) || len > 12e6) {
    await res.body?.cancel();
    throw new Error(len > 12e6 ? 'too big' : 'not an image');
  }
  const buf = Buffer.from(await res.arrayBuffer());
  if (buf.length > 12e6) throw new Error('too big');
  return buf;
}

function predsFrom(rows, i) {
  const preds = CLASSES.map((className, c) => ({className, probability: rows[i * 5 + c]}));
  preds.sort((a, b) => b.probability - a.probability);
  return preds;
}

async function inferDecoded(batch) {
  const ok = [];
  for (const item of batch) {
    if (item.error || item.data?.length !== SIZE) emit({id: item.id, url: item.url, error: item.error || 'bad image'});
    else ok.push(item);
  }
  if (!ok.length) return;
  const rows = await predictProbs(ok.map(item => item.data));
  for (let i = 0; i < ok.length; i++) emit({id: ok[i].id, url: ok[i].url, preds: predsFrom(rows, i)});
}

const waiting = [];
const ready = [];
const decoded = [];
let inflight = 0;
let decoding = 0;
let closed = false;
let flushDue = false;
let flushTimer = null;
let pending = false;
let wake = () => {};
const ping = () => { pending = true; const w = wake; wake = () => {}; w(); };
function wait() {
  if (pending) { pending = false; return Promise.resolve(); }
  return new Promise(r => {
    if (pending) { pending = false; r(); return; }
    wake = r;
  });
}

function armFlush() {
  flushDue = false;
  clearTimeout(flushTimer);
  flushTimer = setTimeout(() => { flushTimer = null; flushDue = true; ping(); }, FLUSH_MS);
}

function pump() {
  while (inflight < MAX_INFLIGHT && waiting.length) {
    const job = waiting.shift();
    inflight++;
    download(job.url).then(
      buf => ready.push({id: job.id, url: job.url, buf}),
      e => ready.push({id: job.id, url: job.url, error: String(e.message || e)}),
    ).finally(() => {
      inflight--;
      pump();
      ping();
    });
  }
}

function pumpDecode() {
  while (decoding < BATCH && ready.length) {
    const job = ready.shift();
    if (job.error) {
      emit({id: job.id, url: job.url, error: job.error});
      continue;
    }
    decoding++;
    sharp(job.buf).rotate().removeAlpha().resize(224, 224, {fit: 'fill'}).raw().toBuffer().then(
      data => decoded.push({id: job.id, url: job.url, data}),
      e => decoded.push({id: job.id, url: job.url, error: String(e.message || e)}),
    ).finally(() => {
      decoding--;
      pumpDecode();
      if (decoded.length < BATCH && (inflight || waiting.length || ready.length || decoding)) armFlush();
      ping();
    });
  }
}

function shouldInfer() {
  if (!decoded.length) return false;
  if (decoded.length >= BATCH) return true;
  if (decoding) return false;
  if (!inflight && !waiting.length && !ready.length) return true;
  return flushDue;
}

const rl = readline.createInterface({input: process.stdin, crlfDelay: Infinity});
rl.on('line', line => {
  const text = line.trim();
  if (!text) return;
  try {
    const msg = JSON.parse(text);
    waiting.push({id: msg.id, url: msg.url});
    pump();
  } catch (e) {
    ready.push({url: '', error: String(e.message || e)});
    ping();
  }
});
rl.on('close', () => { closed = true; ping(); });

while (!closed || waiting.length || inflight || ready.length || decoding || decoded.length) {
  pump();
  pumpDecode();
  if (!shouldInfer()) {
    await wait();
    continue;
  }
  const batch = decoded.splice(0, BATCH);
  clearTimeout(flushTimer);
  flushTimer = null;
  flushDue = false;
  try {
    await inferDecoded(batch);
  } catch (e) {
    const msg = String(e.message || e);
    for (const job of batch) if (!job.error) emit({id: job.id, url: job.url, error: msg});
  }
}
