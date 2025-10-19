// main-stream.js
import { Command } from 'commander';
import fs from 'fs';

// --- Імпорти CommonJS бібліотек ---
import chainPkg from 'stream-chain';
const { chain } = chainPkg;

import jsonPkg from 'stream-json';
const { parser } = jsonPkg;

import streamArrayPkg from 'stream-json/streamers/StreamArray.js';
const { streamArray } = streamArrayPkg;

// --- Налаштування командного рядка ---
const program = new Command();

program
  .requiredOption('-i, --input <path>', 'шлях до вхідного JSON файлу')
  .option('-o, --output <path>', 'шлях до файлу для запису результату')
  .option('-d, --display', 'вивести результат у консоль')
  .option('--date', 'показати дату перед інформацією')
  .option('--airtime <minutes>', 'фільтрувати лише рейси, де час у повітрі більший за вказаний')
  .option('--limit <n>', 'вивести не більше N рядків (для тесту)');

program.parse(process.argv);
const opts = program.opts();

// --- Перевірка наявності файлу ---
if (!opts.input) {
  console.error('Please, specify input file');
  process.exit(1);
}
if (!fs.existsSync(opts.input)) {
  console.error('Cannot find input file');
  process.exit(1);
}

// --- Ініціалізація параметрів ---
const minAirtime = opts.airtime ? Number(opts.airtime) : null;
const limit = opts.limit ? Number(opts.limit) : null;

// --- Читання JSON через стрім ---
const inputStream = fs.createReadStream(opts.input);
const pipeline = chain([
  inputStream,
  parser(),
  streamArray()
]);

let outStream = null;
if (opts.output) {
  outStream = fs.createWriteStream(opts.output, { encoding: 'utf8' });
}

let counter = 0;

// --- Обробка кожного запису ---
pipeline.on('data', ({ value }) => {
  const f = value;
  const airtime = f.AIR_TIME ?? f.air_time ?? null;
  const distance = f.DISTANCE ?? f.distance ?? 'N/A';
  const date = f.FL_DATE ?? f.fl_date ?? '';

  if (minAirtime !== null) {
    if (!airtime || isNaN(airtime) || Number(airtime) <= minAirtime) return;
  }

  const airtimeStr = airtime == null ? 'N/A' : String(airtime);
  const line = opts.date
    ? `${date} ${airtimeStr} ${distance}`
    : `${airtimeStr} ${distance}`;

  if (opts.display) console.log(line);
  if (outStream) outStream.write(line + '\n');

  counter++;
  if (limit && counter >= limit) {
    pipeline.destroy();
  }
});

pipeline.on('end', () => {
  if (outStream) outStream.end();
  console.log(`✅ Обробку завершено. Виведено ${counter} записів.`);
});

pipeline.on('error', (err) => {
  console.error('Stream error:', err.message);
  process.exit(1);
});
