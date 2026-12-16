import http from 'node:http';
import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { execFile, spawn as nativeSpawn } from 'node:child_process';
import { inspect, promisify } from 'node:util';
import { readFile, writeFile, rename, mkdtemp, open, readdir, rm, stat, statfs } from 'node:fs/promises';
import { createReadStream, existsSync } from 'node:fs';
import { join, resolve, isAbsolute } from 'node:path';
import { tmpdir, networkInterfaces } from 'node:os';
import { fileURLToPath } from 'node:url';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createInterface } from 'node:readline';

const root = fileURLToPath(new URL('.', import.meta.url));
const pendingChildren = new Set();
let shuttingDown = false;
const runFile = promisify(execFile);
const rememberChild = child => {
  pendingChildren.add(child);
  child.once('close', () => pendingChildren.delete(child));
  return child;
};
const mediaEnv = { ...process.env };
for (const name of ['LD_LIBRARY_PATH', 'SSL_CERT_FILE', 'CURL_CA_BUNDLE', 'NODE_EXTRA_CA_CERTS', 'TMPDIR']) {
  if (process.env[name]) mediaEnv[name] = process.env[name];
}
const spawn = (file, args, options) => {
  if (shuttingDown) throw new Error('Servidor encerrando');
  return rememberChild(nativeSpawn(file, args, { ...options, env: mediaEnv }));
};
function exec(file, args, options) {
  if (shuttingDown) return Promise.reject(new Error('Servidor encerrando'));
  const result = runFile(file, args, { ...options, env: mediaEnv });
  rememberChild(result.child);
  return result;
}
process.once('SIGTERM', () => {
  shuttingDown = true;
  const children = [...pendingChildren];
  const fallback = setTimeout(() => {
    for (const child of pendingChildren) child.kill('SIGKILL');
    process.exit(0);
  }, 2500);
  Promise.all(children.map(child => new Promise(done => {
    child.once('close', done);
    child.kill();
  }))).then(() => {
    clearTimeout(fallback);
    process.exit(0);
  });
});
const port = Number(process.env.PORT || 7000);
function binary(name) {
  const executable = join(root, 'bin', name + '.exe');
  return existsSync(executable) ? executable : name;
}
const configuredFfmpeg = process.env.FFMPEG_PATH || process.env.FFMPEG;
const ffmpeg = configuredFfmpeg && /[\\/]/.test(configuredFfmpeg)
  ? resolve(configuredFfmpeg) : configuredFfmpeg || binary('ffmpeg');
const ffprobe = process.env.FFPROBE_PATH || process.env.FFPROBE || binary('ffprobe');
const lan = process.env.STREAMMUX_IP || Object.values(networkInterfaces()).flat().find(
  item => item.family === 'IPv4' && !item.internal
)?.address || '127.0.0.1';
const lanOrigin = 'http://' + lan + ':' + port;
const localOrigin = 'http://localhost:' + port;
const publicOrigin = process.env.STREAMMUX_ORIGIN ? new URL(process.env.STREAMMUX_ORIGIN).origin : lanOrigin;
const dataDir = process.env.DATA_DIR || root;
const stateFile = join(dataDir, 'config.local.json');
const key = () => randomBytes(24).toString('hex');
let config = { addons: [], language: 'pt-BR', token: key() };
try {
  config = JSON.parse(await readFile(stateFile, 'utf8'));
} catch (error) {
  if (error.code !== 'ENOENT') throw error;
  await writeFile(stateFile, JSON.stringify(config, null, 2), { mode: 0o600, flag: 'wx' });
}
if (config.ptBrOnlyMode === undefined) {
  config.ptBrOnlyMode = true;
  const temporary = stateFile + '.' + process.pid + '.tmp';
  try {
    await writeFile(temporary, JSON.stringify(config, null, 2), { mode: 0o600 });
    await rename(temporary, stateFile);
  } catch (error) {
    await rm(temporary, { force: true }).catch(() => {});
    console.warn('[config] modo PT-BR nao gravado: %s', error.code || error.name);
  }
}
const toolsReady = Promise.all([['ffprobe', ffprobe], ['ffmpeg', ffmpeg]].map(async ([name, binary]) => {
  try {
    const { stdout } = await exec(binary, ['-version'], { timeout: 5000, windowsHide: true });
    mediaLog(name, stdout.split(/\r?\n/, 1)[0]);
    return true;
  } catch (error) {
    mediaLog(name, error.stderr || failureReason(error));
    return false;
  }
})).then(results => results.every(Boolean));
const manifest = {
  id: 'local.meustreammux', version: '1.5.0', name: 'MeuStreamMux',
  description: 'Uma opção de reprodução com áudio em português.',
  resources: ['stream'], types: ['movie', 'series'], catalogs: [], idPrefixes: ['tt'],
  behaviorHints: { configurable: true, configurationRequired: false }
};
const streamTimeoutMs = 25000;
const streamCardLimit = 30;
const greenCardReserve = 8;
const audioProviderTarget = 4;
const strongPortugueseHint = /🇧🇷|\b(?:pt[ ._-]?br|portug[uê]s|portuguese|dub(?:lad[oa]s?)?|dual(?:[ ._-]?audio)?|brazil|brazuca|comando|bludv|mico[ ._-]?le[aã]o(?:dublado)?)\b/iu;
const brazilianAddon = /\b(?:king[\s._-]*cine|fast[\s._-]*cine|kydra(?:[\s._-]*web)?|cinebiel|sess[aã]o[\s._-]*fechada)\b/i;
const brazilianPlayerLabel = /\b(?:ligeirinho|bike|zap[\s._-]*zap|carnaval|pomfy|kairou|prime[\s._-]*flix|watch[\s._-]*play|embed[\s._-]*movies|rede[\s._-]*canais[\s._-]*builders)\b/i;
const explicitBrazilianDub = /\b(?:pt[\s._-]*br|dublad[oa]s?)\b/i;
const ptBrGroupLabel = /\bpt[\s._-]*br[ \t]+group\b/i;
const formatList = 'matroska,webm,mov,mp4,m4a,3gp,3g2,mj2,mpegts,mpeg,avi,flv,hls';
const playback = new Map();
const searches = new Map();
const quarantined = new Map();
const quarantineDuration = 12 * 60 * 60 * 1000;
let activeJobs = 0;
let activeProbes = 0;
const probeBatchSize = 4;
const probeWaiters = new Set();
const pendingCleanup = new Set();
const hlsReaders = new Map();
let hlsUsageSample;
const maxStreams = () => [2, 4, 6].includes(config.maxConcurrentStreams) ? config.maxConcurrentStreams : 4;
const sessionIdle = 30000;
const sweepInterval = 15000;
let saving = false;
let lastBackgroundPairAt = 0;

const probeCachePath = join(dataDir, 'probe-cache.json');
const probeCacheTTL = 24 * 60 * 60 * 1000;
const probeCacheLimit = 1000;
const probeCache = new Map();
let probeCacheGeneration = 0;
let probeCacheTimer;
let probeCacheWrite = Promise.resolve();

function pruneProbeCache() {
  let changed = false;
  for (const [key, item] of probeCache) {
    if (item.expires > Date.now()) continue;
    probeCache.delete(key);
    changed = true;
  }
  return changed;
}

function flushProbeCache() {
  clearTimeout(probeCacheTimer);
  probeCacheTimer = undefined;
  const write = probeCacheWrite.then(async () => {
    const temporary = probeCachePath + '.' + process.pid + '.tmp';
    await writeFile(temporary, JSON.stringify([...probeCache]), { mode: 0o600 });
    await rename(temporary, probeCachePath);
  });
  probeCacheWrite = write.catch(error => console.warn('[sonda] cache: %s', error.code || error.name));
  return write;
}

function scheduleProbeCacheWrite() {
  probeCacheTimer ??= setTimeout(() => flushProbeCache().catch(() => {}), 500).unref();
}

try {
  if ((await stat(probeCachePath)).size > 12 * 1024 * 1024) throw new Error('cache muito grande');
  const entries = JSON.parse(await readFile(probeCachePath, 'utf8'));
  if (!Array.isArray(entries)) throw new Error('cache inválido');
  for (const [key, item] of entries.slice(-probeCacheLimit)) {
    if (/^[a-f0-9]{64}$/.test(key) && Number.isFinite(item?.expires) &&
        Number.isFinite(item?.duration) && item.duration > 0 && Array.isArray(item.tracks)) probeCache.set(key, item);
  }
  if (pruneProbeCache() || entries.length !== probeCache.size) scheduleProbeCacheWrite();
} catch (error) {
  if (error.code !== 'ENOENT') console.warn('[sonda] cache ignorado: %s', error.code || error.message);
}

function probeCacheKey(stream) {
  return createHash('sha256').update(JSON.stringify([stream.url, Object.entries(stream.headers).sort()])).digest('hex');
}

function retainProbeTracks(tracks) {
  return tracks.filter(track => ['audio', 'video', 'subtitle'].includes(track.codec_type)).map(track => {
    const { index, codec_type, codec_name, profile, width, height, duration, color_transfer, avg_frame_rate,
      r_frame_rate, channels, channel_layout, sample_rate, tags, disposition, side_data_list } = track;
    return { index, codec_type, codec_name, profile, width, height, duration, color_transfer, avg_frame_rate,
      r_frame_rate, channels, channel_layout, sample_rate,
      tags: { language: tags?.language, title: tags?.title?.slice(0, 256), DURATION: tags?.DURATION, duration: tags?.duration },
      disposition: { attached_pic: disposition?.attached_pic, comment: disposition?.comment, default: disposition?.default },
      side_data_list: side_data_list?.map(item => ({ side_data_type: item.side_data_type })) };
  });
}


function sourceURL(value) {
  const url = new URL(value);
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password) {
    throw new Error('Use uma URL HTTP ou HTTPS sem usuário e senha.');
  }
  url.hash = '';
  return url;
}

async function collect(body, limit) {
  return JSON.parse(await collectText(body, limit));
}

async function collectText(body, limit) {
  let bytes = 0;
  const chunks = [];
  for await (const chunk of body) {
    bytes += chunk.length;
    if (bytes > limit) throw new Error('Resposta ou formulário acima do limite.');
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString('utf8');
}

function logAddonError(host, stage, error) {
  const redact = value => value.replace(/https?:\/\/[^\s"'<>]+/gi, '[URL privada]');
  console.warn('[addon] %s etapa=%s\n%s\nCausa: %s', host, stage,
    redact(String(error.stack || error)),
    redact(inspect(error.cause, { depth: null, maxArrayLength: null, colors: false })));
}

const addonHeaders = {
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
  Accept: 'application/json, text/plain, */*',
  'Accept-Language': 'pt-BR,pt;q=0.9,en;q=0.8'
};

function fetchAddon(url, signal) {
  return fetch(url, { method: 'GET', headers: addonHeaders, signal });
}

async function upstream(url, signal) {
  let response;
  try {
    response = await fetchAddon(url, signal);
  } catch (error) {
    logAddonError(url.hostname, 'HTTP', error);
    if (signal.aborted || !(error instanceof TypeError) || !error.cause) throw error;
    await pause(300);
    signal.throwIfAborted();
    try {
      response = await fetchAddon(url, signal);
    } catch (retryError) {
      logAddonError(url.hostname, 'HTTP retry', retryError);
      throw retryError;
    }
  }
  try {
    if (!response.ok || !response.body) throw new Error('HTTP ' + response.status);
    return await collect(Readable.fromWeb(response.body), 2 * 1024 * 1024);
  } catch (error) {
    logAddonError(url.hostname, 'resposta', error);
    throw error;
  }
}

function inputOptions(probeSize = 4000000, analyzeDuration = 2500000, readTimeout = 6500000) {
  return ['-protocol_whitelist', 'http,https,tcp,tls,crypto,httpproxy', '-format_whitelist', formatList,
    '-rw_timeout', String(readTimeout), '-analyzeduration', String(analyzeDuration), '-probesize', String(probeSize)];
}

function mediaHeaders(supplied = {}) {
  const headers = { 'user-agent': addonHeaders['User-Agent'] };
  for (const [rawName, value] of Object.entries(supplied || {})) {
    const name = rawName.toLowerCase();
    if (!/^[a-z0-9!#$%&'*+.^_|~-]+$/.test(name) ||
        /^(?:host|connection|content-length|transfer-encoding|upgrade|keep-alive|te|trailer|range|accept-encoding|proxy-.+)$/.test(name) ||
        typeof value !== 'string' || !value.trim() || value.length > 8192 || /[^\t\x20-\x7e\x80-\xff]/.test(value)) continue;
    headers[name] = value.trim();
  }
  return headers;
}

function inputHeaders(stream) {
  return mediaHeaders(stream.behaviorHints?.proxyHeaders?.request);
}

const exclusiveAudioModes = ['pt-BR', 'es-419', 'en'];

function selectedAudioMode(settings) {
  if ([...exclusiveAudioModes, 'all'].includes(settings.audioMode)) return settings.audioMode;
  return settings.ptBrOnlyMode === false ? 'all' : 'pt-BR';
}

function audioLanguage(track) {
  const tag = String(track.tags?.language || '').trim().toLowerCase().replaceAll('_', '-');
  const title = String(track.tags?.title || '').toLowerCase().normalize('NFD').replace(/\p{Diacritic}/gu, '');
  if (/^(?:pt-pt)$/.test(tag) || /\b(?:portugal|pt[ -]pt)\b/.test(title)) return 'pt-PT';
  if (/^es-es$/.test(tag) || /\b(?:es[ -]es|espana)\b/.test(title)) return 'es-ES';
  if (/^(?:por|pt|pt-br|portugues|portuguese|dublado|nacional)$/.test(tag)) return 'pt-BR';
  if (/^(?:spa|es(?:-\w+)?|lat|latino|espanol|spanish|castellano)$/.test(tag)) return 'es-419';
  if (/^(?:eng|en(?:-\w+)?|english|original)$/.test(tag)) return 'en';
  if (/^[a-z]{2,3}(?:-[a-z0-9]{2,8})*$/.test(tag) && !/^(?:und|mis|mul|zxx)$/.test(tag)) {
    return ({ fra: 'fr', fre: 'fr', deu: 'de', ger: 'de', jpn: 'ja', ita: 'it' })[tag] || tag;
  }
  if (/\b(?:es[ ._-]?lat|es[ ._-]?419|espanol|spanish|castellano|latino|latam)\b/.test(title)) return 'es-419';
  if (/\b(?:pt[ ._-]?br|portugues|portuguese|brasil|brazil|dublad[oa]|nacional)\b/.test(title)) return 'pt-BR';
  if (/\b(?:ingles|english|original)\b/.test(title)) return 'en';
  return 'und';
}

function audioLanguageName(code) {
  return ({ 'pt-BR': 'Português (PT-BR)', 'pt-PT': 'Português (PT-PT)', 'es-419': 'Español Latino',
    'es-ES': 'Español (España)', en: 'Inglês', und: 'Idioma não identificado' })[code] || code.toUpperCase();
}

function muxTrackLanguage(track) {
  const code = audioLanguage(track);
  return ({ 'pt-BR': 'por', 'pt-PT': 'por', 'es-419': 'spa', 'es-ES': 'spa', en: 'eng' })[code] ||
    (/^[a-z]{3}$/i.test(track.tags?.language || '') ? track.tags.language.toLowerCase() : 'und');
}

function audioPriority(track, mode) {
  const title = String(track.tags?.title || '').toLowerCase().normalize('NFD').replace(/\p{Diacritic}/gu, '');
  if (/commentary|comentario|audiodescri/.test(title) || track.disposition?.comment) return 0;
  const code = audioLanguage(track);
  if (mode === 'all') return code === 'pt-BR' ? 5 : code === 'und' ? 1 : 4;
  if (code === mode) return 5;
  // Fontes de áudio dedicadas (bestcine, froststream, etc.) frequentemente não
  // marcam o idioma da faixa. Trata áudio não identificado como candidato de
  // menor prioridade em vez de descartá-lo, evitando tela vazia sem abrir
  // espaço para faixas explicitamente em outro idioma.
  if (code === 'und') return 4;
  return 0;
}

function tlsInputOptions(url) {
  const ca = mediaEnv.SSL_CERT_FILE;
  return ca && /^https:\/\//i.test(url) ? ['-ca_file', ca, '-tls_verify', '1'] : [];
}

function mediaLog(stage, value) {
  for (const line of String(value || '').split(/\r?\n/).slice(-8)) {
    const safe = line.replace(/https?:\/\/[^\s"'<>]+/gi, '[URL privada]')
      .replace(/\b(?:authorization|proxy-authorization|cookie|set-cookie)\s*:[^\r\n]*/gi, '[cabeçalho privado]')
      .replace(/\/(?:a|hls)\/[\w.-]+/gi, '/[token]')
      .replace(/\b(?:token|api[_-]?key|password|secret|signature|username)=[^&\s]+/gi, '[credencial]')
      .replace(/\/data\/(?:user\/\d+|data)\/[^\s"'<>]+/g, '[arquivo local]').trim();
    if (safe) console.warn('[%s] %s', stage, safe.slice(0, 400));
  }
}

function ffHeaders(headers) {
  const lines = Object.entries(mediaHeaders(headers)).map(([name, value]) => name + ': ' + value + '\r\n');
  return lines.length ? ['-headers', lines.join('')] : [];
}

async function resolveMedia(source, signal) {
  let url = sourceURL(source.url);
  const timeout = AbortSignal.timeout(url.pathname.includes('/resolve/') ? 30000 : 15000);
  const requestSignal = signal ? AbortSignal.any([signal, timeout]) : timeout;
  let headers = mediaHeaders(source.headers);
  for (let hop = 0; hop <= 5; hop++) {
    const request = { method: 'GET', headers, redirect: 'manual', signal: requestSignal };
    const ranged = !/\.(?:m3u8|mpd)$/i.test(url.pathname);
    let response = await fetch(url, ranged ? { ...request, headers: { ...headers, range: 'bytes=0-1' } } : request);
    if (ranged && [400, 403, 416, 502].includes(response.status)) {
      await response.body?.cancel();
      response = await fetch(url, request);
    }
    const location = response.headers.get('location');
    await response.body?.cancel();
    if (location && [301, 302, 303, 307, 308].includes(response.status)) {
      const next = sourceURL(new URL(location, url));
      if (source.audioReserve && debridOrDownload(next)) throw new Error('Reserva de áudio redirecionou para Debrid ou download');
      if (next.origin !== url.origin) {
        headers = Object.fromEntries(Object.entries(headers).filter(([name]) =>
          /^(referer|user-agent|origin|accept|accept-language|sec-fetch-.+)$/i.test(name)));
      }
      url = next;
      continue;
    }
    if (!response.ok) throw new Error('HTTP ' + response.status);
    return { ...source, url: url.href, headers, httpSize: responseSize(response) };
  }
  throw new Error('Limite de redirecionamentos');
}

function acquireProbeSlot(signal) {
  if (activeProbes < probeBatchSize) { activeProbes++; return Promise.resolve(); }
  return new Promise((resolve, reject) => {
    const wake = () => { signal?.removeEventListener('abort', stop); resolve(); };
    const stop = () => { probeWaiters.delete(wake); reject(signal.reason); };
    probeWaiters.add(wake);
    signal?.addEventListener('abort', stop, { once: true });
  });
}

function releaseProbeSlot() {
  activeProbes--;
  const next = probeWaiters.values().next().value;
  if (!next) return;
  probeWaiters.delete(next);
  activeProbes++;
  next();
}

async function probe(stream, signal, probeLimit) {
  signal?.throwIfAborted();
  await acquireProbeSlot(signal);
  try {
    signal?.throwIfAborted();
    return await inspectMedia(stream, signal, probeLimit);
  } finally {
    releaseProbeSlot();
  }
}

function mediaHttpStatus(error) {
  return Number(/^HTTP (\d{3})$/.exec(error.message || '')?.[1] ||
    /(?:HTTP error|Server returned|HTTP\/\d(?:\.\d)?)\s+(\d{3})\b/i.exec(error.stderr || '')?.[1]) || 0;
}

function expireAudioLink(job, audio, error) {
  const status = mediaHttpStatus(error);
  if (![403, 410, 502].includes(status)) return false;
  const key = probeCacheKey(audio.source);
  job.failedAudio ??= new Set();
  job.failedAudio.add(key);
  if (probeCache.delete(key)) scheduleProbeCacheWrite();
  searches.delete(job.type + '/' + job.id);
  console.warn('[play] audio HTTP %d; cache invalidado, tentando alternativa', status);
  return true;
}

function failureReason(error) {
  const status = mediaHttpStatus(error);
  if (status) return 'HTTP ' + status;
  if (error.killed || error.name === 'TimeoutError') return 'tempo limite';
  if (error.name === 'AbortError') return 'cancelado';
  const code = String(error.cause?.code || error.cause?.errors?.[0]?.code || error.code || '');
  if (/^[A-Z][A-Z0-9_]*$/.test(code)) return code;
  if (/invalid data found/i.test(error.stderr || '')) return 'mídia inválida';
  const blocked = /\b(protocol|format)\s+['"]?([a-z0-9_,+-]{1,70})['"]?\s+not on whitelist/i.exec(error.stderr || '');
  if (blocked) return (blocked[1].toLowerCase() === 'protocol' ? 'protocolo bloqueado: ' : 'formato bloqueado: ') + blocked[2];
  if (/not on whitelist/i.test(error.stderr || '')) return 'protocolo ou formato bloqueado';
  if (error instanceof SyntaxError) return 'resposta inválida';
  if (error.message === 'Limite de redirecionamentos') return error.message;
  return typeof error.code === 'number' ? 'saída ' + error.code : 'falha sem código';
}

function torBoxLibrary(label) {
  return /\[(?:TB|TorBox)\]\s*Library\b/i.test(label);
}

function immediateCacheLabel(label) {
  return torBoxLibrary(label) || /⚡|\[(?:TB|TorBox)\s*\+?\]/iu.test(label);
}

function pendingDownload(stream, label) {
  const status = [stream.cached, stream.isCached, stream.behaviorHints?.cached, stream.behaviorHints?.isCached];
  return status.includes(false) ||
    /⏳|⌛|\b(?:uncached|not[ ._-]+cached|sem[ ._-]+cache|cache[ ._-]+miss|download(?:ing)?|queued|pending)\b|\[(?:TB|TorBox)-\]/iu.test(label);
}

function announcedCached(stream, label) {
  return !pendingDownload(stream, label) && (
    [stream.cached, stream.isCached, stream.behaviorHints?.cached, stream.behaviorHints?.isCached].includes(true) ||
    immediateCacheLabel(label) ||
    /🚀|\b(?:instant(?:âneo|aneo)?|cached|cache[ ._-]+hit|em[ ._-]+cache|pronto[ ._-]+para[ ._-]+baixar)\b/iu.test(label));
}

function additionalCachedVideo(stream, label, url) {
  return !pendingDownload(stream, label) && !/\[(?:RD|AD|PM|DL)\s*-\s*\]/i.test(label) &&
    !/\.torrent$/i.test(url.pathname) && /\[(?:RD|AD|PM|DL)\s*\+\s*\]/i.test(label);
}

function debridOrDownload(url) {
  return /(?:^|\.)(?:torbox\.app|real-debrid\.com|all-debrid\.com|alldebrid\.com|premiumize\.me)$/i.test(url.hostname) ||
    /(?:^|\/)(?:torbox|real-?debrid|all-?debrid|premiumize|debrid-?link|torrents?|magnet|download|debrid)(?:\/|$)|\.torrent$/i.test(url.pathname) ||
    /(?:^|[?&])(?:magnet|infohash|torrent|debrid|provider)=/i.test(url.search);
}

function informationalStream(stream, url) {
  if (/(?:^|\.)(?:discord\.gg|discord(?:app)?\.com)$/i.test(url.hostname)) return true;
  const notice = /^\s*[^\p{L}\p{N}]*\s*(?:apoie\s+o\s+projeto|servidor\s+(?:do\s+)?discord|discord\s+do\s+servidor)\b/iu;
  return [stream.name, stream.title].some(value => typeof value === 'string' && notice.test(value));
}

function descriptionBrazilianAudio(description) {
  if (typeof description !== 'string') return false;
  return description.split(/\r?\n/).some(line =>
    /^[^\p{L}\p{N}]*(?:(?:audio|áudio|idiomas?)\s*[:\-]\s*)?pt[\s._-]*br\b/iu.test(line) &&
    !ptBrGroupLabel.test(line) && !/\b(?:legendas?|legendado|subs?|subtitles?)\b/i.test(line));
}

function audioReserve(stream, release, url) {
  return !pendingDownload(stream, release) && !stream.infoHash && !debridOrDownload(url);
}

async function inspectMedia(stream, signal, probeLimit) {
  signal?.throwIfAborted();
  const key = probeCacheKey(stream);
  const cached = probeCache.get(key);
  if (cached?.expires > Date.now()) {
    const { duration, probedSize, httpSize, isPlaylist, tracks } = cached;
    return { ...stream, duration, size: probedSize || stream.size,
      displaySize: (isPlaylist ? 0 : probedSize || httpSize) || stream.size, tracks };
  }
  const generation = probeCacheGeneration;
  let media;
  try {
    media = await resolveMedia(stream, signal);
  } catch (error) {
    throw new Error('redirecionamento: ' + failureReason(error));
  }
  try {
    const probeTimeout = probeLimit || (Math.max(stream.size || 0, media.httpSize || 0) >= 8e9 ? 20000 : 15000);
    const probeSignal = signal ? AbortSignal.any([signal, AbortSignal.timeout(probeTimeout)]) : AbortSignal.timeout(probeTimeout);
    const { stdout } = await exec(ffprobe, ['-v', 'error', ...inputOptions(2000000, 2000000), ...tlsInputOptions(media.url), ...ffHeaders(media.headers),
    '-show_format', '-show_streams', '-of', 'json', media.url],
  { signal: probeSignal, timeout: probeTimeout, maxBuffer: 1024 * 1024, windowsHide: true });
    const data = JSON.parse(stdout);
    const probedSize = positiveSize(data.format?.size);
    const isPlaylist = data.format?.format_name === 'hls';
    const displaySize = (isPlaylist ? 0 : probedSize || media.httpSize) || stream.size;
    const duration = Number(data.format?.duration);
    const tracks = retainProbeTracks(data.streams || []);
    if (generation === probeCacheGeneration && duration > 0 && Number.isFinite(duration) && tracks.length) {
      probeCache.delete(key);
      probeCache.set(key, { expires: Date.now() + probeCacheTTL, duration,
        probedSize, httpSize: media.httpSize, isPlaylist, tracks });
      if (probeCache.size > probeCacheLimit) probeCache.delete(probeCache.keys().next().value);
      scheduleProbeCacheWrite();
    }
    return { ...stream, duration, size: probedSize || stream.size, displaySize, tracks };
  } catch (error) {
    throw new Error('FFprobe: ' + failureReason(error));
  }
}

function positiveSize(value) {
  const bytes = Number(value);
  return Number.isSafeInteger(bytes) && bytes > 0 ? bytes : 0;
}

function responseSize(response) {
  if (response.status === 206) {
    const range = /^bytes \d+-\d+\/(\d+)$/i.exec(response.headers.get('content-range') || '');
    return positiveSize(range?.[1]);
  }
  const encoding = response.headers.get('content-encoding');
  return response.status === 200 && (!encoding || encoding.toLowerCase() === 'identity')
    ? positiveSize(response.headers.get('content-length')) : 0;
}

function displaySizeFromAddon(label) {
  // Remove formatting that can split the number or unit in addon labels.
  const plain = label.replace(/<[^>]*>/g, '').replace(/&(?:nbsp|#160|#8239);/gi, ' ')
    .normalize('NFKC').replace(/[\u200b-\u200f\u2060\ufeff]/g, '');
  return advertisedSize({}, plain);
}

function sizeLabel(bytes) {
  if (!positiveSize(bytes)) return '';
  if (bytes < 100000000) return '<0.1 GB';
  return Number((bytes / 1e9).toFixed(1)) + ' GB';
}

function advertisedSize(stream, label) {
  const explicit = positiveSize(stream.behaviorHints?.videoSize);
  if (explicit) return explicit;
  const match = /\b(\d+(?:[.,]\d+)?)\s*(GiB|MiB|GB|MB)\b/i.exec(label);
  if (!match) return 0;
  const multipliers = { gib: 1073741824, mib: 1048576, gb: 1000000000, mb: 1000000 };
  return positiveSize(Math.round(Number(match[1].replace(',', '.')) * multipliers[match[2].toLowerCase()]));
}

function mixResolutions(batch) {
  const ultra = batch.filter(source => source.resolutionHint === 2160);
  const full = batch.filter(source => source.resolutionHint === 1080);
  const mixed = [];
  for (let i = 0; i < Math.max(ultra.length, full.length); i++) {
    if (ultra[i]) mixed.push(ultra[i]);
    if (full[i]) mixed.push(full[i]);
  }
  return mixed.concat(batch.filter(source => source.resolutionHint < 1080));
}

function preferredSize(bytes) {
  if (bytes >= 4e9 && bytes <= 35e9) return 2;
  if (bytes > 60e9) return 0;
  return 1;
}

function videoWeight(bytes) {
  if (bytes >= 8e9) return 2;
  if (bytes > 0 && bytes < 4e9) return 0;
  return 1;
}

function heavyVideo(source) {
  return source.resolutionHint >= 1080 && videoWeight(source.size) === 2;
}

function isLarge(source) {
  return source.size >= 6e9;
}

function heavyFullHD(source) {
  return source.resolutionHint === 1080 && isLarge(source);
}

function lightFullHD(pair) {
  return videoTier(pair.video) === 1080 && videoWeight(pair.video.source.size) === 0;
}

const dubbedAudioHint = /\b(?:es[ ._-]?(?:419|lat)|latino|latam|spanish|espa[nñ]ol|castellano|english|ingles|original|eng)\b/iu;
const portugueseHint = /🇧🇷|\b(?:pt[ ._-]?br|dub(?:lad[oa]s?)?|dual|portugu[eê]s|portuguese|multi(?:[ ._-]?audio)?|brazil|brazuca|comando|bludv|mico[ ._-]?le[aã]o(?:dublado)?)\b/iu;

function selectProbeCandidates(batch, quota) {
  const ranked = [...batch].sort((a, b) =>
    preferredSize(b.size) - preferredSize(a.size) ||
    Number(portugueseHint.test(b.label) || dubbedAudioHint.test(b.label)) - Number(portugueseHint.test(a.label) || dubbedAudioHint.test(a.label)) ||
    b.size - a.size);
  const bySizeAndResolution = candidates => [2, 1, 0].flatMap(size =>
    mixResolutions(candidates.filter(source => preferredSize(source.size) === size)));
  const videos = [2, 1, 0].flatMap(weight =>
    bySizeAndResolution(ranked.filter(source => source.resolutionHint >= 1080 && videoWeight(source.size) === weight)))
    .slice(0, quota);
  const selected = new Set(videos);
  const audio = bySizeAndResolution(ranked.filter(source => !source.videoOnly && (portugueseHint.test(source.label) || dubbedAudioHint.test(source.label)) && !selected.has(source)))
    .slice(0, quota);
  if (!videos.length && !audio.length) return ranked.slice(0, quota);
  const queue = [];
  for (let index = 0; index < Math.max(videos.length, audio.length); index++) {
    if (videos[index]) queue.push(videos[index]);
    // Start both video tiers before filling the rest with audio candidates.
    if (index > 0 && audio[index - 1]) queue.push(audio[index - 1]);
  }
  if (audio.length >= videos.length && audio.length) queue.push(audio.at(-1));
  const excluded = new Set(queue);
  const lowerResolution = ranked.filter(source => source.resolutionHint < 1080 && !excluded.has(source));
  return queue.concat(lowerResolution).slice(0, quota * 2);
}

function resolutionHint(label) {
  if (/\b(?:2160p?|4k|uhd|3840\s*[x×]\s*2160)\b/i.test(label)) return 2160;
  if (/\b(?:1080[pi]?|full[ ._-]?hd|fhd)\b/i.test(label)) return 1080;
  if (/\b720[pi]?\b/i.test(label)) return 720;
  return 0;
}

function resolution(track) {
  if (track.width >= 3800 || track.height >= 2140) return 2160;
  if (track.width >= 1900 || track.height >= 1000) return 1080;
  if (track.width >= 1260 || track.height >= 700) return 720;
  return 0;
}

function videoQuality({ source, track }) {
  const hdr = ['smpte2084', 'arib-std-b67'].includes(track.color_transfer) ||
    track.side_data_list?.some(item => /DOVI|Dolby Vision/i.test(item.side_data_type));
  const dv = track.side_data_list?.some(item => /DOVI|Dolby Vision/i.test(item.side_data_type)) ||
    /\b(?:dv|dovi|dolby[ ._-]?vision)\b/i.test(source.label);
  return resolution(track) + (hdr || /\bhdr(?:10\+?)?\b/i.test(source.label) ? 20 : 0) +
    (dv ? 25 : 0) + (/\bremux\b/i.test(source.label) ? 15 : 0) +
    (/\b(?:blu[ ._-]?ray|bdremux)\b/i.test(source.label) ? 8 : 0);
}

function compareVideo(a, b) {
  return videoQuality(b) - videoQuality(a) ||
    (b.source.size || 0) - (a.source.size || 0) ||
    b.track.width * b.track.height - a.track.width * a.track.height;
}

function frameRate(track) {
  for (const value of [track?.avg_frame_rate, track?.r_frame_rate]) {
    const match = /^(\d+(?:\.\d+)?)(?:\/(\d+))?$/.exec(String(value ?? ''));
    if (!match) continue;
    const fps = Number(match[1]) / Number(match[2] ?? 1);
    if (Number.isFinite(fps) && fps > 0) return fps;
  }
  return null;
}

function sourceFrameRate(source) {
  const tracks = source.tracks.filter(track => track.codec_type === 'video' && !track.disposition?.attached_pic);
  return frameRate(tracks.find(track => track.disposition?.default)) ||
    tracks.map(frameRate).find(Boolean) || null;
}

function compatibleFrameRates(video, audio) {
  if (video.source === audio.source) return true;
  const videoFps = frameRate(video.track);
  // Releases diferentes do mesmo título podem ter fps ligeiramente distintos
  // (ex.: 23.976 vs 24). Relaxa de 0.05 para 0.5 fps para não zerar pares.
  return videoFps === null || audio.sourceFps === null || Math.abs(videoFps - audio.sourceFps) <= 0.5;
}

function advertised4KAvc(label, tier) {
  return tier === 2160 && /\b(?:avc1?|[hx][\s._-]*264)\b/i.test(label);
}

const dolbyVisionLabel = /\b(?:dv|dovi|dolby[\s._-]*vision)\b/i;
const hdrLabel = /\bhdr(?:[\s._-]?10(?:\+|plus)?)?\b/i;

function advertised4KDolbyVisionOnly(label, tier) {
  return tier === 2160 && dolbyVisionLabel.test(label) && !hdrLabel.test(label);
}

function colorPreference(label, track) {
  if (dolbyVisionLabel.test(label) ||
      track?.side_data_list?.some(item => /DOVI|Dolby Vision/i.test(item.side_data_type))) return 0;
  if (/\b(?:hdr[\s._-]?10|sdr)\b/i.test(label) ||
      ['bt709', 'smpte170m', 'bt2020-10', 'bt2020-12', 'smpte2084'].includes(track?.color_transfer)) return 2;
  return 1;
}

function supportedVideoCodec(track) {
  const codec = String(track.codec_name || '').toLowerCase();
  return resolution(track) === 2160
    ? ['hevc', 'h265', 'av1'].includes(codec)
    : !/^vc-?1$/.test(codec) && ['h264', 'hevc', 'mpeg2video'].includes(codec);
}

function normalizedVideoFilename(stream, ignoreRegion = false) {
  const extension = '(?:mkv|mp4|m4v|mov|avi|webm|ts)';
  const complete = new RegExp('^[^<>\\r\\n]+\\.' + extension + '$', 'i');
  const embedded = new RegExp('(?:^|\\s)([^\\r\\n/\\\\]+?\\.' + extension + ')(?=$|[\\s|])', 'i');
  const path = new URL(stream.url).pathname.split('/').at(-1);
  const candidates = [stream.filename, path, ...[stream.title, stream.description].filter(x => typeof x === 'string')
    .flatMap(value => value.replace(/<[^>]*>/g, '').split(/[\r\n|]/)).map(line => embedded.exec(line)?.[1])];
  for (const candidate of candidates) {
    if (!candidate) continue;
    let name = candidate;
    try { name = decodeURIComponent(name); } catch { /* Use the original name. */ }
    name = name.split(/[\\/]/).at(-1).trim().replace(/^\s*(?:(?:torrentio|aiostreams|meteor|comet)\s*[:|–-]\s*)+/i, '');
    if (!complete.test(name)) continue;
    const title = name.replace(/\.[a-z0-9]+$/i, '');
    const normalized = (ignoreRegion ? withoutTitleRegion(title) : title).normalize('NFKC').toLowerCase().replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
    if (normalized.length >= 8 && !/^(?:video|stream|index|playlist|manifest|segment|file)(?: \d+)?$/.test(normalized)) return normalized;
  }
  return '';
}

function withoutTitleRegion(value) {
  return String(value || '').replace(/(?:\(\s*(?:US|USA|UK|GB|BR|PT|CA|AU|NZ|IE|ES|MX|LATAM)\s*\)|\[\s*(?:US|USA|UK|GB|BR|PT|CA|AU|NZ|IE|ES|MX|LATAM)\s*\])/gi, ' ');
}

function titleCore(value) {
  return withoutTitleRegion(value).normalize('NFKD').toLowerCase().replace(/\p{M}/gu, '')
    .replace(/['’]/g, '').replace(/[^\p{L}\p{N}]+/gu, ' ').trim()
    .replace(/^(?:(?:star wars|marvel(?:s| s)?|dc(?:s| s)?|tom clancy(?:s| s)|disney(?: plus)?|apple tv(?: plus)?|netflix) )+/, '')
    .replace(/\bpart\s+(?:ii|02)\b/g, 'part 2');
}

function matchingTitleCore(a, b) {
  return Boolean(a && b && (' ' + a + ' ').includes(' ' + b + ' ')) ||
    Boolean(a && b && (' ' + b + ' ').includes(' ' + a + ' '));
}

function episodeIdentity(text) {
  const episode = /\b(?:[st]0*(\d{1,2})[\s._·-]*e(?:p)?[\s._·-]*0*(\d{1,4})|0*(\d{1,2})\s*x\s*0*(\d{1,4}))\b/i.exec(text);
  if (episode) return { index: episode.index, season: Number(episode[1] || episode[3]), number: Number(episode[2] || episode[4]) };
  const pack = /\b(?:0*(\d{1,2})\s*(?:[aoªº]\s*)?temporada|temporada\s+0*(\d{1,2}))\b/iu.exec(text);
  return pack ? { index: pack.index, season: Number(pack[1] || pack[2]), number: null } : null;
}

function seriesIdentity(source) {
  const explicit = typeof source.filename === 'string' ? source.filename.split(/[\\/]/).at(-1) : '';
  const titleRaw = String(source.seriesTitle || source.title || '');
  const title = titleRaw.split(/[\r\n]/).find(line => line.trim()) || '';
  const titleText = titleCore(title);
  const titleAll = titleCore(titleRaw.replace(/[\r\n]+/g, ' '));
  const explicitCore = explicit ? titleCore(explicit.replace(/\.(?:mkv|mp4|m4v|mov|avi|webm|ts|m3u8)$/i, '')) : '';
  const qualityOnly = /^(?:2160p?|4k|uhd|1080[pi]?|720p|480p|hd|full hd|fhd)$/i.test(explicitCore);
  const filename = (explicitCore && !qualityOnly ? explicitCore : '')
    || (source.url && normalizedVideoFilename(source, true)) || titleText;
  if (!filename) return null;
  const episode = episodeIdentity(filename);
  let urlText = '';
  try { urlText = titleCore(decodeURIComponent(new URL(source.url).pathname.replace(/[\/._-]+/g, ' '))); } catch { /* URL invalida. */ }
  const titleEpisode = [episodeIdentity(titleAll), episodeIdentity(urlText)].find(item => item?.number != null) ||
    episodeIdentity(titleAll);
  const numbering = episode?.number != null ? episode : titleEpisode || episode;
  const label = (episode ? filename.slice(0, episode.index) : filename.split(/\b(?:2160p|1080p|720p|480p|web dl|bluray|hevc|h264|x264)\b/)[0]).trim();
  const year = /\b(?:19\d{2}|20(?:0\d|1\d|2\d|3\d))\b/.exec(filename.split(/\b(?:2160p|1080p|720p|480p|web dl|bluray|hevc|h264|x264)\b/)[0])?.[0];
  const name = titleCore(label.replace(/\b(?:19\d{2}|20(?:0\d|1\d|2\d|3\d))\b/g, ''));
  const sequel = /(?:^|\s)(?:0(\d)|(?:adventure|season|part|series|temporada)\s+(\d{1,2}))$/.exec(name);
  return { name, year, sequel: sequel ? Number(sequel[1] || sequel[2]) : null,
    season: numbering?.season ?? null, number: numbering?.number ?? null,
    conflictingEpisode: episodeConflict(episode, titleEpisode) };
}

function episodeConflict(a, b) {
  return a?.season != null && b?.season != null &&
    (a.season !== b.season || (a.number != null && b.number != null && a.number !== b.number));
}

function sequelMarkers(value) {
  const text = titleCore(value);
  const markers = new Set(text.match(/\b(?:shippuden|boruto|next generations|brotherhood|part 2|reloaded|revolutions|adventure 02)\b/g) || []);
  const suffix = /\b(kai|super|gt)$/.exec(text)?.[1];
  if (suffix) markers.add(suffix);
  const dragonBall = /\bdragon ball\s+(?:z\s+)?(kai|super|gt)\b/.exec(text)?.[1];
  if (dragonBall) markers.add(dragonBall);
  return markers;
}

function compatibleTitles(video, audio, catalogTitles, requestedEpisode) {
  const a = seriesIdentity(video.source), b = seriesIdentity(audio.source);
  const sourceMarkers = (source, identity) => {
    const title = String(source.seriesTitle || '').split(/[\r\n]/).find(line => line.trim());
    const names = [identity?.name, title].filter(Boolean);
    return new Set((names.length ? names : [source.filename || source.release || source.label]).flatMap(name => [...sequelMarkers(name)]));
  };
  const left = sourceMarkers(video.source, a), right = sourceMarkers(audio.source, b);
  if (catalogTitles.length) {
    const catalog = new Set(catalogTitles.flatMap(title => [...sequelMarkers(title)]));
    if ([...left, ...right].some(marker => !catalog.has(marker))) return false;
  } else if (left.size !== right.size || [...left].some(marker => !right.has(marker))) return false;
  if (a?.conflictingEpisode || b?.conflictingEpisode || episodeConflict(a, requestedEpisode) ||
      episodeConflict(b, requestedEpisode) || episodeConflict(a, b)) return false;
  if (video.source === audio.source) return true;
  if (!a || !b) return true;
  if (a.year && b.year && a.year !== b.year) return false;
  if (a.sequel !== null && b.sequel !== null && a.sequel !== b.sequel) return false;
  const numbered = a.sequel !== null ? a : b.sequel !== null ? b : null;
  if (numbered?.name && catalogTitles.some(title => (' ' + titleCore(title) + ' ').includes(' ' + numbered.name + ' '))) return true;
  if ((a.sequel !== null || b.sequel !== null) && a.name && b.name && a.name !== b.name &&
      (a.name.startsWith(b.name + ' ') || b.name.startsWith(a.name + ' '))) return false;
  return true;
}

function externalReleaseMetadata(source) {
  const label = [source.filename, source.release || source.label].filter(Boolean).join(' ')
    .normalize('NFD').replace(/\p{Diacritic}/gu, '').toLowerCase()
    .replace(/[’']/g, '').replace(/[^\p{L}\p{N}]+/gu, ' ');
  const cuts = [
    ['unrated', /\b(?:unrated|sem censura)\b/],
    ['extended', /\b(?:extended|versao estendida|edicao estendida)\b/],
    ['directors', /\b(?:directors? cut|(?:versao|corte) do diretor)\b/],
    ['theatrical', /\b(?:theatrical|versao de cinema|corte de cinema)\b/]
  ].filter(([, pattern]) => pattern.test(label)).map(([cut]) => cut);
  return {
    cut: cuts.join(','),
    regional: /\b(?:dual lat(?:am|ino)?|lat|ita|rus|hindi|cze|thepiratebay|the pirate bay)\b/.test(label),
    clean: /\b(?:web dl|bluray|blu ray|remux|hdr ?10|dv|dovi|dolby vision)\b/.test(label)
  };
}

function editionMetadata(source) {
  const label = [source.filename, source.release || source.label].filter(Boolean).join(' ').toLowerCase().replaceAll('_', ' ');
  const identity = seriesIdentity(source);
  const titleEnd = identity?.name;
  const tags = titleEnd ? label.replace(new RegExp('^' + titleEnd.split(' ').join('[\\W_]+'), 'iu'), '') : label;
  const provider = [
    ['nf', /\b(?:nf|netflix)\b/], ['amzn', /\b(?:amzn|amazon)\b/],
    ['dsnp', /\b(?:dsnp|disney(?:[ ._-]?plus)?)\b/], ['hmax', /\b(?:hmax|(?:hbo[ ._-]?)?max)\b/],
    ['atvp', /\b(?:atvp|apple(?:[ ._-]?tv(?:[ ._-]?plus)?)?)\b/]
  ].find(([, pattern]) => pattern.test(tags))?.[0];
  const medium = /\b(?:blu[ ._-]?ray|bdrip|bdremux)\b/.test(tags) ? 'bluray' :
    /\bweb[ ._-]?dl\b/.test(tags) ? 'webdl' : undefined;
  const group = /-([a-z0-9]{2,24})(?:\.(?:mkv|mp4|avi))?$/i.exec((source.filename || source.release || source.label || '').trim())?.[1]?.toLowerCase();
  return { identity, provider, medium, group, filename: source.videoFilenameKey, ...externalReleaseMetadata(source) };
}

function editionAffinity(a, b, aliases) {
  if (a === b) return 24;
  const x = a.identity, y = b.identity;
  if (x && y && ((x.year && y.year && x.year !== y.year) ||
      episodeConflict(x, y))) return 0;
  return (a.filename && a.filename === b.filename ? 10 : 0) +
    (matchingTitleCore(x?.name, y?.name) ||
      (aliases.some(title => matchingTitleCore(x?.name, title)) && aliases.some(title => matchingTitleCore(y?.name, title))) ? 3 : 0) +
    (x?.year && x.year === y?.year ? 2 : 0) +
    (x?.season != null && x.season === y?.season && x.number === y?.number ? 3 : 0) +
    (a.provider && a.provider === b.provider ? 8 : 0) +
    (a.medium && a.medium === b.medium && (!a.provider || !b.provider || a.provider === b.provider) ? 2 : 0) +
    (a.group && a.group === b.group ? 2 : 0);
}

function durationTolerance(seconds) {
  // Áudio e vídeo de releases diferentes variam de alguns segundos a ~0,3% da duração.
  // Relaxado para 0,5% (min 15 s, max 45 s) para não descartar releases do mesmo
  // título cujas durações diferem por cortes/intros/créditos.
  return Math.min(45, Math.max(15, seconds * 0.005));
}

function rank(sources, language, type, officialTitle = [], id = '') {
  const aliases = officialTitle.map(titleCore);
  const episode = type === 'series' && /:(\d+):(\d+)$/.exec(id || '');
  const requestedEpisode = episode ? { season: Number(episode[1]), number: Number(episode[2]) } : null;
  const editions = new Map(sources.map(source => [source, editionMetadata(source)]));
  const videos = sources.filter(source => source.cachedDebridVideo ?? !source.audioReserve).flatMap(source => source.tracks.filter(track =>
    track.codec_type === 'video' && !track.disposition?.attached_pic &&
    [1080, 2160].includes(resolution(track)) &&
    supportedVideoCodec(track) && !advertised4KDolbyVisionOnly(source.release || source.label, resolution(track))
  ).map(track => ({ source, track })));
  const audios = sources.flatMap(source => {
    const sourceFps = sourceFrameRate(source);
    return source.tracks.filter(track => track.codec_type === 'audio')
      .map(track => ({ source, track, sourceFps, priority: audioPriority(track, language) }))
      .filter(audio => audio.priority);
  });
  const duration = ({ track, source }) => {
    const seconds = Number(track.duration);
    if (Number.isFinite(seconds) && seconds > 0) return seconds;
    const tag = track.tags?.DURATION || track.tags?.duration;
    const match = /^(\d+):(\d{2}):(\d{2}(?:\.\d+)?)$/.exec(tag || '');
    if (match) return Number(match[1]) * 3600 + Number(match[2]) * 60 + Number(match[3]);
    return source.duration;
  };
  const rejected = { duration: 0, fps: 0, title: 0, edition: 0, other: 0 };
  let candidateCount = 0;
  const groups = videos.map(video => {
    const videoDuration = duration(video);
    const videoEdition = editions.get(video.source);
    const compatible = audios.flatMap(audio => {
      const native = video.source === audio.source;
      const audioEdition = editions.get(audio.source);
      const audioDuration = duration(audio);
      candidateCount++;
      // Edicao regional (ex.: release iTA-ENG/Latino) ou nome do tracker nao deve
      // bloquear o par quando a duracao confere; so rejeita corte declarado diferente
      // dos dois lados (ex.: extended x theatrical).
      const cutMismatch = videoEdition.cut && audioEdition.cut && videoEdition.cut !== audioEdition.cut;
      if (!native && cutMismatch) {
        rejected.edition++;
        return [];
      }
      const difference = native ? 0 : Math.abs(audioDuration - videoDuration);
      if (!(videoDuration > 0 && audioDuration > 0)) { rejected.other++; return []; }
      if (!native && difference > durationTolerance(videoDuration)) {
        rejected.duration++;
        return [];
      }
      if (!native && !compatibleFrameRates(video, audio)) { rejected.fps++; return []; }
      if (!compatibleTitles(video, audio, officialTitle, requestedEpisode)) { rejected.title++; return []; }
      const syncConfidence = native || difference <= 1.5 ? 2 : difference <= 3.5 ? 1 : difference <= 8 ? 0 : -1;
      const pair = { video, audio, duration: videoDuration, difference, syncConfidence, native,
        cleanRelease: Number(videoEdition.clean) + Number(audioEdition.clean),
        edition: editionAffinity(videoEdition, audioEdition, aliases) };
      return [pair];
    });
    const prefer1080Dub = language === 'pt-BR' && videoTier(video) === 2160 &&
      !compatible.some(pair => !pair.native && pair.audio.source.audioReserve);
    if (prefer1080Dub) for (const pair of compatible) {
      pair.confirmed1080Dub = !pair.audio.track.inferredLanguage &&
        pair.audio.source.tracks.some(track => track.codec_type === 'video' &&
          !track.disposition?.attached_pic && resolution(track) === 1080);
    }
    return compatible.sort((a, b) => Number(b.native) - Number(a.native) ||
      b.syncConfidence - a.syncConfidence || Number(!!b.confirmed1080Dub) - Number(!!a.confirmed1080Dub) ||
      b.edition - a.edition || a.difference - b.difference ||
      b.cleanRelease - a.cleanRelease || b.audio.priority - a.audio.priority ||
      Math.min(b.audio.track.channels || 0, 6) - Math.min(a.audio.track.channels || 0, 6));
  }).filter(group => group.length);
  const pairs = groups.sort((a, b) => compareRankedVideos(a[0], b[0])).flat();
  if (pairs.length === 0 && videos.length > 0 && audios.length > 0) {
    const audioCodes = [...new Set(audios.map(a => audioLanguage(a.track)))].join(',');
    console.log('[rank-diag] type=%s videos=%d audios=%d total=%d -> 0 pares; rejeicoes: duracao=%d fps=%d titulo=%d edicao=%d outro=%d; audioCodes=%s; tol=%ss',
      type, videos.length, audios.length, candidateCount, rejected.duration, rejected.fps, rejected.title, rejected.edition, rejected.other, audioCodes,
      durationTolerance(videos[0] ? duration(videos[0]) : 0).toFixed(1));
  }
  return pairs;
}

function compareRankedVideos(a, b) {
  const left = a.video, right = b.video;
  const tier = videoTier(left);
  return videoTier(right) - tier || b.syncConfidence - a.syncConfidence ||
    (right.source.size || 0) - (left.source.size || 0) ||
    (tier === 2160 ? colorPreference(right.source.release || right.source.label, right.track) -
      colorPreference(left.source.release || left.source.label, left.track) : 0) ||
    Number(!!right.source.directVideo) - Number(!!left.source.directVideo) ||
    a.difference - b.difference || videoQuality(right) - videoQuality(left);
}

function videoTier(video) {
  return resolution(video.track) || video.track.height || 0;
}

function videoFingerprint(video) {
  return createHash('sha256').update(JSON.stringify([video.source.url, video.source.headers, video.track.index]))
    .digest('hex').slice(0, 16);
}

function isQuarantined(url) {
  const expires = quarantined.get(url);
  if (expires === undefined) return false;
  if (expires > Date.now()) return true;
  quarantined.delete(url);
  return false;
}

function quarantine(url, reason) {
  quarantined.set(url, Date.now() + quarantineDuration);
  console.warn('[play] fonte em quarentena por 12h (%s), ref=%s', reason,
    createHash('sha256').update(url).digest('hex').slice(0, 12));
}

function pairAvailable(pair) {
  return !isQuarantined(pair.video.source.url) && !isQuarantined(pair.audio.source.url);
}

function sameVideoFile(a, b, allowSizeMatch = true) {
  const left = a.video.source, right = b.video.source;
  if (videoTier(a.video) !== videoTier(b.video)) return false;
  const sameTrack = a.video.track.index === b.video.track.index;
  if (sameTrack && (left.url === right.url || (!!left.infoHash && left.infoHash === right.infoHash &&
      left.fileIndex !== undefined && left.fileIndex === right.fileIndex))) return true;
  const sameName = !!left.videoFilenameKey && left.videoFilenameKey === right.videoFilenameKey;
  return (sameName || allowSizeMatch) && left.size > 0 && left.size === right.size &&
    a.duration > 0 && a.duration === b.duration &&
    externalReleaseMetadata(left).cut === externalReleaseMetadata(right).cut;
}

function distinctVideoPairs(pairs, allowSizeMatch = true) {
  const distinct = [];
  for (const pair of pairs) {
    if (pairAvailable(pair) && [2160, 1080].includes(videoTier(pair.video)) &&
        !distinct.some(previous => sameVideoFile(previous, pair, allowSizeMatch))) distinct.push(pair);
  }
  return distinct;
}

const cardSyncStates = { incompatible: 0, pending: 1, confirmed: 2, native: 3 };

function cardSyncState(pair) {
  if (pair.native) {
    const code = audioLanguage(pair.audio.track);
    return code === 'pt-BR' || code === 'und' ? cardSyncStates.native : cardSyncStates.pending;
  }
  return pair.syncConfidence >= 2 ? cardSyncStates.confirmed : cardSyncStates.pending;
}

function finalCardEligible(pair) {
  const { source, track } = pair.video;
  const capture = /\b(?:hd[ ._-]?)?(?:cam(?:rip)?|telesync|telecine)\b|\b(?:hdts|hdtc)\b|(?:^|[\s[.(])(?:ts|tc|sd)(?=$|[\s\]).])/i;
  return [1080, 2160].includes(resolution(track)) && supportedVideoCodec(track) &&
    !track.disposition?.attached_pic && !capture.test(source.release || source.label || '');
}

function cardHdr({ video: { source, track } }) {
  const label = source.release || source.label || '';
  const hdr = track.color_transfer === 'smpte2084' || hdrLabel.test(label);
  const dv = dolbyVisionLabel.test(label) ||
    track.side_data_list?.some(item => /DOVI|Dolby Vision/i.test(item.side_data_type));
  return hdr ? (dv ? 2 : 1) : 0;
}

function cardAudioQuality({ audio: { source, track } }) {
  const atmos = /\batmos\b/i.test([track.profile, track.tags?.title].join(' ')) ||
    /\batmos\b/i.test(source.release || source.label || '');
  return atmos ? 2 : (track.channels >= 6 ? 1 : 0);
}

function compareCardAudio(a, b) {
  return b.syncConfidence - a.syncConfidence || Number(!!b.confirmed1080Dub) - Number(!!a.confirmed1080Dub) ||
    a.difference - b.difference ||
    cardAudioQuality(b) - cardAudioQuality(a) || b.edition - a.edition ||
    (b.cleanRelease || 0) - (a.cleanRelease || 0);
}

function compareFinalCards(a, b) {
  const nativeBrazilian = pair => Number(pair.native && ['pt-BR', 'und'].includes(audioLanguage(pair.audio.track)));
  return videoTier(b.video) - videoTier(a.video) || nativeBrazilian(b) - nativeBrazilian(a) ||
    b.syncConfidence - a.syncConfidence ||
    cardHdr(b) - cardHdr(a) || compareCardAudio(a, b) || compareRankedVideos(a, b);
}

function balancedFinalCards(ranked, confirmed, limit) {
  // All confirmed external pairs outrank the tier quotas; native cards retain
  // their normal green reserve with any remaining space.
  const selected = new Set(ranked.filter(pair => cardSyncState(pair) === cardSyncStates.confirmed).slice(0, limit));
  for (const pair of ranked.filter(pair => confirmed.has(pair))) {
    if (selected.size >= Math.min(limit, greenCardReserve)) break;
    selected.add(pair);
  }
  const targetPerTier = Math.floor(limit / 2);
  for (const tier of [2160, 1080]) {
    const reserved = [...selected].filter(pair => videoTier(pair.video) === tier).length;
    const available = ranked.filter(pair => videoTier(pair.video) === tier && !selected.has(pair));
    const count = Math.min(limit - selected.size, Math.max(0, targetPerTier - reserved));
    for (const pair of available.slice(0, count)) selected.add(pair);
  }
  for (const pair of ranked) {
    if (selected.size >= limit) break;
    selected.add(pair);
  }
  return ranked.filter(pair => selected.has(pair));
}

function streamOptions(pairs, limit = streamCardLimit) {
  const finalList = limit === streamCardLimit;
  if (finalList) pairs = pairs.filter(finalCardEligible);
  const states = new Map(finalList ? pairs.map(pair => [pair, cardSyncState(pair)]) : []);
  const confirmed = new Set(finalList ? pairs.filter(pair => states.get(pair) >= cardSyncStates.confirmed) : []);
  const compare = finalList
    ? (a, b) => states.get(b) - states.get(a) || compareFinalCards(a, b)
    : compareRankedVideos;
  const bestByTrack = new Map();
  for (const pair of pairs) {
    if (!pairAvailable(pair)) continue;
    const key = videoFingerprint(pair.video);
    const previous = bestByTrack.get(key);
    const preferred = finalList && previous &&
      (states.get(previous) - states.get(pair) ||
        Number(previous.native) - Number(pair.native) || compareCardAudio(pair, previous)) < 0;
    if (!previous || preferred) bestByTrack.set(key, pair);
  }
  const ranked = [...bestByTrack.values()];
  ranked.sort(compare);
  const distinct = distinctVideoPairs(ranked, !finalList).sort(compare);
  const ultra = distinct.filter(pair => videoTier(pair.video) === 2160).slice(0, 2);
  const [primary, ...fullHD] = distinct.filter(pair => videoTier(pair.video) === 1080);
  const backup = fullHD.find(pair => lightFullHD(pair) && pair.syncConfidence === fullHD[0]?.syncConfidence) || fullHD[0];
  const extras = fullHD.filter(pair => pair !== backup).slice(0, 2 - ultra.length);
  const selected = finalList
    ? balancedFinalCards(distinct, confirmed, limit)
    : [...ultra, primary, backup, ...extras].filter(Boolean);
  const usedTracks = new Set(), usedAddons = new Set();
  const choices = selected.map(primaryPair =>
    pairs.filter(pair => pairAvailable(pair) && videoFingerprint(pair.video) === videoFingerprint(primaryPair.video) &&
      states.get(pair) === states.get(primaryPair) &&
      pair.native === primaryPair.native && pair.syncConfidence === primaryPair.syncConfidence &&
      (!finalList || !!pair.confirmed1080Dub === !!primaryPair.confirmed1080Dub))
      .sort(finalList ? compareCardAudio : (a, b) => b.edition - a.edition || a.difference - b.difference));
  const byProvider = new Map();
  function reserveProvider(index, visited) {
    for (const pair of choices[index]) {
      const provider = pair.audio.source.addonHost;
      if (!provider || visited.has(provider)) continue;
      visited.add(provider);
      const previous = byProvider.get(provider);
      if (!previous || reserveProvider(previous.index, visited)) {
        byProvider.set(provider, { index, pair });
        return true;
      }
    }
    return false;
  }
  if (limit === streamCardLimit) {
    for (let index = 0; index < selected.length && byProvider.size < audioProviderTarget; index++) {
      reserveProvider(index, new Set());
    }
  }
  const reserved = new Map([...byProvider.values()].map(({ index, pair }) => [index, pair]));
  for (const provider of byProvider.keys()) usedAddons.add(provider);
  return selected.map((primaryPair, index) => {
    const videoKey = videoFingerprint(primaryPair.video);
    const diversity = pair => Number(!usedTracks.has(audioCardKey(pair.audio))) * 2 +
      Number(!usedAddons.has(pair.audio.source.addonHost));
    const pair = reserved.get(index) || choices[index].sort((a, b) => diversity(b) - diversity(a))[0] || primaryPair;
    usedTracks.add(audioCardKey(pair.audio));
    usedAddons.add(pair.audio.source.addonHost);
    return { pair, tier: videoTier(pair.video), videoKey, ordinal: index < ultra.length ? index : 0 };
  });
}

function audioCardKey(audio) {
  return createHash('sha256').update(JSON.stringify([audio.source.url, audio.track.index])).digest('hex').slice(0, 16);
}

function playbackPairs(pairs, identity) {
  const available = pairs.filter(pair => pairAvailable(pair) &&
    audioPriority(pair.audio.track, identity.audioMode || selectedAudioMode(config)) > 0 && [1080, 2160].includes(videoTier(pair.video)));
  if (identity.tier === undefined) return selectFallback(available);
  const sameTier = available.filter(pair => videoTier(pair.video) === identity.tier);
  const sameVideo = sameTier.filter(pair => videoFingerprint(pair.video) === identity.videoKey);
  const first = sameVideo[0];
  const eligible = identity.tier === 2160 ? available : sameTier;
  const options = distinctVideoPairs([first, ...streamOptions(eligible, 4).map(option => option.pair), ...eligible].filter(Boolean));
  return selectFallback([...new Set([first, ...options.flatMap(option => eligible.filter(pair => sameVideoFile(option, pair)))].filter(Boolean))]);
}

function addonRole(host) {
  if (/^fenix(?:flix|hub)(?:[.-]|$)/i.test(host) || /(?:^|\.)fenixhub\.online$/i.test(host)) return 'fenix';
  if (/(?:^|\.)cinebiel\.duckdns\.org$/i.test(host)) return 'audio';
  if (host === 'torrentio.strem.fun' || /^torrentio(?:[.-]|$)/i.test(host)) return 'torrentio';
  if (/^comet(?:[.-]|$)/i.test(host)) return 'comet';
  if (/^aiostreams(?:[.-]|$)/i.test(host)) return 'proxy';
  return 'other';
}


let vodPlaylistCache;

async function getVodEntries(url, signal) {
  if (vodPlaylistCache?.url === url && vodPlaylistCache.expires > Date.now()) return vodPlaylistCache.entries;
  const response = await fetch(sourceURL(url), { signal });
  if (!response.ok || !response.body) throw new Error('HTTP ' + response.status);
  const text = await collectText(Readable.fromWeb(response.body), 4 * 1024 * 1024);
  const entries = [];
  let info;
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (line.startsWith('#EXTINF:')) {
      const fields = /^#EXTINF:(?:[^",]|"[^"]*")*,(.*)$/.exec(line);
      const label = /\btvg-name="([^"]+)"/i.exec(line)?.[1] || fields?.[1];
      const imdb = /\b(?:imdb(?:-id)?|tvg-id)="(tt\d+(?::\d+:\d+)?)"/i.exec(line)?.[1];
      info = label ? { label, imdb } : null;
    } else if (line && !line.startsWith('#') && info) {
      try { entries.push({ ...info, url: sourceURL(new URL(line, response.url || url)).href }); }
      catch { /* Ignore unsupported addresses. */ }
      info = null;
    }
  }
  vodPlaylistCache = { url, entries, expires: Date.now() + 5 * 60 * 1000 };
  return entries;
}

function vodTitle(label) {
  return label.normalize('NFD').replace(/\p{Diacritic}/gu, '').toLowerCase()
    .replace(/\b(?:19|20)\d{2}\b/g, ' ').replace(/[^a-z0-9]+/g, ' ').trim();
}

async function vodAudio(type, id, settings, deadline) {
  const match = /^(tt\d+)(?::(\d+):(\d+))?$/.exec(id);
  if (!match || (type === 'series' && !match[2])) return [];
  const signal = AbortSignal.any([deadline, AbortSignal.timeout(8000)]);
  try {
    const entries = await getVodEntries(settings.vodM3u, signal);
    let candidates = entries.filter(entry => entry.imdb === id);
    if (!candidates.length) {
      const response = await fetch('https://v3-cinemeta.strem.io/meta/' + type + '/' + match[1] + '.json', { signal });
      if (!response.ok || !response.body) return [];
      const { meta } = await collect(Readable.fromWeb(response.body), 2 * 1024 * 1024);
      if (!meta?.name) return [];
      const title = vodTitle(meta.name);
      const year = /(?:19|20)\d{2}/.exec(String(meta.year || meta.releaseInfo || ''))?.[0];
      candidates = entries.filter(entry => {
        if (entry.imdb && entry.imdb.split(':')[0] !== match[1]) return false;
        const episode = /\bs(\d+)\s*e(\d+)\b/i.exec(entry.label);
        if (type === 'series') {
          return episode && Number(episode[1]) === Number(match[2]) &&
            Number(episode[2]) === Number(match[3]) && vodTitle(entry.label.slice(0, episode.index)) === title;
        }
        const listedYear = /\b(?:19|20)\d{2}\b/.exec(entry.label)?.[0];
        return !episode && (!listedYear || !year || listedYear === year) && vodTitle(entry.label) === title;
      });
    }
    const verified = [];
    for (const url of [...new Set(candidates.map(entry => entry.url))].slice(0, 3)) {
      signal.throwIfAborted();
      if (isQuarantined(url)) continue;
      try {
        const source = await probe({ url, headers: {}, label: 'IPTV VOD', addonHost: 'IPTV VOD',
          size: 0, displaySize: 0, cachedDebridVideo: false }, signal);
        if (source.tracks.some(track => track.codec_type === 'audio' && audioPriority(track, settings.language) > 0)) verified.push(source);
      } catch (error) {
        if (signal.aborted) break;
        console.warn('[vod] sondagem: %s', failureReason(error));
      }
    }
    return verified;
  } catch (error) {
    console.warn('[vod] consulta: %s', failureReason(error));
    return [];
  }
}

async function catalogTitle(type, id, addons, deadline) {
  const key = id.replace(/:\d+:\d+$/, '');
  const signal = AbortSignal.any([deadline, AbortSignal.timeout(2000)]);
  const endpoints = /^tt\d+$/.test(key)
    ? [new URL('https://v3-cinemeta.strem.io/meta/' + type + '/' + key + '.json')]
    : addons.slice(0, 4).map(value => {
      const url = new URL(manifestURL(value));
      url.pathname = url.pathname.replace(/manifest\.json$/, 'meta/' + type + '/' + encodeURIComponent(key) + '.json');
      return url;
    });
  try {
    return await Promise.any(endpoints.map(async url => {
      const { meta } = await upstream(url, signal);
      if (meta?.id !== key || typeof meta.name !== 'string' || !meta.name.trim()) throw new Error('Título indisponível');
      const titles = [meta.name];
      for (const field of [meta.aliases, meta.aka]) {
        const entries = Array.isArray(field) ? field : typeof field === 'string' ? [field] :
          field && typeof field === 'object' ? Object.values(field) : [];
        for (const entry of entries.slice(0, 64)) {
          const title = typeof entry === 'string' ? entry : entry?.title || entry?.name;
          if (typeof title === 'string' && title.trim() && title.length <= 300) titles.push(title.trim());
        }
      }
      return [...new Set(titles.map(title => title.trim()))];
    }));
  } catch { return []; }
}

function addonStreamURL(manifest, type, id) {
  const url = new URL(manifestURL(manifest));
  const resource = 'stream/' + type + '/' + encodeURIComponent(id) + '.json';
  return new URL(url.origin + url.pathname.slice(0, -'manifest.json'.length) + resource + url.search);
}

async function findSources(type, id, settings, budget = 9500, early = true, onProgress) {
  const started = Date.now();
  const deadline = AbortSignal.timeout(budget);
  let officialTitle = [], catalogReady = false;
  const catalog = catalogTitle(type, id, settings.addons, deadline)
    .then(title => { officialTitle = title; }).catch(() => {}).finally(() => { catalogReady = true; });
  const controller = new AbortController();
  const seen = new Set();
  // Papel da fonte: escolha manual do painel (video/audio) ou heurística pelo host.
  const manualRoles = new Map((settings.sources || [])
    .filter(source => source && source.url && ['video', 'audio'].includes(source.role))
    .map(source => [manifestURL(source.url), source.role]));
  const queues = settings.addons.map(manifest => {
    const host = new URL(manifest).hostname;
    const role = manualRoles.get(manifestURL(manifest)) || addonRole(host);
    return { host, role, pending: [], loaded: false, probed: false };
  });
  const groupOf = role => role === 'audio' ? 'audio'
    : ['video', 'torrentio', 'comet'].includes(role) ? 'video' : 'other';
  // Fallback: um grupo vazio (configuração manual incompleta) não pode deixar o pareamento sem candidatos.
  if (queues.some(queue => groupOf(queue.role) === 'audio') && queues.every(queue => groupOf(queue.role) !== 'video')) {
    console.warn('[fontes] nenhuma fonte de vídeo: usando detecção automática para completar o grupo');
    for (const queue of queues) queue.role = addonRole(queue.host);
  } else if (queues.some(queue => groupOf(queue.role) === 'video') && queues.every(queue => groupOf(queue.role) !== 'audio')) {
    console.warn('[fontes] nenhuma fonte de áudio: usando detecção automática para completar o grupo');
    for (const queue of queues) queue.role = addonRole(queue.host);
  }
  console.log('[fontes] papéis: %s', queues.map(queue => queue.host + '=' + queue.role + '(' + groupOf(queue.role) + ')').join(', '));
  const verified = [];
  let longestVerifiedDuration = 0;
  let active = 0;
  let received = 0;
  const failures = new Map();
  let rejectedCache = 0;
  let upstreamCount = 0;

  let settled = false;
  let drainingHeavy = false;
  let largeStarted = 0;
  let heavyFullHDStarted = 0;
  const largeLimit = 3;
  await new Promise(resolve => {
    const finish = () => { settled = true; resolve(); };
    deadline.addEventListener('abort', () => {
      if (!early) { finish(); return; }
      drainingHeavy = true;
      pump();
    }, { once: true });
    function pump() {
      if (settled) return;
      // Com pares suficientes ja sondados, para de abrir sondagens novas e deixa o lote drenar.
      if (active && upstreamCount === settings.addons.length &&
          rank(verified, settings.language, type, officialTitle, id).length >= 3) return;
      const direct = queues.filter(queue => queue.role !== 'proxy');
      const awaitingLibrary = queues.some(queue => queue.role === 'proxy' && !queue.loaded);
      const largeBatchLimit = awaitingLibrary ? largeLimit - 2 : largeLimit;
      const budgetAvailable = (stream, limit) => heavyFullHD(stream)
        ? heavyFullHDStarted < largeLimit : stream.audioReserve || !isLarge(stream) || largeStarted < limit;
      for (const queue of queues) queue.pending = queue.pending.filter(stream => !isQuarantined(stream.url) &&
        !/\b(sample|trailer|teaser|preview|clip)\b/i.test(stream.release || stream.label || '') &&
        (!drainingHeavy || heavyFullHD(stream)) &&
        (!queue.probed || budgetAvailable(stream, largeLimit)));
      const available = direct.some(queue => queue.pending.some(stream => !stream.audioReserve) || !queue.loaded) ? direct : queues;
      const primary = queues.flatMap(queue => queue.pending.filter(stream => !stream.audioReserve));
      const reserveAllowed = primary.length > 0 || verified.some(source => source.cachedDebridVideo) || upstreamCount === queues.length;
      const candidates = queues.flatMap(queue => queue.pending
        .filter(stream => !isQuarantined(stream.url) && (stream.audioReserve ? reserveAllowed : (!queue.probed || available.includes(queue) || stream.cachePriority || heavyVideo(stream) || heavyFullHD(stream))))
        .map(stream => ({ queue, stream })));
      const readyCandidates = candidates.filter(({ stream }) => budgetAvailable(stream, largeBatchLimit));
      const priority = readyCandidates.filter(({ stream }) => stream.cachePriority)
        .sort((a, b) => b.stream.cachePriority - a.stream.cachePriority ||
          b.stream.resolutionHint - a.stream.resolutionHint ||
          (a.stream.resolutionHint === 2160 ? colorPreference(b.stream.release) - colorPreference(a.stream.release) : 0) ||
          b.stream.size - a.stream.size);
      const library = priority.filter(({ stream }) => stream.libraryPriority);
      const heavyCandidates = readyCandidates.filter(({ stream }) => heavyVideo(stream));
      if (!candidates.length) {
        if (!active && upstreamCount === settings.addons.length) finish();
        return;
      }
      const audio = readyCandidates.find(({ stream }) => stream.preferredAudio);
      const video = heavyCandidates.find(({ stream }) => stream !== audio?.stream) ||
        readyCandidates.find(({ stream }) => stream.preferredVideo && stream !== audio?.stream);
      const awaitingAudio = !audio && direct.some(queue => !queue.loaded && ['audio', 'fenix', 'torrentio'].includes(queue.role));
      const awaitingVideo = !video && direct.some(queue => !queue.loaded && ['video', 'comet', 'torrentio'].includes(queue.role));
      const direct4K = readyCandidates.find(({ stream }) => stream.directVideo && stream.resolutionHint === 2160);
      const fullHD = readyCandidates.find(({ stream }) => heavyFullHD(stream)) ||
        readyCandidates.find(({ stream }) => stream.resolutionHint === 1080);
      const fastFullHD = drainingHeavy ? undefined : readyCandidates.find(({ stream }) =>
        stream.resolutionHint === 1080 && !isLarge(stream));
      const cachedAudio = readyCandidates.filter(({ stream }) => stream.preferredAudio && !stream.audioReserve);
      const reserveAudio = readyCandidates.find(({ stream }) => stream.audioReserve);
      const uncheckedSource = candidates.find(({ queue, stream }) => !queue.probed && stream.preferredAudio) ||
        candidates.find(({ queue }) => !queue.probed);
      const ordered = new Set([uncheckedSource, reserveAudio, cachedAudio[0] || direct4K, ...cachedAudio, ...library, ...priority, audio, fastFullHD, direct4K, fullHD, video, ...heavyCandidates, ...readyCandidates]
        .filter(Boolean));
      const batch = [];
      // Lote reduzido so na primeira sonda: manter 1 vaga enquanto um addon carrega
      // serializava todas as sondagens e o prazo vencia sem nenhum par.
      const slots = (awaitingAudio || awaitingVideo) && !active && !verified.length ? 1 : probeBatchSize;
      const room = slots - active;
      if (room <= 0) return;
      for (const candidate of ordered) {
        if (batch.length >= room) break;
        if (!budgetAvailable(candidate.stream, largeBatchLimit) && candidate.queue.probed) continue;
        candidate.queue.probed = true;
        if (heavyFullHD(candidate.stream)) heavyFullHDStarted++;
        else if (!candidate.stream.audioReserve && isLarge(candidate.stream)) largeStarted++;
        batch.push(candidate);
      }
      const pendingLibrary = new Set(batch.map(({ stream }) => stream).filter(stream => stream.libraryPriority));
      const pendingHeavy = new Set(batch.map(({ stream }) => stream).filter(heavyFullHD));
      const pendingPreferred = new Set(batch.map(({ stream }) => stream).filter(stream =>
        stream.resolutionHint === 1080 || (stream.directVideo && stream.resolutionHint === 2160)));
      const pending4K = new Set(batch.map(({ stream }) => stream).filter(stream => stream.resolutionHint === 2160));
      for (const { queue, stream } of batch) {
        queue.pending.splice(queue.pending.indexOf(stream), 1);
        active++;
        probe(stream, controller.signal, 10000)
          .then(result => {
            if (settled) return;
            const resultDuration = Number(result?.duration);
            // Descarta clipes/amostras curtas (ex.: trailers de 120 s) que nao podem
            // parear com o filme: evita pares falsos e nao polui a lista verified.
            // Referência robusta: usa o quartil inferior das durações já verificadas,
            // para que um outlier muito longo (ex.: pacote de temporada) não eleve o
            // limiar e descarte episódios/filmes válidos como "clipe curto".
            const verifiedDurations = verified
              .map(source => Number(source.duration))
              .filter(value => Number.isFinite(value) && value > 0)
              .sort((a, b) => a - b);
            const referenceDuration = verifiedDurations.length
              ? verifiedDurations[Math.max(0, Math.floor((verifiedDurations.length - 1) * 0.25))]
              : longestVerifiedDuration;
            const clipThreshold = referenceDuration >= 600
              ? Math.max(120, referenceDuration * 0.2)
              : 300;
            if (Number.isFinite(resultDuration) && resultDuration > 0 && resultDuration < clipThreshold) {
              console.log('[sonda] %s %s addon=%s mídia=%s ref=%s descartado (clipe curto, %ss)', type, id, queue.host,
                new URL(stream.url).hostname, createHash('sha256').update(stream.url).digest('hex').slice(0, 12),
                resultDuration.toFixed(1));
              return;
            }
            if (Number.isFinite(resultDuration) && resultDuration > longestVerifiedDuration) longestVerifiedDuration = resultDuration;
            verified.push(result);
            console.log('[sonda] %s %s addon=%s mídia=%s ref=%s ok=%ss faixas=%d', type, id, queue.host,
              new URL(stream.url).hostname, createHash('sha256').update(stream.url).digest('hex').slice(0, 12),
              result.duration ? result.duration.toFixed(1) : '?', result.tracks.length);
          }, error => {
            if (settled) return;
            const reason = error.message;
            failures.set(reason, (failures.get(reason) || 0) + 1);
            console.warn('[sonda] %s %s addon=%s mídia=%s ref=%s %s',
              type, id, queue.host, new URL(stream.url).hostname,
              createHash('sha256').update(stream.url).digest('hex').slice(0, 12), reason);
          })
          .finally(() => {
            active--;
            pending4K.delete(stream);
            pendingHeavy.delete(stream);
            pendingLibrary.delete(stream);
            pendingPreferred.delete(stream);
            if (settled) return;
            if (early) {
              const pairs = rank(verified, settings.language, type, officialTitle, id);
              const best = pairs[0];
              if (best) {
                const waitingForHeavy = upstreamCount < queues.length || pendingHeavy.size > 0 ||
                  queues.some(queue => queue.pending.some(heavyFullHD));
                const options = streamOptions(pairs);
                const fullHD = options.find(option => option.tier === 1080);
                const onlyProxy4K = options.some(option => option.tier === 2160 && !option.pair.video.source.directVideo);
                const preferredQueued = queues.some(queue => queue.pending.some(stream =>
                  (!fullHD && stream.resolutionHint === 1080) ||
                  (onlyProxy4K && stream.directVideo && stream.resolutionHint === 2160)));
                const waitingForPreferred = (!fullHD || onlyProxy4K) &&
                  (upstreamCount < queues.length || pendingPreferred.size > 0 || preferredQueued);
                onProgress?.(pairs);
                const waitingFor4K = videoTier(best.video) === 1080 && pending4K.size > 0;
                const waitingForLibrary = awaitingLibrary || pendingLibrary.size > 0 ||
                  queues.some(queue => queue.pending.some(stream => stream.libraryPriority &&
                    budgetAvailable(stream, largeLimit)));
                const waitingForAddonProbe = queues.some(queue => !queue.loaded || (!queue.probed && queue.pending.length));
                if (!waitingForAddonProbe && !waitingForLibrary && !waitingFor4K && !waitingForPreferred && !(waitingForHeavy && fullHD && lightFullHD(fullHD.pair)) &&
                    options.length >= 3 && upstreamCount === queues.length && !active &&
                    !queues.some(queue => queue.pending.some(candidate => candidate.audioReserve || candidate.preferredAudio))) finish();
              }
            }
            pump();
          });
      }
    }

    for (const [index, configuredManifest] of settings.addons.entries()) {
      const queue = queues[index];
      const configuredName = settings.sources?.find(source => source.url === configuredManifest)?.name || '';
      const brazilianSource = brazilianAddon.test(queue.host) || brazilianAddon.test(configuredName);
      const audioDonor = brazilianSource || queue.role === 'fenix' || queue.role === 'audio' ||
        /\b(?:froststream|brasil[ ._-]*rd|iracemaflix|mico[ ._-]*le[aã]o)\b/iu.test(queue.host + ' ' + configuredName);
      const url = addonStreamURL(configuredManifest, type, id);
      const addonStarted = Date.now();
      upstream(url, deadline)
        .then(data => {
          const streams = Array.isArray(data.streams) ? data.streams : [];
          received += streams.length;
          const batch = [];
          for (const stream of streams) {
            if (!stream?.url || isQuarantined(stream.url)) continue;
            const label = [stream.name, stream.title, stream.description].join(' ');
            const filename = stream.behaviorHints?.filename || '';
            const release = label + ' ' + filename;
            const tier = resolutionHint(release);
            const videoRejected = advertised4KAvc(release, tier) || advertised4KDolbyVisionOnly(release, tier) ||
              /\bvc[\s._-]*1\b/i.test(label + ' ' + filename);
            try {
              const parsedURL = sourceURL(stream.url);
              if (informationalStream(stream, parsedURL)) continue;
              const url = parsedURL.href;
              if (pendingDownload(stream, release) || /\.torrent$/i.test(parsedURL.pathname)) { rejectedCache++; continue; }
              const descriptionAudioHint = descriptionBrazilianAudio(stream.description);
              const ptBrGroup = ptBrGroupLabel.test(stream.description || '');
              const brazilianAudioHint = descriptionAudioHint ||
                explicitBrazilianDub.test([stream.name, stream.title, filename].join(' ')) ||
                (brazilianSource && brazilianPlayerLabel.test(release) && !dubbedAudioHint.test(release));
              const cached = announcedCached(stream, release) || additionalCachedVideo(stream, release, parsedURL);
              const reserve = audioReserve(stream, release, parsedURL);
              const preferredAudio = audioDonor || reserve || brazilianAudioHint ||
                portugueseHint.test(release) || dubbedAudioHint.test(release);
              const strongPortuguese = brazilianAudioHint || ptBrGroup || strongPortugueseHint.test(release);
              const size = advertisedSize(stream, label) || displaySizeFromAddon(label);
              const profile = settings.profile;
              const allowedResolution = tier === 2160 && profile?.mode !== '1080p' ||
                tier === 1080 && profile?.mode !== '4k';
              const cachedDebridVideo = !audioDonor && !videoRejected &&
                (allowedResolution || !tier && cached) &&
                (!profile?.maxGB || !size || size <= profile.maxGB * 1e9);
              if (!cachedDebridVideo && !preferredAudio) { rejectedCache++; continue; }
              const videoOnly = !preferredAudio;
              const videoFilenameKey = normalizedVideoFilename({ url, filename, title: stream.title, description: stream.description });

              if (isQuarantined(url)) continue;
              const headers = inputHeaders(stream);
              const identity = JSON.stringify([url, headers]);
              if (seen.has(identity)) continue;
              seen.add(identity);
              batch.push({ url, headers, label, release,
                videoFilenameKey: videoFilenameKey,
                seriesFilename: videoFilenameKey,
                filename: typeof filename === 'string' ? filename : '',
                seriesTitle: typeof stream.title === 'string' ? stream.title.slice(0, 512) : '',
                audioReserve: reserve && !cachedDebridVideo, cachedDebridVideo, videoOnly, audioDonor,
                addonHost: queue.host, addonManifest: configuredManifest, size,
                resolutionHint: tier,
                fileIndex: Number.isSafeInteger(stream.fileIdx) && stream.fileIdx >= 0 ? stream.fileIdx : undefined,
                libraryPriority: queue.role === 'proxy' && torBoxLibrary(release),
                cachePriority: torBoxLibrary(release) ? 2 : Number(immediateCacheLabel(release)),
                infoHash: typeof stream.infoHash === 'string' ? stream.infoHash.trim().toLowerCase() : '',
                brazilianAudioHint, ptBrGroup, descriptionBrazilianAudio: descriptionAudioHint,
                preferredAudio, strongPortuguese,
                directVideo: ['video', 'torrentio', 'comet'].includes(queue.role) && addonRole(new URL(url).hostname) !== 'proxy',
                preferredVideo: ['video', 'torrentio', 'comet'].includes(queue.role) &&
                  resolutionHint(label + ' ' + filename) >= 1080 });
            } catch { /* Invalid stream URL. */ }
          }
          const total = settings.candidateQuota ?? Math.max(6, queues.length * 2);
          const quota = Math.max(1, Math.floor(total / queues.length) + Number(index < total % queues.length));
          const audioHint = stream => {
            const text = stream.release.normalize('NFD').replace(/\p{Diacritic}/gu, '');
            if (settings.language === 'pt-BR' && /\b(?:pt[ ._-]?br|portugues|brazil|brasil|dublad[oa]|dual|nacional)\b/i.test(text)) return 2;
            return Number(stream.preferredAudio);
          };
          const audioFirst = (a, b) => audioHint(b) - audioHint(a);
          const reserves = batch.filter(stream => stream.audioReserve).sort(audioFirst).slice(0, Math.max(1, quota));
          const primary = batch.filter(stream => !stream.audioReserve);
          queue.pending = selectProbeCandidates(primary, quota);
          const preferredAudio = [...primary].sort(audioFirst);
          const limited = [...new Set([...queue.pending.filter(heavyVideo), ...preferredAudio.slice(0, quota),
            ...queue.pending].filter(Boolean))].slice(0, quota * 2);
          const extraFullHD = early ? primary.filter(heavyFullHD).sort((a, b) => b.size - a.size)
            .slice(0, Math.max(quota, 4)) : [];
          const immediate = primary.filter(stream => stream.cachePriority)
            .sort((a, b) => b.cachePriority - a.cachePriority ||
              b.resolutionHint - a.resolutionHint || b.size - a.size)
            .slice(0, quota * 2);
          const library = primary.filter(stream => stream.libraryPriority);
          const addonAudio = [...reserves, ...preferredAudio].sort(audioFirst)[0];
          queue.pending = [...new Set([addonAudio, preferredAudio[0], ...library, ...extraFullHD, ...immediate, ...limited, ...reserves].filter(Boolean))];
          console.log('[addon] %s [%s] HTTP 200: %d resultados, %d URLs novas, %d selecionadas, %d ms',
            url.hostname, queue.role, streams.length, batch.length, queue.pending.length, Date.now() - addonStarted);
        })
        .catch(error => {
          logAddonError(url.hostname, 'consulta ou seleção', error);
          const code = String(error.cause?.code || error.cause?.errors?.[0]?.code || '');
          console.warn('[addon] %s: %s%s em %d ms', url.hostname, error.name,
            /^[A-Z][A-Z0-9_]*$/.test(code) ? ' ' + code : '', Date.now() - addonStarted);
        })
        .finally(() => { queue.loaded = true; upstreamCount++; pump(); });
    }
    if (!settings.addons.length) resolve();
  });
  controller.abort();
  if (!deadline.aborted && !catalogReady) await catalog;
  let pairs = rank(verified, settings.language, type, officialTitle, id);
  if (settings.vodM3u && !deadline.aborted &&
      !pairs.some(pair => [1080, 2160].includes(videoTier(pair.video))) &&
      verified.some(source => source.cachedDebridVideo && source.tracks.some(track =>
        track.codec_type === 'video' && [1080, 2160].includes(resolution(track)) && supportedVideoCodec(track)))) {
    const audio = await vodAudio(type, id, settings, deadline);
    if (audio.length) {
      pairs = rank([...verified, ...audio], settings.language, type, officialTitle, id);
      onProgress?.(pairs);
    }
  }
  const groupByHost = new Map(queues.map(queue => [queue.host, groupOf(queue.role)]));
  if (pairs.length && !verified.some(source => groupByHost.get(source.addonHost) === 'audio')) {
    console.warn('[fontes] grupo de áudio sem resultado: pares montados com as fontes de vídeo (fallback)');
  }
  if (pairs.length === 0) {
    const audioDiag = verified.flatMap(source =>
      source.tracks.filter(track => track.codec_type === 'audio')
        .map(track => audioLanguage(track) + '(p' + audioPriority(track, settings.language) + ')'));
    console.log('[audio-diag] %s %s: verified=%d; audioTracks=%s', type, id, verified.length, audioDiag.join(', '));
  }
  console.log('[busca] %s %s: %d resultados, %d sem cache confirmado, %d sondados, %d pendentes ao encerrar, %d pares, %d ms; falhas: %s',
    type, id, received, rejectedCache, verified.length, active, pairs.length, Date.now() - started,
    JSON.stringify(Object.fromEntries(failures)));
  return pairs;
}

const pause = ms => new Promise(resolve => setTimeout(resolve, ms));

function mediaInput(source, offset, preservePreroll = false) {
  const remote = /^https?:\/\//i.test(source.url);
  const reconnect = remote ? [
    '-reconnect', '1', '-reconnect_streamed', '1', '-reconnect_at_eof', '0', '-reconnect_delay_max', '5'
  ] : [];
  return [...inputOptions(1000000, 1000000, remote ? 15000000 : 10000000), ...reconnect,
    ...tlsInputOptions(source.url), ...ffHeaders(source.headers), '-fflags', '+genpts',
    '-ss', offset.toFixed(3), ...(preservePreroll ? ['-noaccurate_seek'] : []), '-i', source.url];
}

async function remuxStart(source, track, requested, signal) {
  const { stdout } = await exec(ffprobe, ['-v', 'error', ...inputOptions(1000000, 1000000),
    ...tlsInputOptions(source.url), ...ffHeaders(source.headers), '-select_streams', String(track.index),
    '-read_intervals', requested.toFixed(3) + '%+#1', '-show_packets', '-show_format',
    '-show_entries', 'packet=pts_time,flags:format=start_time', '-of', 'json', source.url],
  { signal, timeout: 8000, maxBuffer: 128 * 1024, windowsHide: true });
  const { packets, format } = JSON.parse(stdout);
  const pts = Number(packets?.[0]?.pts_time);
  if (!Number.isFinite(pts) || !packets[0].flags?.includes('K')) throw new Error('Quadro-chave indisponivel para remux.');
  return Math.max(0, pts - (Number(format?.start_time) || 0));
}

async function prepareAudio(job, audio, offset) {
  const key = createHash('sha256').update(JSON.stringify([
    audio.source.url, audio.source.headers, audio.track.index, offset
  ])).digest('hex').slice(0, 24);
  const cached = job.localAudio.get(key);
  if (cached) {
    await cached.ready;
    return cached;
  }

  const path = join(job.directory, 'audio-' + key + '.mka');
  const source = await resolveMedia(audio.source, job.controller.signal);
  const maxBytes = 512 * 1024 * 1024;
  const child = spawn(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-xerror', '-nostdin', '-y',
    ...mediaInput(source, offset), '-map', '0:' + audio.track.index,
    ...(offset ? ['-c:a', 'aac', '-b:a', '192k', '-ac', '2', '-ar', '48000'] : ['-c:a', 'copy']),
    '-live', '1', '-cluster_time_limit', '0', '-flush_packets', '1',
    '-fs', String(maxBytes), '-progress', 'pipe:1', '-f', 'matroska', path],
  { signal: job.controller.signal, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] });
  createInterface({ input: child.stderr }).on('line', line => mediaLog('ffmpeg audio', line));
  let audioErrors = '';
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', chunk => { audioErrors = (audioErrors + chunk).slice(-4096); });
  const capture = { path, child, ended: false, error: null };
  job.localAudio.set(key, capture);
  capture.ready = new Promise((resolve, reject) => {
    const initialBufferTimeout = setTimeout(() => {
      capture.error = new Error('Sem buffer inicial de áudio em 100 s');
      child.kill();
    }, 100000);
    const progress = createInterface({ input: child.stdout });
    progress.on('line', line => {
      const match = /^out_time_(?:us|ms)=(\d+)$/.exec(line);
      if (match && Number(match[1]) >= 15000000) {
        clearTimeout(initialBufferTimeout);
        resolve();
      }
    });
    capture.done = new Promise(done => {
      child.once('error', error => { capture.error = error; });
      child.once('close', async (code, signal) => {
        clearTimeout(initialBufferTimeout);
        try {
          const size = (await stat(path)).size;
          if (code !== 0 || size === 0 || size >= maxBytes) throw new Error('Extração de áudio incompleta');
          resolve(); // Clips shorter than the initial buffer can play once complete.
        } catch (error) {
          capture.error ||= Object.assign(error, { stderr: audioErrors });
          if (!job.controller.signal.aborted && !capture.stopped) {
            console.warn('[play] áudio %s/%s incompleto (saída %s, sinal %s)', job.type, job.id, code, signal);
            if (!expireAudioLink(job, audio, capture.error)) quarantine(audio.source.url, 'extração de áudio');
          }
          reject(capture.error);
          job.localAudio.delete(key);
        } finally {
          capture.ended = true;
          done();
        }
      });
    });
  });
  await capture.ready;
  return capture;
}

async function* readGrowingAudio(capture, signal) {
  const file = await open(capture.path, 'r');
  let offset = 0;
  try {
    while (!signal.aborted) {
      const ended = capture.ended;
      const buffer = Buffer.allocUnsafe(64 * 1024);
      const { bytesRead } = await file.read(buffer, 0, buffer.length, offset);
      if (bytesRead) {
        offset += bytesRead;
        yield buffer.subarray(0, bytesRead);
      } else if (ended) {
        if (capture.error) throw capture.error;
        return;
      } else {
        await pause(75);
      }
    }
  } finally {
    await file.close();
  }
}

const syncCachePath = join(dataDir, 'audio-sync-cache.json');
const syncCache = new Map();
const syncCacheLimit = 2000;
const syncWindowMarker = 'wide-window-v8';
const syncSampleSeconds = 25;
const syncPcmRate = 8000;
const syncAnalysisTimeoutMs = 60000;
const syncMaxLag = 300;
const syncInflight = new Map();
const syncMeasured = new Set();
let syncCacheWrite = Promise.resolve();
let syncAnalysisTail = Promise.resolve();

function persistSyncCache() {
  const temporary = syncCachePath + '.tmp';
  syncCacheWrite = syncCacheWrite.then(async () => {
    await writeFile(temporary, JSON.stringify([[syncWindowMarker, true], ...syncCache]), { mode: 0o600 });
    await rename(temporary, syncCachePath);
  }).catch(error => console.warn('[sync] cache: %s', error.code || error.name));
  return syncCacheWrite;
}

try {
  if ((await stat(syncCachePath)).size <= 512 * 1024) {
    const entries = JSON.parse(await readFile(syncCachePath, 'utf8'));
    if (Array.isArray(entries)) {
      const wideWindow = entries.some(entry => Array.isArray(entry) && entry[0] === syncWindowMarker && entry[1] === true);
      for (const entry of entries.filter(entry => Array.isArray(entry) && entry[0] !== syncWindowMarker).slice(-syncCacheLimit)) {
        const [key, offset] = entry;
        if (/^[a-f0-9]{64}$/.test(key) && Number.isFinite(offset) && Math.abs(offset) <= syncMaxLag / 20 &&
            (wideWindow || offset !== 0)) syncCache.set(key, offset);
      }
      if (!wideWindow) await persistSyncCache();
    }
  }
} catch (error) {
  if (error.code !== 'ENOENT') console.warn('[sync] cache ignorado: %s', error.code || error.name);
}

function soundEnvelope(pcm) {
  const frameBytes = syncPcmRate / 20 * 2; // 50 ms of mono PCM16.
  const envelope = [];
  let sum = 0, squares = 0;
  for (let start = 0; start + frameBytes <= pcm.length; start += frameBytes) {
    let energy = 0;
    for (let i = start; i < start + frameBytes; i += 2) energy += pcm.readInt16LE(i) ** 2;
    const level = Math.log1p(energy / (frameBytes / 2));
    envelope.push(level);
    sum += level;
    squares += level * level;
  }
  if (!envelope.length) return [];
  const mean = sum / envelope.length;
  const variance = squares / envelope.length - mean * mean;
  if (variance < 0.01) return [];
  const scale = 1 / Math.sqrt(variance);
  let previous = (envelope[0] - mean) * scale;
  envelope[0] = 0;
  for (let i = 1; i < envelope.length; i++) {
    const current = (envelope[i] - mean) * scale;
    envelope[i] = 0.65 * Math.max(0, current - previous) + 0.35 * current;
    previous = current;
  }
  return envelope;
}

function rawEnergyEnvelope(pcm) {
  const frameBytes = syncPcmRate / 20 * 2;
  const env = [];
  for (let start = 0; start + frameBytes <= pcm.length; start += frameBytes) {
    let energy = 0;
    for (let i = start; i < start + frameBytes; i += 2) energy += pcm.readInt16LE(i) ** 2;
    env.push(Math.log1p(energy / (frameBytes / 2)));
  }
  return env;
}

function onsetStrengthEnvelope(pcm) {
  const energy = rawEnergyEnvelope(pcm);
  if (energy.length < 4) return energy;
  const strength = [0];
  for (let i = 1; i < energy.length; i++) {
    const diff = energy[i] - energy[i - 1];
    strength.push(diff > 0 ? diff : 0);
  }
  // suavizacao leve (media movel de 3 frames) para reduzir ruido de quantizacao
  const out = [];
  for (let i = 0; i < strength.length; i++) {
    let s = 0, c = 0;
    for (let j = Math.max(0, i - 1); j <= Math.min(strength.length - 1, i + 1); j++) { s += strength[j]; c++; }
    out.push(s / c);
  }
  return out;
}

function normalizeEnvelope(env) {
  const n = env.length;
  if (n < 4) return null;
  let sum = 0;
  for (let i = 0; i < n; i++) sum += env[i];
  const mean = sum / n;
  let sq = 0;
  for (let i = 0; i < n; i++) { const d = env[i] - mean; sq += d * d; }
  const std = Math.sqrt(sq / n);
  if (std < 1e-6) return null;
  const out = new Array(n);
  for (let i = 0; i < n; i++) out[i] = (env[i] - mean) / std;
  return out;
}

function firstSpeechOnsetSeconds(pcm) {
  const env = rawEnergyEnvelope(pcm);
  if (env.length < 4) return null;
  const noise = env.slice(0, Math.min(5, env.length)).reduce((a, b) => a + b, 0) / Math.min(5, env.length);
  const thr = noise + 2.0;
  for (let i = 0; i < env.length - 1; i++) {
    if (env[i] > thr && env[i + 1] > thr) return i / 20;
  }
  return null;
}

function pearsonBestLag(ref, dub, maxLag) {
  let best = { lag: 0, score: -1 };
  let second = { lag: 0, score: -1 };
  for (let lag = -maxLag; lag <= maxLag; lag++) {
    let a = 0, b = 0, aa = 0, bb = 0, ab = 0, n = 0;
    const first = Math.max(0, -lag);
    const end = Math.min(ref.length, dub.length - lag);
    for (let i = first; i < end; i++) {
      const x = ref[i], y = dub[i + lag];
      a += x; b += y; aa += x * x; bb += y * y; ab += x * y; n++;
    }
    if (n < 30) continue;
    const varA = aa - a * a / n;
    const varB = bb - b * b / n;
    if (varA < 1e-9 || varB < 1e-9) continue;
    const score = (ab - a * b / n) / Math.sqrt(varA * varB);
    if (score > best.score) { second = best; best = { lag, score }; }
    else if (score > second.score) second = { lag, score };
  }
  return { best, second };
}

function segmentBestLag(refSeg, dubSeg, maxLag) {
  const r = normalizeEnvelope(refSeg);
  const d = normalizeEnvelope(dubSeg);
  if (!r || !d) return null;
  const { best, second } = pearsonBestLag(r, d, maxLag);
  if (best.score < 0.15) return null;
  if (best.score - second.score < 0.05) return null;
  return { lag: best.lag, score: best.score, secondScore: second.score };
}

function globalAudioOffset(refPcm, dubPcm) {
  const maxLag = 300; // 15 s em frames de 50 ms
  const refOnset = onsetStrengthEnvelope(refPcm);
  const dubOnset = onsetStrengthEnvelope(dubPcm);
  // 1) Votacao por segmentos de 15 s (primeiros 45 s): mais robusto que um
  //    unico pico global, porque exige concordancia entre trechos distintos.
  const segLags = [];
  const segScores = [];
  const segLen = 300;
  const numSegs = Math.min(3, Math.floor(Math.min(refOnset.length, dubOnset.length) / segLen));
  for (let s = 0; s < numSegs; s++) {
    const start = s * segLen;
    const r = segmentBestLag(refOnset.slice(start, start + segLen), dubOnset.slice(start, start + segLen), maxLag);
    if (r) { segLags.push(r.lag); segScores.push(r.score); }
  }
  if (segLags.length >= 2) {
    const voted = consensusOffset(segLags);
    if (voted !== null) {
      console.log('[sync-global] onset-strength segmentos: lags=%s voted=%ss', JSON.stringify(segLags), voted.toFixed(2));
      return { lagSeconds: voted, score: Math.max(...segScores), secondScore: 0, bestLag: Math.round(voted * 20) };
    }
  }
  // 2) Correlacao global do sinal de onset strength inteiro.
  const refOnsetN = normalizeEnvelope(refOnset);
  const dubOnsetN = normalizeEnvelope(dubOnset);
  if (refOnsetN && dubOnsetN && refOnsetN.length >= 100 && dubOnsetN.length >= 100) {
    const { best, second } = pearsonBestLag(refOnsetN, dubOnsetN, maxLag);
    if (best.score >= 0.15 && best.score - second.score >= 0.05) {
      console.log('[sync-global] onset-strength global: lag=%d score=%s 2nd=%s', best.lag, best.score.toFixed(3), second.score.toFixed(3));
      return { lagSeconds: -best.lag / 20, score: best.score, secondScore: second.score, bestLag: best.lag };
    }
  }
  // 3) Fallback: envelope de energia bruta (metodo original), limiares relaxados.
  const refEnergyN = normalizeEnvelope(rawEnergyEnvelope(refPcm));
  const dubEnergyN = normalizeEnvelope(rawEnergyEnvelope(dubPcm));
  if (refEnergyN && dubEnergyN && refEnergyN.length >= 100 && dubEnergyN.length >= 100) {
    const { best, second } = pearsonBestLag(refEnergyN, dubEnergyN, maxLag);
    if (best.score >= 0.10 && best.score - second.score >= 0.03) {
      console.log('[sync-global] energia global: lag=%d score=%s 2nd=%s', best.lag, best.score.toFixed(3), second.score.toFixed(3));
      return { lagSeconds: -best.lag / 20, score: best.score, secondScore: second.score, bestLag: best.lag };
    }
  }
  console.log('[sync-global] sem correlacao confiavel (onset-strength + energia)');
  return null;
}

function sampleAudioOffset(reference, dub) {
  const minimumFrames = syncSampleSeconds * 20 - 10;
  if (reference.length < minimumFrames || dub.length < minimumFrames) return null;
  const scores = [];
  for (let lag = -syncMaxLag; lag <= syncMaxLag; lag++) {
    let a = 0, b = 0, aa = 0, bb = 0, ab = 0;
    const first = Math.max(0, -lag);
    const end = Math.min(reference.length, dub.length - lag);
    const count = end - first;
    if (count < 120) continue;
    for (let i = first; i < end; i++) {
      const x = reference[i], y = dub[i + lag];
      a += x; b += y; aa += x * x; bb += y * y; ab += x * y;
    }
    const varianceA = aa - a * a / count;
    const varianceB = bb - b * b / count;
    if (varianceA < count * 0.01 || varianceB < count * 0.01) continue;
    const score = (ab - a * b / count) / Math.sqrt(varianceA * varianceB);
    if (score >= (count < 240 ? 0.40 : 0.25)) scores.push({ lag, score });
  }
  scores.sort((a, b) => b.score - a.score);
  const best = scores[0];
  if (!best || best.score < 0.25 || best.score - (scores.find(v => Math.abs(v.lag - best.lag) > 3)?.score || 0) < 0.03) return null;
  return -best.lag;
}

function consensusOffset(samples) {
  const ordered = samples.filter(Number.isInteger).sort((a, b) => a - b);
  let group = [];
  for (const first of ordered) {
    const cluster = ordered.filter(lag => lag >= first && lag - first <= 5);
    if (cluster.length > group.length) group = cluster;
  }
  if (group.length < 2) return null;
  const middle = Math.floor(group.length / 2);
  return Math.round((group[middle] + group[Math.floor((group.length - 1) / 2)]) / 2) / 20;
}

async function syncPcmRaw(media, track, start, signal, seconds = syncSampleSeconds) {
  const { stdout } = await exec(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-nostdin',
    ...inputOptions(1000000, 1000000, 2000000), ...tlsInputOptions(media.url), ...ffHeaders(media.headers),
    '-ss', start.toFixed(3), '-i', media.url, '-map', '0:' + track.index,
    '-t', String(seconds), '-af', 'highpass=f=300,lowpass=f=3000,aresample=' + syncPcmRate,
    '-ac', '1', '-ar', String(syncPcmRate), '-f', 's16le', 'pipe:1'],
  { signal, encoding: 'buffer', maxBuffer: 2 * 1024 * 1024, windowsHide: true });
  return stdout;
}

async function syncPcm(media, track, start, signal) {
  return soundEnvelope(await syncPcmRaw(media, track, start, signal));
}

async function measurePairSync(video, audio, reference, duration) {
  const controller = new AbortController();
  const signalTimer = setTimeout(() => controller.abort(new Error('sync timeout')), syncAnalysisTimeoutMs);
  const signal = controller.signal;
  const key = createHash('sha256').update(JSON.stringify(['voice-band-300-3000-global-v3', probeCacheKey(video.source), reference.index,
    probeCacheKey(audio.source), audio.track.index])).digest('hex');
  const audioDuration = Number(audio.track?.duration ?? audio.source?.duration);
  const baseDurationFallback = Number.isFinite(audioDuration) && audioDuration > 0
    ? audioDuration - duration : 0;
  let onsetValid = false;
  let onsetCorrection = -0.7;
  let durationFallback = Number.isFinite(audioDuration) && audioDuration > 0
    ? Math.max(-syncMaxLag / 20, Math.min(syncMaxLag / 20, baseDurationFallback - 0.7)) : 0;
  try {
    const [original, dub] = await Promise.all([resolveMedia(video.source, signal),
      video.source === audio.source ? undefined : resolveMedia(audio.source, signal)]);
    // Correlacao global de envelopes de energia (primeiros 30s) para estimar o
    // deslocamento real entre a faixa de referencia e a dublagem.
    let globalResult = null;
    try {
      const globalController = new AbortController();
      const globalTimer = setTimeout(() => globalController.abort(new Error('global timeout')), 45000);
      const globalSignal = globalController.signal;
      const [gRefPcm, gDubPcm] = await Promise.all([
        syncPcmRaw(original, reference, 0, globalSignal, 45),
        syncPcmRaw(dub || original, audio.track, 0, globalSignal, 45),
      ]);
      clearTimeout(globalTimer);
      globalResult = globalAudioOffset(gRefPcm, gDubPcm);
      if (globalResult) {
        console.log('[sync-global] %s/%s ref=%d lag=%ss score=%s (2nd=%s)', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index, globalResult.lagSeconds.toFixed(2), globalResult.score.toFixed(3), globalResult.secondScore.toFixed(3));
      } else {
        console.log('[sync-global] %s/%s ref=%d sem correlacao confiavel', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index);
      }
    } catch (e) {
      console.log('[sync-global] %s/%s ref=%d falhou (name=%s code=%s msg=%s)', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index, e?.name, e?.code, e?.message || e);
    }
    // Alinhamento por inicio de fala (onset): mede a diferenca de silencio inicial
    // entre a faixa de referencia (idioma original) e a dublagem PT-BR.
    try {
      const onsetController = new AbortController();
      const onsetTimer = setTimeout(() => onsetController.abort(new Error('onset timeout')), 15000);
      const onsetSignal = onsetController.signal;
      const [refPcm, dubPcm] = await Promise.all([
        syncPcmRaw(original, reference, 0, onsetSignal, 10),
        syncPcmRaw(dub || original, audio.track, 0, onsetSignal, 10),
      ]);
      clearTimeout(onsetTimer);
      const refOnset = firstSpeechOnsetSeconds(refPcm);
      const dubOnset = firstSpeechOnsetSeconds(dubPcm);
      if (refOnset !== null && dubOnset !== null) {
        const candidate = refOnset - dubOnset;
        if (Math.abs(candidate) <= 2.0) {
          onsetCorrection = candidate;
          onsetValid = true;
          console.log('[sync-onset] %s/%s ref=%d refOnset=%ss dubOnset=%ss correcao=%ss (usado)', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index, refOnset.toFixed(2), dubOnset.toFixed(2), onsetCorrection.toFixed(2));
        } else {
          onsetCorrection = -0.7;
          onsetValid = false;
          console.log('[sync-onset] %s/%s ref=%d refOnset=%ss dubOnset=%ss correcao=%ss descartada (>2s, intro?) -> empirico %ss', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index, refOnset.toFixed(2), dubOnset.toFixed(2), candidate.toFixed(2), onsetCorrection.toFixed(1));
        }
      } else {
        onsetCorrection = -0.7;
        onsetValid = false;
        console.log('[sync-onset] %s/%s ref=%d onset indisponivel (ref=%s dub=%s) -> correcao empirica %ss', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index, refOnset, dubOnset, onsetCorrection.toFixed(1));
      }
    } catch (e) {
      onsetCorrection = -0.7;
      onsetValid = false;
      console.log('[sync-onset] %s/%s ref=%d falhou (%s) -> correcao empirica %ss', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index, e?.message || e, onsetCorrection.toFixed(1));
    }
    if (baseDurationFallback >= 0) {
      durationFallback = Math.max(-syncMaxLag / 20, Math.min(syncMaxLag / 20, baseDurationFallback + onsetCorrection));
    } else {
      durationFallback = onsetValid
        ? Math.max(0, Math.min(syncMaxLag / 20, onsetCorrection))
        : 0;
    }
    const samples = await Promise.all([0.10, 0.25, 0.45, 0.65, 0.80].map(async fraction => {
      try {
        const start = Math.min(duration - syncSampleSeconds, Math.max(0, duration * fraction - syncSampleSeconds / 2));
        const [a, b] = await Promise.all([syncPcm(original, reference, start, signal),
          syncPcm(dub || original, audio.track, start, signal)]);
        return sampleAudioOffset(a, b);
      } catch { return null; }
    }));
    console.log('[sync-samples] %s/%s ref=%d samples=%s', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index, JSON.stringify(samples));
    const consensus = consensusOffset(samples);
    if (consensus !== null) { syncMeasured.add(key); console.log('[sync] %s/%s ref=%d medido=%ss (fallback seria %ss)', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index, consensus, durationFallback.toFixed(1)); return consensus; }
    if (globalResult) {
      const g = Math.max(-syncMaxLag / 20, Math.min(syncMaxLag / 20, globalResult.lagSeconds));
      if (Math.abs(g) > 0.3) {
        syncMeasured.add(key);
        console.log('[sync] %s/%s ref=%d global=%ss (fallback seria %ss)', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index, g.toFixed(2), durationFallback.toFixed(1));
        return g;
      }
    }
    console.log('[sync] %s/%s ref=%d sem consenso -> fallback=%ss', video.source?.addonHost || '?', audio.source?.addonHost || '?', reference.index, durationFallback.toFixed(1));
    if (onsetValid) return Math.abs(durationFallback) > 0.3 ? durationFallback : 0;
    if (baseDurationFallback < 0) return 0;
    return Math.abs(durationFallback) > 2.5 ? durationFallback : 0;
  } catch {
    if (globalResult) {
      const g = Math.max(-syncMaxLag / 20, Math.min(syncMaxLag / 20, globalResult.lagSeconds));
      if (Math.abs(g) > 0.3) return g;
    }
    if (onsetValid) return Math.abs(durationFallback) > 0.3 ? durationFallback : 0;
    if (baseDurationFallback < 0) return 0;
    return Math.abs(durationFallback) > 2.5 ? durationFallback : 0;
  } finally {
    clearTimeout(signalTimer);
  }
}

function audioAdjustment(job, { video, audio, duration }) {
  const manual = job.sourceOffsets.get(audio.source.addonManifest) || 0;
  if (manual || job.audioOffsetSeconds) return job.audioOffsetSeconds + manual;
  const audioDuration = Number(audio.track?.duration ?? audio.source?.duration);
  const rawBase = Number.isFinite(audioDuration) && audioDuration > 0 ? audioDuration - duration : 0;
  const durationFallback = rawBase < 0 ? 0 : (Number.isFinite(audioDuration) && audioDuration > 0
    ? Math.max(-syncMaxLag / 20, Math.min(syncMaxLag / 20, rawBase - 0.7)) : 0);
  if (video.source === audio.source || !Number.isFinite(duration) || duration < syncSampleSeconds) return 0;
  const originals = originalAudioTracks(video, audio).filter(track => !track.disposition?.comment);
  const reference = originals.find(track => audioLanguage(track) !== audioLanguage(audio.track)) || originals[0];
  if (!reference) return Math.abs(durationFallback) > 2.5 ? durationFallback : 0;
  const key = createHash('sha256').update(JSON.stringify(['voice-band-300-3000-global-v3', probeCacheKey(video.source), reference.index,
    probeCacheKey(audio.source), audio.track.index])).digest('hex');
  if (syncCache.has(key)) {
    const cached = syncCache.get(key);
    if (cached === 0 && Math.abs(durationFallback) > 2.5) syncCache.delete(key);
    else return cached;
  }
  job.syncOffsets ??= new Map();
  if (job.syncOffsets.has(key)) return job.syncOffsets.get(key);
  let result = syncInflight.get(key);
  if (!result) {
    result = syncAnalysisTail.then(() => job.controller.signal.aborted ? null : measurePairSync(video, audio, reference, duration)).then(offset => {
      if (offset === null) return 0;
      if (syncMeasured.has(key)) {
        syncCache.set(key, offset);
        if (syncCache.size > syncCacheLimit) syncCache.delete(syncCache.keys().next().value);
        persistSyncCache();
      }
      return offset;
    }).finally(() => {
      syncInflight.delete(key);
    });
    syncAnalysisTail = result.catch(() => {});
    syncInflight.set(key, result);
  }
  job.syncOffsets.set(key, result);
  return result;
}

function muxAudioOptions(track, adjustment, accurateSeek, lockClock = true, timestampShift = 0) {
  const filters = [];
  const trim = Math.max(0, -adjustment);
  const delay = Math.max(0, adjustment);
  if (trim > 0) filters.push('atrim=start=' + trim.toFixed(3), 'asetpts=PTS-STARTPTS');
  if (delay > 0) {
    const milliseconds = Math.round(delay * 1000);
    filters.push('adelay=' + Array(Math.max(2, track.channels || 2)).fill(milliseconds).join('|'));
  }
  if (lockClock) filters.push('asetpts=PTS-STARTPTS', 'aresample=async=1:min_hard_comp=0.100000:first_pts=0');
  if (timestampShift) filters.push('asetpts=PTS+(' + timestampShift.toFixed(3) + ')/TB');
  const compatible = track.codec_name === 'aac' && track.profile === 'LC' &&
    track.channels === 2 && [44100, 48000].includes(Number(track.sample_rate));
  if (!accurateSeek && !filters.length && compatible) return ['-c:a:0', 'copy'];
  return [...(filters.length ? ['-filter:a:0', filters.join(',')] : []),
    '-c:a:0', 'aac', '-b:a:0', '192k', '-ac:a:0', '2', '-ar:a:0', '48000'];
}

function subtitleTracks(source) {
  return source.tracks.filter(track => track.codec_type === 'subtitle' &&
    ['subrip', 'ass', 'ssa', 'webvtt', 'mov_text', 'text'].includes(track.codec_name));
}

function subtitleName(track) {
  return String(track.tags?.title || track.tags?.language || ('Legenda ' + (track.index + 1)))
    .replace(/["\r\n\x00-\x1f]/g, ' ').slice(0, 100);
}

function originalAudioTracks(video, audio) {
  return video.source.tracks.filter(track => track.codec_type === 'audio' &&
    (video.source !== audio.source || track.index !== audio.track.index));
}

function originalAudioOptions(originals) {
  return originals.flatMap((track, i) => {
    const specifier = ':a:' + (i + 1);
    return ['-map', '0:' + track.index, '-c' + specifier, 'aac', '-b' + specifier, '192k',
      '-ac' + specifier, '2', '-ar' + specifier, '48000', '-disposition' + specifier, '0',
      '-metadata:s' + specifier, 'language=' + muxTrackLanguage(track)];
  });
}

function audioRenditions(originals, selected) {
  if (!originals.length) return [];
  const primary = audioLanguage(selected);
  return [{ language: primary, name: audioLanguageName(primary) }, ...originals.map((track, index) => {
    const language = audioLanguage(track);
    const title = track.tags?.title || audioLanguageName(language);
    const name = String(title).replace(/["\x00-\x1f\x7f]/g, ' ').trim().slice(0, 80) || 'Original';
    return { language, name: name + ' (' + (index + 1) + ')' };
  })];
}

async function mux(job, combination, generation) {
  const { video, audio, duration } = combination;
  const requestedOffset = job.seconds;
  const directSeek = requestedOffset > 0 && job.forceDirectRemux;
  let offset = requestedOffset;
  const initial = !job.ready;
  const adjustment = await Promise.race([
    audioAdjustment(job, combination),
    new Promise(resolve => setTimeout(() => resolve(0), 2000))
  ]);
  if (adjustment === 0) console.log('[play] sync nao concluida em 2s; iniciando com offset 0 (cache sera preenchido em background)');
  console.log('[play] %s/%s fonte %d adjustment=%ss (video=%ss audio=%ss)', job.type, job.id, generation + 1,
    Number(adjustment).toFixed(2), Number(duration).toFixed(1), Number(audio.track?.duration ?? audio.source?.duration).toFixed(1));
  const originals = job.audioMode !== 'all' ? [] : originalAudioTracks(video, audio);
  const renditions = audioRenditions(originals, audio.track);
  if (!initial && JSON.stringify(job.renditions) !== JSON.stringify(renditions)) return false;
  let sameInput = video.source === audio.source;
  let muxAdjustment = adjustment;
  let inputs;
  let localAudio;
  try {
    const remoteVideo = await resolveMedia(video.source, job.controller.signal);
    if (directSeek) offset = await remuxStart(remoteVideo, video.track, requestedOffset, job.controller.signal);
    if (directSeek || (offset && adjustment)) sameInput = false;
    if (!sameInput) {
      try {
        const audioOffset = offset ? Math.max(0, offset - adjustment) : 0;
        if (offset) muxAdjustment = Math.max(0, adjustment - offset);
        localAudio = await prepareAudio(job, audio, audioOffset);
      } catch (error) {
        if (!job.controller.signal.aborted && !job.failedAudio?.has(probeCacheKey(audio.source)) &&
            !expireAudioLink(job, audio, error) && !isQuarantined(audio.source.url)) {
          quarantine(audio.source.url, 'extração de áudio');
        }
        throw error;
      }
    }
    inputs = mediaInput(remoteVideo, requestedOffset, directSeek);
    if (localAudio) {
      inputs.push('-protocol_whitelist', 'pipe', '-f', 'matroska', '-i', 'pipe:0');
    }
  } catch (error) {
    if (video.source === audio.source) expireAudioLink(job, audio, error);
    console.warn('[play] fonte %d indisponível: %s', generation + 1, failureReason(error));
    return false;
  }
  if (job.cancelled) return false;
  const prefix = 'part-' + (job.generationBase + generation) + '-';
  const list = variant => join(job.directory, 'run-' + generation + (variant === undefined ? '' : '-' + variant) + '.m3u8');
  const splitAudio = renditions.length > 0;
  // The bundled FFmpeg accepts agroup but not name/default/language in var_stream_map.
  // Serve a stable master with explicit rendition metadata across FFmpeg restarts.
  const hlsVariants = splitAudio ? ['-master_pl_name', 'master-' + generation + '.m3u8', '-var_stream_map',
    ['v:0,agroup:aud', ...renditions.map((_, i) => 'a:' + i + ',agroup:aud')].join(' ')] : [];
  const child = spawn(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-xerror', '-nostdin',
    ...inputs,
    '-map', '0:' + video.track.index, '-map', sameInput ? '0:' + audio.track.index : '1:a:0',
    // Decoding the seek pre-roll enables a frame-accurate cut between keyframes.
    ...(requestedOffset && !job.forceDirectRemux ? ['-c:v', ['hevc', 'h265', 'av1'].includes(video.track.codec_name) ? 'libx265' : 'libx264',
      '-preset', 'ultrafast', '-crf', '18', '-force_key_frames', 'expr:gte(t,n_forced*3)'] : ['-c:v', 'copy']),
    ...muxAudioOptions(audio.track, muxAdjustment, offset > 0, true, directSeek ? offset - requestedOffset : 0),
    '-disposition:a:0', 'default', '-metadata:s:a:0', 'language=' + muxTrackLanguage(audio.track), ...originalAudioOptions(originals),
    '-avoid_negative_ts', 'make_zero', '-max_muxing_queue_size', '1024', '-shortest', '-f', 'hls', '-hls_time', '3',
    '-hls_list_size', '0', '-hls_segment_type', 'mpegts', '-hls_playlist_type', 'event', '-hls_flags', 'temp_file',
    ...hlsVariants, '-hls_segment_filename', join(job.directory, prefix + (splitAudio ? '%v-' : '') + '%06d.ts'),
    list(splitAudio ? '%v' : undefined)],
  { windowsHide: true, stdio: [localAudio ? 'pipe' : 'ignore', 'ignore', 'pipe'] });
  const audioPipe = new AbortController();
  const feedingAudio = localAudio ? pipeline(Readable.from(readGrowingAudio(localAudio, audioPipe.signal)),
    child.stdin, { signal: audioPipe.signal }).catch(() => {
      if (!audioPipe.signal.aborted && localAudio.error) child.kill();
    }) : Promise.resolve();
  let failureStatus;
  let stderrTail = '';
  createInterface({ input: child.stderr }).on('line', line => mediaLog('ffmpeg HLS', line));
  child.stderr.setEncoding('utf8');
  child.stderr.on('data', chunk => {
    stderrTail = (stderrTail + chunk).slice(-2048);
    const status = mediaHttpStatus({ stderr: stderrTail });
    if ([403, 404, 410, 502].includes(status)) failureStatus ||= status;
  });
  job.child = child;
  let exitCode;
  const finished = new Promise(resolve => {
    child.once('error', () => { exitCode = -1; resolve(); });
    child.once('close', code => { exitCode = code; resolve(); });
  });
  const variants = Array.from({ length: 1 + renditions.length }, () => ({ imported: 0, pending: [], stamp: '', seconds: 0, published: 0 }));
  let lastProgress = Date.now();
  const startedAt = lastProgress;
  let published = 0;
  let startupTimedOut = false;
  let stalled = false;
  let twoSegmentsAt;
  const startupLimit = !offset && videoTier(video) === 2160 ? 10000 : 20000;
  async function readVariant(variant, path) {
    const info = await stat(path).catch(() => null);
    if (!info) return;
    const stamp = info.mtimeMs + ':' + info.size;
    if (stamp === variant.stamp) return;
    const playlist = await readFile(path, 'utf8').catch(() => '');
    if (!playlist) return;
    const entries = [...playlist.matchAll(/#EXTINF:([\d.]+),[^\r\n]*\r?\n(part-\d+-(?:\d+-)?\d+\.ts)/g)];
    for (const [, seconds, file] of entries.slice(variant.imported)) {
      const duration = Number(seconds);
      if (duration <= 0) { variant.imported++; continue; }
      const details = await stat(join(job.directory, file)).catch(() => null);
      if (!details?.isFile() || details.size === 0) break;
      variant.imported++;
      lastProgress = Date.now();
      variant.pending.push({ seconds, duration, file });
    }
    if (variant.imported >= entries.length) variant.stamp = stamp;
  }

  function publishVariant(variant, output, until = Infinity) {
    if (variant.pending.length && variant.seconds < until && !initial && !variant.published) {
      output.segments.push('#EXT-X-DISCONTINUITY');
    }
    while (variant.pending.length && variant.seconds < until) {
      const { seconds, duration, file } = variant.pending.shift();
      output.segments.push('#EXTINF:' + seconds + ',\n' + file);
      job.files.add(file);
      output.target = Math.max(output.target, Math.ceil(duration));
      variant.seconds += duration;
      variant.published++;
    }
  }

  async function importSegments() {
    await Promise.all(variants.map((variant, i) => readVariant(variant, list(splitAudio ? i : undefined))));
    const [primary, ...alternates] = variants;
    const finalSeekSegment = offset > 0 && exitCode === 0 && primary.pending.length === 1 &&
      offset + primary.pending[0].duration >= duration - 2;
    if (primary.pending.length && !primary.published && alternates.some(track => !track.pending.length)) return;
    if (!job.ready) {
      if (primary.pending.length < 2 && !finalSeekSegment) return;
      if (videoTier(video) === 2160 && primary.pending.length === 2 && exitCode === undefined) {
        twoSegmentsAt ??= Date.now();
        if (Date.now() - twoSegmentsAt < 750 && Date.now() - startedAt < startupLimit - 500) return;
      }
      job.subtitleSource = { source: video.source, duration, offset, firstSegment: primary.pending[0].file };
      job.renditions = renditions;
      job.audioPlaylists = renditions.map(() => ({ segments: [], target: 1 }));
    }
    publishVariant(primary, job);
    for (const [i, alternate] of alternates.entries()) {
      publishVariant(alternate, job.audioPlaylists[i], primary.seconds + (exitCode === 0 ? 0.25 : 0));
    }
    published = primary.published;
    job.seconds = offset + primary.seconds;
    job.ready = true;
  }
  try {
    while (exitCode === undefined && !job.cancelled && Date.now() - job.touched < sessionIdle) {
      await importSegments();
      const remaining = startupLimit - (Date.now() - startedAt);
      if (!job.ready && remaining <= 0) { startupTimedOut = true; break; }
      if (failureStatus) break;
      stalled = Date.now() - lastProgress > (variants[0].imported ? 45000 : 16000);
      if (stalled) break;
      await Promise.race([finished, pause(job.ready ? 350 : Math.min(350, remaining))]);
    }
    if (exitCode === undefined) child.kill();
    await finished;
    if (startupTimedOut) {
      if (!job.controller.signal.aborted && startupLimit === 10000) {
        quarantine(video.source.url, '4K sem dois segmentos HLS em 10 s');
      }
      return false;
    }
    if (!failureStatus || job.ready) await importSegments();
    if (failureStatus) {
      if (sameInput) expireAudioLink(job, audio, new Error('HTTP ' + failureStatus));
      console.warn('[play] FFmpeg HTTP %s na fonte %d, tentando próxima', failureStatus, generation + 1);
      return false;
    }
    const complete = published > 0 && (!initial || job.ready) &&
      (exitCode === 0 || job.seconds >= duration - 2) && job.seconds >= duration - 3;
    if (!complete && !job.cancelled) {
      const reason = /connection reset|timed out|end of file|I\/O error|broken pipe|invalid data/i.exec(stderrTail)?.[0];
      console.warn('[play] mux %s/%s fonte %d: %s/%s s; saída %s; %s', job.type, job.id, generation + 1,
        job.seconds.toFixed(2), duration.toFixed(2), exitCode,
        stalled ? 'sem segmentos novos no prazo' : reason || 'fim antes da duração esperada');
    }
    return complete;
  } finally {
    if (exitCode === undefined) child.kill();
    audioPipe.abort();
    await feedingAudio;
    if (localAudio && !localAudio.ended) {
      localAudio.stopped = true;
      localAudio.child.kill();
      await localAudio.done;
    }
    job.child = null;
  }
}

function selectFallback(pairs) {
  const perVideo = new Map();
  return pairs.filter(pair => {
    const count = perVideo.get(pair.video) || 0;
    perVideo.set(pair.video, count + 1);
    return count < 3;
  }).slice(0, 16);
}

function playbackToken(type, id, option) {
  const selector = option ? '/' + option.tier + '/' + option.videoKey : '';
  const payload = Buffer.from(type + '/' + id + selector).toString('base64url');
  const signature = createHmac('sha256', config.token).update(payload).digest('hex');
  return payload + '.' + signature;
}

function playbackIdentity(token) {
  const match = /^([\w-]{1,330})\.([a-f0-9]{64})$/.exec(token);
  if (!match) return null;
  const expected = createHmac('sha256', config.token).update(match[1]).digest();
  if (!timingSafeEqual(expected, Buffer.from(match[2], 'hex'))) return null;
  const identity = /^(movie|series)\/([\w:.-]{1,200})(?:\/(\d{1,5})\/([a-f0-9]{16}))?$/.exec(Buffer.from(match[1], 'base64url').toString());
  return identity && { type: identity[1], id: identity[2],
    tier: identity[3] === undefined ? undefined : Number(identity[3]), videoKey: identity[4] };
}

function newJob(identity, pairs = []) {
  const sourceOffsets = new Map((config.sources || []).filter(row => row.enabled && row.url &&
    Number.isFinite(row.audioOffsetSec) && Math.abs(row.audioOffsetSec) <= 2).map(row => [row.url, row.audioOffsetSec]));
  return { ...identity, clients: new Set(), audioMode: selectedAudioMode(config), forceDirectRemux: config.forceDirectRemux !== false, audioOffsetSeconds: config.audioOffsetSeconds || 0, sourceOffsets, pairs: selectFallback(pairs), segments: [], files: new Set(),
    localAudio: new Map(), controller: new AbortController(), seconds: identity.startAt || 0, target: 8, generationBase: randomBytes(5).readUIntBE(0, 5), touched: Date.now() };
}

function configuredTempDir() {
  const path = config.tempDirPath;
  return typeof path === 'string' && isAbsolute(path) ? resolve(path) : '';
}

const androidDiskReserve = 256 * 1024 * 1024;
async function requireTempSpace(directory) {
  const space = await statfs(directory);
  if (space.bavail * space.bsize < androidDiskReserve) throw new Error('Espaco interno insuficiente para HLS.');
}

async function createSessionDirectory() {
  await requireTempSpace(tmpdir());
  return mkdtemp(join(tmpdir(), 'meustreammux-' + process.pid + '-'));
}

function watchTempSpace(job) {
  let checking = false;
  return setInterval(async () => {
    if (checking || job.controller.signal.aborted) return;
    checking = true;
    try { await requireTempSpace(job.directory); }
    catch (error) {
      mediaLog('hls', error.message);
      job.cancelled = true;
      job.controller.abort();
      job.child?.kill();
    } finally { checking = false; }
  }, 1000).unref();
}

const vodSegmentSeconds = 6;
const hlsRetainedSeconds = 300;
const vodCachedChunks = Math.ceil(hlsRetainedSeconds / vodSegmentSeconds);
const vodCacheBytes = 192 * 1024 * 1024;
let vodWorkers = 0;

function initVod(job, pair) {
  if (job.forceDirectRemux || !Number.isFinite(pair?.duration) || pair.duration <= job.seconds ||
      pair.duration - job.seconds > 24 * 60 * 60) return false;
  const { video, audio, duration } = pair;
  const videoKey = videoFingerprint(video);
  const audioFallbacks = job.pairs.filter(candidate => candidate !== pair && videoFingerprint(candidate.video) === videoKey);
  job.vod = { pair, audioFallbacks, chunks: new Map(), count: Math.ceil((duration - job.seconds) / vodSegmentSeconds) };
  job.renditions = job.audioMode !== 'all' ? [] : audioRenditions(originalAudioTracks(video, audio), audio.track);
  job.subtitleSource = { source: video.source, duration, offset: job.seconds };
  job.ready = true;
  return true;
}

function vodPlaylist(job, rendition) {
  const { duration, offset } = job.subtitleSource;
  const entries = Array.from({ length: job.vod.count }, (_, index) => {
    const span = Math.min(vodSegmentSeconds, duration - offset - index * vodSegmentSeconds);
    return (index ? '#EXT-X-DISCONTINUITY\n' : '') + '#EXTINF:' + span.toFixed(3) +
      ',\nvod-' + rendition + '-' + index + '.ts';
  });
  return ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:' + vodSegmentSeconds,
    '#EXT-X-MEDIA-SEQUENCE:0', '#EXT-X-PLAYLIST-TYPE:VOD', ...entries, '#EXT-X-ENDLIST', ''].join('\n');
}

async function generateVodChunk(job, rendition, index, file) {
  await requireTempSpace(job.directory);
  const dub = rendition === (job.renditions.length ? 1 : 0);
  let failure;
  const signal = AbortSignal.any([job.controller.signal, AbortSignal.timeout(30000)]);
  for (const pair of dub ? [job.vod.pair, ...job.vod.audioFallbacks] : [job.vod.pair]) {
    if (signal.aborted) break;
    if (dub && job.failedAudio?.has(probeCacheKey(pair.audio.source))) continue;
    try { return await writeVodChunk(job, rendition, index, file, pair, signal); }
    catch (error) {
      if (dub && (rendition !== 0 || error.audioInputFailure)) expireAudioLink(job, pair.audio, error);
      failure = error;
    }
  }
  throw failure || new Error('Sessao VOD encerrada.');
}

async function writeVodChunk(job, rendition, index, file, pair, signal) {
  const { video, audio } = pair;
  const { duration, offset } = job.subtitleSource;
  const at = offset + index * vodSegmentSeconds;
  const seconds = Math.min(vodSegmentSeconds, duration - at);
  const split = job.renditions.length > 0;
  const withVideo = rendition === 0;
  const withDub = (!split && withVideo) || rendition === 1;
  const audioTrack = withDub ? audio.track : rendition > 1 ? originalAudioTracks(video, audio)[rendition - 2] : null;
  const adjustment = withDub ? (pair === job.vod.pair ? job.vod.audioAdjustment : await audioAdjustment(job, pair)) : 0;
  const audioAt = Math.max(0, at - adjustment);
  const videoMedia = withVideo || (!withDub && audioTrack) ? await resolveMedia(video.source, signal) : null;
  const inputs = videoMedia ? mediaInput(videoMedia, at) : [];
  let audioInput = 0;
  if (withDub && (!withVideo || video.source !== audio.source || audioAt !== at)) {
    audioInput = withVideo ? 1 : 0;
    const remote = video.source === audio.source && videoMedia ? videoMedia : await resolveMedia(audio.source, signal)
      .catch(error => { error.audioInputFailure = true; throw error; });
    inputs.push(...mediaInput(remote, audioAt));
  }
  const videoArgs = withVideo ? ['-map', '0:' + video.track.index, '-c:v',
    ['hevc', 'h265', 'av1'].includes(video.track.codec_name) ? 'libx265' : 'libx264',
    '-preset', 'ultrafast', '-crf', '18'] : [];
  const audioArgs = audioTrack ? ['-map', audioInput + ':' + audioTrack.index,
    ...muxAudioOptions(audioTrack, withDub ? Math.max(0, adjustment - at) : 0, true, withDub),
    '-metadata:s:a:0', 'language=' + muxTrackLanguage(audioTrack)] : [];
  const prefix = file.slice(0, -3);
  const playlist = join(job.directory, prefix + '.m3u8');
  const segment = join(job.directory, file);
  try {
    await exec(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-nostdin', '-y', ...inputs,
      ...videoArgs, ...audioArgs, '-t', seconds.toFixed(3), '-avoid_negative_ts', 'make_zero',
      '-f', 'hls', '-hls_time', String(vodSegmentSeconds + 1), '-hls_list_size', '1',
      '-hls_flags', 'temp_file+delete_segments', '-hls_segment_filename', join(job.directory, prefix + '-%d.ts'), playlist],
    { signal, timeout: 28000, maxBuffer: 256 * 1024, windowsHide: true });
    const completed = join(job.directory, prefix + '-0.ts');
    const { size } = await stat(completed);
    if (!size) throw new Error('Segmento vazio.');
    await rename(completed, segment);
    return size;
  } finally {
    await Promise.allSettled([playlist, playlist + '.tmp', join(job.directory, prefix + '-0.ts'),
      join(job.directory, prefix + '-0.ts.tmp')].map(path => rm(path, { force: true })));
  }
}

async function getVodChunk(job, rendition, index, file) {
  const chunks = job.vod.chunks;
  let entry = chunks.get(file);
  if (entry) {
    if (entry.evicting) { await entry.evicting; return getVodChunk(job, rendition, index, file); }
    chunks.delete(file);
    chunks.set(file, entry);
    entry.readers++;
  } else {
    if (vodWorkers + activeJobs >= maxStreams()) return null;
    const bytes = [...chunks.values()].reduce((sum, item) => sum + (item.bytes || 0), 0);
    if (bytes >= vodCacheBytes || chunks.size >= vodCachedChunks * (job.renditions.length + 1)) {
      const oldest = [...chunks].find(([, item]) => item.ready && !item.readers && !item.evicting);
      if (!oldest) return null;
      const [name, item] = oldest;
      item.evicting = rm(join(job.directory, name), { force: true }).finally(() => {
        item.evicting = undefined;
      });
      await item.evicting;
      chunks.delete(name);
      return getVodChunk(job, rendition, index, file);
    }
    vodWorkers++;
    entry = { readers: 1, ready: false };
    chunks.set(file, entry);
    entry.promise = generateVodChunk(job, rendition, index, file).then(bytes => { entry.bytes = bytes; entry.ready = true; }, error => {
      chunks.delete(file);
      throw error;
    }).finally(() => { vodWorkers--; });
  }
  await entry.promise;
  return entry;
}

function pruneWatchedSegments(job, file) {
  const outputs = [job, ...(job.audioPlaylists || [])];
  let playedUntil;
  for (const output of outputs) {
    let time = output.removedSeconds || 0;
    for (const entry of output.segments) {
      if (!entry.startsWith('#EXTINF:')) continue;
      const [label, name] = entry.split('\n');
      time += Number(label.slice(8, -1));
      if (name === file) { playedUntil = time; break; }
    }
    if (playedUntil !== undefined) break;
  }
  if (playedUntil === undefined) return;
  job.playedUntil = Math.max(job.playedUntil || 0, playedUntil);
  const before = job.playedUntil - hlsRetainedSeconds;
  for (const output of outputs) {
    while (output.segments.length > 2) {
      const marker = output.segments[0] === '#EXT-X-DISCONTINUITY';
      const [label, name] = output.segments[Number(marker)].split('\n');
      const end = (output.removedSeconds || 0) + Number(label.slice(8, -1));
      if (end >= before || job.segmentReaders?.has(name)) break;
      output.segments.splice(0, marker ? 2 : 1);
      output.removedSeconds = end;
      output.mediaSequence = (output.mediaSequence || 0) + 1;
      if (marker) output.discontinuitySequence = (output.discontinuitySequence || 0) + 1;
      job.files.delete(name);
      if (name !== job.subtitleSource?.firstSegment) rm(join(job.directory, name), { force: true }).catch(() => {});
    }
  }
}

async function start(job) {
  let diskMonitor;
  activeJobs++;
  try {
    const cached = searches.get(job.type + '/' + job.id);
    if (cached && cached.expiry >= Date.now()) job.pairs = playbackPairs(await cached.result, job);
    if (!job.forceDirectRemux && !job.pairs.length) {
      job.pairs = playbackPairs(await findSources(job.type, job.id, { ...config, language: job.audioMode }, 9000, false), job);
    }
    job.directory = await createSessionDirectory();
    diskMonitor = watchTempSpace(job);
    const vodPair = job.pairs.find(pairAvailable);
    if (initVod(job, vodPair)) {
      job.ready = false;
      job.vod.audioAdjustment = await audioAdjustment(job, vodPair);
      job.ready = true;
      return;
    }
    let generation = 0;
    let resumptions = 0;
    let emptyAttempts = 0;
    const active = () => !job.cancelled && Date.now() - job.touched < sessionIdle;
    async function tryPairs(pairs) {
      for (const pair of pairs) {
        if (job.ready && job.pairs.length && Math.abs(pair.duration - job.pairs[0].duration) > 5) continue;
        const audioKey = probeCacheKey(pair.audio.source);
        while (active() && pairAvailable(pair) && !job.failedAudio?.has(audioKey) && pair.duration - job.seconds >= 0.5) {
          const before = job.seconds;
          if (job.ready) {
            if (resumptions >= 30 || before >= pair.duration - 10) break;
            await pause(1500);
            if (!active() || !pairAvailable(pair)) break;
            resumptions++;
          }
          job.completed = await mux(job, pair, generation++);
          if (job.completed) return true;
          if (job.failedAudio?.has(audioKey)) break;
          const advanced = job.seconds - before;
          emptyAttempts = advanced <= 0 ? emptyAttempts + 1 : 0;
          if (emptyAttempts >= 3) {
            job.exhaustedWithoutProgress = true;
            return true;
          }
          if (advanced < 15 && (advanced > 0 || before === 0)) break;
        }
      }
      return false;
    }
    if (await tryPairs(job.pairs)) return;
    if ((!job.ready || job.failedAudio?.size) && active()) {
      const refreshed = await findSources(job.type, job.id, { ...config, language: job.audioMode }, 9000, false);
      const pairs = playbackPairs(refreshed, job);
      if (!job.pairs.length) job.pairs = pairs;
      await tryPairs(pairs);
    }
  } finally {
    clearInterval(diskMonitor);
    if (!job.vod) {
      job.controller.abort();
      await Promise.all([...job.localAudio.values()].map(capture => capture.done));
      job.ended = true;
    }
    job.pairs = [];
    activeJobs--;
  }
}

function json(res, status, value) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(value));
}

function isLocal(req) {
  return ['127.0.0.1', '::1', '::ffff:127.0.0.1'].includes(req.socket.remoteAddress) &&
    ['localhost:' + port, '127.0.0.1:' + port, '[::1]:' + port].includes(req.headers.host);
}

function isLocalPanel(req) {
  const plainIP = address => address?.replace(/^::ffff:/, '');
  return isLocal(req) || (req.headers.host === new URL(lanOrigin).host &&
    plainIP(req.socket.remoteAddress) === lan && plainIP(req.socket.localAddress) === lan);
}

function manifestURL(value) {
  const url = sourceURL(value);
  const path = url.pathname.replace(/\/+$/, '');
  url.pathname = path.endsWith('/manifest.json') ? path : path + '/manifest.json';
  return url.href;
}

function readConfiguration(input) {
  if (input.language !== undefined && !['pt-BR', 'pt-PT'].includes(input.language)) throw new Error('Selecione um idioma válido.');
  const next = { ...config, language: input.language ?? config.language };
  if (input.ptBrOnlyMode !== undefined) {
    if (typeof input.ptBrOnlyMode !== 'boolean') throw new Error('Modo PT-BR invalido.');
    next.ptBrOnlyMode = input.ptBrOnlyMode;
    next.audioMode = input.ptBrOnlyMode ? 'pt-BR' : 'all';
  }
  if (input.audioMode !== undefined) {
    if (![...exclusiveAudioModes, 'all'].includes(input.audioMode)) throw new Error('Idioma de audio invalido.');
    next.audioMode = input.audioMode;
    next.ptBrOnlyMode = input.audioMode === 'pt-BR';
  }
  if (input.tempDirPath !== undefined) {
    if (typeof input.tempDirPath !== 'string' || input.tempDirPath.length > 1024 || /[\x00-\x1f]/.test(input.tempDirPath)) {
      throw new Error('Informe uma pasta temporária válida.');
    }
    const path = input.tempDirPath.trim();
    if (path && !isAbsolute(path)) throw new Error('Use o caminho absoluto da pasta temporária.');
    next.tempDirPath = path ? resolve(path) : '';
  }
  if (input.forceDirectRemux !== undefined) {
    if (typeof input.forceDirectRemux !== 'boolean') throw new Error('Informe uma opção válida de remux.');
    next.forceDirectRemux = input.forceDirectRemux;
  }
  if (input.maxConcurrentStreams !== undefined) {
    if (![2, 4, 6].includes(input.maxConcurrentStreams)) throw new Error('Selecione 2, 4 ou 6 telas simultâneas.');
    next.maxConcurrentStreams = input.maxConcurrentStreams;
  }
  if (input.vodM3u !== undefined) {
    if (typeof input.vodM3u !== 'string' || input.vodM3u.length > 8192) throw new Error('URL M3U inválida.');
    const vod = input.vodM3u.trim();
    next.vodM3u = vod ? sourceURL(vod).href : '';
  }
  if (input.audioOffsetSeconds !== undefined) {
    const offset = input.audioOffsetSeconds;
    if (!Number.isFinite(offset) || Math.abs(offset) > 2) throw new Error('O ajuste de áudio deve estar entre -2 e +2 segundos.');
    next.audioOffsetSeconds = Math.round(offset * 1000) / 1000;
  }
  if (Array.isArray(input.sources)) {
    if (input.sources.length > 16) throw new Error('Use até 16 linhas de fontes.');
    next.sources = input.sources.map(source => {
      if (!source || typeof source.url !== 'string' || typeof source.enabled !== 'boolean') {
        throw new Error('Fonte inválida.');
      }
      const value = source.url.trim();
      const id = String(source.id || '').slice(0, 60);
      const url = value ? manifestURL(value) : '';
      const previous = config.sources?.find(row => row.id === id && row.url === url);
      const offset = source.audioOffsetSec ?? previous?.audioOffsetSec ?? 0;
      if (!Number.isFinite(offset) || Math.abs(offset) > 2) throw new Error('O ajuste de áudio da fonte deve estar entre -2 e +2 segundos.');
      const role = ['video', 'audio'].includes(source.role) ? source.role : 'auto';
      return { id, name: String(source.name || '').trim().slice(0, 100), url, enabled: source.enabled, role,
        audioOffsetSec: Math.round(offset * 1000) / 1000 };
    });
    const active = next.sources.filter(source => source.enabled && source.url).map(source => source.url);
    next.addons = [...new Set([...config.addons.filter(url => active.includes(url)), ...active])];
    const profile = input.profile;
    if (!profile || !['default', '4k', '1080p'].includes(profile.mode) ||
        (profile.maxGB !== null && (!Number.isFinite(profile.maxGB) || profile.maxGB <= 0))) {
      throw new Error('Perfil ou tamanho máximo inválido.');
    }
    next.profile = profile;
  } else {
    if (!Array.isArray(input.addons) || !input.addons.length || input.addons.length > 12) {
      throw new Error('Informe de 1 a 12 addons.');
    }
    next.addons = [...new Set(input.addons.map(manifestURL))];
    delete next.sources;
  }
  if (next.addons.length > 12) throw new Error('Ative até 12 fontes.');
  return next;
}

function visiblePairs(pairs, profile) {
  if (!profile || (profile.mode === 'default' && profile.maxGB === null)) return pairs;
  return pairs.filter(pair => {
    const tier = videoTier(pair.video);
    if ((profile.mode === '4k' && tier !== 2160) || (profile.mode === '1080p' && tier !== 1080)) return false;
    const { displaySize, label } = pair.video.source;
    const bytes = displaySize || displaySizeFromAddon(label);
    return profile.maxGB === null || (bytes > 0 && bytes <= profile.maxGB * 1e9);
  });
}

function profileFallbackPairs(pairs, profile) {
  if (!profile || profile.mode === 'default') return [];
  return visiblePairs(pairs, { mode: 'default', maxGB: profile.maxGB });
}

function televisionStream(option, origin, type, id) {
  const { pair, tier } = option;
  const quality = tier === 2160 ? '4K' : tier + 'p';
  const { source, track } = pair.video;
  const label = source.release || source.label || '';
  const hdr10 = /\bhdr[\s._-]?10\b/i.test(label) ||
    (track.color_transfer === 'smpte2084' && !dolbyVisionLabel.test(label));
  const sdr = /\bsdr\b/i.test(label) ||
    ['bt709', 'smpte170m', 'bt2020-10', 'bt2020-12'].includes(track.color_transfer);
  const format = tier === 2160 ? (hdr10 ? ' HDR10' : sdr ? ' SDR' : '') : '';
  const size = sizeLabel(source.displaySize || displaySizeFromAddon(source.label || ''));
  const warning = pair.difference > 2.5 ? ' [~' + Number(pair.difference.toFixed(1)) + 's diff]' : '';
  const title = audioLanguageName(audioLanguage(pair.audio.track)) + ' · ' + quality + ' · ' + (size || 'Tamanho indisponível') + warning;
  const codec = { hevc: 'HEVC', h265: 'HEVC', h264: 'H.264', av1: 'AV1', mpeg2video: 'MPEG-2' };
  const addonNames = { torrentio: 'Torrentio', comet: 'Comet', proxy: 'AIOStreams/Meteor', fenix: 'FenixFlix' };
  const addonName = media => {
    const host = media.addonHost || new URL(media.url).hostname;
    if (/^brasil-?rd(?:[.-]|$)/i.test(host)) return 'Brasil RD';
    if (/^meteor(?:[.-]|$)/i.test(host)) return 'AIOStreams/Meteor';
    return addonNames[addonRole(host)] || host;
  };
  const { track: audioTrack, source: audioSource } = pair.audio;
  const layout = /^(\d+\.\d+)(?:\(|$)/.exec(audioTrack.channel_layout || '')?.[1];
  const channels = layout || ({ mono: '1.0', stereo: '2.0' })[audioTrack.channel_layout] ||
    (audioTrack.channels ? audioTrack.channels + ' canais' : 'canais indisponíveis');
  const release = source.filename || source.label || 'Release indisponível';
  const releaseLine = release.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim();
  return {
    name: 'MeuStreamMux ⚡\n' + quality + format, title,
    description: [title, '🎬 ' + (releaseLine || 'Release indisponível'),
      '🔊 Áudio: ' + audioLanguageName(audioLanguage(audioTrack)) + ' (' + channels + ') · Fonte Áudio: ' + addonName(audioSource),
      '📦 Vídeo: ' + (codec[track.codec_name] || track.codec_name || 'Codec indisponível') +
        ' · Fonte Vídeo: ' + addonName(source)].join('\n'),
    url: origin + '/hls/' + playbackToken(type, id, option) + '/index.m3u8',
    behaviorHints: { notWebReady: false }
  };
}

function manifestLinks(token) {
  const path = '/a/' + token + '/manifest.json';
  return { lan: lanOrigin + path, client: publicOrigin + path, local: 'http://127.0.0.1:' + port + path };
}

function measureHlsBytes() {
  if (hlsUsageSample && Date.now() - hlsUsageSample.at < 8000) return hlsUsageSample.value;
  const dirs = new Set([...pendingCleanup, ...[...playback.values()].map(job => job.directory).filter(Boolean)]);
  const value = (async () => {
    let bytes = 0;
    for (const directory of dirs) {
      const files = await readdir(directory, { withFileTypes: true }).catch(() => []);
      for (const entry of files) {
        if (!entry.isFile()) continue;
        const info = await stat(join(directory, entry.name)).catch(() => null);
        bytes += info?.size || 0;
      }
    }
    return bytes;
  })();
  hlsUsageSample = { at: Date.now(), value };
  return value;
}

const server = http.createServer(async (req, res) => {
  try {
    const requestURL = new URL(req.url, localOrigin);
    const path = requestURL.pathname;
    if (path === '/' && ['GET', 'HEAD'].includes(req.method)) {
      res.writeHead(302, { Location: '/configure', 'Cache-Control': 'no-store' });
      return res.end();
    }
    if (path === '/play-latest.m3u8') {
      if (!isLocalPanel(req)) return json(res, 403, { error: 'Abra o link no PC do servidor.' });
      if (!['GET', 'HEAD'].includes(req.method)) return json(res, 405, { error: 'Use GET ou HEAD.' });
      const latest = [...playback.keys()].at(-1);
      res.setHeader('Cache-Control', 'no-store');
      if (!latest) return json(res, 404, { error: 'Ainda não há sessão HLS disponível.' });
      res.writeHead(302, { Location: '/hls/' + latest + '/index.m3u8' });
      return res.end();
    }
    if (path === '/api/status') {
      if (!isLocalPanel(req)) return json(res, 403, {});
      res.setHeader('Cache-Control', 'no-store');
      const light = new URL(req.url, localOrigin).searchParams.get('light') === '1';
      const hlsTempBytes = light ? undefined : await measureHlsBytes();
      const now = Date.now();
      const activeStreams = [...playback.values()].filter(job => job.started && !job.cancelled &&
        (!job.ended || (job.ready && now - (job.lastPlaybackGetAt || 0) < 20000))).length;
      const { rss, heapUsed } = process.memoryUsage();
      return json(res, 200, { activeJobs, activeStreams, hlsTempBytes, maxConcurrentStreams: maxStreams(),
        activeProbes, queuedProbes: probeWaiters.size, sessions: playback.size, searches: searches.size,
        pendingCleanup: pendingCleanup.size, lastBackgroundPairAt, rss, heapUsed });
    }
    if (path === '/api/test-sources' || path === '/api/test-m3u' || path === '/api/clear-cache') {
      if (!isLocalPanel(req) || req.headers.origin !== 'http://' + req.headers.host) {
        return json(res, 403, { error: 'Abra a configuração no próprio PC do servidor.' });
      }
      if (req.method !== 'POST') return json(res, 405, { error: 'Use POST.' });
      if (!/^application\/json(?:;|$)/i.test(req.headers['content-type'] || '')) {
        return json(res, 415, { error: 'Use application/json.' });
      }
      if (path === '/api/test-m3u') {
        const input = await collect(req, 12 * 1024);
        if (typeof input?.url !== 'string' || input.url.length > 8192) return json(res, 400, { error: 'Informe uma URL M3U válida.' });
        const url = sourceURL(input.url);
        const started = performance.now();
        const response = await fetch(url, { headers: mediaHeaders(), signal: AbortSignal.timeout(4500) }).catch(() => null);
        if (!response?.ok || !response.body) {
          await response?.body?.cancel();
          return json(res, 200, { online: false, latencyMs: Math.round(performance.now() - started),
            reason: response ? 'HTTP ' + response.status : 'Sem resposta em até 4,5 s.' });
        }
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let prefix = '';
        try {
          while (!prefix.includes('\n') && prefix.length < 1024) {
            const { done, value } = await reader.read();
            if (done) break;
            prefix += decoder.decode(value.subarray(0, 1024 - prefix.length), { stream: true });
          }
          const online = /^\s*#EXTM3U(?:[ \t]|\r?\n|$)/.test(prefix);
          return json(res, 200, { online, latencyMs: Math.round(performance.now() - started),
            reason: online ? undefined : 'O conteúdo não começa com #EXTM3U.' });
        } catch {
          return json(res, 200, { online: false, latencyMs: Math.round(performance.now() - started),
            reason: 'Não foi possível ler o início da lista no prazo.' });
        } finally {
          reader.cancel().catch(() => {});
        }
      }
      if (path === '/api/clear-cache') {
        searches.clear();
        quarantined.clear();
        probeCacheGeneration++;
        probeCache.clear();
        vodPlaylistCache = undefined;
        await flushProbeCache();
        await sweep(true);
        hlsUsageSample = undefined;
        return json(res, 200, { ok: true });
      }
      const input = await collect(req, 96 * 1024);
      if (!Array.isArray(input.urls) || input.urls.length > 16 ||
          input.urls.some(url => typeof url !== 'string')) {
        return json(res, 400, { error: 'Informe até 16 URLs de fontes.' });
      }
      const tests = new Map();
      for (const url of input.urls) {
        if (tests.has(url)) continue;
        tests.set(url, (async () => {
          try {
            const response = await fetchAddon(manifestURL(url), AbortSignal.timeout(4500));
            if (!response.ok || !response.body) {
              await response.body?.cancel();
              return false;
            }
            const data = await collect(Readable.fromWeb(response.body), 256 * 1024);
            return typeof data?.id === 'string' && !!data.id && Array.isArray(data.resources);
          } catch {
            return false;
          }
        })());
      }
      const results = await Promise.all(input.urls.map(async url => ({ online: await tests.get(url) })));
      return json(res, 200, { results });
    }
    const canonical = '/a/' + config.token;
    const alias = '/' + config.token;
    const configurePage = ['/configure', canonical + '/configure', alias + '/configure'].includes(path.replace(/\/$/, ''));
    if (configurePage || path === '/api/config') {
      if (!isLocalPanel(req)) return json(res, 403, { error: 'Abra a configuração no próprio PC do servidor.' });
      if (configurePage && req.method === 'GET') {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
        return res.end(await readFile(join(root, 'configure.html')));
      }
      if (path === '/api/config' && req.method === 'POST') {
        if (req.headers.origin !== 'http://' + req.headers.host ||
            !/^application\/json(?:;|$)/i.test(req.headers['content-type'] || '')) {
          return json(res, 403, { error: 'Origem inválida.' });
        }
        if (saving) return json(res, 409, { error: 'Aguarde o salvamento anterior.' });
        saving = true;
        try {
          const input = await collect(req, 96 * 1024);
          const next = readConfiguration(input);
          await writeFile(stateFile + '.tmp', JSON.stringify(next, null, 2), { mode: 0o600 });
          await rename(stateFile + '.tmp', stateFile);
          const changed = selectedAudioMode(config) !== selectedAudioMode(next) || config.language !== next.language || config.vodM3u !== next.vodM3u ||
            JSON.stringify(config.addons) !== JSON.stringify(next.addons);
          config = next;
          if (changed) searches.clear();
        } finally { saving = false; }
      } else if (path !== '/api/config' || req.method !== 'GET') {
        return json(res, 405, { error: 'Método indisponível.' });
      }
      return json(res, 200, {
        addons: config.addons, language: config.language, ready: await toolsReady,
        sources: config.sources || null, profile: config.profile || { mode: 'default', maxGB: null },
        version: manifest.version, vodM3u: config.vodM3u || '', audioOffsetSeconds: config.audioOffsetSeconds || 0,
        maxConcurrentStreams: maxStreams(), forceDirectRemux: config.forceDirectRemux !== false,
        audioMode: selectedAudioMode(config), ptBrOnlyMode: selectedAudioMode(config) === 'pt-BR',
        tempDirPath: configuredTempDir(),
        links: manifestLinks(config.token)
      });
    }

    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, HEAD, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', '*');
    res.setHeader('Access-Control-Expose-Headers', '*');
    if (req.method === 'OPTIONS') { res.writeHead(204); return res.end(); }
    if (!['GET', 'HEAD'].includes(req.method)) return json(res, 405, {});
    if (path === '/logo.svg') {
      const logo = await readFile(join(root, 'logo.svg'));
      res.writeHead(200, { 'Content-Type': 'image/svg+xml', 'Content-Length': logo.length,
        'Cache-Control': 'public, max-age=300', 'X-Content-Type-Options': 'nosniff' });
      return res.end(req.method === 'HEAD' ? undefined : logo);
    }
    const localBase = isLocal(req) || req.headers.host === new URL(lanOrigin).host;
    const addon = path.startsWith(canonical + '/') ? canonical : path.startsWith(alias + '/') ? alias :
      localBase ? '' : null;
    if (path === '/manifest.json' || path === canonical + '/manifest.json' || path === alias + '/manifest.json') {
      const origin = isLocal(req) ? 'http://127.0.0.1:' + port : req.headers.host === new URL(lanOrigin).host ? lanOrigin : publicOrigin;
      return json(res, 200, { ...manifest, logo: origin + '/logo.svg' });
    }
    const stream = addon !== null && path.startsWith(addon + '/') && /^\/stream\/(movie|series)\/([^/]{1,640})\.json$/.exec(path.slice(addon.length));
    if (stream) {
      const requestedAt = Date.now();
      const [, type, encodedID] = stream;
      const toolsAvailable = config.addons.length > 0 && await toolsReady;
      if (!toolsAvailable) {
        console.warn('[stream] %s: %s', type, config.addons.length ? 'FFmpeg ou FFprobe indisponível' : 'nenhum addon ativo');
        return json(res, 200, { streams: [] });
      }
      const id = decodeURIComponent(encodedID);
      if (!/^[\w:.-]{1,200}$/.test(id)) return json(res, 200, { streams: [] });
      const identifier = type + '/' + id;
      const agent = req.headers['user-agent'] || '';
      const client = /stremio/i.test(agent) ? 'Stremio' : /nuvio/i.test(agent) ? 'Nuvio' : 'não identificado';
      console.log('[stream] %s %s host=%s cliente=%s', req.method, identifier,
        isLocal(req) ? 'loopback' : 'rede', client);
      res.once('finish', () => console.log('[stream] %s HTTP %d em %d ms',
        identifier, res.statusCode, Date.now() - requestedAt));
      res.once('close', () => {
        if (!res.writableFinished) console.log('[stream] %s cliente desconectou em %d ms',
          identifier, Date.now() - requestedAt);
      });
      let search = searches.get(identifier);
      if (search && Number.isFinite(search.expiry) && search.expiry >= Date.now()) {
        const cached = await search.result;
        if (cached.length && !cached.some(pairAvailable)) search.expiry = 0;
      }
      if (!search || search.expiry < Date.now()) {
        for (const [key, entry] of searches) if (entry.expiry < Date.now()) searches.delete(key);
        if (searches.size >= 12) return json(res, 503, { streams: [] });
        const settings = { ...config, language: selectedAudioMode(config) };
        let preview = [];
        let passedDeadline = false;
        let earlyResolved = false;
        let resolveEarly;
        const earlyPromise = new Promise(resolve => { resolveEarly = resolve; });
        const entry = { expiry: Infinity, result: null };
        let responseTimer;
        const responseTimeout = new Promise(resolve => {
          responseTimer = setTimeout(() => {
            passedDeadline = true;
            console.log('[stream] %s: prazo de %d ms atingido com %d pares parciais', identifier, streamTimeoutMs, preview.length);
            resolve(preview);
          }, Math.max(0, streamTimeoutMs - (Date.now() - requestedAt)));
        });
        const discovery = findSources(type, id, settings, 60000, true, pairs => {
          preview = pairs;
          // Responde cedo apenas quando já existe ao menos um par que de fato
          // aparecerá na resposta (áudio PT-BR elegível e visível no perfil),
          // evitando a tela vazia que exigia reload manual. A descoberta
          // continua em background e atualiza o cache com mais opções.
          const eligibleNow = pairs.filter(pair => pairAvailable(pair) &&
            audioPriority(pair.audio.track, selectedAudioMode(config)) > 0);
          let visibleNow = visiblePairs(eligibleNow, config.profile);
          if (!visibleNow.length && eligibleNow.length) visibleNow = profileFallbackPairs(eligibleNow, config.profile);
          const hasVisibleNow = streamOptions(visibleNow).length > 0;
          if (hasVisibleNow && !earlyResolved) {
            earlyResolved = true;
            setTimeout(() => resolveEarly(preview), 2000);
          }
          if (passedDeadline && searches.get(identifier) === entry) entry.result = Promise.resolve(pairs);
        });
        const result = Promise.race([discovery, earlyPromise, responseTimeout]).finally(() => clearTimeout(responseTimer));
        entry.result = result;
        search = entry;
        searches.set(identifier, entry);
        discovery.then(pairs => {
          if (searches.get(identifier) !== entry) return;
          entry.result = Promise.resolve(pairs);
          entry.expiry = Date.now() + (pairs.length ? 180000 : 3000);
          if (passedDeadline && pairs.length) lastBackgroundPairAt = Date.now();
        }).catch(() => { entry.expiry = Date.now() + 3000; });
      }
      const pairs = await search.result;
      if (!pairs.length) {
        console.log('[stream] %s JSON: %s', identifier, JSON.stringify({ streams: [] }));
        return json(res, 200, { streams: [] });
      }
      const origin = isLocal(req) ? 'http://127.0.0.1:' + port : req.headers.host === new URL(lanOrigin).host ? lanOrigin : publicOrigin;
      const eligible = pairs.filter(pair => audioPriority(pair.audio.track, selectedAudioMode(config)) > 0);
      let visible = visiblePairs(eligible, config.profile);
      if (!visible.length && eligible.length) {
        const relaxed = profileFallbackPairs(eligible, config.profile);
        if (relaxed.length) {
          console.log('[stream] %s: perfil %s sem opções elegíveis; devolvendo %d pares fora do perfil',
            identifier, config.profile.mode, relaxed.length);
          visible = relaxed;
        }
      }
      const response = { streams: streamOptions(visible)
        .map(option => televisionStream(option, origin, type, id)) };
      if (!response.streams.length) {
        console.log('[stream] %s: %d pares verificados, nenhum elegível para as vagas do perfil', identifier, pairs.length);
      }
      console.log('[stream] %s JSON: %s', identifier, JSON.stringify({ streams: response.streams.map(stream => ({
        ...stream, url: origin + '/hls/[token]/index.m3u8'
      })) }));
      return json(res, 200, response);
    }

    const hls = /^\/hls\/([\w.-]{1,395})(?:\/at\/(\d{1,6}\.\d{3}))?\/(index\.m3u8|media\.m3u8|audio-\d+\.m3u8|sub-\d+\.(?:m3u8|vtt)|vod-\d+-\d+\.ts|part-\d+-(?:\d+-)?\d+\.ts)$/.exec(path);
    const identity = hls && playbackIdentity(hls[1]);
    if (!identity) return json(res, 404, {});
    const [, token, startPath, file] = hls;
    const requestedStart = requestURL.searchParams.get('start');
    if (file === 'index.m3u8' && !startPath && requestedStart !== null) {
      if (!/^\d{1,6}(?:\.\d{1,3})?$/.test(requestedStart)) return json(res, 400, { error: 'Timestamp inválido.' });
      if (Number(requestedStart) > 0) {
        res.writeHead(302, { Location: '/hls/' + token + '/at/' + Number(requestedStart).toFixed(3) + '/index.m3u8', 'Cache-Control': 'no-store' });
        return res.end();
      }
    }
    identity.startAt = Number(startPath || 0);
    const sessionKey = token + (startPath ? '/at/' + startPath : '');
    let job = playback.get(sessionKey);
    const clientKey = req.socket.remoteAddress + '\0' + (req.headers['user-agent'] || '');
    const audioPlaylist = /^audio-(\d+)\.m3u8$/.exec(file);
    if (file === 'index.m3u8' || file === 'media.m3u8' || audioPlaylist) {
      if (file !== 'index.m3u8' && !job) return json(res, 404, {});
      // Deliver the end marker once to an active player; a later GET is a replay.
      if (!job && req.method === 'HEAD') {
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
        return res.end();
      }
      if (!job || (file === 'index.m3u8' && req.method === 'GET' && job.ended && (job.cancelled || !job.ready || job.endSent))) {
        if (req.method === 'GET' && [...playback.values()].some(previous =>
          previous !== job && previous.clients.size === 1 && previous.clients.has(clientKey) &&
          (Date.now() - previous.touched >= sessionIdle || (previous.endSent && Date.now() - previous.touched >= sweepInterval)))) {
          await sweep(false, clientKey, sessionKey);
          job = playback.get(sessionKey);
        }
        if (activeJobs >= maxStreams() || (!job && playback.size >= 12)) return json(res, 503, {});
        const previous = job;
        job = newJob(identity);
        playback.delete(sessionKey); // Refresh insertion order when an existing token starts a new session.
        playback.set(sessionKey, job);
        clearTimeout(previous?.idleTimer);
        if (previous?.directory) pendingCleanup.add(previous.directory);
      }
      if (req.method === 'GET') job.clients.add(clientKey);
      if (req.method === 'GET' && !job.ready) touchJob(job);
      if (req.method === 'GET') job.lastPlaybackGetAt = Date.now();
      if (req.method === 'HEAD' && !job.started) {
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl' });
        return res.end();
      }
      if (!job.started) {
        if (activeJobs >= maxStreams()) return json(res, 503, { error: 'Limite de reproduções simultâneas atingido.' });
        job.started = true;
        job.task = start(job).catch(error => { mediaLog('hls', error.message); job.ended = true; }).finally(() => {
          if (job.cancelled) requestIdleSweep();
        });
      }
      const deadline = Date.now() + 24000;
      while (!job.ready && !job.ended && !res.destroyed && Date.now() < deadline) await pause(200);
      if (res.destroyed) return;
      if (!job.ready && !job.ended) res.setHeader('Retry-After', '2');
      if (!job.ready) return json(res, job.ended ? 502 : 503, { error: 'Nenhuma combinação iniciou a reprodução.' });
      if (job.ended && !job.completed && !job.exhaustedWithoutProgress) {
        if (req.method === 'GET') job.endSent = true;
        return json(res, 502, { error: 'A reprodução foi interrompida antes do fim.' });
      }
      const subtitles = job.audioMode === 'all' && job.subtitleSource ? subtitleTracks(job.subtitleSource.source) : [];
      const audioGroup = job.renditions || [];
      if (file === 'index.m3u8' && (audioGroup.length || subtitles.length)) {
        const master = ['#EXTM3U', '#EXT-X-VERSION:3', ...audioGroup.map(({ language, name }, i) =>
          '#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="aud",NAME="' + name + '",LANGUAGE="' + language +
          '",DEFAULT=' + (i === 0 ? 'YES' : 'NO') + ',AUTOSELECT=YES,URI="audio-' + i + '.m3u8"'),
          ...subtitles.map(track =>
          '#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID="subs",NAME="' + subtitleName(track) + ' [' + track.index +
          ']",DEFAULT=NO,AUTOSELECT=NO,URI="sub-' + track.index + '.m3u8"'),
          '#EXT-X-STREAM-INF:BANDWIDTH=' + Math.max(1000000, Math.ceil(8 * (job.subtitleSource.source.size || 0) / job.subtitleSource.duration)) +
          (audioGroup.length ? ',AUDIO="aud"' : '') + (subtitles.length ? ',SUBTITLES="subs"' : ''),
          'media.m3u8', ''].join('\n');
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
        return res.end(req.method === 'HEAD' ? undefined : master);
      }
      if (job.vod) {
        const rendition = audioPlaylist ? Number(audioPlaylist[1]) + 1 : 0;
        if (rendition > job.renditions.length) return json(res, 404, {});
        res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
        return res.end(req.method === 'HEAD' ? undefined : vodPlaylist(job, rendition));
      }
      const output = audioPlaylist ? job.audioPlaylists?.[Number(audioPlaylist[1])] : job;
      if (!output) return json(res, 404, {});
      const playlist = ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:' + output.target,
        '#EXT-X-MEDIA-SEQUENCE:' + (output.mediaSequence || 0),
        '#EXT-X-DISCONTINUITY-SEQUENCE:' + (output.discontinuitySequence || 0), ...output.segments,
        ...(job.ended && (job.completed || job.exhaustedWithoutProgress) ? ['#EXT-X-ENDLIST'] : []), ''].join('\n');
      if (job.ended && req.method === 'GET' && !audioPlaylist) job.endSent = true;
      res.writeHead(200, { 'Content-Type': 'application/vnd.apple.mpegurl', 'Cache-Control': 'no-store' });
      return res.end(req.method === 'HEAD' ? undefined : playlist);
    }
    if (!job) return json(res, 404, {});
    const subtitle = /^sub-(\d+)\.(m3u8|vtt)$/.exec(file);
    if (subtitle) {
      const media = job.subtitleSource;
      const track = job.audioMode === 'all' && media && subtitleTracks(media.source).find(item => item.index === Number(subtitle[1]));
      if (!track) return json(res, 404, {});
      const playlistRequest = subtitle[2] === 'm3u8';
      const duration = Math.max(0.001, media.duration - media.offset);
      let body;
      if (playlistRequest) {
        body = ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:' + Math.ceil(duration),
          '#EXT-X-MEDIA-SEQUENCE:0', '#EXT-X-PLAYLIST-TYPE:VOD', '#EXTINF:' + duration.toFixed(3) + ',',
          'sub-' + track.index + '.vtt', '#EXT-X-ENDLIST', ''].join('\n');
      } else if (req.method !== 'HEAD') {
        media.subtitles ??= new Map();
        if (!media.subtitles.has(track.index)) {
          const extraction = (async () => {
            const signal = AbortSignal.timeout(65000);
            const source = await resolveMedia(media.source, AbortSignal.any([signal, AbortSignal.timeout(20000)]));
            const { stdout } = await exec(ffmpeg, ['-hide_banner', '-loglevel', 'error', '-nostdin',
              ...mediaInput(source, media.offset), '-map', '0:' + track.index, '-c:s', 'webvtt', '-f', 'webvtt', 'pipe:1'],
            { signal, timeout: 45000, maxBuffer: 2 * 1024 * 1024, windowsHide: true });
            if (job.vod) return stdout;
            const result = await exec(ffprobe, ['-v', 'error', '-select_streams', 'v:0',
              '-show_entries', 'stream=start_time', '-of', 'json', join(job.directory, media.firstSegment)],
            { timeout: 5000, maxBuffer: 128 * 1024, windowsHide: true });
            const pts = Number(JSON.parse(result.stdout).streams?.[0]?.start_time);
            return Number.isFinite(pts) ? stdout.replace(/^WEBVTT[^\r\n]*\r?\n/, match =>
              match + 'X-TIMESTAMP-MAP=LOCAL:00:00:00.000,MPEGTS:' + Math.round(pts * 90000) + '\n') : stdout;
          })().catch(error => { media.subtitles.delete(track.index); throw error; });
          media.subtitles.set(track.index, extraction);
        }
        try { body = await media.subtitles.get(track.index); }
        catch { return json(res, 502, { error: 'Legenda indisponível.' }); }
      }
      res.writeHead(200, { 'Content-Type': playlistRequest ? 'application/vnd.apple.mpegurl' : 'text/vtt; charset=utf-8',
        'Cache-Control': 'no-store' });
      return res.end(req.method === 'HEAD' ? undefined : body);
    }
    const vodSegment = /^vod-(\d+)-(\d+)\.ts$/.exec(file);
    let lease;
    if (vodSegment && job.vod) {
      const rendition = Number(vodSegment[1]);
      const index = Number(vodSegment[2]);
      if (rendition > job.renditions.length || index >= job.vod.count ||
          file !== 'vod-' + rendition + '-' + index + '.ts') return json(res, 404, {});
      if (req.method === 'HEAD') { res.writeHead(200, { 'Content-Type': 'video/mp2t' }); return res.end(); }
      touchJob(job);
      try { lease = await getVodChunk(job, rendition, index, file); }
      catch (error) {
        console.warn('[hls] segmento VOD indisponivel: %s', error.code || error.name);
        return json(res, 502, {});
      }
      if (!lease) { res.setHeader('Retry-After', '1'); return json(res, 503, {}); }
      if (res.destroyed) { lease.readers--; return; }
      res.once('close', () => { lease.readers--; });
    } else if (!job.files.has(file)) return json(res, 404, {});
    const directory = job.directory;
    if (req.method === 'GET') {
      job.clients.add(clientKey);
      touchJob(job);
      job.lastPlaybackGetAt = job.touched;
      if (!job.vod) {
        job.segmentReaders ??= new Map();
        job.segmentReaders.set(file, (job.segmentReaders.get(file) || 0) + 1);
        res.once('close', () => {
          const count = job.segmentReaders.get(file) - 1;
          if (count) job.segmentReaders.set(file, count);
          else job.segmentReaders.delete(file);
        });
        pruneWatchedSegments(job, file);
      }
    }
    hlsReaders.set(directory, (hlsReaders.get(directory) || 0) + 1);
    res.once('close', () => {
      const remaining = hlsReaders.get(directory) - 1;
      if (remaining) hlsReaders.set(directory, remaining);
      else hlsReaders.delete(directory);
    });
    const segment = join(directory, file);
    const details = await stat(segment);
    res.writeHead(200, { 'Content-Type': 'video/mp2t', 'Content-Length': details.size });
    if (req.method === 'HEAD') return res.end();
    const body = createReadStream(segment);
    res.on('close', () => body.destroy());
    body.on('error', () => res.destroy());
    body.pipe(res);
  } catch (error) {
    if (!res.headersSent) json(res, 400, { error: isLocal(req) ? error.message : 'Solicitação inválida.' });
    else res.destroy();
  }
});

let sweeping;

function requestIdleSweep() {
  const current = sweeping;
  return (current ? current.then(() => sweep()) : sweep())
    .catch(error => console.warn('[hls] %s', error.code || error.name));
}

function touchJob(job) {
  job.touched = Date.now();
  if (job.idleTimer) job.idleTimer.refresh();
  else job.idleTimer = setTimeout(requestIdleSweep, sessionIdle).unref();
}

function sweep(manual = false, clientKey, keep) {
  if (sweeping) return manual || clientKey ? sweeping.then(() => sweep(manual, clientKey, keep)) : sweeping;
  sweeping = sweepInactive(manual, clientKey, keep).finally(() => { sweeping = undefined; });
  return sweeping;
}

async function sweepInactive(manual, clientKey, keep) {
    const now = Date.now();
    if (pruneProbeCache()) scheduleProbeCacheWrite();
    for (const [url, expires] of quarantined) if (expires <= now) quarantined.delete(url);
    for (const [id, entry] of searches) if (entry.expiry < now) searches.delete(id);
    for (const [id, job] of playback) {
      if (clientKey && (id === keep || job.clients.size !== 1 || !job.clients.has(clientKey))) continue;
      const idle = clientKey && job.endSent ? sweepInterval : sessionIdle;
      if (now - job.touched < idle || hlsReaders.has(job.directory)) continue;
      if (job.vod && [...job.vod.chunks.values()].some(chunk => !chunk.ready || chunk.readers)) continue;
      if (job.started && !job.ended && !job.vod) {
        if (manual) continue;
        job.cancelled = true;
        job.controller.abort();
        job.child?.kill();
        if (!clientKey) continue;
        await job.task;
        if (playback.get(id) !== job || hlsReaders.has(job.directory)) continue;
      }
      clearTimeout(job.idleTimer);
      playback.delete(id);
      if (job.directory) pendingCleanup.add(job.directory);
    }
    for (const directory of pendingCleanup) {
      if (hlsReaders.has(directory)) continue;
      try {
        await rm(directory, { recursive: true, force: true, maxRetries: 2, retryDelay: 100 });
        pendingCleanup.delete(directory);
        console.log('[hls] pasta temporária removida');
      } catch (error) {
        console.warn('[hls] limpeza reagendada: %s', error.code || error.name);
      }
    }
}

async function recoverOrphans() {
  for (const directory of new Set([tmpdir()])) {
    const entries = await readdir(directory, { withFileTypes: true }).catch(() => []);
    for (const entry of entries) {
      const name = /^meustreammux-(\d+)-[a-zA-Z0-9]{6}$/.exec(entry.name);
      if (!entry.isDirectory() || !name) continue;
      try { process.kill(Number(name[1]), 0); }
      catch (error) {
        if (error.code === 'ESRCH') pendingCleanup.add(join(directory, entry.name));
      }
    }
  }
  await sweep();
}
setInterval(() => { sweep().catch(error => console.warn('[hls] %s', error.code || error.name)); }, sweepInterval).unref();
recoverOrphans().catch(error => console.warn('[hls] %s', error.code || error.name));
server.listen(port, () => console.log('Configuração: ' + localOrigin + '/configure\nRede: ' + lanOrigin));
