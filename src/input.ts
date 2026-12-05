import { randomUUID } from "node:crypto";
import { crc32 } from "node:zlib";
import { load } from "cheerio";
import sharp from "sharp";
import yauzl, { type Entry, type ZipFile } from "yauzl";
import { hash, type AssetStorage } from "./assets.js";
import { HttpFailure, IMAGE_TYPES, MAX_IMAGE, MAX_PAGES, MIB, WorkFailure } from "./contracts.js";
import type { Attribution, ImageInfo, InputIssue, Job, Page } from "./contracts.js";

const MIMI_HOST = "mimiandeunice.com";
export const MIMI_EPISODE = "https://mimiandeunice.com/2011/06/07/censorship-vs-copyright/";
const CREDIT: Attribution = {
  title: "Censorship Vs. Copyright",
  creator: "Nina Paley",
  sourceURL: MIMI_EPISODE,
  licenseName: "CC BY-SA 3.0",
  licenseURL: "https://creativecommons.org/licenses/by-sa/3.0/",
  changes: "Translation overlay by TranslaCat under CC BY-SA 3.0. Original artwork is unchanged.",
};
const MAX_EXPANDED = 200 * MIB;
const MAX_ENTRIES = 300;
export const MAX_EPISODE_PIXELS = 300_000_000;
const MAX_LINK_HTML = 2 * MIB;
const MAX_IMAGE_PIXELS = 20_000_000;
const MAX_IMAGE_WIDTH = 4_096;
const MAX_IMAGE_HEIGHT = 24_000;
const IMAGE_MEDIA = new Map([["jpeg", "image/jpeg"], ["png", "image/png"], ["webp", "image/webp"]]);

type Candidate = { page: Page; bytes?: Buffer };
type Prepared = { candidates: Candidate[]; issues: InputIssue[]; attribution?: Attribution };

/** 許可された回だけを取得し、ユーザーから渡された任意の URL への接続を防ぐ。 */
export class EpisodeLinks {
  constructor(private readonly approved: ReadonlySet<string>, private readonly request = fetch) {}

  /** 正規 URL を設定で有効にしている場合に限って登録する。 */
  canonical(url: unknown): string {
    if (url !== MIMI_EPISODE || !this.approved.has(url)) throw new HttpFailure(422, "UNSUPPORTED_LINK");
    return url;
  }

  /** DOM の掲載順を保持する。ページ原本の取得は選択後まで遅延する。 */
  async prepare(url: string | undefined, signal: AbortSignal): Promise<Prepared> {
    if (url !== MIMI_EPISODE || !this.approved.has(url)) {
      throw new WorkFailure("LINK_PREPARATION_INVALID", "ACQUIRE");
    }
    const html = await this.read(url, "text/html", MAX_LINK_HTML, "LINK_PREPARATION_INVALID", signal);
    const document = load(html.toString("utf8"));
    const images = new Set<string>();
    for (const node of document(
      "#comic img, #comic-wrap img, .comicpane img, .post-bodycopy a[href*=ME_402_CensorshipVsCopyright1] img",
    ).toArray()) {
      const image = document(node);
      const source = creatorImage(image.closest("a[href]").attr("href")) ?? creatorImage(image.attr("src"));
      if (source) images.add(source);
    }
    if (images.size === 0 || images.size > MAX_PAGES) throw new WorkFailure("LINK_PREPARATION_INVALID", "ACQUIRE");
    const candidates = [...images].map((sourcePath, order) => ({
      page: { ...newPage(sourcePath.slice(sourcePath.lastIndexOf("/") + 1), order), sourcePath },
    }));
    return { candidates, issues: [], attribution: CREDIT };
  }

  /** 保存済みの候補 URL を再検査し、サイズ制限付きで一枚だけ取得する。 */
  async acquire(path: string, signal: AbortSignal): Promise<Buffer> {
    const url = creatorImage(path);
    if (!url || !this.approved.has(MIMI_EPISODE)) throw new WorkFailure("LINK_ASSET_UNAVAILABLE", "ACQUIRE");
    return this.read(url, "image/", MAX_IMAGE, "LINK_ASSET_UNAVAILABLE", signal);
  }

  // リダイレクトやアプリの認証情報を送信せず、レスポンス全体に時間とサイズの上限を適用する。
  private async read(url: string, type: string, limit: number, code: string, signal: AbortSignal): Promise<Buffer> {
    try {
      const response = await this.request(url, {
        redirect: "error",
        headers: { accept: type === "image/" ? "image/png,image/jpeg,image/webp" : type },
        signal: AbortSignal.any([signal, AbortSignal.timeout(8_000)]),
      });
      if (response.status !== 200 || !response.headers.get("content-type")?.toLowerCase().startsWith(type) ||
          Number(response.headers.get("content-length")) > limit) {
        await response.body?.cancel();
        throw new WorkFailure(code, "ACQUIRE", response.status === 429 || response.status >= 500);
      }
      return await limitedBody(response, limit, new WorkFailure(code, "ACQUIRE"));
    } catch (error) {
      if (error instanceof WorkFailure) throw error;
      throw new WorkFailure(code, "ACQUIRE", true);
    }
  }
}

// URL を公開元の限定されたアップロードパスに絞り、旧 HTTP リンクは HTTPS として解決する。
function creatorImage(value: string | undefined): string | undefined {
  if (!value || value.length > 2048 || /[\\\s?#]/.test(value) ||
      /(?:^|\/)\.{1,2}(?:\/|$)/.test(value) || /:\d+(?:\/|$)/.test(value)) return;
  try {
    const url = new URL(value, MIMI_EPISODE);
    if (url.hostname === MIMI_HOST && ["http:", "https:"].includes(url.protocol) &&
        !url.port && !url.username && !url.password &&
        /^\/wp-content\/uploads\/\d{4}\/\d{2}\/[A-Za-z0-9_.-]+\.(png|jpe?g|webp)$/i.test(url.pathname)) {
      return `https://${MIMI_HOST}${url.pathname}`;
    }
  } catch {
    return;
  }
}

/** 実バイト数を上限と照合しながら内部 HTTP 応答を読み取る。 */
export async function limitedBody(response: Response, limit: number, overflow: WorkFailure): Promise<Buffer> {
  if (!response.body) return Buffer.alloc(0);
  const reader = response.body.getReader();
  const parts: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return Buffer.concat(parts, total);
      total += value.length;
      if (total > limit) {
        await reader.cancel();
        throw overflow;
      }
      parts.push(value);
    }
  } finally {
    reader.releaseLock();
  }
}

// サーバーで発行した識別子を未実行ページに割り当てる。
function newPage(fileName: string, order: number): Page {
  return { id: randomUUID(), objectId: randomUUID(), fileName, order, state: "PENDING", attempt: 0, nextRun: 0 };
}

/** 復号した静止画像を確認し、OCR と表示が使う EXIF 補正後の寸法を返す。 */
export async function imageInfo(bytes: Buffer, declared?: string): Promise<ImageInfo> {
  if (bytes.length > MAX_IMAGE) throw new WorkFailure("INPUT_LIMIT_EXCEEDED", "VALIDATE");
  try {
    // ピクセル上限はヘッダー解析から実デコードまで適用し、複数フレームを拒否する。
    const metadata = await sharp(bytes, { failOn: "warning" }).metadata();
    const contentType = IMAGE_MEDIA.get(metadata.format ?? "");
    const { width, height } = metadata.autoOrient;
    if (!contentType || (declared && declared !== contentType)) {
      throw new WorkFailure("UNSUPPORTED_MEDIA_TYPE", "VALIDATE");
    }
    if (!width || !height || (metadata.pages ?? 1) !== 1) throw new WorkFailure("INVALID_IMAGE", "VALIDATE");
    if (width > MAX_IMAGE_WIDTH || height > MAX_IMAGE_HEIGHT || width * height > MAX_IMAGE_PIXELS) {
      throw new WorkFailure("INPUT_LIMIT_EXCEEDED", "VALIDATE");
    }
    if (contentType === "image/png" && hasAnimationControl(bytes)) {
      throw new WorkFailure("UNSUPPORTED_MEDIA_TYPE", "VALIDATE");
    }
    await sharp(bytes, { failOn: "warning", limitInputPixels: MAX_IMAGE_PIXELS }).stats();
    return { contentType, widthPx: width, heightPx: height };
  } catch (error) {
    if (error instanceof WorkFailure) throw error;
    throw new WorkFailure("INVALID_IMAGE", "VALIDATE");
  }
}

/** 登録された形式ごとに候補を検証する。個別画像の不良は選択画面の入力エラーとして保持する。 */
export async function prepareInput(job: Job, assets: AssetStorage, links: EpisodeLinks,
  signal: AbortSignal): Promise<Prepared> {
  if (job.sourceKind === "LINK") return links.prepare(job.sourceLink, signal);
  const candidates: Candidate[] = [];
  const issues: InputIssue[] = [];
  let pixels = 0;

  // ZIP の入力を個別に検証し、ファイル入力と同じ自然順を最後に適用する。
  const archive = job.sourceKind === "ZIP" ? job.inputs[0] : undefined;
  let inputs: (Job["inputs"][number] | ZipImage)[] = job.inputs;
  if (archive) {
    const bytes = await assets.read(job.id, archive.objectId, "upload");
    if (archive.sha256 !== hash(bytes)) throw new WorkFailure("ORIGINAL_MISMATCH", "STORE", true);
    inputs = await unzip(bytes, issues, signal);
  }
  for (const input of inputs) {
    signal.throwIfAborted();
    const bytes = "bytes" in input ? input.bytes : await assets.read(job.id, input.objectId, "upload");
    if ("sha256" in input && input.sha256 !== hash(bytes)) {
      throw new WorkFailure("ORIGINAL_MISMATCH", "STORE", true);
    }
    let image: ImageInfo;
    try {
      image = await imageInfo(bytes, "contentType" in input ? input.contentType : undefined);
    } catch (error) {
      if (!(error instanceof WorkFailure)) throw error;
      const issue: InputIssue = { fileName: input.fileName, code: error.failure.code };
      if ("clientFileId" in input) issue.clientFileId = input.clientFileId;
      issues.push(issue);
      continue;
    }
    pixels += image.widthPx * image.heightPx;
    if (pixels > MAX_EPISODE_PIXELS || candidates.length >= MAX_PAGES) {
      throw new WorkFailure("INPUT_LIMIT_EXCEEDED", "VALIDATE");
    }
    candidates.push({
      page: { ...newPage(input.fileName, candidates.length), image, sha256: hash(bytes) },
      bytes,
    });
  }
  candidates.sort((left, right) => naturalOrder(left.page.fileName, right.page.fileName));
  for (const [order, item] of candidates.entries()) item.page.order = order;
  return { candidates, issues };
}

type ZipImage = { fileName: string; bytes: Buffer; contentType: string };

// 一度に一つの中央ディレクトリエントリを展開し、ディスク上のパスを使わない。
async function unzip(buffer: Buffer, issues: InputIssue[], signal: AbortSignal): Promise<ZipImage[]> {
  const invalid = new WorkFailure("INVALID_ARCHIVE", "VALIDATE");
  const limited = new WorkFailure("INPUT_LIMIT_EXCEEDED", "VALIDATE");
  const zip = await new Promise<ZipFile>((resolve, reject) => {
    yauzl.fromBuffer(buffer, { lazyEntries: true, strictFileNames: true }, (error, result) => {
      if (error) reject(invalid);
      else resolve(result);
    });
  });
  const files: ZipImage[] = [];
  const paths = new Set<string>();
  let expanded = 0;
  try {
    if (zip.entryCount > MAX_ENTRIES) throw limited;
    if (zip.entryCount === 0) throw invalid;
    for (let index = 0; index < zip.entryCount; index += 1) {
      signal.throwIfAborted();
      const entry = await nextEntry(zip, invalid);
      const name = entry.fileName.normalize("NFC");
      const directory = name.endsWith("/");
      const clean = directory ? name.slice(0, -1) : name;
      const parts = clean.split("/");
      const format = (entry.externalFileAttributes >>> 16) & 0xf000;
      if (clean.length > 255 || /[\u0000-\u001f\u007f-\u009f:\\]/.test(name) ||
          parts.some((part) => !part.trim() || part === "." || part === "..") ||
          (format !== 0 && format !== (directory ? 0x4000 : 0x8000)) ||
          paths.has(clean.toLowerCase()) || entry.isEncrypted()) throw invalid;
      paths.add(clean.toLowerCase());
      expanded += entry.uncompressedSize;
      if (expanded > MAX_EXPANDED) throw limited;
      if (directory) {
        if (entry.uncompressedSize !== 0) throw invalid;
        continue;
      }
      const suffix = name.slice(name.lastIndexOf(".") + 1).toLowerCase();
      if (suffix === "zip") throw invalid;
      if (entry.uncompressedSize > MAX_IMAGE) throw limited;
      const bytes = await entryBytes(zip, entry, signal, invalid);
      const contentType = IMAGE_MEDIA.get(suffix === "jpg" ? "jpeg" : suffix);
      if (!contentType) {
        issues.push({ fileName: parts.at(-1)!, code: "UNSUPPORTED_MEDIA_TYPE" });
        continue;
      }
      files.push({ fileName: name, bytes, contentType });
    }
    return files;
  } finally {
    zip.close();
  }
}

// libvips が静止画として読む PNG でも、APNG の制御チャンクは拒否する。
function hasAnimationControl(bytes: Buffer): boolean {
  for (let offset = 8; offset + 12 <= bytes.length;) {
    const type = bytes.toString("ascii", offset + 4, offset + 8);
    if (type === "acTL") return true;
    if (type === "IEND") return false;
    offset += bytes.readUInt32BE(offset) + 12;
  }
  return false;
}

// 既存の ASCII 数字トークン比較と、大文字小文字を無視する安定順を維持する。
function naturalOrder(left: string, right: string): number {
  const tokens = /[0-9]+|[^0-9]+/g;
  const a = left.match(tokens) ?? [];
  const b = right.match(tokens) ?? [];
  for (let index = 0; index < Math.min(a.length, b.length); index += 1) {
    const x = a[index]!.toLowerCase();
    const y = b[index]!.toLowerCase();
    if (/^[0-9]/.test(x) && /^[0-9]/.test(y)) {
      const difference = BigInt(x) - BigInt(y);
      if (difference !== 0n) return difference < 0n ? -1 : 1;
    } else if (x !== y) {
      return x < y ? -1 : 1;
    }
  }
  return a.length - b.length;
}

// ZIP パーサーのエラーをファイル名や入力内容を含まないエラーに換える。
function nextEntry(zip: ZipFile, invalid: WorkFailure): Promise<Entry> {
  return new Promise((resolve, reject) => {
    const onError = () => {
      zip.removeListener("entry", onEntry);
      reject(invalid);
    };
    const onEntry = (entry: Entry) => {
      zip.removeListener("error", onError);
      resolve(entry);
    };
    zip.once("error", onError);
    zip.once("entry", onEntry);
    zip.readEntry();
  });
}

// 宣言サイズを超えた展開を止め、バイト数と CRC-32 が一致したデータだけを返す。
async function entryBytes(zip: ZipFile, entry: Entry, signal: AbortSignal, invalid: WorkFailure): Promise<Buffer> {
  const stream = await new Promise<NodeJS.ReadableStream>((resolve, reject) => {
    zip.openReadStream(entry, (error, result) => error ? reject(invalid) : resolve(result));
  });
  const parts: Buffer[] = [];
  let size = 0;
  try {
    for await (const chunk of stream) {
      signal.throwIfAborted();
      if (!Buffer.isBuffer(chunk)) throw invalid;
      size += chunk.length;
      if (size > entry.uncompressedSize) throw invalid;
      parts.push(chunk);
    }
  } catch {
    throw invalid;
  }
  const bytes = Buffer.concat(parts, size);
  if (size !== entry.uncompressedSize || crc32(bytes) !== entry.crc32) throw invalid;
  return bytes;
}
