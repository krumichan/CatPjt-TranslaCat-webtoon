import { crc32 } from "node:zlib";
import sharp from "sharp";
import yauzl, { type Entry, type ZipFile } from "yauzl";
import { hash } from "./asset-content.js";
import { newPage } from "./page.js";
import { IMAGE_TYPES, MAX_IMAGE, MAX_PAGES, MIB, WorkFailure } from "./model.js";
import type { ImageInfo, InputIssue, Job, Page } from "./model.js";
import type { AssetStorage, EpisodeSource, Prepared } from "./ports.js";

const MAX_EXPANDED = 200 * MIB;
const MAX_ENTRIES = 300;
export const MAX_EPISODE_PIXELS = 300_000_000;
const MAX_IMAGE_PIXELS = 20_000_000;
const MAX_IMAGE_WIDTH = 4_096;
const MAX_IMAGE_HEIGHT = 24_000;
const IMAGE_MEDIA = new Map([["jpeg", "image/jpeg"], ["png", "image/png"], ["webp", "image/webp"]]);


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

    // ヘッダーだけが正しい破損画像を通さないよう、寸法等で絞り込んだ後に画素デコードを実行する。
    await sharp(bytes, { failOn: "warning", limitInputPixels: MAX_IMAGE_PIXELS }).stats();
    return { contentType, widthPx: width, heightPx: height };
  } catch (error) {
    if (error instanceof WorkFailure) throw error;
    throw new WorkFailure("INVALID_IMAGE", "VALIDATE");
  }
}

/** 登録された形式ごとに候補を検証する。個別画像の不良は選択画面の入力エラーとして保持する。 */
export async function prepareInput(job: Job, assets: AssetStorage, links: EpisodeSource,
  signal: AbortSignal): Promise<Prepared> {
  if (job.sourceKind === "LINK") return links.prepare(job.sourceLink, signal);

  const candidates: Prepared["candidates"] = [];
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
  // 永続化された原本は、画像の検証より先にハッシュを照合する。保存時点との不一致は個別除外にしない。
  for (const input of inputs) {
    signal.throwIfAborted();
    const bytes = "bytes" in input ? input.bytes : await assets.read(job.id, input.objectId, "upload");
    if ("sha256" in input && input.sha256 !== hash(bytes)) {
      throw new WorkFailure("ORIGINAL_MISMATCH", "STORE", true);
    }

    // 画像形式などの問題だけを候補ごとのエラーにし、有効な別のページは選択できる状態にする。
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
  // 無効画像を除外した後の自然順で連番を振り、ページ選択の順序を入力方式に依存させない。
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

    // 名前、種類、重複、展開予算を先に確認し、許容できるエントリだけストリームを開く。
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

      // 形式を候補から除外する場合でも展開を検査し、アーカイブ自体の破損を見逃さない。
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

  // 最初に差が出た部分で並べる。連続した数字は桁数に関係なく整数の値で比較する。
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

  // 共通部分が同順の場合は残りを持つ側を後ろに置き、同数なら元の順序を使えるよう 0 を返す。
  return a.length - b.length;
}

// 次のエントリを一つだけ読み取る。呼び出し元は ZIP の終端と閉じる処理を管理する。
// 読み取りのエラーは、ファイル名や入力内容を含まない指定の失敗に換える。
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

    // 読み取りを進める前に両方の通知を登録する。先に届いた結果が相手側の待機を解除する。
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
  // 宣言値より短いデータや CRC の異なるデータは、拡張子が許可されていても候補へ渡さない。
  const bytes = Buffer.concat(parts, size);
  if (size !== entry.uncompressedSize || crc32(bytes) !== entry.crc32) throw invalid;
  return bytes;
}
