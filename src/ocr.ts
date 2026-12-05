import { MIB, record, WorkFailure } from "./contracts.js";
import type { EngineResult, ImageInfo, Segment } from "./contracts.js";
import { limitedBody } from "./input.js";

const WRITING_MODES = new Set(["horizontal-ltr", "horizontal-rtl", "vertical-rtl", "vertical-ltr", "unknown"]);
const PAGE_ROUTE = "/internal/v1/image-translation/page";
const RESPONSE_LIMIT = 2 * MIB;

/** OCR、翻訳と座標検証をページ一枚に限定するワーカー側の契約。 */
export interface PageOcr {
  /** 一つの試行を実行する。応答とエラーは内部サービスから公開契約の型へ変換する。 */
  translate(bytes: Buffer, image: ImageInfo, sourceLanguage: string, targetLanguage: string,
    signal: AbortSignal): Promise<EngineResult>;
}

/** 一枚だけを既存 AI v1 に送り、応答を正規化する。バックオフと再試行はワーカーが管理する。 */
export class OcrClient implements PageOcr {
  constructor(private readonly base: URL, private readonly apiKey: string, private readonly request = fetch) {}

  /** 既存の multipart フィールドと内部認証を維持し、ユーザーのセッションを渡さない。 */
  async translate(bytes: Buffer, image: ImageInfo, sourceLanguage: string, targetLanguage: string,
    signal: AbortSignal): Promise<EngineResult> {
    const form = new FormData();
    form.set("file", new Blob([new Uint8Array(bytes)], { type: image.contentType }), "page");
    form.set("sourceLanguage", sourceLanguage);
    form.set("targetLanguage", targetLanguage);

    // AI 呼び出しには一つのタイムアウトを適用し、他ホストへのリダイレクトを許可しない。
    let response: Response;
    try {
      response = await this.request(new URL(PAGE_ROUTE, this.base), {
        method: "POST", headers: { "X-API-KEY": this.apiKey }, body: form, redirect: "error",
        signal: AbortSignal.any([signal, AbortSignal.timeout(90_000)]),
      });
    } catch {
      throw new WorkFailure("OCR_UNAVAILABLE", "OCR", true);
    }
    if (!response.ok) {
      await response.body?.cancel();
      if ([400, 413, 415, 422].includes(response.status)) throw new WorkFailure("INVALID_IMAGE", "VALIDATE");
      throw new WorkFailure("OCR_UNAVAILABLE", "OCR",
        response.status === 408 || response.status === 429 || response.status >= 500);
    }

    // 検証済みの画像と寸法・座標・各領域の順序が一致する場合だけ結果を返す。
    try {
      const body = await limitedBody(response, RESPONSE_LIMIT, invalid());
      return parseResult(JSON.parse(body.toString("utf8")), image);
    } catch (error) {
      if (error instanceof WorkFailure) throw error;
      if (error instanceof SyntaxError) throw invalid();
      throw new WorkFailure("OCR_UNAVAILABLE", "OCR", true);
    }
  }
}

// 成功、空ページ、部分翻訳を区別し、認められた失敗コードだけを公開する。
function parseResult(value: unknown, image: ImageInfo): EngineResult {
  const { state, segments, widthPx, heightPx, ocrContractVersion, errorCode, retryable } = record(value);
  if (widthPx !== image.widthPx || heightPx !== image.heightPx || ocrContractVersion !== 1 ||
      !Array.isArray(segments) || segments.length > 300 ||
      (state !== "READY" && state !== "NO_TEXT" && state !== "FAILED")) throw invalid();
  const verified = segments.map((segment, order) => readSegment(segment, order, image));
  if (new Set(verified.map((segment) => segment.segmentId)).size !== verified.length) throw invalid();

  const result: EngineResult = { state, ocrContractVersion: 1, segments: verified };
  if (state === "FAILED") {
    if (errorCode === "OCR_UNCERTAIN" && retryable === false) {
      result.failure = { code: errorCode, stage: "OCR", retryable };
    } else if (errorCode === "TRANSLATION_TEMPORARY" && retryable === true) {
      result.failure = { code: errorCode, stage: "TRANSLATE", retryable };
    } else {
      throw invalid();
    }
  } else if ((errorCode != null || (retryable != null && retryable !== false)) ||
      (state === "NO_TEXT" && verified.length !== 0) ||
      (state === "READY" && (verified.length === 0 || verified.some((segment) => segment.needsReview)))) {
    throw invalid();
  }
  return result;
}

// 信頼度、書字方向と必須フィールドを照合し、余分な上流フィールドは取り込まない。
function readSegment(value: unknown, order: number, image: ImageInfo): Segment {
  const { segmentId, readingOrder, sourceText, translatedText, polygon, confidence, writingMode, needsReview } =
    record(value);
  if (!validText(segmentId, 128) || readingOrder !== order || !validText(sourceText, 16_384) ||
      typeof needsReview !== "boolean" || (translatedText !== null && !validText(translatedText, 16_384)) ||
      (!needsReview && translatedText === null) || (confidence !== null && !bounded(confidence, 1)) ||
      typeof writingMode !== "string" || !WRITING_MODES.has(writingMode)) throw invalid();
  return {
    segmentId, readingOrder, sourceText, translatedText, polygon: readPolygon(polygon, image),
    confidence, writingMode, needsReview,
  };
}

// 画面上端から時計回りの凸四角形と画像境界を確認する。
function readPolygon(value: unknown, image: ImageInfo): [number, number][] {
  if (!Array.isArray(value) || value.length !== 4) throw invalid();
  const points: [number, number][] = value.map((point) => {
    if (!Array.isArray(point) || point.length !== 2 ||
        !bounded(point[0], image.widthPx) || !bounded(point[1], image.heightPx)) throw invalid();
    return [point[0], point[1]];
  });
  const [firstX, firstY] = points[0]!;
  for (let index = 0; index < points.length; index += 1) {
    const [ax, ay] = points[index]!;
    const [bx, by] = points[(index + 1) % 4]!;
    const [cx, cy] = points[(index + 2) % 4]!;
    if ((bx - ax) * (cy - by) - (by - ay) * (cx - bx) <= 0 ||
        ay < firstY || (ay === firstY && ax < firstX)) throw invalid();
  }
  return points;
}

const validText = (value: unknown, limit: number): value is string =>
  typeof value === "string" && value.length <= limit && value.trim().length > 0;
const bounded = (value: unknown, limit: number): value is number =>
  typeof value === "number" && Number.isFinite(value) && value >= 0 && value <= limit;
const invalid = () => new WorkFailure("DISPLAY_DATA_INVALID", "RENDER");
