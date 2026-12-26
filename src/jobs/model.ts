export const JOBS = "/api/v1/image-translation/jobs";
export const MIB = 1024 * 1024;
export const MAX_IMAGE = 15 * MIB;
export const MAX_UPLOAD = 100 * MIB;
export const MAX_PAGES = 100;
export const MINUTE = 60_000;
export const DAY = 24 * 60 * MINUTE;
export const IMAGE_TYPES = new Set(["image/jpeg", "image/png", "image/webp"]);
export const LANGUAGES = new Set(["ja", "ko", "en"]);
export const IDENTIFIER = /^[A-Za-z0-9._~-]{1,128}$/;
export const UUID = /^[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$/;

export type SourceKind = "FILES" | "ZIP" | "LINK";
export type JobStatus = "AWAITING_UPLOAD" | "PREPARING" | "READY" | "QUEUED" | "RUNNING" |
  "SUCCEEDED" | "PARTIAL_FAILED" | "FAILED" | "CANCELLED" | "EXPIRED";
export type PageState = "PENDING" | "RUNNING" | "READY" | "NO_TEXT" | "FAILED" | "CANCELLED";
export type Stage = "ACQUIRE" | "VALIDATE" | "OCR" | "TRANSLATE" | "STORE" | "RENDER";
export type Failure = { code: string; stage: Stage; retryable: boolean };
export type InputIssue = { fileName: string; code: string; clientFileId?: string };
export type Attribution = {
  title: string; creator: string; sourceURL: string; licenseName: string; licenseURL: string; changes: string;
};
export type ImageInfo = { contentType: string; widthPx: number; heightPx: number };
export type Input = { objectId: string; clientFileId: string; fileName: string; contentType: string; sizeBytes: number;
  sha256?: string; ticketId?: string };
export type Segment = {
  segmentId: string; readingOrder: number; sourceText: string; translatedText: string | null;
  polygon: number[][]; confidence: number | null; writingMode: string; needsReview: boolean;
};
export type EngineResult = {
  state: "READY" | "NO_TEXT" | "FAILED"; ocrContractVersion: 1; segments: Segment[]; failure?: Failure;
};
export type Page = {
  id: string; objectId: string; fileName: string; order: number; state: PageState; image?: ImageInfo;
  sourcePath?: string; sha256?: string; resultObject?: string;
  failure?: Failure; lease?: string; leaseUntil?: number; attempt: number; nextRun: number;
};

/** 永続化するジョブの状態。原本と OCR 結果は個別の非公開オブジェクトに保存する。 */
export type Job = {
  id: string; owner: string; sourceKind: SourceKind; sourceLanguage: string; targetLanguage: string;
  sourceLink?: string; inputs: Input[]; inputIssues: InputIssue[]; attribution?: Attribution; pages: Page[];
  status: JobStatus; revision: number; expiresAt: number; uploadExpiresAt: number; workAt: number | null;
  prepareLease?: string; prepareAttempts: number; failure?: Failure; purgePending?: boolean;
};

/** ジョブの失敗理由を保持し、HTTP の状態コードは公開アダプターで選ぶ。 */
export type FailureKind = "invalid" | "unauthorized" | "missing" | "conflict" | "expired" |
  "limit" | "unsupportedMedia" | "unsupported" | "quota" | "unavailable";

/** 業務や保存で発生した公開可能な種類とコードを保持する。 */
export class JobFailure extends Error {
  constructor(readonly kind: FailureKind, readonly code: string, readonly openJobIds?: string[]) {
    super(code);
  }
}

/** ワーカーの公開可能な失敗コード、段階、再試行可否を保持する。 */
export class WorkFailure extends Error {
  readonly failure: Failure;

  constructor(code: string, stage: Stage, retryable = false) {
    super(code);
    this.failure = { code, stage, retryable };
  }
}

/** JSON オブジェクトを安全に検査できる形に絞る。 */
export function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
}
