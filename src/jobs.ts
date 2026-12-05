import { randomUUID } from "node:crypto";
import { hash, readResult, type AssetStorage, Tickets } from "./assets.js";
import {
  DAY, HttpFailure, IDENTIFIER, IMAGE_TYPES, LANGUAGES, MAX_IMAGE, MAX_PAGES, MAX_UPLOAD, MINUTE, record, UUID,
} from "./contracts.js";
import type { Input, Job, JobStatus, Page, PageState, SourceKind } from "./contracts.js";
import { EpisodeLinks } from "./input.js";
import { Repository, type AccountTransaction, type DeletionOperation } from "./repository.js";

export const RESULT_TTL = 7 * DAY;
const ACTIVE_TTL = 4 * 60 * MINUTE;
const OPEN_LIMIT = 5;
const OPEN_STATES = new Set<JobStatus>(["AWAITING_UPLOAD", "PREPARING", "READY", "QUEUED", "RUNNING"]);
type Action = "prepare" | "start" | "cancel" | "retry";
type Selection = { pageIds: string[]; revision: number };
type Declaration = Omit<Input, "objectId" | "sha256">;

/** ログイン中の所有者、署名付き原本、入力・実行状態を既存 REST DTO へ接続する。 */
export class Jobs {
  constructor(
    private readonly repo: Repository,
    private readonly assets: AssetStorage,
    private readonly tickets: Tickets,
    private readonly links: EpisodeLinks,
    private readonly now = Date.now,
  ) {}

  /** 入力を検証して下書きを作成する。許可リンクだけは準備を同時に予約する。 */
  async create(owner: string, key: string, body: unknown) {
    const source = record(record(body).source);
    const { sourceLanguage, targetLanguage } = record(body);
    const kind = source.kind;
    if (typeof sourceLanguage !== "string" || typeof targetLanguage !== "string" ||
        !LANGUAGES.has(sourceLanguage) || !LANGUAGES.has(targetLanguage) || sourceLanguage === targetLanguage ||
        (kind !== "FILES" && kind !== "ZIP" && kind !== "LINK")) throw invalid("INVALID_REQUEST");

    // 冪等性の指紋にはサーバーが割り当てる ID や時刻を含めない。
    const declarations = readDeclarations(kind, source);
    const sourceLink = kind === "LINK" ? this.links.canonical(source.url) : undefined;
    const digest = hash(JSON.stringify({ kind, sourceLanguage, targetLanguage, sourceLink, declarations }));
    return this.repo.account(owner, { create: true }, async (tx) => {
      const time = this.now();
      const previous = await tx.replay("create", key, digest);
      if (previous) return this.view(await this.active(tx, previous, time), time);
      await this.requireSlot(tx, time);

      const job: Job = {
        id: randomUUID(), owner, sourceKind: kind, sourceLanguage, targetLanguage, sourceLink, revision: 1,
        status: sourceLink ? "PREPARING" : "AWAITING_UPLOAD",
        expiresAt: time + DAY, uploadExpiresAt: time + 15 * MINUTE,
        workAt: sourceLink ? time : null, pages: [], inputIssues: [], prepareAttempts: 0,
        inputs: declarations.map((value) => ({ ...value, objectId: randomUUID() })),
      };
      await tx.insert(job);
      await tx.remember("create", key, digest, job.id);
      return this.view(job, time);
    });
  }

  /** 所有者だけに現在のジョブ、候補順序と各状態の件数を返す。 */
  get(owner: string, id: string) {
    return this.repo.account(owner, {}, async (tx) => {
      const time = this.now();
      return this.view(await this.active(tx, id, time), time);
    });
  }

  /** 準備・開始・取消・再試行を一つのロックと冪等キーで確定する。 */
  async change(owner: string, id: string, action: Action, key: string, body: unknown) {
    const selection = action === "start" || action === "retry" ? readSelection(body) : undefined;
    const digest = hash(JSON.stringify([id, selection]));
    return this.repo.account(owner, {}, async (tx) => {
      const time = this.now();
      const job = await this.active(tx, id, time);
      if (await tx.replay(action, key, digest)) return this.view(job, time);

      // 成功した状態変更にだけ受理キーを記録する。
      if (action === "prepare") this.prepare(job, time);
      else if (action === "cancel") this.cancel(job, time);
      else if (action === "start") this.start(job, selection!, time);
      else await this.retry(tx, job, selection!, time);
      job.revision += 1;
      await tx.save(job);
      await tx.remember(action, key, digest, id);
      return this.view(job, time);
    });
  }

  /** 所有者に、ページ原本の期限付き URL と確定した OCR 結果を返す。 */
  page(owner: string, id: string, pageId: string) {
    return this.repo.account(owner, {}, async (tx) => {
      const time = this.now();
      const job = await this.active(tx, id, time);
      const page = job.pages.find((item) => item.id === pageId);
      if (!page) throw missing();

      const expires = Math.min(job.expiresAt, time + 5 * MINUTE);
      const result = page.resultObject ? await readResult(this.assets, id, page.resultObject) : undefined;
      return {
        ...summary(page),
        originalURL: page.image ? this.tickets.issue("GET", id, page.objectId, expires) : undefined,
        assetExpiresAt: page.image ? iso(expires) : undefined,
        widthPx: page.image?.widthPx,
        heightPx: page.image?.heightPx,
        ocrContractVersion: result?.ocrContractVersion,
        segments: result?.segments ?? [],
      };
    });
  }

  /** 署名、宣言サイズと完全な受信を確認してから非公開領域にアップロードを保存する。 */
  async upload(id: string, object: string, query: Record<string, unknown>, type: string | undefined,
    body: AsyncIterable<Buffer>): Promise<void> {
    this.tickets.verify("PUT", id, object, query, this.now());
    const owner = await this.repo.ownerOf(id);
    const size = await this.repo.account(owner, {}, async (tx) => {
      const job = await this.active(tx, id, this.now());
      return uploadInput(job, object, type).sizeBytes;
    });

    // 遅い転送中は DB をロックしない。保存直前に期限と取消・退会を再検査する。
    const bytes = await readUpload(body, size);
    const sha256 = hash(bytes);
    await this.repo.account(owner, {}, async (tx) => {
      const time = this.now();
      this.tickets.verify("PUT", id, object, query, time);
      const job = await this.active(tx, id, time);
      const input = uploadInput(job, object, type);
      if (input.sha256 && input.sha256 !== sha256) throw conflict("UPLOAD_CONTENT_MISMATCH");
      if (input.sha256 === sha256) return;
      await this.assets.write(id, object, "upload", bytes);
      input.sha256 = sha256;
      await tx.save(job);
    });
  }

  /** 現在も有効な署名付き原本を、セッションを要求せずに返す。 */
  async original(id: string, object: string, query: Record<string, unknown>) {
    this.tickets.verify("GET", id, object, query, this.now());
    const owner = await this.repo.ownerOf(id);
    return this.repo.account(owner, {}, async (tx) => {
      const time = this.now();
      this.tickets.verify("GET", id, object, query, time);
      const job = await this.active(tx, id, time);
      const page = job.pages.find((item) => item.objectId === object && item.image);
      if (!page?.image) throw missing();
      const bytes = await this.assets.read(id, object, "original");
      if (hash(bytes) !== page.sha256) throw new HttpFailure(503, "TEMPORARILY_UNAVAILABLE");
      return { type: page.image.contentType, bytes };
    });
  }

  /** 退会イベント受領時にアクセスを遮断し、永続的な削除処理を予約する。 */
  closeAccount(owner: string, operation: DeletionOperation): Promise<void> {
    return this.repo.account(owner, { create: true, includeDeleted: true }, async (tx) => {
      if (tx.deleted) {
        if (tx.deletion?.operationId !== operation.operationId ||
            tx.deletion.requestedAtUtc !== operation.requestedAtUtc) throw conflict("IDEMPOTENCY_CONFLICT");
        return;
      }
      await tx.close(this.now(), operation);
    });
  }

  /** 退会処理の呼び出し側へ、永続フェンスとオブジェクト削除の両方が確定したかを返す。 */
  accountCleanupComplete(owner: string, operationId: string): Promise<boolean> {
    return this.repo.account(owner, { includeDeleted: true }, async (tx) => {
      if (tx.deletion?.operationId !== operationId) throw missing();
      return !await tx.hasJobs();
    });
  }

  // 所有者照合後にだけ有効期限を通知する。
  private async active(tx: AccountTransaction, id: string, time: number): Promise<Job> {
    const job = await tx.job(id);
    if (job.status === "EXPIRED" || job.expiresAt <= time) throw new HttpFailure(410, "JOB_EXPIRED");
    return job;
  }

  // 開いているジョブ数を、作成または再試行と同じアカウントロックで制限する。
  private async requireSlot(tx: AccountTransaction, time: number): Promise<void> {
    if (await tx.openJobs(time) >= OPEN_LIMIT) throw new HttpFailure(429, "QUOTA_EXCEEDED");
  }

  // 全ファイルが確定した後だけ非同期準備を許可する。
  private prepare(job: Job, time: number): void {
    if (job.status !== "AWAITING_UPLOAD") throw conflict("STATE_CONFLICT");
    if (job.inputs.some((input) => !input.sha256)) {
      throw conflict(time >= job.uploadExpiresAt ? "UPLOAD_TICKET_EXPIRED" : "UPLOAD_INCOMPLETE");
    }
    job.status = "PREPARING";
    job.workAt = time;
  }

  // 選ばれたページに新しい連番を設定し、残りを公開リストから外す。
  private start(job: Job, request: Selection, time: number): void {
    if (job.status !== "READY") throw conflict("STATE_CONFLICT");
    job.pages = select(job, request).map((page, order) => ({ ...page, order }));
    job.status = "QUEUED";
    job.workAt = time;
    job.expiresAt = time + ACTIVE_TTL;
  }

  // 既に確定した成果を保持し、以後のワーカーによる書き戻しを止める。
  private cancel(job: Job, time: number): void {
    if (!OPEN_STATES.has(job.status)) throw conflict("STATE_CONFLICT");
    job.status = "CANCELLED";
    job.workAt = null;
    job.prepareLease = undefined;
    job.expiresAt = time + RESULT_TTL;
    for (const page of job.pages) {
      if (page.state !== "PENDING" && page.state !== "RUNNING") continue;
      page.state = "CANCELLED";
      page.lease = undefined;
      page.leaseUntil = undefined;
    }
  }

  // 失敗した選択ページだけを戻し、成功済みページと順序を維持する。
  private async retry(tx: AccountTransaction, job: Job, request: Selection, time: number): Promise<void> {
    if (job.status !== "FAILED" && job.status !== "PARTIAL_FAILED") throw conflict("STATE_CONFLICT");
    const pages = select(job, request);
    if (pages.some((page) => page.state !== "FAILED" || !page.failure?.retryable)) {
      throw invalid("INVALID_SELECTION");
    }
    await this.requireSlot(tx, time);
    for (const page of pages) {
      page.state = "PENDING";
      page.failure = undefined;
      page.attempt = 0;
      page.nextRun = 0;
    }
    job.status = "QUEUED";
    job.workAt = time;
    job.expiresAt = time + ACTIVE_TTL;
  }

  // 内部のオブジェクトキーとリース情報を公開 DTO に含めない。
  private view(job: Job, time: number) {
    const counts = { pending: 0, running: 0, ready: 0, noText: 0, failed: 0, cancelled: 0 };
    const keys: Record<PageState, keyof typeof counts> = {
      PENDING: "pending", RUNNING: "running", READY: "ready", NO_TEXT: "noText", FAILED: "failed",
      CANCELLED: "cancelled",
    };
    for (const page of job.pages) counts[keys[page.state]] += 1;
    const uploads = job.status === "AWAITING_UPLOAD" && job.uploadExpiresAt > time
      ? job.inputs.map((input) => ({
        clientFileId: input.clientFileId, method: "PUT",
        url: this.tickets.issue("PUT", job.id, input.objectId, job.uploadExpiresAt),
        headers: { "Content-Type": input.contentType }, expiresAt: iso(job.uploadExpiresAt),
      })) : undefined;
    return {
      jobId: job.id, sourceKind: job.sourceKind, sourceLanguage: job.sourceLanguage, targetLanguage: job.targetLanguage,
      status: job.status, revision: job.revision, expiresAt: iso(job.expiresAt), pages: job.pages.map(summary), counts,
      uploads, inputIssues: job.inputIssues, failure: job.failure, attribution: job.attribution,
    };
  }
}

// 入力の種類に応じた排他的なフィールドと全体上限を検査する。
function readDeclarations(kind: SourceKind, source: Record<string, unknown>): Declaration[] {
  if (kind === "LINK") {
    if (source.files != null || source.archive != null) throw invalid("INVALID_REQUEST");
    return [];
  }
  const zip = kind === "ZIP";
  if (source.url != null || (zip && (source.archive == null || source.files != null)) ||
      (!zip && (source.archive != null || !Array.isArray(source.files) || source.files.length === 0))) {
    throw invalid("INVALID_REQUEST");
  }
  const declarations = zip ? [source.archive] : source.files as unknown[];
  if (declarations.length > MAX_PAGES) throw limitExceeded();
  const files = declarations.map((value) => declaration(value, zip));
  if (new Set(files.map((file) => file.clientFileId)).size !== files.length) throw invalid("INVALID_REQUEST");
  if (files.reduce((sum, file) => sum + file.sizeBytes, 0) > MAX_UPLOAD) throw limitExceeded();
  return files;
}

// 表示名をパスとして扱わず、宣言のメディアタイプと整数サイズを確認する。
function declaration(input: unknown, zip: boolean): Declaration {
  const { clientFileId, fileName, contentType, sizeBytes } = record(input);
  if (typeof clientFileId !== "string" || !IDENTIFIER.test(clientFileId)) throw invalid("INVALID_REQUEST");
  if (typeof fileName !== "string" || !fileName.trim() || fileName.length > 255 ||
      fileName === "." || fileName === ".." || /[\u0000-\u001f\u007f-\u009f/\\:]/.test(fileName)) {
    throw invalid("INVALID_FILE_NAME");
  }
  if (typeof contentType !== "string" || (zip ? contentType !== "application/zip" : !IMAGE_TYPES.has(contentType))) {
    throw new HttpFailure(415, "UNSUPPORTED_MEDIA_TYPE");
  }
  if (typeof sizeBytes !== "number" || !Number.isSafeInteger(sizeBytes) ||
      sizeBytes < 1 || sizeBytes > (zip ? MAX_UPLOAD : MAX_IMAGE)) throw limitExceeded();
  return { clientFileId, fileName, contentType, sizeBytes };
}

// 順序を含む一意な UUID リストを正規化する。
function readSelection(body: unknown): Selection {
  const { pageIds, revision } = record(body);
  if (!Array.isArray(pageIds) || pageIds.length === 0 || pageIds.length > MAX_PAGES ||
      pageIds.some((id) => typeof id !== "string" || !UUID.test(id)) ||
      typeof revision !== "number" || !Number.isSafeInteger(revision)) throw invalid("INVALID_SELECTION");
  const normalized = (pageIds as string[]).map((id) => id.toLowerCase());
  if (new Set(normalized).size !== normalized.length) throw invalid("INVALID_SELECTION");
  return { pageIds: normalized, revision };
}

// 古いスナップショットや別ジョブのページを使う選択を拒否する。
function select(job: Job, request: Selection): Page[] {
  if (job.revision !== request.revision) throw conflict("STALE_REVISION");
  const pages = new Map(job.pages.map((page) => [page.id, page]));
  return request.pageIds.map((id) => {
    const page = pages.get(id);
    if (!page) throw invalid("INVALID_SELECTION");
    return page;
  });
}

// 署名済みアップロードオブジェクトをその宣言と照合する。
function uploadInput(job: Job, id: string, type: string | undefined): Input {
  if (job.status !== "AWAITING_UPLOAD") throw conflict("STATE_CONFLICT");
  const input = job.inputs.find((item) => item.objectId === id);
  if (!input) throw missing();
  if (type !== input.contentType) throw new HttpFailure(415, "UNSUPPORTED_MEDIA_TYPE");
  return input;
}

// 宣言サイズを超えた受信を停止し、短い送信も公開しない。
async function readUpload(body: AsyncIterable<Buffer>, expected: number): Promise<Buffer> {
  const parts: Buffer[] = [];
  let length = 0;
  for await (const part of body) {
    length += part.length;
    if (length > expected) throw invalid("UPLOAD_CONTENT_MISMATCH");
    parts.push(part);
  }
  if (length !== expected) throw invalid("UPLOAD_CONTENT_MISMATCH");
  return Buffer.concat(parts, length);
}

const summary = (page: Page) =>
  ({ pageId: page.id, order: page.order, state: page.state, fileName: page.fileName, failure: page.failure });
const iso = (epoch: number) => new Date(epoch).toISOString();
const invalid = (code: string) => new HttpFailure(400, code);
const conflict = (code: string) => new HttpFailure(409, code);
const missing = () => new HttpFailure(404, "NOT_FOUND");
const limitExceeded = () => new HttpFailure(413, "INPUT_LIMIT_EXCEEDED");
