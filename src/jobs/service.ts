import { randomUUID } from "node:crypto";
import { publishAssets } from "./asset-writes.js";
import { hash, readResult } from "./asset-content.js";
import { DAY, JobFailure, IDENTIFIER, IMAGE_TYPES, LANGUAGES, MAX_IMAGE, MAX_PAGES, MAX_UPLOAD, MINUTE, record, UUID } from "./model.js";
import type { Input, Job, JobStatus, Page, PageState, SourceKind } from "./model.js";
import { ACTIVE_TTL, RESULT_TTL } from "./policy.js";
import type { AccountTransaction, DeletionOperation, JobStore } from "./job-store.js";
import type { AssetStorage, AssetTickets, EpisodeSource } from "./ports.js";

const OPEN_LIMIT = 5;
const OPEN_STATES = new Set<JobStatus>(["AWAITING_UPLOAD", "PREPARING", "READY", "QUEUED", "RUNNING"]);
type Action = "prepare" | "start" | "cancel" | "retry";
type Selection = { pageIds: string[]; revision: number };
type Declaration = Omit<Input, "objectId" | "ticketId" | "sha256">;

/** ログイン中の所有者、署名付き原本、入力・実行状態を既存 REST DTO へ接続する。 */
export class Jobs {
  constructor(
    private readonly repo: JobStore,
    private readonly assets: AssetStorage,
    private readonly tickets: AssetTickets,
    private readonly links: EpisodeSource,
    private readonly now = Date.now,
    private readonly ocrEnabled = true,
  ) {}

  /**
   * 所有者と再送キーを受け付け、検証済みの入力でジョブを作成する。
   * 同じ入力の再送は既存ジョブを返す。リンクは準備を予約し、ファイルはアップロード待ちにする。
   */
  async create(owner: string, key: string, body: unknown) {
    // 受付枠を使う前に言語方向と入力形式を確定し、形式に応じた宣言の検証へ進む。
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

      // 再送は新規枠を消費しない。新規時だけ上限を確認し、ジョブと再送情報を同時に記録する。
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

  /**
   * 所有者のジョブに対する準備・開始・取消・再試行を、アクション別の再送キーで確定する。
   * 開始・再試行はページ選択とリビジョンを受け取り、変更または再送後の公開状態を返す。
   */
  async change(owner: string, id: string, action: Action, key: string, body: unknown) {
    // 選択が必要なアクションだけ本文を解釈し、ジョブ ID と選択を再送判定に含める。
    const selection = action === "start" || action === "retry" ? readSelection(body) : undefined;
    // 既存の取消と「未完了なら破棄」を区別し、通常の再送キーの指紋は変えない。
    const discard = action === "cancel" ? record(body).ifIncomplete : undefined;
    if (discard !== undefined && discard !== true) throw invalid("INVALID_REQUEST");
    const digest = hash(JSON.stringify([id, discard ? { ifIncomplete: true } : selection]));
    return this.repo.account(owner, {}, async (tx) => {
      const time = this.now();
      const job = await this.active(tx, id, time);
      // 所有者と期限を確認した後に再送を扱い、一致する再送では状態を再度変更しない。
      if (await tx.replay(action, key, digest)) return this.view(job, time);

      // 切り離し前に受理した再送は上で返す。新規の実行要求には枠も再送キーも消費しない。
      if (!this.ocrEnabled && (action === "start" || action === "retry")) {
        throw new JobFailure("unavailable", "TEMPORARILY_UNAVAILABLE");
      }

      // 初回の操作だけ状態を変える。変更の成功後にリビジョンと受理キーを同じトランザクションで保存する。
      if (action === "prepare") this.prepare(job, time);
      else if (action === "cancel") this.cancel(job, time, discard === true);
      else if (action === "start") this.start(job, selection!, time);
      else await this.retry(tx, job, selection!, time);

      job.revision += 1;
      await tx.save(job);
      await tx.remember(action, key, digest, id);
      return this.view(job, time);
    });
  }

  /** 確定した OCR 結果をロック外で読み、応答直前まで同じ版に属する場合だけ返す。 */
  async page(owner: string, id: string, pageId: string) {
    // 公開可能なページだけから読み取りキーを選ぶ。クライアントの指定で直接ストレージを引かない。
    const snapshot = await this.repo.account(owner, {}, async (tx) => {
      const job = await this.active(tx, id, this.now());
      const page = job.pages.find((item) => item.id === pageId);
      if (!page) throw missing();
      return { revision: job.revision, object: page.resultObject };
    });
    const result = snapshot.object ? await readResult(this.assets, id, snapshot.object) : undefined;

    // 退会・期限・選択変更・再試行を再検査し、別の版の結果と原本 URL を混ぜない。
    return this.repo.account(owner, {}, async (tx) => {
      const time = this.now();
      const job = await this.active(tx, id, time);
      const page = job.pages.find((item) => item.id === pageId);
      if (!page || job.revision !== snapshot.revision || page.resultObject !== snapshot.object) throw missing();

      const expires = Math.min(job.expiresAt, time + 5 * MINUTE);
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

  /** 署名と宣言サイズを検査し、同じチケットの競合でも最初に確定した内容を保持する。 */
  async upload(id: string, object: string, query: Record<string, unknown>, type: string | undefined,
    body: AsyncIterable<Buffer>): Promise<void> {
    this.tickets.verify("PUT", id, object, query, this.now());
    const owner = await this.repo.ownerOf(id);
    const size = await this.repo.account(owner, {}, async (tx) => {
      const job = await this.active(tx, id, this.now());
      return uploadInput(job, object, type).sizeBytes;
    });

    // 本文受信も保存もロックの外で行う。公開チケットと物理キーを分け、並行 PUT による上書きを防ぐ。
    const bytes = await readUpload(body, size);
    const sha256 = hash(bytes);
    const key = randomUUID();
    await publishAssets(this.repo, this.assets, {
      owner, id, now: this.now, writes: [{ object: key, kind: "upload", bytes }],
      authorize: (job, time) => {
        this.tickets.verify("PUT", id, object, query, time);
        if (job.status === "EXPIRED" || job.expiresAt <= time) throw new JobFailure("expired", "JOB_EXPIRED");

        const input = uploadInput(job, object, type);
        if (input.sha256 && input.sha256 !== sha256) throw conflict("UPLOAD_CONTENT_MISMATCH");
        return !input.sha256;
      },
      apply: (job) => {
        // 旧データは objectId がチケットと保存先を兼ねる。確定後も同一 URL で再送できるようにする。
        const input = uploadInput(job, object, type);
        input.ticketId = object;
        input.objectId = key;
        input.sha256 = sha256;
      },
    });
  }

  /** 署名付き原本の取得前後に、チケット、所有者とジョブの版を検査する。 */
  async original(id: string, object: string, query: Record<string, unknown>) {
    this.tickets.verify("GET", id, object, query, this.now());
    const owner = await this.repo.ownerOf(id);

    // 退会済みの所有者は account が拒否する。ページ選択から外れた原本も返さない。
    const inspect = () => this.repo.account(owner, {}, async (tx) => {
      const time = this.now();
      this.tickets.verify("GET", id, object, query, time);
      const job = await this.active(tx, id, time);
      const page = job.pages.find((item) => item.objectId === object && item.image);
      if (!page?.image) throw missing();
      return { revision: job.revision, sha256: page.sha256, type: page.image.contentType };
    });

    // 読み出しとハッシュ計算の間に取消・退会・期限切れが確定していないか再検査する。
    const snapshot = await inspect();
    const bytes = await this.assets.read(id, object, "original");
    const digest = hash(bytes);
    const current = await inspect();
    if (snapshot.revision !== current.revision || snapshot.sha256 !== current.sha256) throw missing();
    if (digest !== current.sha256) throw new JobFailure("unavailable", "TEMPORARILY_UNAVAILABLE");
    return { type: current.type, bytes };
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
    if (job.status === "EXPIRED" || job.expiresAt <= time) throw new JobFailure("expired", "JOB_EXPIRED");
    return job;
  }

  // 開いているジョブ数を、作成または再試行と同じアカウントロックで制限する。
  private async requireSlot(tx: AccountTransaction, time: number): Promise<void> {
    const open = await tx.openJobIds(time);
    if (open.length >= OPEN_LIMIT) throw new JobFailure("quota", "QUOTA_EXCEEDED", open);
  }

  // 全ファイルが確定した後だけ非同期準備を許可する。
  private prepare(job: Job, time: number): void {
    if (job.status !== "AWAITING_UPLOAD") throw conflict("STATE_CONFLICT");
    if (job.inputs.some((input) => !input.sha256)) {
      throw conflict(time >= job.uploadExpiresAt ? "UPLOAD_TICKET_EXPIRED" : "UPLOAD_INCOMPLETE");
    }

    // 全宣言の保存確認が済んでから予定時刻を入れ、ワーカーに不足ファイルを処理させない。
    job.status = "PREPARING";
    job.workAt = time;
  }

  // 選ばれたページに新しい連番を設定し、残りを公開リストから外す。
  private start(job: Job, request: Selection, time: number): void {
    if (job.status !== "READY") throw conflict("STATE_CONFLICT");

    // リビジョンと所属ページを先に照合し、選択順を確定してからキューに載せる。
    job.pages = select(job, request).map((page, order) => ({ ...page, order }));
    job.status = "QUEUED";
    job.workAt = time;
    job.expiresAt = time + ACTIVE_TTL;
  }

  // 既に確定した成果を保持し、以後のワーカーによる書き戻しを止める。
  private cancel(job: Job, time: number, discard: boolean): void {
    if (!OPEN_STATES.has(job.status)) throw conflict("STATE_CONFLICT");

    // 最後の PUT と同じ所有者ロック内で再確認する。別の画面で完了した入力は破棄しない。
    if (discard && (job.status !== "AWAITING_UPLOAD" || job.inputs.every((input) => input.sha256))) {
      throw conflict("STATE_CONFLICT");
    }

    job.status = "CANCELLED";
    job.workAt = null;
    job.prepareLease = undefined;
    job.expiresAt = time + RESULT_TTL;
    // スケジュールを閉じた後、未完了の実行権だけ無効にする。既に確定した OCR 結果は残す。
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

    // 選択全体の再試行可否と枠を確認してから状態を戻し、一部のページだけ先に更新されることを防ぐ。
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
    // 現在もアップロード待ちで期限内の場合だけ URL を発行し、状態を進めた後は書き込み先を案内しない。
    const uploads = job.status === "AWAITING_UPLOAD" && job.uploadExpiresAt > time
      ? job.inputs.map((input) => ({
        clientFileId: input.clientFileId, method: "PUT",
        url: this.tickets.issue("PUT", job.id, input.ticketId ?? input.objectId, job.uploadExpiresAt),
        headers: { "Content-Type": input.contentType }, expiresAt: iso(job.uploadExpiresAt),
      })) : undefined;
    return {
      jobId: job.id, sourceKind: job.sourceKind, sourceLanguage: job.sourceLanguage, targetLanguage: job.targetLanguage,
      status: job.status, revision: job.revision, expiresAt: iso(job.expiresAt), pages: job.pages.map(summary), counts,
      uploadComplete: job.status === "AWAITING_UPLOAD" ? job.inputs.every((input) => !!input.sha256) : undefined,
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

  // 個別検証後に ID の重複と合計サイズを照合する。一件ずつ有効でも同じ宣言を二度使うことはできない。
  const files = declarations.map((value) => declaration(value, zip));
  if (new Set(files.map((file) => file.clientFileId)).size !== files.length) throw invalid("INVALID_REQUEST");
  if (files.reduce((sum, file) => sum + file.sizeBytes, 0) > MAX_UPLOAD) throw limitExceeded();
  return files;
}

// 表示名をパスとして扱わず、宣言のメディアタイプと整数サイズを確認する。
function declaration(input: unknown, zip: boolean): Declaration {
  const { clientFileId, fileName, contentType, sizeBytes } = record(input);
  if (typeof clientFileId !== "string" || !IDENTIFIER.test(clientFileId)) throw invalid("INVALID_REQUEST");

  // 表示用の名前は空欄、特殊なパス要素、区切り文字を拒否する。保存先のパスには使わない。
  if (
    typeof fileName !== "string" ||
    !fileName.trim() ||
    fileName.length > 255 ||
    fileName === "." ||
    fileName === ".." ||
    /[\u0000-\u001f\u007f-\u009f/\\:]/.test(fileName)
  ) {
    throw invalid("INVALID_FILE_NAME");
  }

  // 入力方式ごとに許可する形式とサイズが異なる。認めた宣言だけを後続のアップロードに引き継ぐ。
  if (
    typeof contentType !== "string" ||
    (zip ? contentType !== "application/zip" : !IMAGE_TYPES.has(contentType))
  ) {
    throw new JobFailure("unsupportedMedia", "UNSUPPORTED_MEDIA_TYPE");
  }
  if (
    typeof sizeBytes !== "number" ||
    !Number.isSafeInteger(sizeBytes) ||
    sizeBytes < 1 ||
    sizeBytes > (zip ? MAX_UPLOAD : MAX_IMAGE)
  ) throw limitExceeded();
  return { clientFileId, fileName, contentType, sizeBytes };
}

// 順序を含む一意な UUID リストを正規化する。
function readSelection(body: unknown): Selection {
  const { pageIds, revision } = record(body);
  if (!Array.isArray(pageIds) || pageIds.length === 0 || pageIds.length > MAX_PAGES ||
      pageIds.some((id) => typeof id !== "string" || !UUID.test(id)) ||
      typeof revision !== "number" || !Number.isSafeInteger(revision)) throw invalid("INVALID_SELECTION");

  // UUID の大小文字を揃えてから重複を確認し、同じページを異なる表記で選べないようにする。
  const normalized = (pageIds as string[]).map((id) => id.toLowerCase());
  if (new Set(normalized).size !== normalized.length) throw invalid("INVALID_SELECTION");
  return { pageIds: normalized, revision };
}

// 古いスナップショットや別ジョブのページを使う選択を拒否する。
function select(job: Job, request: Selection): Page[] {
  if (job.revision !== request.revision) throw conflict("STALE_REVISION");

  // 現在のジョブのページだけを引き、要求された順序のまま実行側へ渡す。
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

  // アップロードできる期間に限り、対象 ID と宣言された形式を照合する。
  const input = job.inputs.find((item) => (item.ticketId ?? item.objectId) === id);
  if (!input) throw missing();
  if (type !== input.contentType) throw new JobFailure("unsupportedMedia", "UNSUPPORTED_MEDIA_TYPE");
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
  // 受信中に超過を拒否した上で、不足も確認する。宣言どおりの本文だけを保存に渡す。
  if (length !== expected) throw invalid("UPLOAD_CONTENT_MISMATCH");
  return Buffer.concat(parts, length);
}

const summary = (page: Page) =>
  ({ pageId: page.id, order: page.order, state: page.state, fileName: page.fileName, failure: page.failure });
const iso = (epoch: number) => new Date(epoch).toISOString();
const invalid = (code: string) => new JobFailure("invalid", code);
const conflict = (code: string) => new JobFailure("conflict", code);
const missing = () => new JobFailure("missing", "NOT_FOUND");
const limitExceeded = () => new JobFailure("limit", "INPUT_LIMIT_EXCEEDED");
