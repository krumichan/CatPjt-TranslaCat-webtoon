import { randomUUID } from "node:crypto";
import { publishAssets, type AssetWrite } from "./asset-writes.js";
import { hash } from "./asset-content.js";
import { JobFailure, MINUTE, WorkFailure } from "./model.js";
import type { EngineResult, Failure, ImageInfo, Job, Page } from "./model.js";
import { imageInfo, MAX_EPISODE_PIXELS, prepareInput } from "./input.js";
import { RESULT_TTL } from "./policy.js";
import type { AssetStorage, EpisodeSource, PageOcr } from "./ports.js";
import type { JobStore } from "./job-store.js";

const ATTEMPT_LIMIT = 3;
const LEASE_DURATION = 2 * MINUTE;
type Claim = { job: Job; lease: string; page?: Page };
type PageOutput = { result?: EngineResult; failure?: Failure; bytes?: Buffer; image?: ImageInfo };

/** 一つの専用ワーカーレーンで、準備または一枚処理を実行する。 */
export class Worker {
  private active?: { claim: Claim; abort: AbortController };
  private running = false;

  constructor(
    private readonly repo: JobStore,
    private readonly assets: AssetStorage,
    private readonly links: EpisodeSource,
    private readonly ocr: PageOcr | undefined,
    private readonly now = Date.now,
  ) {}

  /**
   * タイマーが渡す終了信号を受け、準備またはページ OCR を一件だけ進める。
   * 別の tick が処理中、終了済み、実行権がない場合は外部 I/O を開始しない。
   * 処理が失敗しても実行中の参照を片付け、次回の tick に持ち越さない。
   */
  async tick(signal: AbortSignal): Promise<void> {
    if (this.running || signal.aborted) return;

    // 実行権取得の await より先に印を付け、重複タイマーで二件を取得しない。
    this.running = true;
    try {
      const claim = await this.claim();
      if (!claim) return;

      // ワーカー停止と所有者による取消のどちらでも、同じ上流 I/O へ中断を伝える。
      const abort = new AbortController();
      this.active = { claim, abort };
      const combined = AbortSignal.any([signal, abort.signal]);
      if (claim.page) await this.page(claim, claim.page, combined);
      else await this.prepare(claim, combined);
    } finally {
      // 完了・例外の両方で、終了した実行権へ後続の取消を送らないようにする。
      this.active = undefined;
      this.running = false;
    }
  }

  /** 取消または退会の確定後、実行中の対象 I/O を可能な場合に中断する。 */
  interrupt(match: { jobId: string } | { owner: string }): void {
    const active = this.active;
    if (!active) return;

    // 操作によってジョブ単位またはアカウント単位で一致を調べ、無関係な実行は継続する。
    if (
      "jobId" in match
        ? active.claim.job.id === match.jobId
        : active.claim.job.owner === match.owner
    ) {
      active.abort.abort();
    }
  }

  /** 未公開キーを先に回収し、進行中の PUT がない失効済みジョブだけを削除する。 */
  async cleanup(report: () => void): Promise<void> {
    // 公開を先に遮断し、外部で全 ID の終了を確認してから所有者と公開参照を再検査する。
    const multipart = this.assets.multipart;
    if (multipart) {
      for (const intent of await this.repo.claimMultipart(multipart.scope, this.now())) {
        try {
          await multipart.reconcile(intent.jobId, intent.keys);
          const released = await this.repo.account(intent.owner, { includeDeleted: true },
            (tx) => tx.releaseUnpublished(intent, this.now()));
          if (!released) report();
        } catch {
          // 権限不足・識別子不一致・中断応答では予約と公開禁止を維持し、次の走査で再検査する。
          report();
        }
      }
    }

    // 部分失敗では全キーを次回も試す。別の試行が確定したキーはこの一覧に入らない。
    for (const intent of await this.repo.discarded(this.now(), multipart?.scope)) {
      try {
        await this.assets.discard(intent.job, intent.keys);
        await this.repo.settleDiscard(intent.id);
      } catch {
        report();
        await this.repo.settleDiscard(intent.id, this.now() + MINUTE);
      }
    }

    // 退会処理は JSON を消してもジョブ行を残す。全キー消去の成功まで完了を通知しない。
    for (const { owner, jobId } of await this.repo.cleanup(this.now())) {
      try {
        await this.purge(owner, jobId);
      } catch (error) {
        if (!(error instanceof JobFailure && error.kind === "missing")) report();
      }
    }
  }

  // 失効を先に永続化してからロックを解放する。R2 障害時は同じ行を再走査できるようにする。
  private async purge(owner: string, id: string): Promise<void> {
    const options = { includeDeleted: true };
    const plan = await this.repo.account(owner, options, async (tx) => {
      if (!await tx.canPurge(id)) return;
      if (tx.deleted) return { remove: true };

      // 検索後に期限が延長された場合は一切削除しない。通常失効は削除待ちと 410 保持期間を区別する。
      const job = await tx.job(id);
      if (job.expiresAt > this.now()) return;
      if (job.status === "EXPIRED") return { remove: !job.purgePending };

      job.status = "EXPIRED";
      job.purgePending = true;
      job.workAt = null;
      job.inputs = [];
      job.pages = [];
      job.inputIssues = [];
      job.sourceLink = undefined;
      job.attribution = undefined;
      job.failure = undefined;
      job.prepareLease = undefined;
      job.revision += 1;
      await tx.save(job);
      return { remove: false };
    });
    if (!plan) return;

    // R2 の一覧、削除と空の再確認はトランザクション外。途中の退会は次の取引で優先する。
    await this.assets.removeJob(id);
    await this.repo.account(owner, options, async (tx) => {
      if (!await tx.canPurge(id)) return;
      if (tx.deleted) return tx.remove(id);

      // 他の清掃が先に終了した場合は 410 期間を延長したり、保持中の行を削除したりしない。
      const job = await tx.job(id);
      if (job.status !== "EXPIRED" || job.expiresAt > this.now()) return;
      if (plan.remove && !job.purgePending) return tx.remove(id);
      if (!job.purgePending) return;

      job.purgePending = undefined;
      job.expiresAt = this.now() + RESULT_TTL;
      await tx.save(job);
    });
  }

  // 実行予定時刻に達した候補のうち、アカウントロック内で取得できた実行権を返す。
  // 競合で候補が削除されていたときは次へ進み、他の保存障害は呼び出し元へ伝える。
  private async claim(): Promise<Claim | undefined> {
    for (const candidate of await this.repo.work(this.now(), !this.ocr)) {
      try {
        const claim = await this.repo.account(candidate.owner, {}, async (tx) => {
          const job = await tx.job(candidate.jobId);
          const time = this.now();
          if (job.expiresAt <= time || job.workAt === null || job.workAt > time) return;

          // 検索後に別のワーカーが準備を完了していても、休止中はページの試行回数と実行権に触れない。
          if (!this.ocr && job.status !== "PREPARING") return;

          // 一覧取得後の更新を見直した上で、現在の試行だけが使える新しい実行権を割り当てる。
          const lease = randomUUID();
          const page = job.status === "PREPARING" ? undefined : claimPage(job, lease, time);
          if (job.status === "PREPARING") {
            if (job.prepareAttempts >= ATTEMPT_LIMIT) {
              job.status = "FAILED";
              job.failure = { code: "PREPARATION_TIMEOUT", stage: "ACQUIRE", retryable: false };
              job.expiresAt = time + RESULT_TTL;
              job.workAt = null;
              job.prepareLease = undefined;
            } else {
              job.prepareAttempts += 1;
              job.prepareLease = lease;
              job.workAt = time + LEASE_DURATION;
            }
          }

          // 実行権を先に永続化し、保存が失敗した試行では上流を呼ばない。
          job.revision += 1;
          await tx.save(job);
          if (page || (job.status === "PREPARING" && job.prepareLease === lease)) return { job, lease, page };
        });
        if (claim) return claim;
      } catch (error) {
        if (!(error instanceof JobFailure && error.kind === "missing")) throw error;
      }
    }
  }

  // 準備の実行権と中断信号を受け、検証した候補または準備の失敗を確定する。
  // 現在の実行権が有効な場合だけ書き戻す。再試行可能な失敗は期限付きで再予約する。
  private async prepare(claim: Claim, signal: AbortSignal): Promise<void> {
    let prepared: Awaited<ReturnType<typeof prepareInput>> | undefined;
    let error: Failure | undefined;
    // 画像の取得・検証をロック外で済ませ、アカウントの他の状態確認を待たせない。
    try {
      prepared = await prepareInput(claim.job, this.assets, this.links, signal);
      if (prepared.candidates.length === 0) error = { code: "INVALID_IMAGE", stage: "VALIDATE", retryable: false };
    } catch (cause) {
      error = failure(cause, "ASSET_STORE_TEMPORARY", "STORE");
    }
    if (signal.aborted) return;

    // prepareInput は試行ごとに新しいページと原本キーを採番する。全枚の保存後にだけ一覧を公開する。
    const writes: AssetWrite[] = [];
    for (const item of prepared?.candidates ?? []) {
      if (item.bytes) writes.push({ object: item.page.objectId, kind: "original", bytes: item.bytes });
    }
    await this.complete(claim, signal, writes, (job, time) => {
      job.prepareLease = undefined;
      if (error?.retryable && job.prepareAttempts < ATTEMPT_LIMIT) {
        job.workAt = time + retryDelay(job.prepareAttempts);
        return;
      }

      // リースが有効な試行だけが候補順・入力エラー・帰属表示を一緒に確定する。
      job.pages = prepared?.candidates.map((item) => item.page) ?? [];
      job.inputIssues = prepared?.issues ?? [];
      job.attribution = prepared?.attribution;
      job.failure = error ? { ...error, retryable: false } : undefined;
      job.status = error ? "FAILED" : "READY";
      job.workAt = null;
      if (error) job.expiresAt = time + RESULT_TTL;
    });
  }

  // 取得済みのページ実行権で原本一枚を OCR にかけ、現在の試行なら結果を保存する。
  // 失敗はページ状態へ変換し、残り試行回数がある一時障害は再予約する。
  private async page(claim: Claim, claimed: Page, signal: AbortSignal): Promise<void> {
    if (!this.ocr) return;
    const output: PageOutput = {};
    // 原本の画像情報を確認し、送信直前の中断も反映する。
    try {
      const bytes = await this.readPage(claim.job, claimed, output, signal);
      const image = output.image ?? claimed.image;
      if (!image) throw new WorkFailure("INVALID_IMAGE", "VALIDATE");

      signal.throwIfAborted();
      output.result = await this.ocr.translate(bytes, image, claim.job.sourceLanguage, claim.job.targetLanguage, signal);
      output.failure = output.result.failure;
    } catch (cause) {
      output.failure = failure(cause, "ASSET_STORE_TEMPORARY", "STORE");
    }
    if (signal.aborted) return;

    // リンク原本も OCR 結果も試行単位で採番する。失効したリースの遅い PUT が次の成功を上書きしない。
    const writes: AssetWrite[] = [];
    const original = output.bytes && output.image ? { key: randomUUID(), digest: hash(output.bytes) } : undefined;
    if (original && output.bytes) {
      writes.push({ object: original.key, kind: "original", bytes: output.bytes });
    }
    const result = output.result ? randomUUID() : undefined;
    if (result) {
      writes.push({ object: result, kind: "result", bytes: Buffer.from(JSON.stringify(output.result)) });
    }

    await this.complete(claim, signal, writes, (job, time) => {
      const page = job.pages.find((item) => item.id === claimed.id)!;
      if (original) {
        page.objectId = original.key;
        page.image = output.image;
        page.sha256 = original.digest;
      }
      if (result) page.resultObject = result;

      // オブジェクトの保存が済んでから実行権を解放し、再試行または完了状態を確定する。
      page.lease = undefined;
      page.leaseUntil = undefined;
      page.failure = output.failure;
      if (output.failure?.retryable && page.attempt < ATTEMPT_LIMIT) {
        page.state = "PENDING";
        page.nextRun = time + retryDelay(page.attempt);
      } else {
        page.state = output.failure ? "FAILED" : output.result!.state;
      }
      schedule(job, time);
    });
  }

  // 取得済み原本を再使用し、リンク由来の場合だけ取得・累積画素制限を処理する。
  private async readPage(job: Job, page: Page, output: PageOutput, signal: AbortSignal): Promise<Buffer> {
    if (page.image) {
      const bytes = await this.assets.read(job.id, page.objectId, "original");
      if (hash(bytes) !== page.sha256) throw new WorkFailure("ORIGINAL_MISMATCH", "STORE");
      return bytes;
    }
    if (!page.sourcePath) throw new WorkFailure("INVALID_IMAGE", "VALIDATE");

    // 原本が未保存のリンクだけ取得する。実画像を検証して累積予算を確認した後で、保存用出力に入れる。
    const bytes = await this.links.acquire(page.sourcePath, signal);
    const image = await imageInfo(bytes);
    const otherPixels = job.pages.reduce((sum, item) => sum + (item.image ? item.image.widthPx * item.image.heightPx : 0),
      0);
    if (otherPixels + image.widthPx * image.heightPx > MAX_EPISODE_PIXELS) {
      throw new WorkFailure("INPUT_LIMIT_EXCEEDED", "VALIDATE");
    }

    output.image = image;
    output.bytes = bytes;
    return bytes;
  }

  // 予約時と公開時の両方で取得時の版とリースを照合する。退会済みの試行は再実行しない。
  private async complete(
    claim: Claim,
    signal: AbortSignal,
    writes: AssetWrite[],
    apply: (job: Job, time: number) => void,
  ): Promise<void> {
    const { owner, id, revision, workAt } = claim.job;
    try {
      await publishAssets(this.repo, this.assets, {
        owner, id, writes, signal, now: this.now, leaseUntil: workAt ?? 0,
        authorize: (job, time) => {
          if (signal.aborted || job.expiresAt <= time || job.revision !== revision) return false;
          if (!claim.page) {
            return job.status === "PREPARING" && job.prepareLease === claim.lease && (job.workAt ?? 0) > time;
          }

          // ページごとの再割り当てと取消も確認し、古い成功・失敗の両方を破棄する。
          const page = job.pages.find((item) => item.id === claim.page!.id);
          return job.status === "RUNNING" && page?.state === "RUNNING" &&
            page.lease === claim.lease && (page.leaseUntil ?? 0) > time;
        },
        apply: (job, time) => {
          apply(job, time);
          job.revision += 1;
        },
      });
    } catch (error) {
      if (!(error instanceof JobFailure && error.kind === "missing")) throw error;
    }
  }
}

// 連番の先頭にある実行可能ページを取得し、期限切れリースを回収する。
function claimPage(job: Job, lease: string, time: number): Page | undefined {
  if (job.status !== "QUEUED" && job.status !== "RUNNING") return;
  if (job.pages.some((page) => page.state === "RUNNING" && (page.leaseUntil ?? 0) > time)) return;

  // 有効な実行権がないことを確かめ、対象ページを順に確認する。期限切れの試行枠が尽きたページは失敗で閉じる。
  for (const page of job.pages) {
    if (page.state !== "RUNNING" && (page.state !== "PENDING" || page.nextRun > time)) continue;
    if (page.attempt >= ATTEMPT_LIMIT) {
      page.state = "FAILED";
      page.failure = { code: "WORKER_TIMEOUT", stage: "OCR", retryable: true };
      page.lease = undefined;
      page.leaseUntil = undefined;
      continue;
    }

    // 失効時に再発見できるよう、当該リースとその期限をジョブの次回照会時刻まで同時に設定する。
    page.attempt += 1;
    page.lease = lease;
    page.leaseUntil = time + LEASE_DURATION;
    page.state = "RUNNING";
    job.status = "RUNNING";
    job.workAt = page.leaseUntil;
    return page;
  }
  schedule(job, time);
}

// 次の試行時刻を索引に反映し、全ページが終わった場合は結果と保管期限を確定する。
function schedule(job: Job, time: number): void {
  const next = job.pages.filter((page) => page.state === "PENDING" || page.state === "RUNNING")
    .map((page) => page.state === "RUNNING" ? page.leaseUntil ?? time : Math.max(time, page.nextRun));
  job.workAt = next.length ? Math.min(...next) : null;
  if (job.workAt !== null) return;

  // 待機・実行中がなくなって初めて終端状態を確定し、利用者向けの結果保管期限に切り替える。
  const ready = job.pages.filter((page) => page.state === "READY" || page.state === "NO_TEXT").length;
  job.status = ready === job.pages.length ? "SUCCEEDED" : ready === 0 ? "FAILED" : "PARTIAL_FAILED";
  job.expiresAt = time + RESULT_TTL;
}

const retryDelay = (attempt: number) => 1_000 * 2 ** Math.max(0, attempt - 1);
const failure = (error: unknown, code: string, stage: Failure["stage"]): Failure =>
  error instanceof WorkFailure ? error.failure : { code, stage, retryable: true };
