import { randomUUID } from "node:crypto";
import { StoppedWriteError, type AssetKey, type AssetStorage, type MultipartStorage, type UploadKey } from "./ports.js";
import { MAX_IMAGE, UUID, type Job } from "./model.js";
import type { JobStore, WriteIntent } from "./job-store.js";

/** 試行ごとに採番した非公開キーと転送内容。DB に記録するのはキーだけ。 */
export type AssetWrite = AssetKey & { bytes: Buffer };

type Publication = {
  owner: string;
  id: string;
  writes: AssetWrite[];
  now: () => number;
  authorize: (job: Job, time: number) => boolean;
  apply: (job: Job, time: number) => void;
  signal?: AbortSignal;
  leaseUntil?: number;
};

/**
 * 所有者ロック内で予約と公開を別々に確定し、その間の PUT では DB 接続を保持しない。
 * authorize は前後で同じ条件を検査し、再送済み・失効なら false、要求違反なら例外を返す。
 * apply は最後の検査に通った最新のジョブだけを同期的に変更する。
 */
export async function publishAssets(repo: JobStore, assets: AssetStorage, request: Publication): Promise<void> {
  const { owner, id, writes, now, signal, leaseUntil } = request;
  if (assets.multipart && writes.length) return publishMultipart(repo, assets.multipart, request);

  const intent = randomUUID();
  const keys = writes.map(({ object, kind }) => ({ object, kind }));

  // I/O のない失敗・再試行の確定には予約も二回目の取引も不要。
  const reservation = await repo.account(owner, {}, async (tx) => {
    const job = await tx.job(id);
    const time = now();
    if (!request.authorize(job, time)) return;
    if (!keys.length) {
      request.apply(job, time);
      await tx.save(job);
      return;
    }

    await tx.reserve(job, intent, keys, time);
    return { owner, jobId: id, id: intent, revision: job.revision, startedAt: time, keys };
  });
  if (!reservation) return;

  // リース切れだけでは PUT 完了を証明できない。進行中の予約は清掃対象にしない。
  let terminal = true;
  let published = false;
  try {
    for (const { object, kind, bytes } of writes) {
      if (signal?.aborted || (leaseUntil !== undefined && now() >= leaseUntil)) return;

      // 一件でも結果が不明なら全キーを保留する。例外で後続の送信も停止する。
      terminal = false;
      try {
        await assets.write(id, object, kind, bytes);
        terminal = true;
      } catch (error) {
        terminal = error instanceof StoppedWriteError;
        throw error;
      }
    }

    // 確定した他のアップロードを消さないよう、最初のスナップショットを保存し直さない。
    published = await repo.account(owner, {}, async (tx) => {
      const job = await tx.job(id);
      const time = now();
      if (!request.authorize(job, time) || job.revision !== reservation.revision) return false;

      await tx.consume(job, intent);
      request.apply(job, time);
      await tx.save(job);
      return true;
    });
  } finally {
    // 未送信・全送信終了後の取消・終了が確実な失敗だけを回収へ移す。時刻では終了を推測しない。
    // COMMIT 応答喪失時も公開済みなら予約が存在しない。ここではオブジェクトに触れない。
    if (!published && terminal) {
      await repo.account(owner, { includeDeleted: true }, (tx) => tx.releaseUnpublished(reservation, now()));
    }
  }
}

// 100 枚で三段階の要求を各 25 組に収める。本文は同時に画像一枚の上限までとし、複製しない。
const ORIGINAL_CONCURRENCY = 4;

/**
 * 準備中の原本だけを小さな組に分ける。失敗後の次の組と、進行中のパートの確定を止める。
 * 完了順でキーを連結せず、元の添字を渡す。開始した要求がすべて戻ってから例外を伝える。
 */
async function runGroups(
  count: number, limit: number, stopped: () => boolean, size: (index: number) => number,
  run: (index: number, canContinue: () => boolean) => Promise<void>,
  recheck?: () => Promise<boolean>,
): Promise<boolean> {
  let interrupted = false;
  let failed = false;
  let firstError: unknown;
  const canContinue = () => {
    if (failed || interrupted || stopped()) interrupted = true;
    return !interrupted;
  };

  // 先頭の一件は単独でも必ず扱う。単一 ZIP アップロードの従来の上限は変えない。
  let next = 0;
  while (next < count && canContinue()) {
    // 別プロセスが取消を確定した場合も、次の組を始める前に停止する。
    if (next > 0 && recheck && !await recheck()) return false;

    let bytes = 0;
    const active: Promise<void>[] = [];
    while (next < count && active.length < limit && canContinue()) {
      const length = size(next);
      if (active.length && bytes + length > MAX_IMAGE) break;
      bytes += length;

      // 最初の失敗を維持する。他の要求は自分の終了点まで待ち、途中で清掃を起動しない。
      active.push(run(next++, canContinue).catch((error) => {
        if (!failed) firstError = error;
        failed = true;
      }));
    }
    await Promise.all(active);
    if (failed) throw firstError;
  }
  return canContinue();
}

// 空の転送を先に発行する。全識別子の COMMIT 前にプロセスが終了しても本文は送信されない。
async function publishMultipart(repo: JobStore, store: MultipartStorage, request: Publication): Promise<void> {
  const { owner, id, writes, now, signal, leaseUntil, authorize } = request;
  const stopped = () => signal?.aborted || (leaseUntil !== undefined && now() >= leaseUntil);
  const revision = await repo.account(owner, {}, async (tx) => {
    const job = await tx.job(id);
    if (!stopped() && authorize(job, now())) return job.revision;
  });
  if (revision === undefined) return;

  // 作成中は DB 接続を返す。途中で失効した空の転送は可能なら停止し、応答不明なら空のまま失効させる。
  const limit = writes.every((item) => item.kind === "original") ? ORIGINAL_CONCURRENCY : 1;
  const recheck = limit === 1 ? undefined : () => repo.account(owner, {}, async (tx) => {
    const job = await tx.job(id);
    return !stopped() && job.revision === revision && authorize(job, now());
  });
  const keys: UploadKey[] = [];
  let reservation: WriteIntent | undefined;
  let published = false;
  try {
    const created = await runGroups(writes.length, limit, stopped, () => 0, async (index) => {
      const { object, kind } = writes[index]!;
      keys[index] = await store.begin(id, { object, kind });
    }, recheck);
    if (!created) return;

    // 退会・取消・他の成功を再確認し、全キーと転送先を一つの取引で固定してから本文を許可する。
    const intent = randomUUID();
    reservation = await repo.account(owner, {}, async (tx) => {
      const job = await tx.job(id);
      const time = now();
      if (stopped() || !authorize(job, time) || job.revision !== revision) return;
      await tx.reserve(job, intent, keys, time, store.scope);
      return { owner, jobId: id, id: intent, revision, startedAt: time, keys, scope: store.scope };
    });
    if (!reservation) return;

    // 送信先は確定した uploadId だけ。中断後に別の転送を開始したり単一 PUT に戻したりしない。
    const sent = await runGroups(keys.length, limit, stopped, (index) => writes[index]!.bytes.length,
      async (index, canContinue) => {
        await store.send(id, keys[index]!, writes[index]!.bytes, signal, canContinue);
      }, recheck);
    if (!sent) return;

    // 公開と回収は同じ予約を競う。停止処理が先に確定した場合は consume が必ず失敗する。
    published = await repo.account(owner, {}, async (tx) => {
      const job = await tx.job(id);
      const time = now();
      if (stopped() || !authorize(job, time) || job.revision !== revision) return false;
      await tx.consume(job, intent);
      request.apply(job, time);
      await tx.save(job);
      return true;
    });
  } finally {
    if (!reservation) {
      // 予約の COMMIT 応答を失った場合も送信前。DB に残った行は通常の照合で回収できる。
      // 作成中の失敗では未設定の添字が残る。返された ID だけを回収し、取消後も全件を待つ。
      const known = keys.filter(Boolean);
      await runGroups(known.length, limit, () => false, () => 0, async (index) => {
        await store.abort(id, known[index]!).catch(() => undefined);
      });
    } else if (!published) {
      // 復旧を促すだけで、未確定のまま削除可能にはしない。DB 障害時も初回走査時刻が残る。
      await repo.wakeMultipart(reservation, now());
    }
  }
}

/**
 * 独立した確認記録の読み取り専用ポート。呼び出し元が入力したフラグは証拠として扱わない。
 * 発行元の再開を遮断し、全キーの全送信が終了したことを確認できない場合は記録を返さない。
 */
export type ReadVerifiedStop = (id: string) => Promise<{
  recordId: string;
  intent: WriteIntent;
  writerFenced: boolean;
  allRequestsTerminal: boolean;
  target: { revision: number } | { deletionId: string };
} | undefined>;

/**
 * 管理用の単一予約復旧。検証済み記録と現在の DB が一致する場合だけ回収を許可する。
 * HTTP へ公開せず、読取側の障害時は例外を伝える。false は変更なしであり削除完了を意味しない。
 */
export async function recoverStoppedWrite(
  repo: JobStore, id: string, readVerified: ReadVerifiedStop, now = Date.now,
): Promise<boolean> {
  // 証拠取得はロック外。終了を裏付ける記録がない限り、NULL の予約と削除義務を維持する。
  if (!UUID.test(id)) return false;
  const receipt = await readVerified(id);
  if (!receipt || receipt.writerFenced !== true || receipt.allRequestsTerminal !== true ||
      !receipt.recordId.trim() || receipt.intent.id !== id) return false;

  // 照合中に外部アダプターが値を変更できないようにする。確認後の退会・版変更は再確認を要する。
  const { intent, target } = structuredClone(receipt);
  // 手動の旧形式向け経路から multipart の終了検査を飛ばすことは許可しない。
  if (intent.scope !== undefined || intent.keys?.some((key) => key.uploadId || key.writeId)) return false;
  if (!UUID.test(intent.jobId) || !Number.isSafeInteger(intent.revision) || intent.revision < 1 ||
      !Number.isSafeInteger(intent.startedAt) || !Array.isArray(intent.keys) || !intent.keys.length) return false;
  return repo.account(intent.owner, { includeDeleted: true }, async (tx) => {
    if ("deletionId" in target) {
      if (!tx.deleted || !UUID.test(target.deletionId) || tx.deletion?.operationId !== target.deletionId) return false;
    } else {
      if (tx.deleted || (await tx.job(intent.jobId)).revision !== target.revision) return false;
    }

    return tx.releaseUnpublished(intent, now());
  });
}
