import type { AssetKey } from "./ports.js";
import type { Job } from "./model.js";

export type DeletionOperation = { operationId: string; requestedAtUtc: string };
export type JobAddress = { jobId: string; owner: string };
export type AccountOptions = { create?: boolean; includeDeleted?: boolean };

/** 一つの転送を特定する不変の予約。版は予約時点の値で、取消後のジョブの版とは区別する。 */
export type WriteIntent = JobAddress & {
  id: string;
  revision: number;
  startedAt: number;
  scope?: string;
  keys: AssetKey[];
};

/** 一つの所有者をロックしている間にだけ使用できる永続操作。 */
export interface AccountTransaction {
  readonly deleted: boolean;
  readonly deletion?: DeletionOperation;
  job(id: string): Promise<Job>;
  openJobIds(now: number): Promise<string[]>;
  /** 公開前の試行を予約し、公開時には同じ版の予約を一度だけ消費する。 */
  reserve(job: Job, intent: string, keys: AssetKey[], now: number, scope?: string): Promise<void>;
  consume(job: Job, intent: string): Promise<void>;
  /** 全転送の終了が確認された予約だけを対象に、未公開なら回収可能へ一度だけ遷移する。 */
  releaseUnpublished(intent: WriteIntent, discardAt: number): Promise<boolean>;
  /** 退会後も未回収の書き込みが残っていれば false を返す。 */
  canPurge(id: string): Promise<boolean>;
  insert(job: Job): Promise<void>;
  save(job: Job): Promise<void>;
  replay(operation: string, key: string, digest: string): Promise<string | undefined>;
  remember(operation: string, key: string, digest: string, id: string): Promise<void>;
  close(now: number, operation: DeletionOperation): Promise<void>;
  hasJobs(): Promise<boolean>;
  remove(id: string): Promise<void>;
}

/** 所有者のフェンス、ジョブ、再送キーを同じ取引で扱うジョブ永続化ポート。 */
export interface JobStore {
  /** 処理が成功したら確定し、例外時には同じ取引で行った書き込みを取り消す。 */
  account<T>(owner: string, options: AccountOptions, action: (tx: AccountTransaction) => Promise<T>): Promise<T>;
  /** ロック前の所有者候補を得る。後続操作は取引内で有効性を検証する。 */
  ownerOf(id: string): Promise<string>;
  /** 実行候補を予定順に返す。準備限定時は件数制限の前に絞り、実行権は後続の取引で取得する。 */
  work(now: number, prepareOnly?: boolean): Promise<JobAddress[]>;
  /** 異常終了後の再走査を早める。時刻だけでは削除を許可しない。 */
  wakeMultipart(intent: WriteIntent, now: number): Promise<void>;
  /** 同じ保存先の対象を公開不能にした後でだけ、外部の終了照合に渡す。 */
  claimMultipart(scope: string, now: number): Promise<WriteIntent[]>;
  /** 終了と未公開を確認済みの試行だけを取得し、回収の成功または再試行を管理する。 */
  discarded(now: number, scope?: string): Promise<{ id: string; job: string; keys: AssetKey[] }[]>;
  settleDiscard(intent: string, retryAt?: number): Promise<void>;
  /** 現時点の期限切れ候補を返す。削除可否は後続の取引で確認する。 */
  cleanup(now: number): Promise<JobAddress[]>;
}
