import type { Job } from "./model.js";

export type DeletionOperation = { operationId: string; requestedAtUtc: string };
export type JobAddress = { jobId: string; owner: string };
export type AccountOptions = { create?: boolean; includeDeleted?: boolean };

/** 一つの所有者をロックしている間にだけ使用できる永続操作。 */
export interface AccountTransaction {
  readonly deleted: boolean;
  readonly deletion?: DeletionOperation;
  job(id: string): Promise<Job>;
  openJobIds(now: number): Promise<string[]>;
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
  /** 実行候補を予定順に返す。実行権は後続の取引で取得する。 */
  work(now: number): Promise<JobAddress[]>;
  /** 現時点の期限切れ候補を返す。削除可否は後続の取引で確認する。 */
  cleanup(now: number): Promise<JobAddress[]>;
}
