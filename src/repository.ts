import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import { HttpFailure, type Job } from "./contracts.js";

type StateRow = RowDataPacket & { state_json: Job | string | null };
type OwnerRow = RowDataPacket & {
  deleted_at: number | string | null; delete_operation_id: string | null; delete_requested_at: string | null;
};
export type DeletionOperation = { operationId: string; requestedAtUtc: string };
type JobKey = RowDataPacket & { job_id: string; owner_id: string };
type ReplayRow = RowDataPacket & { digest: string; job_id: string };

/** MySQL/TiDB 互換の状態、実行時刻と冪等キーを、同じトランザクションで管理する。 */
export class Repository {
  constructor(private readonly pool: Pool) {}

  /** 同じアカウントの操作を直列化し、退会済みアカウントへの書き戻しを防ぐ。 */
  async account<T>(
    owner: string,
    options: { create?: boolean; includeDeleted?: boolean },
    action: (tx: AccountTransaction) => Promise<T>,
  ): Promise<T> {
    const connection = await this.pool.getConnection();
    try {
      await connection.beginTransaction();
      if (options.create) {
        await connection.execute(
          "INSERT INTO webtoon_accounts (owner_id) VALUES (?) ON DUPLICATE KEY UPDATE owner_id = owner_id",
          [owner],
        );
      }
      const [[row]] = await connection.execute<OwnerRow[]>(
        `SELECT deleted_at, delete_operation_id, delete_requested_at
         FROM webtoon_accounts WHERE owner_id = ? FOR UPDATE`, [owner],
      );
      if (!row || (row.deleted_at !== null && !options.includeDeleted)) {
        throw new HttpFailure(404, "NOT_FOUND");
      }

      // アカウントを先にロックし、ジョブと退会処理のロック順序を統一する。
      const deletion = row.delete_operation_id && row.delete_requested_at
        ? { operationId: row.delete_operation_id, requestedAtUtc: row.delete_requested_at } : undefined;
      const value = await action(new AccountTransaction(connection, owner, row.deleted_at !== null, deletion));
      await connection.commit();
      return value;
    } catch (error) {
      await connection.rollback();
      throw error;
    } finally {
      connection.release();
    }
  }

  /** 署名を検証したアセット操作を正しいアカウントのトランザクションへ振り分ける。 */
  async ownerOf(id: string): Promise<string> {
    const [[row]] = await this.pool.execute<JobKey[]>("SELECT owner_id FROM webtoon_jobs WHERE job_id = ?", [id]);
    if (!row) throw new HttpFailure(404, "NOT_FOUND");
    return row.owner_id;
  }

  /** 最も早い処理予定から有効なジョブを調べる。実行権は行ロック中に取得する。 */
  async work(now: number): Promise<JobKey[]> {
    const [rows] = await this.pool.execute<JobKey[]>(
      `SELECT j.job_id, j.owner_id FROM webtoon_jobs j JOIN webtoon_accounts a USING (owner_id)
       WHERE j.work_at <= ? AND j.expires_at > ? AND a.deleted_at IS NULL
       ORDER BY j.work_at, j.job_id LIMIT 16`, [now, now],
    );
    return rows;
  }

  /** 有効期限または退会によって削除対象になったジョブを取得する。 */
  async cleanup(now: number): Promise<JobKey[]> {
    const [rows] = await this.pool.execute<JobKey[]>(
      `SELECT job_id, owner_id FROM webtoon_jobs WHERE expires_at <= ?
       ORDER BY expires_at, job_id LIMIT 16`, [now],
    );
    return rows;
  }
}

/** 採番された一つのアカウントをロックしている間だけ有効なトランザクション。 */
export class AccountTransaction {
  constructor(
    private readonly connection: PoolConnection,
    private readonly owner: string,
    readonly deleted: boolean,
    readonly deletion?: DeletionOperation,
  ) {}

  /** 所有者のジョブだけを取得する。 */
  async job(id: string): Promise<Job> {
    const [[row]] = await this.connection.execute<StateRow[]>(
      "SELECT state_json FROM webtoon_jobs WHERE owner_id = ? AND job_id = ? FOR UPDATE", [this.owner, id],
    );
    if (!row?.state_json) throw new HttpFailure(404, "NOT_FOUND");
    return typeof row.state_json === "string" ? JSON.parse(row.state_json) as Job : row.state_json;
  }

  /** 指定時刻に有効で、まだ処理の余地があるジョブの数を返す。 */
  async openJobs(now: number): Promise<number> {
    const [[row]] = await this.connection.execute<(RowDataPacket & { count: number })[]>(
      `SELECT COUNT(*) AS count FROM webtoon_jobs WHERE owner_id = ? AND expires_at > ?
       AND JSON_UNQUOTE(JSON_EXTRACT(state_json, '$.status'))
       IN ('AWAITING_UPLOAD','PREPARING','READY','QUEUED','RUNNING')`, [this.owner, now],
    );
    return Number(row?.count ?? 0);
  }

  /** 新規ジョブとワーカーが照会する索引値を保存する。 */
  async insert(job: Job): Promise<void> {
    await this.connection.execute(
      "INSERT INTO webtoon_jobs (job_id, owner_id, expires_at, work_at, state_json) VALUES (?, ?, ?, ?, ?)",
      [job.id, this.owner, job.expiresAt, job.workAt, JSON.stringify(job)],
    );
  }

  /** 既存ジョブ、処理予定と期限を同時に更新する。 */
  async save(job: Job): Promise<void> {
    await this.connection.execute(
      "UPDATE webtoon_jobs SET expires_at = ?, work_at = ?, state_json = ? WHERE owner_id = ? AND job_id = ?",
      [job.expiresAt, job.workAt, JSON.stringify(job), this.owner, job.id],
    );
  }

  /** 既存キーは同じ入力だけを再生する。異なる入力には競合エラーを返す。 */
  async replay(operation: string, key: string, digest: string): Promise<string | undefined> {
    const [[row]] = await this.connection.execute<ReplayRow[]>(
      `SELECT job_id, digest FROM webtoon_idempotency
       WHERE owner_id = ? AND operation = ? AND request_key = ? FOR UPDATE`, [this.owner, operation, key],
    );
    if (row && row.digest !== digest) throw new HttpFailure(409, "IDEMPOTENCY_CONFLICT");
    return row?.job_id;
  }

  /** 成功した操作の冪等キーを状態更新と同じトランザクションに記録する。 */
  async remember(operation: string, key: string, digest: string, id: string): Promise<void> {
    await this.connection.execute(
      "INSERT INTO webtoon_idempotency (owner_id, operation, request_key, digest, job_id) VALUES (?, ?, ?, ?, ?)",
      [this.owner, operation, key, digest, id],
    );
  }

  /** 認証済み退会を確定し、個人データを消して R2 清掃に必要なジョブ ID だけを残す。 */
  async close(now: number, operation: DeletionOperation): Promise<void> {
    // 退会フェンス、個人データを含む JSON とリプレイ記録の消去を同時に確定する。
    await this.connection.execute(
      `UPDATE webtoon_accounts SET deleted_at = ?, delete_operation_id = ?, delete_requested_at = ?
       WHERE owner_id = ?`, [now, operation.operationId, operation.requestedAtUtc, this.owner],
    );
    await this.connection.execute("DELETE FROM webtoon_idempotency WHERE owner_id = ?", [this.owner]);
    await this.connection.execute(
      "UPDATE webtoon_jobs SET expires_at = LEAST(expires_at, ?), work_at = NULL, state_json = NULL WHERE owner_id = ?",
      [now, this.owner],
    );
  }

  /** 残存するアセット清掃ジョブの有無を確認する。 */
  async hasJobs(): Promise<boolean> {
    const [[row]] = await this.connection.execute<JobKey[]>(
      "SELECT job_id FROM webtoon_jobs WHERE owner_id = ? LIMIT 1", [this.owner],
    );
    return Boolean(row);
  }

  /** アセットを消去した後、ジョブと冪等キーを削除する。 */
  async remove(id: string): Promise<void> {
    await this.connection.execute("DELETE FROM webtoon_idempotency WHERE owner_id = ? AND job_id = ?", [this.owner, id]);
    await this.connection.execute("DELETE FROM webtoon_jobs WHERE owner_id = ? AND job_id = ?", [this.owner, id]);
  }
}
