import type { Pool, PoolConnection, RowDataPacket } from "mysql2/promise";
import { JobFailure, type Job } from "../../jobs/model.js";
import type { AccountOptions, AccountTransaction, DeletionOperation, JobAddress, JobStore } from "../../jobs/job-store.js";

type StateRow = RowDataPacket & { state_json: Job | string | null };
type OwnerRow = RowDataPacket & {
  deleted_at: number | string | null; delete_operation_id: string | null; delete_requested_at: string | null;
};
type JobKey = RowDataPacket & { job_id: string; owner_id: string };
type ReplayRow = RowDataPacket & { digest: string; job_id: string };

/** MySQL/TiDB 互換の状態、実行時刻と冪等キーを、同じトランザクションで管理する。 */
export class Repository implements JobStore {
  constructor(private readonly pool: Pool) {}

  /** 同じアカウントの操作を直列化し、退会済みアカウントへの書き戻しを防ぐ。 */
  async account<T>(
    owner: string,
    options: AccountOptions,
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
      // ジョブより先に所有者をロックし、通常の更新と退会に共通の直列化点を設ける。
      const [[row]] = await connection.execute<OwnerRow[]>(
        `SELECT deleted_at, delete_operation_id, delete_requested_at
         FROM webtoon_accounts WHERE owner_id = ? FOR UPDATE`, [owner],
      );
      if (!row || (row.deleted_at !== null && !options.includeDeleted)) {
        throw new JobFailure("missing", "NOT_FOUND");
      }

      // 一覧には削除済みの行もあり得る。ロック中に読んだ退会情報を、許可された掃除処理へ同じ取引で渡す。
      const deletion = row.delete_operation_id && row.delete_requested_at
        ? { operationId: row.delete_operation_id, requestedAtUtc: row.delete_requested_at } : undefined;
      const value = await action(new MysqlAccountTransaction(connection, owner, row.deleted_at !== null, deletion));
      // 呼び出し元に成功を返す前に変更を確定する。例外経路ではロールバックして接続をプールに戻す。
      await connection.commit();
      return value;
    } catch (error) {
      await connection.rollback();
      throw error;
    } finally {
      connection.release();
    }
  }

  /**
   * 検証済みのジョブ ID から後でロックする所有者を返す。対象が無い場合は NOT_FOUND で失敗する。
   * この検索はロックを取らないため、操作を許可する側はトランザクション内で状態を再確認する。
   */
  async ownerOf(id: string): Promise<string> {
    const [[row]] = await this.pool.execute<JobKey[]>("SELECT owner_id FROM webtoon_jobs WHERE job_id = ?", [id]);
    if (!row) throw new JobFailure("missing", "NOT_FOUND");
    return row.owner_id;
  }

  /** 最も早い処理予定から有効なジョブを調べる。実行権は行ロック中に取得する。 */
  async work(now: number): Promise<JobAddress[]> {
    const [rows] = await this.pool.execute<JobKey[]>(
      `SELECT j.job_id, j.owner_id FROM webtoon_jobs j JOIN webtoon_accounts a USING (owner_id)
       WHERE j.work_at <= ? AND j.expires_at > ? AND a.deleted_at IS NULL
       ORDER BY j.work_at, j.job_id LIMIT 16`, [now, now],
    );
    return rows.map(({ job_id, owner_id }) => ({ jobId: job_id, owner: owner_id }));
  }

  /** 有効期限または退会によって削除対象になったジョブを取得する。 */
  async cleanup(now: number): Promise<JobAddress[]> {
    const [rows] = await this.pool.execute<JobKey[]>(
      `SELECT job_id, owner_id FROM webtoon_jobs WHERE expires_at <= ?
       ORDER BY expires_at, job_id LIMIT 16`, [now],
    );
    return rows.map(({ job_id, owner_id }) => ({ jobId: job_id, owner: owner_id }));
  }
}

/** 採番された一つのアカウントをロックしている間だけ有効なトランザクション。 */
class MysqlAccountTransaction implements AccountTransaction {
  constructor(
    private readonly connection: PoolConnection,
    private readonly owner: string,
    readonly deleted: boolean,
    readonly deletion?: DeletionOperation,
  ) {}

  /**
   * このトランザクションの所有者に属するジョブの行をロックして復元する。
   * 行や状態 JSON が無い場合は NOT_FOUND で失敗する。返す状態は同じ所有者の更新判断に使える。
   */
  async job(id: string): Promise<Job> {
    const [[row]] = await this.connection.execute<StateRow[]>(
      "SELECT state_json FROM webtoon_jobs WHERE owner_id = ? AND job_id = ? FOR UPDATE", [this.owner, id],
    );
    if (!row?.state_json) throw new JobFailure("missing", "NOT_FOUND");

    // ドライバーが解析済み JSON を返す場合はそのまま使い、文字列の場合だけ解析する。
    return typeof row.state_json === "string" ? JSON.parse(row.state_json) as Job : row.state_json;
  }

  /** 指定時刻に枠を使うジョブの ID だけを返す。所有者の再開先と上限判定を一致させる。 */
  async openJobIds(now: number): Promise<string[]> {
    // 署名の期限切れで不足分を送れなくなった下書きだけを枠から外す。
    // 全原本の保存済みハッシュが揃えば、期限後でも prepare できるため引き続き数える。
    const [rows] = await this.connection.execute<(RowDataPacket & { job_id: string })[]>(
      `SELECT job_id FROM webtoon_jobs WHERE owner_id = ? AND expires_at > ?
       AND (
         JSON_UNQUOTE(JSON_EXTRACT(state_json, '$.status')) IN ('PREPARING','READY','QUEUED','RUNNING')
         OR (
           JSON_UNQUOTE(JSON_EXTRACT(state_json, '$.status')) = 'AWAITING_UPLOAD'
           AND (
             CAST(JSON_UNQUOTE(JSON_EXTRACT(state_json, '$.uploadExpiresAt')) AS UNSIGNED) > ?
             OR COALESCE(JSON_LENGTH(JSON_EXTRACT(state_json, '$.inputs[*].sha256')), 0)
               = JSON_LENGTH(JSON_EXTRACT(state_json, '$.inputs'))
           )
         )
       ) ORDER BY expires_at, job_id`, [this.owner, now, now],
    );
    return rows.map((row) => row.job_id);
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

  /**
   * 所有者と操作で絞った再送キーをロックして調べる。未登録なら undefined、同じ入力なら元のジョブ ID を返す。
   * 登録済みキーのダイジェストが異なる場合は IDEMPOTENCY_CONFLICT で失敗し、二重実行を防ぐ。
   */
  async replay(operation: string, key: string, digest: string): Promise<string | undefined> {
    const [[row]] = await this.connection.execute<ReplayRow[]>(
      `SELECT job_id, digest FROM webtoon_idempotency
       WHERE owner_id = ? AND operation = ? AND request_key = ? FOR UPDATE`, [this.owner, operation, key],
    );

    // 未使用と同じ入力の再送を区別してから、キーを別の入力に使い回す要求を拒否する。
    if (row && row.digest !== digest) throw new JobFailure("conflict", "IDEMPOTENCY_CONFLICT");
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
    // 退会を記録した取引内で応答の再生を止め、オブジェクト清掃に必要な行だけを残す。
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
