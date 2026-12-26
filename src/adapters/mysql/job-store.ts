import type { Pool, PoolConnection, ResultSetHeader, RowDataPacket } from "mysql2/promise";
import type { AssetKey } from "../../jobs/ports.js";
import { JobFailure, MINUTE, UUID, type Job } from "../../jobs/model.js";
import type {
  AccountOptions, AccountTransaction, DeletionOperation, JobAddress, JobStore, WriteIntent,
} from "../../jobs/job-store.js";

type StateRow = RowDataPacket & { state_json: Job | string | null };
type OwnerRow = RowDataPacket & {
  deleted_at: number | string | null; delete_operation_id: string | null; delete_requested_at: string | null;
};
type JobKey = RowDataPacket & { job_id: string; owner_id: string };
type ReplayRow = RowDataPacket & { digest: string; job_id: string };

type IntentRow = RowDataPacket & { objects_json: AssetKey[] | string };
type PendingRow = IntentRow & JobKey & { intent_id: string; revision: number | string; started_at: number | string };

// 予約と回収の両方で既存の公開キーを保護する。旧形式はチケットと物理キーを兼用する。
function unreferenced(job: Job, keys: AssetKey[]): boolean {
  const ids = new Set(keys.map((key) => key.object));
  return !job.inputs.some((input) => ids.has(input.objectId) || (input.ticketId && ids.has(input.ticketId))) &&
    !job.pages.some((page) => ids.has(page.objectId) || (page.resultObject && ids.has(page.resultObject)));
}

// 種類・順序を含めて予約全体を照合する。部分一致や空の一覧を回収許可に使用しない。
function sameKeys(stored: IntentRow["objects_json"], expected: AssetKey[]): boolean {
  const keys: AssetKey[] = typeof stored === "string" ? JSON.parse(stored) : stored;
  return Array.isArray(keys) && keys.length > 0 && keys.length === expected.length &&
    keys.every(({ object, kind, writeId, uploadId }, index) => UUID.test(object) && ["upload", "original", "result"].includes(kind) &&
      object === expected[index]?.object && kind === expected[index]?.kind &&
      uploadId === expected[index]?.uploadId && writeId === expected[index]?.writeId);
}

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
  async work(now: number, prepareOnly = false): Promise<JobAddress[]> {
    // 休止中の古い OCR が先頭 16 件を占めても後続の準備を選べるようにする。外部入力は連結しない。
    const filter = prepareOnly ? "AND JSON_UNQUOTE(JSON_EXTRACT(j.state_json, '$.status')) = 'PREPARING'" : "";
    const [rows] = await this.pool.execute<JobKey[]>(
      `SELECT j.job_id, j.owner_id FROM webtoon_jobs j JOIN webtoon_accounts a USING (owner_id)
       WHERE j.work_at <= ? AND j.expires_at > ? AND a.deleted_at IS NULL
       ${filter}
       ORDER BY j.work_at, j.job_id LIMIT 16`, [now, now],
    );
    return rows.map(({ job_id, owner_id }) => ({ jobId: job_id, owner: owner_id }));
  }

  /** 未公開の異常終了を速やかに照合する。既に公開または先取りされた場合は上書きしない。 */
  async wakeMultipart(intent: WriteIntent, now: number): Promise<void> {
    await this.pool.execute(
      `UPDATE webtoon_asset_writes SET recover_at = ?
       WHERE intent_id = ? AND job_id = ? AND revision = ? AND started_at = ? AND multipart_scope = ?
         AND fenced = 0 AND discard_at IS NULL`,
      [now, intent.id, intent.jobId, intent.revision, intent.startedAt, intent.scope],
    );
  }

  /** 公開用 DELETE と同じ行で競合させる。終了照合中の再起動でも公開権限は復活しない。 */
  async claimMultipart(scope: string, now: number): Promise<WriteIntent[]> {
    const [rows] = await this.pool.execute<PendingRow[]>(
      `SELECT w.intent_id, w.job_id, j.owner_id, w.revision, w.started_at, w.objects_json
       FROM webtoon_asset_writes w JOIN webtoon_jobs j ON j.job_id = w.job_id
       WHERE w.multipart_scope = ? AND w.recover_at <= ? AND w.discard_at IS NULL
       ORDER BY w.recover_at, w.intent_id LIMIT 8`, [scope, now],
    );

    // 一行の条件付き更新だけで公開を遮断する。再試行時刻は他の予約を先に進めるためのもの。
    const claimed: WriteIntent[] = [];
    for (const row of rows) {
      const [result] = await this.pool.execute<ResultSetHeader>(
        `UPDATE webtoon_asset_writes SET fenced = 1, recover_at = ?
         WHERE intent_id = ? AND job_id = ? AND revision = ? AND started_at = ?
           AND multipart_scope = ? AND recover_at <= ? AND discard_at IS NULL`,
        [now + MINUTE, row.intent_id, row.job_id, row.revision, row.started_at, scope, now],
      );
      if (result.affectedRows !== 1) continue;
      claimed.push({
        owner: row.owner_id, id: row.intent_id, jobId: row.job_id, revision: Number(row.revision),
        startedAt: Number(row.started_at), scope,
        keys: typeof row.objects_json === "string" ? JSON.parse(row.objects_json) : row.objects_json,
      });
    }
    return claimed;
  }

  /** 終了が確認された未公開キーだけを古い順に返す。NULL は経過時間に関係なく除外する。 */
  async discarded(now: number, scope?: string) {
    type Row = RowDataPacket & { intent_id: string; job_id: string; objects_json: AssetKey[] | string };
    const [rows] = await this.pool.execute<Row[]>(
      `SELECT intent_id, job_id, objects_json FROM webtoon_asset_writes
       WHERE multipart_scope <=> ? AND discard_at <= ? ORDER BY discard_at, intent_id LIMIT 16`,
      [scope ?? null, now],
    );
    return rows.map((row) => ({
      id: row.intent_id,
      job: row.job_id,
      keys: typeof row.objects_json === "string" ? JSON.parse(row.objects_json) as AssetKey[] : row.objects_json,
    }));
  }

  /** 消去成功なら予約を閉じ、失敗なら他のジョブを妨げないよう再試行時刻を進める。 */
  async settleDiscard(intent: string, retryAt?: number): Promise<void> {
    if (retryAt === undefined) {
      await this.pool.execute(
        "DELETE FROM webtoon_asset_writes WHERE intent_id = ? AND discard_at IS NOT NULL", [intent],
      );
      return;
    }

    await this.pool.execute(
      "UPDATE webtoon_asset_writes SET discard_at = ? WHERE intent_id = ? AND discard_at IS NOT NULL",
      [retryAt, intent],
    );
  }

  /** 期限・退会後も PUT 終了待ちの行は候補枠を消費させない。削除前にもロック下で照合する。 */
  async cleanup(now: number): Promise<JobAddress[]> {
    const [rows] = await this.pool.execute<JobKey[]>(
      `SELECT job_id, owner_id FROM webtoon_jobs j WHERE expires_at <= ?
       AND NOT EXISTS (SELECT 1 FROM webtoon_asset_writes w WHERE w.job_id = j.job_id)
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

  /** 検査済みのジョブに公開前のキーを予約する。本文や署名は退会後に残る表に入れない。 */
  async reserve(job: Job, intent: string, keys: AssetKey[], now: number, scope?: string): Promise<void> {
    // 公開済みのキーに対する誤った予約は PUT 前に拒否する。退会時には状態 JSON が消えるため。
    if (job.owner !== this.owner || !unreferenced(job, keys)) throw new JobFailure("conflict", "STATE_CONFLICT");

    // 通常は全要求の回収直後に wakeMultipart が走る。中断時も作業権限と最後の二要求の期限後に照合する。
    // この時刻は孤立した予約の再走査にだけ使い、転送終了の証明には使用しない。
    const fallback = now + (keys.length + 1) * MINUTE;
    const recoverAt = scope ? Math.min(fallback, (job.workAt ?? fallback) + MINUTE) : null;
    await this.connection.execute(
      `INSERT INTO webtoon_asset_writes
       (intent_id, job_id, revision, objects_json, started_at, multipart_scope, recover_at)
       VALUES (?, ?, ?, ?, ?, ?, ?)`,
      [intent, job.id, job.revision, JSON.stringify(keys), now, scope ?? null, recoverAt],
    );
  }

  /** 公開と同じ取引で現在の予約を消費する。回収に移った予約の再公開は許さない。 */
  async consume(job: Job, intent: string): Promise<void> {
    const [result] = await this.connection.execute<ResultSetHeader>(
      `DELETE FROM webtoon_asset_writes
       WHERE intent_id = ? AND job_id = ? AND revision = ? AND discard_at IS NULL AND fenced = 0`,
      [intent, job.id, job.revision],
    );
    if (result.affectedRows !== 1) throw new JobFailure("conflict", "STATE_CONFLICT");
  }

  /** 所有者、ジョブ、予約の順でロックし、終了済みの試行が未公開のままなら回収へ移す。 */
  async releaseUnpublished(intent: WriteIntent, discardAt: number): Promise<boolean> {
    if (intent.owner !== this.owner) return false;

    // 退会後の空の状態は、同じ所有者の退会操作が記録されているときだけ認める。
    const [[row]] = await this.connection.execute<StateRow[]>(
      "SELECT state_json FROM webtoon_jobs WHERE owner_id = ? AND job_id = ? FOR UPDATE",
      [this.owner, intent.jobId],
    );
    if (!row) return false;
    if (this.deleted) {
      if (!this.deletion || row.state_json !== null) return false;
    } else {
      if (!row.state_json) return false;
      const job: Job = typeof row.state_json === "string" ? JSON.parse(row.state_json) : row.state_json;
      if (job.id !== intent.jobId || job.owner !== this.owner || !Number.isSafeInteger(job.revision) ||
          job.revision < intent.revision || !unreferenced(job, intent.keys)) return false;
    }

    // 取消や再試行でジョブの版が進んでも、予約時の版とキーは変化しない。公開済みなら行がない。
    const identity = [intent.id, intent.jobId, intent.revision, intent.startedAt, intent.scope ?? null,
      intent.scope ? 1 : 0];
    const [[pending]] = await this.connection.execute<IntentRow[]>(
      `SELECT objects_json FROM webtoon_asset_writes
       WHERE intent_id = ? AND job_id = ? AND revision = ? AND started_at = ?
         AND multipart_scope <=> ? AND fenced = ? AND discard_at IS NULL FOR UPDATE`,
      identity,
    );
    if (!pending || !sameKeys(pending.objects_json, intent.keys)) return false;

    // consume と同じ NULL 行を一度だけ取得する。外部削除は確定後のワーカーが行う。
    const [result] = await this.connection.execute<ResultSetHeader>(
      `UPDATE webtoon_asset_writes SET discard_at = ?, recover_at = NULL
       WHERE intent_id = ? AND job_id = ? AND revision = ? AND started_at = ? AND discard_at IS NULL
       AND multipart_scope <=> ? AND fenced = ?
       AND EXISTS (SELECT 1 FROM webtoon_jobs WHERE owner_id = ? AND job_id = ?)`,
      [discardAt, ...identity, this.owner, intent.jobId],
    );
    return result.affectedRows === 1;
  }

  /** 退会後の JSON が空の行も含め、清掃の所有権と未回収の書き込みを現在読みで再検査する。 */
  async canPurge(id: string): Promise<boolean> {
    const [[job]] = await this.connection.execute<JobKey[]>(
      "SELECT job_id FROM webtoon_jobs WHERE owner_id = ? AND job_id = ? FOR UPDATE", [this.owner, id],
    );
    if (!job) return false;

    // 書き込みの開始と同じ所有者ロックを取得した後に調べ、候補検索からの競合を防ぐ。
    const [[pending]] = await this.connection.execute<RowDataPacket[]>(
      "SELECT intent_id FROM webtoon_asset_writes WHERE job_id = ? LIMIT 1 FOR UPDATE", [id],
    );
    return !pending;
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

    // 単一の転送はすぐ停止できる。複数件は進行中の組が戻った後の通知か、中断時の再走査に任せる。
    await this.connection.execute(
      `UPDATE webtoon_asset_writes SET recover_at = ?
       WHERE job_id IN (SELECT job_id FROM webtoon_jobs WHERE owner_id = ?)
         AND multipart_scope IS NOT NULL AND fenced = 0 AND discard_at IS NULL AND JSON_LENGTH(objects_json) = 1`, [now, this.owner],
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
