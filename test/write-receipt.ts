import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import type { Pool, RowDataPacket } from "mysql2/promise";
import type { ReadVerifiedStop } from "../src/jobs/asset-writes.js";
import type { AssetKey } from "../src/jobs/ports.js";

type Row = RowDataPacket & {
  intent_id: string; revision: string | number; started_at: string | number; objects_json: AssetKey[] | string;
};

/**
 * 模擬ストレージで全処理の終了を制御できる試験専用の記録。実環境の証拠生成には使用しない。
 * 対象ジョブの未確定予約が一つだけの場合に、その予約と期待する現在の状態を固定する。
 */
export async function fixtureReceipt(
  pool: Pool, owner: string, jobId: string, target: { revision: number } | { deletionId: string },
): Promise<NonNullable<Awaited<ReturnType<ReadVerifiedStop>>>> {
  const [rows] = await pool.execute<Row[]>(
    `SELECT intent_id, revision, started_at, objects_json FROM webtoon_asset_writes
     WHERE job_id = ? AND discard_at IS NULL`, [jobId],
  );
  assert.equal(rows.length, 1);

  // 一度読み取った後の取消・退会・再送が古い記録を使えなくすることも検査する。
  const row = rows[0]!;
  return {
    recordId: randomUUID(), writerFenced: true, allRequestsTerminal: true, target,
    intent: {
      owner, jobId, id: row.intent_id, revision: Number(row.revision), startedAt: Number(row.started_at),
      keys: typeof row.objects_json === "string" ? JSON.parse(row.objects_json) : row.objects_json,
    },
  };
}
