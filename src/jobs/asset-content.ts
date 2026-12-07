import { createHash } from "node:crypto";
import type { EngineResult } from "./model.js";
import type { AssetStorage } from "./ports.js";

/** 原本の同一性検査と正規化要求の冪等判定に SHA-256 を使用する。 */
export function hash(data: Buffer | string): string {
  return createHash("sha256").update(data).digest("hex");
}

/** 検証時に保存された OCR v1 結果を、原本とは別のオブジェクトから取得する。 */
export async function readResult(assets: AssetStorage, job: string, object: string): Promise<EngineResult> {
  return JSON.parse((await assets.read(job, object, "result")).toString("utf8")) as EngineResult;
}
