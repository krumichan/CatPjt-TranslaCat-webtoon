import type { WorkFailure } from "../../jobs/model.js";

/** 実バイト数を上限と照合しながら内部 HTTP 応答を読み取る。 */
export async function limitedBody(response: Response, limit: number, overflow: WorkFailure): Promise<Buffer> {
  if (!response.body) return Buffer.alloc(0);

  const reader = response.body.getReader();
  const parts: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return Buffer.concat(parts, total);

      // 連結より先に累計を確認し、上限を超えたチャンクを保持せずストリームを閉じる。
      total += value.length;
      if (total > limit) {
        await reader.cancel();
        throw overflow;
      }

      parts.push(value);
    }
  } finally {
    reader.releaseLock();
  }
}
