import { DeleteObjectsCommand, GetObjectCommand, ListObjectsV2Command, PutObjectCommand } from "@aws-sdk/client-s3";
import type { S3Client } from "@aws-sdk/client-s3";
import type { AssetKind, AssetStorage } from "../../jobs/ports.js";
import { MAX_IMAGE, MAX_UPLOAD, MIB, UUID } from "../../jobs/model.js";

const PREFIX = "webtoon/v1/";

/** R2 の専用非公開バケット内で、一つのジョブ名前空間だけを読み書きする。 */
export class R2Assets implements AssetStorage {
  constructor(private readonly client: S3Client, private readonly bucket: string) {}

  /** 全体の PUT に成功した場合だけ、呼び出し元が DB のアセット参照を確定できる。 */
  async write(job: string, object: string, kind: AssetKind, bytes: Buffer): Promise<void> {
    await this.client.send(new PutObjectCommand({
      Bucket: this.bucket, Key: objectKey(job, object, kind), Body: bytes,
      ContentType: "application/octet-stream", ContentLength: bytes.length,
    }), { abortSignal: AbortSignal.timeout(30_000) });
  }

  /** 種類別のバイト上限内でだけ非公開オブジェクトを読み取る。 */
  async read(job: string, object: string, kind: AssetKind): Promise<Buffer> {
    // 取得前に用途別の上限を決める。結果 JSON に画像やアップロードと同じ容量を許可しない。
    const limit = kind === "upload" ? MAX_UPLOAD : kind === "original" ? MAX_IMAGE : 2 * MIB;
    const response = await this.client.send(new GetObjectCommand({
      Bucket: this.bucket, Key: objectKey(job, object, kind),
    }), { abortSignal: AbortSignal.timeout(30_000) });
    if (!response.Body) throw new Error("R2 response body is unavailable");

    // 長さが不明または上限外の応答を先に閉じ、読み始めた応答にも実測の上限を適用する。
    const stream = response.Body.transformToWebStream();
    if (response.ContentLength === undefined || response.ContentLength > limit) {
      await stream.cancel();
      throw new Error("Invalid R2 object length");
    }

    const reader = stream.getReader();
    const chunks: Uint8Array[] = [];
    let size = 0;
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;

        size += value.length;
        if (size > limit) {
          await reader.cancel();
          throw new Error("R2 object exceeded its storage limit");
        }

        chunks.push(value);
      }
      // 短く途切れた応答も拒否し、後続のハッシュ検査やデコードに完全な原本だけを渡す。
      if (size !== response.ContentLength) throw new Error("Incomplete R2 object");
      return Buffer.concat(chunks, size);
    } finally {
      reader.releaseLock();
    }
  }

  /** 失効が確定してから同一ジョブのキーだけを消去し、空の再一覧で完了を証明する。 */
  async removeJob(job: string): Promise<void> {
    const prefix = jobPrefix(job);
    const abortSignal = AbortSignal.timeout(35_000);
    // 削除後は一覧の先頭を再照会する。ページトークンの前後で削除漏れを作らない。
    for (;;) {
      const objects = await this.client.send(new ListObjectsV2Command({
        Bucket: this.bucket, Prefix: prefix, MaxKeys: 1_000,
      }), { abortSignal });
      const keys = (objects.Contents ?? []).map(({ Key }) => {
        if (!Key?.startsWith(prefix)) throw new Error("R2 job prefix mismatch");
        return { Key };
      });
      if (keys.length === 0) {
        if (objects.IsTruncated) throw new Error("Incomplete R2 prefix verification");
        return;
      }

      // DeleteObjects は HTTP 成功でもキー別エラーを返す。その場合 DB 行を残して再試行する。
      const deleted = await this.client.send(new DeleteObjectsCommand({
        Bucket: this.bucket, Delete: { Objects: keys, Quiet: true },
      }), { abortSignal });
      if (deleted.Errors?.length) throw new Error("R2 job deletion is incomplete");
    }
  }
}

// 末尾のスラッシュで似た名前の他ジョブを削除対象から除外する。
function jobPrefix(job: string): string {
  if (!UUID.test(job)) throw new Error("Invalid internal job ID");
  return `${PREFIX}${job}/`;
}

// 表示ファイル名をオブジェクトキーへ埋め込まない。
function objectKey(job: string, object: string, kind: AssetKind): string {
  if (!UUID.test(object)) throw new Error("Invalid internal object ID");
  return `${jobPrefix(job)}${object}.${kind}`;
}
