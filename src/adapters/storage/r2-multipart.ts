import { createHash, randomUUID } from "node:crypto";
import {
  AbortMultipartUploadCommand, CompleteMultipartUploadCommand, CreateMultipartUploadCommand,
  HeadObjectCommand, ListObjectsV2Command, ListPartsCommand, S3ServiceException, UploadPartCommand,
  type S3Client,
} from "@aws-sdk/client-s3";
import { UUID } from "../../jobs/model.js";
import type { AssetKey, MultipartStorage, UploadKey } from "../../jobs/ports.js";

// 同じ ID の ListParts でこの組合せだけが終了証拠になる。汎用 404 や権限エラーは保留する。
function noUpload(error: unknown): boolean {
  return error instanceof S3ServiceException && error.$metadata.httpStatusCode === 404 &&
    error.name === "NoSuchUpload" && (!("Code" in error) || error.Code === "NoSuchUpload");
}

// 旧 PUT と不完全な予約を multipart の回収経路に通さない。
function verifiedKey(key: AssetKey): asserts key is UploadKey {
  if (!key.writeId || !UUID.test(key.writeId) || typeof key.uploadId !== "string" || !key.uploadId.trim()) {
    throw new Error("Missing multipart identity");
  }
}

/** R2 の uploadId が指す一回限りの確定処理を使用する。鍵と本文は異なる要求で渡す。 */
export class R2Multipart implements MultipartStorage {
  readonly scope: string;

  constructor(
    private readonly client: S3Client,
    private readonly bucket: string,
    account: string,
    private readonly path: (job: string, object: string, kind: AssetKey["kind"]) => string,
  ) {
    // 別アカウントや別バケットの NoSuchUpload を同じ転送の証明に使わない。
    this.scope = createHash("sha256").update(JSON.stringify([account, bucket])).digest("hex");
  }

  // 接続先と物理キーを全要求で統一する。任意のストレージパスは受け取らない。
  private address(job: string, key: AssetKey) {
    return { Bucket: this.bucket, Key: this.path(job, key.object, key.kind) };
  }

  /** 空の転送に一意の照合値を付ける。応答不明の場合に本文を送信する経路はない。 */
  async begin(job: string, key: AssetKey): Promise<UploadKey> {
    const writeId = randomUUID();
    const address = this.address(job, key);
    const result = await this.client.send(new CreateMultipartUploadCommand({
      ...address, ContentType: "application/octet-stream", Metadata: { "write-id": writeId },
    }), { abortSignal: AbortSignal.timeout(30_000) });
    if (!result.UploadId?.trim() || result.Key !== address.Key || result.Bucket !== this.bucket) {
      throw new Error("Invalid multipart creation response");
    }
    return { ...key, writeId, uploadId: result.UploadId };
  }

  /** 既存の入力上限内のバッファを最終一部として送る。完了条件は作成時ではなく確定時に指定する。 */
  async send(job: string, key: UploadKey, bytes: Buffer, signal: AbortSignal | undefined,
    canComplete: () => boolean): Promise<void> {
    verifiedKey(key);
    const target = { ...this.address(job, key), UploadId: key.uploadId };
    const timeout = () => AbortSignal.any([AbortSignal.timeout(30_000), ...(signal ? [signal] : [])]);
    signal?.throwIfAborted();
    const part = await this.client.send(new UploadPartCommand({
      ...target, PartNumber: 1, Body: bytes, ContentLength: bytes.length,
    }), { abortSignal: timeout() });
    if (!part.ETag) throw new Error("Missing multipart ETag");

    // 途中の取消では完了要求を発行しない。通信障害後の再送は別の予約に限定する。
    signal?.throwIfAborted();
    if (!canComplete()) return;

    const result = await this.client.send(new CompleteMultipartUploadCommand({
      ...target, IfNoneMatch: "*", MultipartUpload: { Parts: [{ PartNumber: 1, ETag: part.ETag }] },
    }), { abortSignal: timeout() });
    if (!result.ETag || result.Key !== target.Key || result.Bucket !== this.bucket) {
      throw new Error("Unconfirmed multipart completion");
    }
  }

  /** 指定した転送の停止だけを要求する。予約済みの場合は別途 ListParts で終了を判定する。 */
  async abort(job: string, key: UploadKey): Promise<void> {
    verifiedKey(key);
    await this.client.send(new AbortMultipartUploadCommand({
      ...this.address(job, key), UploadId: key.uploadId,
    }), { abortSignal: AbortSignal.timeout(30_000) });
  }

  /** 同じ転送 ID が今後確定しないことを全件確認してから、残った実体を照合する。 */
  async reconcile(job: string, keys: AssetKey[]): Promise<void> {
    if (!keys.length) throw new Error("Empty multipart reservation");
    for (const key of keys) {
      verifiedKey(key);
      try {
        await this.abort(job, key);
      } catch (error) {
        if (!noUpload(error)) throw error;
      }

      // Abort の成功、空のパート一覧、単なる HTTP 404 はいずれも終了証明にしない。
      try {
        await this.client.send(new ListPartsCommand({
          ...this.address(job, key), UploadId: key.uploadId, MaxParts: 1,
        }), { abortSignal: AbortSignal.timeout(30_000) });
      } catch (error) {
        if (noUpload(error)) continue;
        throw error;
      }
      throw new Error("Upload still active");
    }

    await this.ownedObjects(job, keys);
  }

  /** 終了確認後と削除再試行の直前に、存在するキーの発行元を再照合する。 */
  async ownedObjects(job: string, keys: AssetKey[]): Promise<{ Key: string }[]> {
    const objects: { Key: string }[] = [];
    for (const key of keys) {
      verifiedKey(key);
      const target = this.address(job, key);
      const listing = await this.client.send(new ListObjectsV2Command({
        Bucket: this.bucket, Prefix: target.Key, MaxKeys: 1,
      }), { abortSignal: AbortSignal.timeout(30_000) });

      // 空の確定した一覧のみ不在として扱う。曖昧な HEAD エラーや類似のキーは削除に進めない。
      if (listing.IsTruncated === false && listing.KeyCount === 0 && !listing.Contents?.length) continue;
      if (listing.Contents?.length !== 1 || listing.Contents[0]?.Key !== target.Key) {
        throw new Error("Ambiguous object listing");
      }
      const head = await this.client.send(new HeadObjectCommand(target), {
        abortSignal: AbortSignal.timeout(30_000),
      });
      if (head.Metadata?.["write-id"] !== key.writeId) throw new Error("Foreign write identity");
      objects.push({ Key: target.Key });
    }
    return objects;
  }
}
