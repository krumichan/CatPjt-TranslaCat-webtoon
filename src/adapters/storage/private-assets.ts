import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { isAbsolute, join, resolve } from "node:path";
import { UUID } from "../../jobs/model.js";
import { StoppedWriteError, type AssetKey, type AssetKind, type AssetStorage } from "../../jobs/ports.js";

/** 非公開ディレクトリにジョブ単位で保存し、書き込み途中のデータを公開しない。 */
export class PrivateAssets implements AssetStorage {
  private readonly root: string;

  constructor(directory: string) {
    if (!isAbsolute(directory) || resolve(directory) === resolve(directory, "..")) {
      throw new Error("WEBTOON_ASSET_DIR must be an absolute private directory below the filesystem root");
    }

    this.root = resolve(directory);
  }

  /** 書き込み予約済みの一意なキーへ、同じボリュームで完全なデータのみ原子的に反映する。 */
  async write(job: string, object: string, kind: AssetKind, bytes: Buffer): Promise<void> {
    // ローカル操作を最後まで await するため、例外後に同じ処理が rename を実行することはない。
    try {
      await this.replaceFile(job, object, kind, bytes);
    } catch (error) {
      throw new StoppedWriteError(error);
    }
  }

  // 書き込みと一時ファイルの削除を順に完了させ、部分失敗の回収は予約経由で再試行する。
  private async replaceFile(job: string, object: string, kind: AssetKind, bytes: Buffer): Promise<void> {
    const folder = this.folder(job);
    const destination = this.file(job, object, kind);
    const pending = destination + ".pending";
    await mkdir(folder, { recursive: true, mode: 0o700 });
    // 同一ディレクトリの一時ファイルへ書き切ってから載せ替え、並行の読み取りに途中のデータを見せない。
    try {
      await writeFile(pending, bytes, { flag: "wx", mode: 0o600, flush: true });
      await rename(pending, destination);
    // 書き込みや載せ替えで失敗しても、次の試行と独立するよう今回の一時ファイルを片付ける。
    } finally {
      await rm(pending, { force: true });
    }
  }

  /** 明示されたジョブ、オブジェクト、用途で非公開バイトを読み取る。 */
  read(job: string, object: string, kind: AssetKind): Promise<Buffer> {
    return readFile(this.file(job, object, kind));
  }

  /** 対象の試行が残した一時ファイルも消去し、公開中の別の原本には触れない。 */
  async discard(job: string, keys: AssetKey[]): Promise<void> {
    for (const { object, kind } of keys) {
      const file = this.file(job, object, kind);
      await rm(file, { force: true });
      await rm(file + ".pending", { force: true });
    }
  }

  /** 期限または退会でアクセスを閉じたジョブのディレクトリを丸ごと削除する。 */
  removeJob(job: string): Promise<void> {
    return rm(this.folder(job), { recursive: true, force: true });
  }

  // UUID 検証により、再帰削除も設定済みルート直下に限定する。
  private folder(job: string): string {
    if (!UUID.test(job)) throw new Error("Invalid internal job ID");
    return join(this.root, job);
  }

  // パスにクライアントのファイル名を使用しない。
  private file(job: string, object: string, kind: AssetKind): string {
    if (!UUID.test(object) || !["upload", "original", "result"].includes(kind)) {
      throw new Error("Invalid internal object key");
    }
    return join(this.folder(job), `${object}.${kind}`);
  }
}
