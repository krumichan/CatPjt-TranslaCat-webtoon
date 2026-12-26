import type { Attribution, EngineResult, ImageInfo, InputIssue, Page } from "./model.js";

export type AssetKind = "upload" | "original" | "result";
export type AssetKey = { object: string; kind: AssetKind; writeId?: string; uploadId?: string };
export type UploadKey = AssetKey & { writeId: string; uploadId: string };

/** 転送先ごとに識別子を固定し、本文の送信を永続予約より後に限定する。 */
export interface MultipartStorage {
  readonly scope: string;
  /** 本文なしで開始する。発行された ID を同じキーでのみ使用する。 */
  begin(job: string, key: AssetKey): Promise<UploadKey>;
  /** 予約済みの一つの ID に送信する。パート終了後に継続を拒否されたら確定せず呼び出し元へ戻る。 */
  send(job: string, key: UploadKey, bytes: Buffer, signal: AbortSignal | undefined,
    canComplete: () => boolean): Promise<void>;
  /** 指定 ID の転送を停止する。オブジェクトの削除権限は与えない。 */
  abort(job: string, key: UploadKey): Promise<void>;
  /** 全 ID の終了を確認し、別の書き込みや不明な応答を検出したら例外で保留する。 */
  reconcile(job: string, keys: AssetKey[]): Promise<void>;
}

/** 送信元が全処理の終了を保証できる場合だけ返す。応答喪失・タイムアウトには使用しない。 */
export class StoppedWriteError extends Error {
  constructor(cause: unknown) {
    super("Asset write stopped", { cause });
  }
}

/** 非公開ストレージの契約。ジョブ・オブジェクト ID はサービス採番の UUID を使用する。 */
export interface AssetStorage {
  readonly multipart?: MultipartStorage;
  /** 成功は全送信の完了を保証する。StoppedWriteError 以外の例外は未確定として予約を維持する。 */
  write(job: string, object: string, kind: AssetKind, bytes: Buffer): Promise<void>;
  /** 指定された種類を読み取り、見つからない場合や接続失敗時は例外を返す。 */
  read(job: string, object: string, kind: AssetKind): Promise<Buffer>;
  /** 公開されなかった試行だけを冪等に削除する。部分失敗は呼び出し側で再試行する。 */
  discard(job: string, keys: AssetKey[]): Promise<void>;
  /** 厳密なジョブ名前空間を消去する。既に空なら成功とし、部分失敗は例外を返す。 */
  removeJob(job: string): Promise<void>;
}

/** 原本・アップロードを既存形式の期限付きチケットで公開するポート。 */
export interface AssetTickets {
  issue(method: "GET" | "PUT", job: string, object: string, expires: number): string;
  verify(method: "GET" | "PUT", job: string, object: string, query: Record<string, unknown>, now: number): void;
}

/** OCR、翻訳と座標検証をページ一枚に限定するワーカー側の契約。 */
export interface PageOcr {
  /** 一つの試行を実行する。応答とエラーは内部サービスから公開契約の型へ変換する。 */
  translate(bytes: Buffer, image: ImageInfo, sourceLanguage: string, targetLanguage: string,
    signal: AbortSignal): Promise<EngineResult>;
}

type Candidate = { page: Page; bytes?: Buffer };
export type Prepared = { candidates: Candidate[]; issues: InputIssue[]; attribution?: Attribution };

/** 許可済みエピソードを選び、ページ原本は指定を受けてから取得するポート。 */
export interface EpisodeSource {
  canonical(url: unknown): string;
  prepare(url: string | undefined, signal: AbortSignal): Promise<Prepared>;
  acquire(path: string, signal: AbortSignal): Promise<Buffer>;
}
