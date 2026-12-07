import { DAY, MINUTE } from "./model.js";

/** 完了・失敗・取消後に結果を保持する時間。リクエストとワーカーで同じ期限を設定する。 */
export const RESULT_TTL = 7 * DAY;

/** 実行中にワーカーが処理できる有効期間。 */
export const ACTIVE_TTL = 4 * 60 * MINUTE;
