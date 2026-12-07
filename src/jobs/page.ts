import { randomUUID } from "node:crypto";
import type { Page } from "./model.js";

/** サーバーで発行した識別子を未実行ページに割り当てる。 */
export function newPage(fileName: string, order: number): Page {
  return { id: randomUUID(), objectId: randomUUID(), fileName, order, state: "PENDING", attempt: 0, nextRun: 0 };
}
