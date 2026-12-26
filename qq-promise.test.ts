/*! Copyright (c) 2026 iinukami and contributors.
 * SPDX-License-Identifier: AGPL-3.0-only
 * Additional terms under AGPLv3 Section 7: see LICENSE-ADDITIONAL.
 */
import assert from "node:assert/strict";
import { test, type TestContext } from "node:test";
import { readFile, readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { createHash } from "node:crypto";
import { Channels } from "../core/channels.ts";
import { Diagnostics } from "../core/diagnostics.ts";
import { Memory } from "../core/memory.ts";
import { ModelImageInputUnsupportedError } from "../core/model-http.ts";
import { Sessions } from "../core/session.ts";
import type { ChannelImage, ToolContentPart } from "../core/plugin-api.ts";
import { temporaryDirectory } from "./temporary-directory.ts";

const answer = (text: string) => ({ text, toolCalls: [] });
const picture = (mark: number): ChannelImage => ({
  type: "image", mimeType: "image/png", data: Buffer.from([137,80,78,71,13,10,26,10,mark]),
});
const incoming = (messageId: string, text: string, images?: ChannelImage[]) => ({
  sender: "alice", peer: "direct:friend", messageId, text, images,
});
const imageMessages = (request: any[]) => request.filter(message => Array.isArray(message.content));
const toolCall = { name: "vision_status", arguments: "{}", id: "t1" };
function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>(done => { resolve = done; });
  return { promise, resolve };
}

async function fixture(t: TestContext, diagnosticDirectory?: string, vision?: any) {
  const root = await temporaryDirectory("whale-channel-images-");
  await writeFile(join(root, "p.md"), "image-test-persona");
  const config = {
    providers: [{ id: "model", model: "chat", base_url: "https://unused.invalid", context_window: 32000 }],
    personas: { p: { name: "P", file: "p.md", provider: "model", permission: "full" } },
    channels: { web: { persona: "p", permission: "full" } }, memory: { include_summary: false },
  };
  const logger: any = { info() {}, warn() {}, error() {} };
  const diagnostics = new Diagnostics(root, { enabled: !!diagnosticDirectory, directory: diagnosticDirectory }, logger);
  t.after(() => diagnostics.close());
  await diagnostics.initialize();
  const memory = new Memory(join(root, "memory"), logger);
  await memory.init();
  const requests: any[][] = [], sends: string[] = [], descriptions: string[] = [];
  let effects = 0;
  const behavior = {
    model: async (_number: number): Promise<any> => answer("final reply"),
    describe: async (id: string): Promise<string> => "auxiliary details for " + id,
    toolMedia: [] as ToolContentPart[],
  };
  const tools = {
    list: () => [{type:"function",function:{name:"qq_acknowledge"}},{ type: "function", function: { name: "vision_status", parameters: { type: "object" } } }],
    call: async () => { effects++; return { ok: true, result: "written" }; },
    multimodal: () => behavior.toolMedia.length ? { content: behavior.toolMedia, signal: new AbortController().signal } : undefined,
  };
  const llm = { chat: async ({ messages }: any) => {
    requests.push(structuredClone(messages));
    return behavior.model(requests.length);
  } };
  const sessions = new Sessions(root, config, { memory, llm, tools, logger, diagnostics, pluginService: () => vision });
  const channels = new Channels(memory, sessions, config);
  t.after(async () => { await channels.close(); await sessions.close(); });
  const handle = channels.register({
    id: "qq", account: "bot", persona: "p", permission: "full",
    async send(message) { sends.push(message.text); },
    async describeImages({ messageId }) { descriptions.push(messageId); return behavior.describe(messageId); },
  });
  await memory.saveSessionMeta("shared", {});
  await handle.bind("direct:friend", "shared");
  return { memory, handle, requests, sends, descriptions, behavior, diagnostics, effects: () => effects };
}

const check = "请全面自查一下";
const promise = "开始自查，我先检查各项状态";
const invoke = (n: number, name="vision_status")=>({text:"",toolCalls:[{name,arguments:"{}",id:"c"+n}]});
for(const [title,question,replies,calls,effects,expected] of [
  ["empty plan",check,[answer(promise),invoke(2),answer("检查完了，视觉可用")],3,1,"视觉可用"],
  ["one retry",check,[answer(promise),answer("我马上查")],2,0,"停止重试"],
  ["no duplicate",check,[answer(promise),invoke(2),invoke(3)],3,1,"检查已停止"],
  ["side effects blocked",check,[answer(promise),invoke(2,"write_note")],2,0,"检查已停止"],
  ["ack alone",check,[invoke(1,"qq_acknowledge"),answer(promise),invoke(3),answer("检查完成")],4,2,"检查完成"],
  ["duplicate ack",check,[invoke(1,"qq_acknowledge"),invoke(2,"qq_acknowledge")],2,1,"检查已停止"],
  ["false completion",check,[answer("已检查完毕，一切正常"),answer("无法检查")],2,0,"无法检查"],
  ["cancel","请不要自查", [answer("好的")],1,0,"好的"],
  ["quotation","请翻译“自查一下”", [answer("好的")],1,0,"好的"],
  ["table",check,[invoke(1),answer("状态\n|---|---|\n视觉可用\n视觉可用")],2,1,"状态 视觉可用"],
  ["normal","你今天怎么样", [answer("我去看看窗外")],1,0,"我去看看窗外"],
  ["reminder","明天八点提醒我自查", [answer("好的")],1,0,"好的"],
  ["negative","先别查了", [answer("收到")],1,0,"收到"],
  ["normal result",check,[answer("无法检查，需要权限")],1,0,"需要权限"],
  ["no replay",check,[invoke(1),answer("视觉正常")],2,1,"视觉正常"],
] as const) test(title,async t=>{
 const f=await fixture(t);
 f.behavior.model=async n=>{assert.ok(n<=calls);return replies[n-1]};
 const row=await f.handle.receive(incoming("abc",question));
 assert.equal(row.status,"sent");assert.equal(f.requests.length,calls);
 assert.equal(f.effects(),effects);assert.equal(f.sends.length,1);
 assert.ok(f.sends[0].includes(expected),f.sends[0]);
 assert.ok(!f.sends.includes(promise)); if(title==="table")assert.equal(f.sends[0],"状态 视觉可用");
});
