/*! Copyright (c) 2026 iinukami and contributors.
 * SPDX-License-Identifier: AGPL-3.0-only
 * Additional terms under AGPLv3 Section 7: see LICENSE-ADDITIONAL.
 */
import {readFileSync,existsSync} from 'node:fs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {stripTypeScriptTypes} from 'node:module';
const src=readFileSync(['core-session.ts','files/core/session.ts'].map(p=>new URL(p,import.meta.url)).find(p=>existsSync(p)),'utf8');
const body=src.slice(src.indexOf('function quickGroupProvider('),src.indexOf('async function checkFile('));
const {quickGroupProvider:choose}=await import('data:text/javascript;base64,'+Buffer.from(stripTypeScriptTypes('export '+body)).toString('base64'));
const p=Object.freeze({model:'xing4.1-preview',base_url:'https://api-maas.teleai.com.cn/v1',parameters:Object.freeze({temperature:0.7})});
const r={origin:{plugin:'qq/group'},channel:'qq-group',peer:'group:20001',sender:'30001',messageId:'-100',account:'10001'};
const tag='@10001 ';
for(const input of ['在吗？','下午好！','早安','谢谢你','hello','群聊补收测试，收到请只回「样本」。','请只回复“已收到”。','仅输出"ABC"','收到后只回「A」']) test(input,()=>{
 const result=choose(p,r,tag+input);assert.deepEqual(result,{...p,parameters:{...p.parameters,enable_thinking:false}})
});
for(const input of ['请分析一下这个问题','请只回复答案，12×34是多少？','早安，帮我搜新闻','在吗？\n帮我查文件','你好，明天提醒我','他说只回「测试」','如果没问题请只回「行」','请只回复「A」还是「B」','请只回「@全体」','[引用消息]你好','请只回复「abcd」再解释原因','上次说到哪了','请检查一下是否在线','只回「'+ '字'.repeat(40)+'」','123你好','请只回复5+7的结果','晚安，给我定个闹钟'])test('keep '+input,()=>assert.equal(choose(p,r,tag+input),p));
for(const [k,v] of Object.entries({origin:{plugin:'other'},channel:'qq',sender:'',peer:'direct:20001',account:'10002',messageId:null}))test('scope '+k,()=>assert.equal(choose(p,{...r,[k]:v},tag+'你好'),p));
for(const [k,v] of Object.entries({model:'other',base_url:'https://example.org/v1',proxy_url:'https://example.org',protocol:'other'}))test('preserve '+k,()=>{const a={...p,[k]:v};assert.equal(choose(a,r,tag+'你好'),a)});
for(const k of ['thinking','enable_thinking','reasoning','reasoning_effort','response_format','extra_body'])test('explicit '+k,()=>{const a={...p,parameters:{[k]:true}};assert.equal(choose(a,r,tag+'你好'),a)});
