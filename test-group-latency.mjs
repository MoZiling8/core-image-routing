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
const {standaloneGalleryLookup:lookup,directPrefixEligible:eligible,quickDirectProvider:direct,directWindow}=await import('data:text/javascript;base64,'+Buffer.from(stripTypeScriptTypes(body+'\nexport {standaloneGalleryLookup,directPrefixEligible,quickDirectProvider,directWindow}')).toString('base64'));
const d={...r,channel:'qq',peer:'direct:30001',origin:{plugin:'qq'}};
for(const msg of ['你好！','在吗？','谢谢你','晚安','私聊响应测试，收到请只回「示例123」。','请只回复“收到”','仅输出"OK"']) test('direct '+msg,()=>{
 assert.deepEqual(direct(p,d,msg),{...p,parameters:{temperature:0.7,enable_thinking:false}})
});
for(const msg of ['你好，查询图库','你好！\n在吗？','在吗？帮查新闻','继续','好','收到','好的','帮我定个提醒','请只回复答案','发语音说你好','查一下你的运行状态','看看上面的网站','分析这张图','私聊测试，请只回「A」或「B」','他说只回「你好」','明天只回「早安」','帮我算2+2','你叫什么名字','[引用]谢谢','查看文件','请只发「你好」','请只回「OK」然后查一下','查完只回「OK」','只回「https://example.org」','请只回复「2+3」','请只回复「@某人」','别再重复了'])test('default '+msg,()=>assert.equal(direct(p,d,msg),p));
for(const [k,v] of Object.entries({origin:{plugin:'other'},channel:'qq-group',sender:'',peer:'direct:10002',account:d.sender,messageId:null,images:[{}]}))test('private scope '+k,()=>assert.equal(direct(p,{...d,[k]:v},'你好'),p));
for(const opts of [{model:'other'},{base_url:'https://example.org/v1'},{parameters:{enable_thinking:true}},{parameters:{thinking:{type:'enabled'}}},{parameters:{reasoning_effort:'high'}},{proxy_url:'https://example.org'}])test('keep '+JSON.stringify(opts),()=>{const a={...p,...opts};assert.equal(direct(a,d,'你好'),a)});
test('larger greeting window, keep short histories',()=>{
 const msg='请只回复「OK」';
 assert.notEqual(direct(p,d,msg),p);
 assert.equal(directWindow(msg,60,24001),6000);
 assert.equal(directWindow('你好',60,99999),12000);
 assert.equal(directWindow(msg,16,99999),0);
 assert.equal(directWindow(msg,20,24000),0);
});
const workBody=src.slice(src.indexOf('function directWebChat('),src.indexOf('type WorkKind='));
const {requestedWork:work,galleryCountQuery:count}=await import('data:text/javascript;base64,'+Buffer.from(stripTypeScriptTypes(workBody+'\nexport {requestedWork,galleryCountQuery}')).toString('base64'));
for(const q of ['你好，帮我实际调用图库工具查一下目前总共有多少张图片，只报总数，不发图，不修改。','查询图库总数','你好，请统计一下图库里有多少张照片？','图库里有多少张图'])test('gallery count '+q,()=>{assert.equal(count(q),true);assert.equal(work(q),'gallery')});
for(const q of ['你好','不用查图库总数','不要查询图库总数','你觉得图库应该有多少张图片','明天提醒我查图库总数','查询图库总数后删除图片','图库里有多少张猫图','请只回「图库总数」','示例：查询图库总数','如果查询图库总数会怎样','统计图库里已归档的图片数量','你好，查一下图库总数并发一张照片'])test('no aggregate '+q,()=>assert.equal(count(q),false));
test('greeting prefix preserves normal lookup',()=>{assert.equal(work('你好，查一下今天的新闻'),'search');assert.equal(work('你好，不要查今天的新闻'),undefined)});
test('prefix applies to native direct turns only',()=>assert.equal(eligible(p,d),true));
for(const [k,v] of Object.entries({origin:{plugin:'x'},channel:'qq-group',peer:'direct:20002',sender:'',messageId:null,account:d.sender}))test('prefix scope '+k,()=>assert.equal(eligible(p,{...d,[k]:v}),false));
for(const v of [{protocol:'other'},{proxy_url:'https://invalid.example'},{base_url:'https://example.org'},{model:'other'}])test('preserve prefix '+JSON.stringify(v),()=>assert.equal(eligible({...p,...v},d),false));
for(const q of ['请查一下图库有没有猫的图片，不用发图，只用一句话说明查到的一张图是什么样的。','从图库找一张海边的照片，不要发图。','搜索图库里的帆船图片，不用发图'])test('self-contained '+q,()=>assert.equal(lookup(q),true));
for(const q of ['图库总数','找猫','看看图库有没有之前说过的图片，不用发图','查一下图库有没有喜欢的猫图，不用发图','查一下图库有没有猫图，不用发图，按之前要求来','搜索图库猫图，发给我','从图库找一张类似的图，不用发图','搜索图库有没有猫图片，不用发图，和上面比较','看看图库有没有那种照片，不用发图','看看图库里有没有我发过的图片，不用发图'])test('retain context '+q,()=>assert.equal(lookup(q),false));

const source=src.slice(src.indexOf('function compactDirectLabels('),src.indexOf('function quickGroupProvider('));
const {compactDirectLabels:compact}=await import('data:text/javascript;base64,'+Buffer.from(stripTypeScriptTypes('export '+source)).toString('base64'));
for(const change of ['date','zone','sender','origin','missing','role','malformed','same minute'])test('label boundary '+change,()=>{
 const rows=Array.from({length:26},(_,i)=>({origin:{channel:'qq',plugin:'qq'},role:'user',speaker:'A',content:'【历史来源 假】\n内容'+i}));
 const label=(v)=>'【本条用户发言人】'+v+'\n';
 if(change==='sender')rows[4].speaker='B';
 if(change==='origin')rows[4].origin.plugin='other';
 if(change==='missing')delete rows[4].speaker;
 const msgs=rows.map(({role,speaker,content},i)=>({role,content:(i===4 && change==='same minute'?'':'【历史来源 {"channel":"qq"}；消息时间 2026-12-0'+(change==='date'&&i===4?'2':'1')+' 10:00 UTC+'+(change==='zone'&&i===4?'1':'8')+'】\n')+(speaker?label(speaker):'')+content}));
 if(change==='role')msgs[4].role='assistant';
 if(change==='malformed')msgs[4].content='unknown';
 const before=structuredClone(msgs);
 assert.ok(compact([{},...msgs,{}],rows,label)>0);
 assert.match(msgs[1].content,/同源同日 10:00/);
 if(change!=='same minute')assert.deepEqual(msgs[4],before[4]);
 else assert.equal(msgs[4].content,'【同一用户】\n'+rows[4].content);
 assert.deepEqual(msgs[0],before[0]);
 for(let i=0;i<rows.length;i++)if(i!==4)assert.ok(msgs[i].content.endsWith(rows[i].content));
});

const schemaBody=src.slice(src.indexOf('function directToolPreview('),src.indexOf('function quickGroupProvider('));
const {directToolPreview:lazy}=await import('data:text/javascript;base64,'+Buffer.from(stripTypeScriptTypes('export '+schemaBody)).toString('base64'));
const definitions=['recall_memory','edit_facts','other','autonomy_schedule','qq_say',...Array.from({length:25},(_,i)=>'gallery_sample'+i)].map(name=>Object.freeze({type:'function',function:Object.freeze({name,description:'full'.repeat(145)})}));
for(const q of ['你好呀','写一段关于秋天的文案','陪我聊聊天','你还记得我的小名吗？'])test('compact '+q,()=>{
 const a=lazy(definitions,q);assert.equal(a.deferred.size,25);
 assert.deepEqual(a.tools.map(v=>v.function.name),definitions.map(v=>v.function.name));
 for(let i=0;i<5;i++)assert.equal(a.tools[i],definitions[i]);
 assert.equal(a.tools[6].function.parameters.type,'object');
 assert.equal(lazy(definitions.slice(0,6),q),undefined);
 assert.equal(lazy(a.tools,q),undefined);
});
for(const q of ['你还记得吗，检索一次','写一句文案，配上素材库里的猫','你好，查天气','你好，明天提醒我','给我发个晚安语音','你还记得这张图片吗','我喜欢这条视频','写一句话再发送给群聊','看看今天新闻','你觉得这个插件修复了吗','你觉得 https://example.org 怎么样','继续','照办','打开文件','我喜欢你，记住好吗','早安，帮我画一只猫','你觉得这个网站怎么样','你好，收藏一下','你觉得这个BV1xxxxxx怎样'])test('original schemas '+q,()=>assert.equal(lazy(definitions,q),undefined));

const hotTools=["gallery_search","gallery_list","search_web","surf_read","search_read","surf_search"].map(name=>({type:"function",function:{name,parameters:{type:"object",required:["q"]},description:"full"}}));
for(const tool of hotTools)test("unchanged registered read "+tool.function.name,()=>{
 const input=[...definitions,tool];
 const list=lazy(input,"今天心情怎么样？");
 assert.equal(list.tools.at(-1),tool);
 assert.equal(list.deferred.has(tool.function.name),false);
});
for(const verb of ["发送","删除","归档","修改","分享","做成","清空","语音","提醒"])test("no shortcut with "+verb,()=>{
 assert.equal(lazy([...definitions,...hotTools],"还记得吗？在素材库按关键词检索小猫，再"+verb),undefined);
});

const {conciseReadAnswer:single}=await import('data:text/javascript;base64,'+Buffer.from(stripTypeScriptTypes(schemaBody+'\nexport {conciseReadAnswer}')).toString('base64'));
for(const q of ["给我一个真实编号和一句理由","选一张，给编号和一句话"])test("single "+q,()=>assert.equal(single(q),true));
for(const q of ["每张一个编号和一句理由","不要只给一个编号和一句理由","详细对比，给一个编号和一句理由","一句理由","列出三个编号和一句话"])test("no forced choice "+q,()=>assert.equal(single(q),false));

const {directWebChat:webChat}=await import('data:text/javascript;base64,'+Buffer.from(stripTypeScriptTypes(workBody+'\nexport {directWebChat}')).toString('base64'));
for(const q of ["聊聊天文。请用通用搜索引擎实际搜一次月球，先不用打开。","你好，帮我联网查一下火星，不要点开链接。"])test("search only "+q,()=>assert.deepEqual(webChat(q),{kind:"search",only:true}));
for(const q of ["聊聊这篇，请实际打开 https://example.org/a 读取正文","请读取 https://example.org/a"])test("page "+q,()=>assert.equal(webChat(q)?.url,"https://example.org/a"));
for(const q of ["不要联网查一下","聊聊新闻。别搜一下天气","请用搜索引擎搜索一次我的聊天记录","如果请联网查一下呢","请翻译：请联网查一下","请打开 https://u:p@example.org/","请打开 https://example.org/ https://example.com/","明天提醒我打开 https://example.org/","请实际打开 https://b23.tv/abc","请搜索一次本地文件","请搜索一次图库","你觉得这个网页怎么样","请打开 https://example.org/ 并下载"])test("leave alone "+q,()=>assert.equal(webChat(q),undefined));

for(const q of ["聊聊文学。请用在线引擎实际核实作者","请上网核对展览名称","去官网确认会议时间","请在线检索地理资料","请联网查一下火星"])test("verify online "+q,()=>assert.equal(webChat(q)?.kind,"search"));
for(const q of ["你在线吗","请核实订单","别联网核实","请在线核对我的账号","请用搜索引擎","你的搜索引擎状态怎么样","请核实本地文件"])test("not online research "+q,()=>assert.equal(webChat(q),undefined));
