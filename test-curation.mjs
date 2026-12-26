/*! Copyright (c) 2026 WhaleLife contributors.
 * SPDX-License-Identifier: AGPL-3.0-only
 * Additional terms under AGPLv3 Section 7: see LICENSE-ADDITIONAL.
 */
// Run from a WhaleLife installation. No live data or network calls.
import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createRequire,registerHooks} from 'node:module';
import {cpSync,copyFileSync,readFileSync,writeFileSync} from 'node:fs';
import {join,resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
import {setTimeout as delay} from 'node:timers/promises';
const source=resolve('plugins/gallery');
const dep=createRequire(join(source,'package.json'));
const load=f=>import(pathToFileURL(f));
const {temporaryDirectory}=await load(resolve('tests/temporary-directory.ts'));
test('gallery preserves curated pictures across batches, retry, reopen, and concurrent edits',async()=>{
  const root=await temporaryDirectory('whale-gallery-curation-');
  cpSync(join(source,'src'),join(root,'src'),{recursive:true});
  writeFileSync(join(root,'package.json'),'{"type":"module"}');
  const manifest=JSON.parse(readFileSync(new URL('./manifest.json',import.meta.url),'utf8'));
  for(const p of manifest.files.filter(f=>f.path.startsWith('plugins/gallery/src/')&&f.path.endsWith('.ts')))
    copyFileSync(new URL('./'+p.source,import.meta.url),join(root,'src',p.path.split('/').at(-1)));
  const prefix=pathToFileURL(root).href+'/';
  const hooks=registerHooks({resolve(spec,ctx,next){
    if(ctx.parentURL?.startsWith(prefix)&&['sharp','undici','yauzl','yazl'].includes(spec))
      return next(pathToFileURL(dep.resolve(spec)).href,ctx);
    return next(spec,ctx);
  }});
  let app;
  try{
    const {Gallery}=await load(join(root,'src/runtime.ts'));
    const {Store,hash,indexText}=await load(join(root,'src/store.ts'));
    const sharp=dep('sharp'), controller=new AbortController();
    let captions=0,embeds=0,space='a',race;
    const model={space:()=>space,
      async caption(){captions++;race?.();return {description:'fresh',tags:['model'],purposes:['meme']}},
      async embed(_value,_signal,mode){if(mode!=='query')embeds++;return {space,values:[3,4],model:'stub'}}};
    let db;
    const open=()=>{db=new Store(join(root,'data'));app=new Gallery(db,model,()=>({allowOriginals:true}),controller.signal)};
    const add=async (size,input)=>{
      const bytes=await sharp({create:{width:size,height:8,channels:3,background:'#416e83'}}).png().toBuffer();
      return (await app.ingest(bytes,input,{kind:'local',key:'fixture'},controller.signal)).id;
    };
    const wait=async (job,retry=false)=>{
      app.jobs.resume(job.id,retry);
      for(let i=0;i<500;i++){
        const x=db.job(job.id);
        if(['completed','errors'].includes(x.state))return x;
        await delay(10);
      }
      throw Error('job timeout');
    };
    const oldJob=ids=>app.jobs.create('prepare',ids.map(assetId=>({assetId,key:'fixture',status:'pending'})),{forceCaption:true});
    open();
    // Simulate an older job saved before an edit.
    const saved=await add(8,{description:'original',tags:['x'],purposes:['meme']});
    const initial=await add(9,{description:'already present',tags:['untouched'],purposes:['image']});
    const blank=await add(10,{});
    db.edit(blank,db.get(blank).revision,{tags:['manual'],purposes:['meme','image']});
    const fresh=await add(11,{});
    const archived=await add(12,{archived:true});
    const legacy=oldJob([saved,initial,blank,fresh,archived]);
    const a=db.edit(saved,db.get(saved).revision,{description:'curated',tags:['blue'],purposes:['image','meme']});
    await app.stop();open();
    assert.equal((await wait(legacy)).state,'completed');
    assert.equal(captions,2);assert.equal(embeds,4);
    const row=db.get(saved);
    for(const k of ['description','tags','purposes','revision'])assert.deepEqual(row[k],a[k]);
    assert.equal(db.get(initial).description,'already present');
    assert.equal(db.get(blank).description,'fresh');assert.deepEqual(db.get(blank).tags,['manual']);
    assert.deepEqual(db.get(blank).purposes,['meme','image']);
    assert.deepEqual(db.get(fresh).tags,['model']);assert.deepEqual(db.get(fresh).purposes,['meme']);
    assert.ok(!db.vector(archived));
    assert.equal((await wait(app.prepare([saved,initial,blank,fresh]))).state,'completed');
    assert.equal(captions,2);assert.equal(embeds,4);
    // Exercise keyword ranking before truncation with close vectors.
    const pinned=await add(14,{description:'山间松林日落',tags:['秋天'],purposes:['meme']});
    const other=await add(15,{description:'湖上月光',tags:['夜景'],purposes:['image']});
    for(const [id,v] of [[pinned,[4,3]],[other,[3,4]]]){
      const a=db.get(id);
      db.putVector(id,{space,dimensions:2,values:v,model:'stub',textHash:hash(indexText(a))},a.revision);
    }
    const find=async purpose=>(await app.search('山间松林',purpose,1,controller.signal)).candidates;
    assert.equal((await find('any'))[0].id,pinned);
    assert.equal((await find('meme'))[0].id,pinned);
    assert.notEqual((await find('image'))[0].id,pinned);
    await assert.rejects(()=>find('unknown'));
    db.edit(pinned,db.get(pinned).revision,{archived:true});
    assert.notEqual((await find('any'))[0].id,pinned);

    space='b';
    assert.equal((await wait(oldJob([saved,initial]))).state,'completed');
    assert.equal(captions,2);assert.equal(embeds,6);
    assert.equal(db.vector(saved).space,'b');assert.equal(db.vector(saved).textHash,hash(indexText(row)));
    const late=await add(13,{});
    race=()=>{db.edit(late,db.get(late).revision,{description:'newer user edit',tags:['newer'],purposes:['image']})};
    const error=await wait(oldJob([late]));
    assert.equal(error.state,'errors');
    race=undefined;
    assert.equal((await wait(error,true)).state,'completed');
    assert.equal(captions,3);
    assert.equal(db.get(late).description,'newer user edit');assert.deepEqual(db.get(late).tags,['newer']);
    assert.equal(db.vector(late).textHash,hash(indexText(db.get(late))));
  }finally{await app?.stop();hooks.deregister()}
});
