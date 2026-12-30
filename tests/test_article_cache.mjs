import test from 'node:test';
import assert from 'node:assert/strict';
import { ArticleCache } from '../public/article-cache.js';

function storage(){
  const data=new Map();
  return {getItem:key=>data.get(key),setItem:(key,val)=>data.set(key,val),removeItem:key=>data.delete(key)};
}
const url='/api/articles?category=AI&basis=published&period=48';
const article={id:1,title:'AI article',summary:null,adminPassword:'never store'};

test('cache excludes unknown fields, persists and preserves lookup time',()=>{
  const s=storage(); let now=100000;
  const cache=new ArticleCache(s,()=>now);
  cache.put(url,[article]);
  now+=1000;
  const opened=new ArticleCache(s,()=>now);
  assert.equal(opened.get(url).savedAt,100000);
  assert.equal(opened.get(url).articles[0].title,'AI article');
  assert.equal(opened.get(url).articles[0].adminPassword,undefined);
});
test('short freshness expires without deleting offline fallback',()=>{
  let now=100000;
  const cache=new ArticleCache(storage(),()=>now);
  cache.put(url,[article]);
  now+=91_000;
  assert.equal(cache.get(url,90_000),null);
  assert.equal(cache.get(url).articles.length,1);
  now+=7*24*60*60*1000;
  assert.equal(cache.hasAny(),false);
});
test('summary refresh updates saved views while preserving original read time',()=>{
  const cache=new ArticleCache(storage(),()=>100000);
  cache.put(url,[article]);
  cache.put(url+'&x=2',[article]);
  cache.updateSummary(1,'New summary');
  assert.equal(cache.get(url).articles[0].summary,'New summary');
  assert.equal(cache.get(url+'&x=2').articles[0].summary,'New summary');
});
test('cache clears after settings update; blocked storage works in memory',()=>{
  const s={getItem(){throw Error()},setItem(){throw Error()},removeItem(){throw Error()}};
  const cache=new ArticleCache(s,()=>100000);
  cache.put(url,[article]);
  assert.equal(cache.hasAny(),true);
  cache.clear();
  assert.equal(cache.hasAny(),false);
});
