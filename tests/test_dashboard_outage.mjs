import test from 'node:test';
import assert from 'node:assert/strict';

test('dashboard shows saved articles in read-only mode, then retries DB on manual refresh', async()=>{
  const fields=new Map(), storage=new Map();
  function element(selector){
    if(!fields.has(selector)) fields.set(selector,{innerHTML:"",textContent:"",value:"",disabled:false});
    return fields.get(selector);
  }
  globalThis.document={querySelector:element,querySelectorAll:()=>[]};
  globalThis.sessionStorage={getItem:()=>""};
  globalThis.localStorage={getItem:k=>storage.get(k),setItem:(k,v)=>storage.set(k,v),removeItem:k=>storage.delete(k)};
  globalThis.alert=()=>{};
  element("#basisSelect").value="published";
  element("#periodSelect").value="48";
  let outage=false, title="Previously read article", reads=0;
  globalThis.fetch=async(url)=>{
    if(outage){
      return {ok:false,status:503,json:async()=>({code:"DB_QUOTA_EXCEEDED",error:"Neon quota reached"})};
    }
    if(url==="/api/bootstrap"){
      return {ok:true,json:async()=>({categories:["AI"],keywordMap:{AI:["AI"]},totalArticles:1,quota:{}})};
    }
    reads++;
    return {ok:true,json:async()=>({articles:[{id:1,title,source:"Reuters",link:"https://reuters.com/example",summary:null}]})};
  };
  await import('../public/app.js');
  await new Promise(resolve=>setImmediate(resolve));
  assert.match(element("#articles").innerHTML,/Previously read article/);
  assert.equal(reads,1);
  // Re-selecting the same view uses a short fresh cache and avoids DB reads.
  await element("#periodSelect").onchange();
  assert.equal(reads,1);
  outage=true;
  await element("#collectBtn").onclick();
  assert.match(element("#status").innerHTML,/마지막 조회/);
  assert.match(element("#articles").innerHTML,/Previously read article/);
  assert.doesNotMatch(element("#articles").innerHTML,/summaryBtn/);
  // The manual button always retries even in offline mode.
  outage=false; title="New live article";
  await element("#collectBtn").onclick();
  assert.match(element("#articles").innerHTML,/New live article/);
  assert.match(element("#articles").innerHTML,/summaryBtn/);
  assert.equal(reads,2);
});
