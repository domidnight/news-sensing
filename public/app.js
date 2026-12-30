import { ArticleCache } from "./article-cache.js";

const NEWS = ["AI","국무부","국방부","텍사스","관세"];
const SOCIAL = ["소셜 (Helberg)","소셜 (Rubio)","소셜 (Hegseth)"];
let state = { active:"AI", boot:null, offline:false, adminPassword:sessionStorage.getItem("gpa_admin")||"" };
let deviceStorage=null;
try { deviceStorage=localStorage; } catch {}
const articleCache=new ArticleCache(deviceStorage);
const FRESH_CACHE_MS=90_000;
let viewRequest=0, cacheEpoch=0;
const latestSummaries=new Map();
const quotaError=e=>e?.code==="DB_QUOTA_EXCEEDED" || /account or project has exceeded the quota|HTTP status 402/i.test(e?.message||"");

const $ = s => document.querySelector(s);
const esc = v => String(v ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;","'":"&#39;"}[c]));
const api = async (url, opts={}) => {
  const r = await fetch(url, opts);
  let d={}; try{d=await r.json()}catch{}
  if(!r.ok){
    const err=new Error(d.error || `HTTP ${r.status}`);
    err.code=d.code;
    throw err;
  }
  return d;
};
const adminHeaders = () => ({ "content-type":"application/json", "x-admin-password":state.adminPassword });

function fmt(dt){
  if(!dt) return "시간 정보 없음";
  return new Intl.DateTimeFormat("ko-KR",{timeZone:"Asia/Seoul",month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit",hour12:false}).format(new Date(dt))+" (KST)";
}
function renderTabs(){
  $("#tabs").innerHTML=(state.boot.categories||[]).map(c=>`<button class="tab ${c===state.active?"active":""}" data-cat="${esc(c)}">${esc(c)}</button>`).join("");
  document.querySelectorAll(".tab").forEach(b=>b.onclick=()=>{state.active=b.dataset.cat;renderTabs();loadArticles();});
}
function renderInfo(){
  const box=$("#categoryInfo");
  if(state.offline){
    box.textContent="읽기 전용 · 이 기기에 저장된 마지막 조회 기록만 표시";
    return;
  }
  if(SOCIAL.includes(state.active)){
    box.textContent="무료 공개 X 센싱 대상: "+(state.boot.socialAccounts?.[state.active]||[]).join(" · ")+" · X 공개 임베드 기반 best-effort 방식";
  }else{
    const kws=state.boot.keywordMap?.[state.active]||[];
    box.textContent=kws.length?"현재 키워드: "+kws.map(k=>`"${k}"`).join(" · "):"등록된 키워드가 없습니다.";
  }
}
function articleHtml(a, offline=false){
  const social=SOCIAL.includes(state.active);
  const tags=(a.tags||[]).map(t=>`<span class="tag">${social?esc(t):"#"+esc(t).replaceAll(" ","_")}</span>`).join("");
  const summary=a.summary?`<div class="summary summary-slot"><b>🤖 3줄 요약</b>\n${esc(a.summary)}</div>`:`<div class="notice summary-slot">🤖 아직 3줄 요약이 생성되지 않았습니다.</div>`;
  return `<article class="article" data-id="${a.id}">
    <h2>${social?"🗣️":"⭐"} ${esc(a.source||"Unknown")}${social?"":" | "+esc(a.title||"(제목 없음)")}</h2>
    <div class="tags">${tags}</div>
    ${social?`<p>${esc(a.description||a.title)}</p>`:""}
    <div class="meta"><span>🗞️ ${social?"게시":"기사 발행"}: ${fmt(a.published_at)}</span><span>📡 최초 감지: ${fmt(a.detected_at)}</span></div>
    ${summary}
    <div class="article-actions">
      ${a.summary||offline?"":`<button class="ghost summaryBtn" data-id="${a.id}">🤖 이 ${social?"게시물":"기사"} 3줄 요약 생성</button>`}
      <a class="ghost" href="${esc(a.link)}" target="_blank" rel="noopener">🔗 ${social?"X":"기사"} 원문 보기</a>
    </div>
  </article>`;
}
function renderArticleList(articles, cached=null, offline=false){
  const label=SOCIAL.includes(state.active)?"게시물":"기사";
  const cacheLabel=offline
    ? '<div class="notice">DB 조회 불가 · 마지막 조회: '+esc(fmt(cached.savedAt))+' · 신규 기사 확인 및 요약 생성 불가</div>'
    : cached ? '<div class="notice">최근 조회 기록 · '+esc(fmt(cached.savedAt))+'</div>' : "";
  $("#status").innerHTML=cacheLabel+`<div class="result-banner">조건에 맞는 ${label} ${articles.length}개</div>`;
  $("#articles").innerHTML=articles.map(a=>articleHtml(a,offline)).join("") || '<div class="notice">해당 기간에 저장된 내용이 없습니다.</div>';
  document.querySelectorAll(".summaryBtn").forEach(b=>b.onclick=()=>summarize(Number(b.dataset.id),b));
}
async function loadArticles(force=false){
  if(!state.boot) return;
  const requestId=++viewRequest, epoch=cacheEpoch;
  const basis=$("#basisSelect").value, period=$("#periodSelect").value;
  const url=`/api/articles?category=${encodeURIComponent(state.active)}&basis=${basis}&period=${period}`;
  renderInfo();
  if(state.offline){
    const cached=articleCache.get(url);
    if(cached) renderArticleList(cached.articles,cached,true);
    else {
      $("#articles").innerHTML="";
      $("#status").innerHTML='<div class="notice">이 조건의 이전 조회 기록은 이 기기에 없습니다. DB 복구 후 화면을 새로고침해 주세요.</div>';
    }
    return;
  }
  // Avoid repeated queries when switching quickly between already viewed tabs.
  const fresh=force===true?null:articleCache.get(url,FRESH_CACHE_MS);
  if(fresh){ renderArticleList(fresh.articles,fresh); return; }
  $("#status").innerHTML='<div class="notice">불러오는 중…</div>'; $("#articles").innerHTML="";
  try{
    const d=await api(url);
    // If a summary completed during this request, keep its newer value.
    for(const a of d.articles){
      if(latestSummaries.has(String(a.id))) a.summary=latestSummaries.get(String(a.id));
    }
    if(epoch===cacheEpoch) articleCache.put(url,d.articles);
    if(requestId!==viewRequest || epoch!==cacheEpoch) return;
    renderArticleList(d.articles);
  }catch(e){
    if(requestId!==viewRequest || epoch!==cacheEpoch) return;
    if(quotaError(e)){
      state.offline=true;
      $("#dbStat").textContent="Neon DB 사용량 한도 초과 · 일시적으로 조회 및 수집 중단";
      renderInfo();
    }
    const cached=articleCache.get(url);
    if(cached) renderArticleList(cached.articles,cached,true);
    else $("#status").innerHTML=`<div class="error">${esc(e.message)}</div>`;
  }
}
async function summarize(id,btn){
  const card=btn.closest(`article[data-id="${id}"]`);
  const slot=card?.querySelector(".summary-slot");
  const originalText=btn.textContent;

  btn.disabled=true;
  btn.textContent="요약 중…";

  try{
    const d=await api("/api/summary",{
      method:"POST",
      headers:{"content-type":"application/json"},
      body:JSON.stringify({articleId:id})
    });

    // Preserve successful summaries in device-local cached views too.
    if(d.summary) latestSummaries.set(String(id),d.summary);
    articleCache.updateSummary(id,d.summary);
    // 전체 기사 목록을 다시 불러오지 않고, 누른 카드의 요약 영역만 갱신합니다.
    if(slot && d.summary){
      slot.className="summary summary-slot";
      slot.innerHTML=`<b>🤖 3줄 요약</b>\n${esc(d.summary)}`;
    }

    // 생성 버튼만 제거하고 원문 링크와 현재 스크롤 위치는 그대로 유지합니다.
    btn.remove();

    // 상단 Gemini 사용량 숫자만 가볍게 갱신합니다.
    if(d.quota && state.boot){
      state.boot.quota=d.quota;
      $("#dbStat").textContent=`현재 DB 저장 기사: ${state.boot.totalArticles}개 · 오늘 Gemini 요청: 자동 ${d.quota.auto_used}/${d.quota.auto_limit} · 수동 ${d.quota.manual_used}/${d.quota.manual_limit} · 전체 ${d.quota.total_used}/${d.quota.total_limit} · KST 09:00 리셋`;
    }
  }catch(e){
    alert(e.message);
    btn.disabled=false;
    btn.textContent=originalText;
  }
}
async function boot(){
  try{
    state.boot=await api("/api/bootstrap");
    state.offline=false;
    $("#dbStat").textContent=`현재 DB 저장 기사: ${state.boot.totalArticles}개 · 오늘 Gemini 요청: 자동 ${state.boot.quota.auto_used}/${state.boot.quota.auto_limit} · 수동 ${state.boot.quota.manual_used}/${state.boot.quota.manual_limit} · 전체 ${state.boot.quota.total_used}/${state.boot.quota.total_limit} · KST 09:00 리셋`;
    if(!state.boot.categories.includes(state.active)) state.active=state.boot.categories[0]||"AI";
    renderTabs();
  }catch(e){
    $("#dbStat").textContent=quotaError(e)?"Neon DB 사용량 한도 초과 · 일시적으로 조회 및 수집 중단":/DATABASE_URL.*not configured/i.test(e.message)?"DB 연결 설정이 아직 필요합니다.":"DB 연결에 일시적인 문제가 발생했습니다.";
    $("#status").innerHTML=`<div class="error">${esc(e.message)}</div>`;
    if(articleCache.hasAny()){
      state.offline=true;
      state.boot=state.boot||{categories:[...NEWS,...SOCIAL],keywordMap:{},socialAccounts:{}};
      if(!state.boot.categories.includes(state.active)) state.active=state.boot.categories[0]||"AI";
      renderTabs();
      return;
    }
    throw e;
  }
}
function parseLines(v){return [...new Set(v.split(/[\n,]+/).map(x=>x.trim()).filter(Boolean))];}
async function unlockSettings(){
  const pw=$("#adminPassword").value || state.adminPassword;
  try{
    state.adminPassword=pw;
    const d=await api("/api/settings",{headers:{"x-admin-password":pw}});
    sessionStorage.setItem("gpa_admin",pw);
    $("#loginPane").hidden=true;$("#settingsPane").hidden=false;
    $("#keywordEditors").innerHTML=NEWS.map(name=>`<div class="keyword-block"><label>🔎 ${esc(name)} 키워드<textarea data-keycat="${esc(name)}" rows="6">${esc((d.keywordMap[name]||[]).join("\n"))}</textarea></label></div>`).join("");
    $("#domainsInput").value=(d.domains||[]).join("\n");
  }catch(e){$("#loginMessage").textContent=e.message;}
}
async function saveSettings(){
  const keywordMap={};
  document.querySelectorAll("[data-keycat]").forEach(t=>keywordMap[t.dataset.keycat]=parseLines(t.value));
  const domains=parseLines($("#domainsInput").value);
  try{
    const saved=await api("/api/settings",{method:"POST",headers:adminHeaders(),body:JSON.stringify({keywordMap,domains})});
    const counts=NEWS.map(name=>`${name} ${(saved.keywordMap?.[name]||[]).length}개`).join(" · ");
    $("#saveMessage").textContent=`설정이 Neon DB에 영구 저장되었습니다. · ${counts}`;
    document.querySelectorAll("[data-keycat]").forEach(t=>{
      const values=saved.keywordMap?.[t.dataset.keycat];
      if(Array.isArray(values)) t.value=values.join("\n");
    });
    if(Array.isArray(saved.domains)) $("#domainsInput").value=saved.domains.join("\n");
    ++cacheEpoch;
    latestSummaries.clear();
    articleCache.clear();
    await boot(); await loadArticles(true);
  }catch(e){$("#saveMessage").textContent=e.message;}
}
async function collectNow(){
  const b=$("#collectBtn");
  b.disabled=true;
  b.textContent="새로고침 중…";
  try{
    await boot();
    await loadArticles(true);
  }catch(e){
    alert(e.message);
  }finally{
    b.disabled=false;
    b.textContent="🔄 화면 새로고침";
  }
}

$("#basisSelect").onchange=loadArticles;
$("#periodSelect").onchange=loadArticles;
$("#settingsBtn").onclick=()=>{ $("#settingsDialog").showModal(); if(state.adminPassword){$("#adminPassword").value=state.adminPassword;unlockSettings();} };
$("#unlockBtn").onclick=unlockSettings;
$("#saveSettingsBtn").onclick=saveSettings;
$("#collectBtn").onclick=collectNow;

boot().then(loadArticles).catch(()=>{});
