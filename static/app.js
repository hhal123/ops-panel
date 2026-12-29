(function(){
  const $=id=>document.getElementById(id), statusNames={queued:"排队中",paused:"已暂停",running:"执行中",succeeded:"已完成",needs_attention:"需运营处理",cancelled:"已取消"};
  let loggedIn=false, shops=[], productCategories=[], tasks=[], batches=[], toastTimer, refreshInFlight=false, refreshPending=false, deleteInFlight=false, realtimeSource=null, batchesInitialized=false, editingShopId=null, batchStatusFilter="", historyDayFilter="all", pendingConfirmAction=null, realtimeRenderTimer=null, realtimeRefreshTimer=null; const realtimeTaskStates=new Map(), realtimeBatches=new Set(), loadedBatchIds=new Set(), batchStates=new Map(); 
  const esc=value=>String(value??"").replace(/[&<>"']/g,char=>({"&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;","'":"&#39;"}[char]));
  const shopeeSites=["菲律宾","马来西亚","印度尼西亚","泰国","越南"];
  const siteSelect=$("shop-site");shopeeSites.forEach(site=>{if(!Array.from(siteSelect.options).some(option=>option.value===site)){siteSelect.add(new Option(site,site))}});
  const CLOUD_URL="https://jhoawxwnwcznlykqjavt.supabase.co", CLOUD_KEY="sb_publishable_bTzehajOFCv0T9_aDezlVQ_R1Hy3jih", CLOUD_SESSION_KEY="ops_cloud_session_v1", CLOUD_LAST_EMAIL_KEY="ops_cloud_last_email_v1";
  const IS_CLOUD_MODE=!["127.0.0.1","localhost"].includes(location.hostname)||new URLSearchParams(location.search).get("cloud")==="1";
  let cloudWs=null, cloudWsHeartbeat=null, cloudWsRetry=null, cloudWsBackoff=1500, cloudRefreshPromise=null, cloudResumeTimer=null;
  function cloudLoadSession(){
    for(const store of [localStorage,sessionStorage]){
      try{const raw=store.getItem(CLOUD_SESSION_KEY);if(raw){const parsed=JSON.parse(raw);if(parsed&&parsed.access_token&&parsed.refresh_token)return parsed}}catch{}
    }
    return null;
  }
  function cloudSaveSession(session,remember){
    try{localStorage.removeItem(CLOUD_SESSION_KEY);sessionStorage.removeItem(CLOUD_SESSION_KEY)}catch{}
    if(!session)return;
    const payload=JSON.stringify({...session,remembered:Boolean(remember)});
    if(session.email){try{localStorage.setItem(CLOUD_LAST_EMAIL_KEY,String(session.email))}catch{}}
    const stores=remember?[localStorage,sessionStorage]:[sessionStorage];
    for(const store of stores){
      try{store.setItem(CLOUD_SESSION_KEY,payload);return}catch{}
    }
  }
  function cloudIsTransientNetworkError(err){
    if(!err)return false;
    if(err.isNetworkError)return true;
    const name=String(err.name||""), msg=String(err.message||err||"");
    return name==="AbortError"||name==="TypeError"||/load failed|failed to fetch|networkerror|network request failed|connection.*lost|timeout|timed out|aborted|the internet connection appears to be offline/i.test(msg);
  }
  async function cloudFetch(apiPath,method="GET",payload=null,token=null,opts={}){
    const maxAttempts=Math.max(1,Number(opts.retries??3));
    const timeoutMs=Math.max(3000,Number(opts.timeoutMs??18000));
    const headers={"apikey":CLOUD_KEY,"Accept":"application/json"};
    if(payload!==null)headers["Content-Type"]="application/json";
    if(token)headers["Authorization"]="Bearer "+token;
    const bodyStr=payload===null?undefined:JSON.stringify(payload);
    let lastError=null;
    for(let attempt=1;attempt<=maxAttempts;attempt++){
      const controller=typeof AbortController==="function"?new AbortController():null;
      const timer=controller?setTimeout(()=>{try{controller.abort()}catch{}},timeoutMs):null;
      try{
        const response=await fetch(CLOUD_URL+apiPath,{method,headers,body:bodyStr,cache:"no-store",signal:controller?controller.signal:undefined});
        if(timer)clearTimeout(timer);
        const text=await response.text();
        let data=null;
        try{data=text?JSON.parse(text):null}catch{data={message:text}}
        if(!response.ok){
          const rawMsg=(data&&(data.msg||data.message||data.error_description||data.error))||("请求失败（HTTP "+response.status+"）");
          const msg=String(rawMsg);
          const isGatewayRetryable=[408,429,502,503,504].includes(response.status);
          if(isGatewayRetryable&&attempt<maxAttempts){
            await new Promise(r=>setTimeout(r,attempt*700));
            continue;
          }
          const err=new Error(isGatewayRetryable?"云端服务暂时繁忙或网络波动，请稍候重试":msg);
          err.status=response.status;
          err.rawMessage=msg;
          err.isNetworkError=isGatewayRetryable;
          err.isAuthError=response.status===401||response.status===403||(response.status===400&&/invalid_grant|invalid refresh token|refresh_token|jwt|token.*expired|session.*not.*found/i.test(msg));
          throw err;
        }
        return data;
      }catch(error){
        if(timer)clearTimeout(timer);
        if(error&&typeof error.status==="number"&&!error.isNetworkError){
          throw error;
        }
        lastError=error;
        if(attempt<maxAttempts){
          await new Promise(r=>setTimeout(r,attempt===1?600:1400));
          continue;
        }
      }
    }
    const isTimeout=String(lastError?.name||"")==="AbortError";
    const netErr=new Error(isTimeout?"连接云端超时，请检查手机 5G/Wi-Fi 网络后重试":"网络连接波动（云端暂时无法连通），请检查 5G/Wi-Fi 后重试");
    netErr.status=0;
    netErr.isNetworkError=true;
    netErr.isAuthError=false;
    netErr.cause=lastError;
    throw netErr;
  }
  async function cloudCheckOperatorRole(userId,accessToken){
    const rows=await cloudFetch("/rest/v1/ops_profiles?select=role&user_id=eq."+encodeURIComponent(userId)+"&limit=1","GET",null,accessToken);
    if(!Array.isArray(rows)||!rows.length)throw new Error("账号尚未配置运营角色，请联系管理员授权");
    if(rows[0].role!=="operator")throw new Error("此账号不是运营账号");
  }
  async function cloudEnsureSession(forceRefresh=false){
    const current=cloudLoadSession();
    if(!current)throw new Error("请先登录运营账号");
    const now=Date.now()/1000;
    if(!forceRefresh&&current.expires_at&&now<current.expires_at-120)return current;
    if(cloudRefreshPromise)return cloudRefreshPromise;
    cloudRefreshPromise=(async()=>{
      const latest=cloudLoadSession();
      if(!latest)throw new Error("请先登录运营账号");
      const nowInner=Date.now()/1000;
      if(!forceRefresh&&latest.expires_at&&nowInner<latest.expires_at-120)return latest;
      try{
        const refreshed=await cloudFetch("/auth/v1/token?grant_type=refresh_token","POST",{refresh_token:latest.refresh_token},null,{retries:3,timeoutMs:18000});
        const next={
          access_token:refreshed.access_token,
          refresh_token:refreshed.refresh_token||latest.refresh_token,
          expires_at:Math.floor(Date.now()/1000)+Number(refreshed.expires_in||3600),
          email:(refreshed.user&&refreshed.user.email)||latest.email||"",
          user_id:(refreshed.user&&refreshed.user.id)||latest.user_id||"",
          remembered:Boolean(latest.remembered!==false),
        };
        cloudSaveSession(next,next.remembered);
        return next;
      }catch(error){
        // Re-read storage in case another tab/window already rotated the refresh token
        const reloaded=cloudLoadSession();
        if(reloaded&&reloaded.refresh_token&&reloaded.refresh_token!==latest.refresh_token){
          return reloaded;
        }
        if(error&&error.isAuthError){
          cloudSaveSession(null,false);
          const expiredErr=new Error("登录状态已过期，请先登录运营账号");
          expiredErr.isAuthError=true;
          throw expiredErr;
        }
        // Transient network error: NEVER wipe the saved refresh token!
        if(!forceRefresh&&latest.expires_at&&Date.now()/1000<latest.expires_at-5){
          return latest;
        }
        throw error;
      }
    })();
    try{
      return await cloudRefreshPromise;
    }finally{
      cloudRefreshPromise=null;
    }
  }
  async function cloudRpc(name,params={}){
    let session=await cloudEnsureSession(false);
    try{
      return await cloudFetch("/rest/v1/rpc/"+name,"POST",params,session.access_token);
    }catch(error){
      if(error&&error.status===401){
        session=await cloudEnsureSession(true);
        return await cloudFetch("/rest/v1/rpc/"+name,"POST",params,session.access_token);
      }
      throw error;
    }
  }
  async function cloudRequest(path,options={}){
    const url=new URL(path,"http://ops.local"), p=url.pathname, method=String(options.method||"GET").toUpperCase();
    const payload=options.body?JSON.parse(options.body):{};
    if(p==="/v1/app/startup")return {supported:false,enabled:false};
    if(p==="/v1/pet/event")return {ok:true};
    if(p==="/v1/pet/settings")return {settings:{enabled:false,sound_enabled:false,auto_hide:true,rules:{}},last_runs:{},task_types:[]};
    if(p==="/v1/auth/status"){
      const saved=cloudLoadSession();
      if(!saved)return {authenticated:false,email:"",remembered:true};
      try{
        const s=await cloudEnsureSession(false);
        return {authenticated:true,email:s.email,remembered:Boolean(s.remembered!==false)};
      }catch(error){
        if(cloudIsTransientNetworkError(error)){
          return {authenticated:true,email:saved.email||"",remembered:Boolean(saved.remembered!==false),offline_degraded:true};
        }
        return {authenticated:false,email:"",remembered:true};
      }
    }
    if(p==="/v1/auth/login"&&method==="POST"){
      const auth=await cloudFetch("/auth/v1/token?grant_type=password","POST",{email:String(payload.email||"").trim(),password:String(payload.password||"")},null,{retries:3,timeoutMs:18000});
      await cloudCheckOperatorRole(auth.user.id,auth.access_token);
      const remember=payload.remember!==false;
      const session={
        access_token:auth.access_token,
        refresh_token:auth.refresh_token,
        expires_at:Math.floor(Date.now()/1000)+Number(auth.expires_in||3600),
        email:(auth.user&&auth.user.email)||String(payload.email||"").trim(),
        user_id:auth.user.id,
        remembered:remember,
      };
      cloudSaveSession(session,remember);
      return {authenticated:true,email:session.email,remembered:remember};
    }
    if(p==="/v1/auth/logout"&&method==="POST"){cloudSaveSession(null,false);return {ok:true}}
    if(p==="/v1/dashboard"&&method==="GET")return cloudRpc("ops_get_dashboard",{});
    if(p==="/v1/admin/failed-tasks"&&method==="GET"){
      const hours=Math.max(1,Math.min(168,Number(url.searchParams.get("hours")||24)||24));
      const limit=Math.max(1,Math.min(500,Number(url.searchParams.get("limit")||300)||300));
      try{
        return await cloudRpc("ops_admin_list_failed_tasks",{p_hours:hours,p_limit:limit});
      }catch(err){
        if(String(err.message||"").includes("ops_admin_list_failed_tasks")){
          throw new Error("请先在 Supabase SQL Editor 执行「管理员全员异常监控升级.sql」后再查看全员异常");
        }
        throw err;
      }
    }
    if(p==="/v1/product-categories"&&method==="GET"){
      let session=await cloudEnsureSession(false);
      let rows;
      try{
        rows=await cloudFetch("/rest/v1/ops_product_categories?select=id,name,sku_prefix,created_at,updated_at&order=name.asc","GET",null,session.access_token);
      }catch(error){
        if(error&&error.status===401){
          session=await cloudEnsureSession(true);
          rows=await cloudFetch("/rest/v1/ops_product_categories?select=id,name,sku_prefix,created_at,updated_at&order=name.asc","GET",null,session.access_token);
        }else throw error;
      }
      return {product_categories:Array.isArray(rows)?rows:[]};
    }
    if(p==="/v1/batches/results"&&method==="GET"){
      const ids=(url.searchParams.get("ids")||"").split(",").map(s=>s.trim()).filter(Boolean);
      if(!ids.length)throw new Error("未指定已完成批次");
      return {results:await cloudRpc("ops_get_batch_results",{p_batch_ids:ids})};
    }
    if(p.startsWith("/v1/batches/")&&p.endsWith("/tasks")&&method==="GET"){
      const batchId=decodeURIComponent(p.slice("/v1/batches/".length,-"/tasks".length));
      return cloudRpc("ops_get_batch_tasks",{p_batch_id:batchId});
    }
    if(p==="/v1/batches"&&method==="POST")return cloudRpc("ops_create_batch",{p_skus:payload.skus||[],p_shop_ids:payload.shop_ids||[]});
    if(p==="/v1/bids/batches"&&method==="POST")return cloudRpc("ops_create_bid_batch",{p_shop_ids:payload.shop_ids||[],p_minimum_bid_margin_percent:payload.minimum_bid_margin_percent??10,p_exit_below_margin_percent:payload.exit_below_margin_percent??10,p_require_sales:Boolean(payload.require_sales)});
    if(p==="/v1/draft-publish/batches"&&method==="POST")return cloudRpc("ops_create_draft_publish_batch",{p_shop_ids:payload.shop_ids||[],p_publish_count:payload.publish_count,p_profit_margin_percent:payload.profit_margin_percent});
    if(p==="/v1/discount-check/batches"&&method==="POST")return cloudRpc("ops_create_discount_check_batch",{p_shop_ids:payload.shop_ids||[],p_min_profit_margin:payload.min_profit_margin??10,p_target_profit_margin:payload.target_profit_margin??12});
    if(p==="/v1/erp-loss/batches"&&method==="POST")return cloudRpc("ops_create_erp_loss_batch",{p_shop_ids:payload.shop_ids||[]});
    if(p==="/v1/infringement-check/batches"&&method==="POST")return cloudRpc("ops_create_infringement_check_batch",{p_shop_ids:payload.shop_ids||[]});
    if(p==="/v1/unlisted-assignment/batches"&&method==="POST")return cloudRpc("ops_create_unlisted_assignment_batch",{p_shop_ids:payload.shop_ids||[],p_min_stock:payload.min_stock??10});
    if(p==="/v1/shopee-ads-audit/batches"&&method==="POST")return cloudRpc("ops_create_shopee_ads_audit_batch",{p_shop_ids:payload.shop_ids||[],p_period:payload.period||"past_30_days",p_filters:payload.filters||{}});
    if(p.startsWith("/v1/batches/")&&method==="POST"){
      const parts=p.slice("/v1/batches/".length).split("/");
      if(parts.length===2&&["pause","resume","cancel"].includes(parts[1])){
        return cloudRpc("ops_control_tasks",{p_action:parts[1],p_batch_id:decodeURIComponent(parts[0]),p_task_id:null});
      }
    }
    if(p.startsWith("/v1/tasks/")&&method==="POST"){
      const parts=p.slice("/v1/tasks/".length).split("/");
      if(parts.length===2&&["pause","resume","cancel"].includes(parts[1])){
        return cloudRpc("ops_control_tasks",{p_action:parts[1],p_batch_id:null,p_task_id:decodeURIComponent(parts[0])});
      }
    }
    if(p==="/v1/shops"&&method==="POST"){
      let shop=await cloudRpc("ops_save_shop",{p_name:payload.name||"",p_zhanfu_name:payload.zhanfu_name||"",p_site:payload.site||"菲律宾",p_erp_name:payload.erp_name||"",p_sku_prefix:payload.sku_prefix||""});
      if(Array.isArray(payload.product_categories)&&shop&&shop.id){
        shop=await cloudRpc("ops_set_shop_product_categories",{p_shop_id:shop.id,p_product_categories:payload.product_categories});
      }
      if(shop&&shop.id&&("is_pinned" in payload||"shop_groups" in payload)){
        try{
          shop=await cloudRpc("ops_set_shop_organization",{
            p_shop_id:shop.id,
            p_is_pinned:"is_pinned" in payload&&payload.is_pinned!==null?Boolean(payload.is_pinned):null,
            p_shop_groups:Array.isArray(payload.shop_groups)?payload.shop_groups:null,
          });
        }catch(err){
          if(!String(err.message||"").includes("ops_set_shop_organization"))throw err;
          if(payload.is_pinned||(Array.isArray(payload.shop_groups)&&payload.shop_groups.length)){
            throw new Error("请先在 Supabase SQL Editor 执行「店铺分组与置顶升级.sql」后再保存分组或置顶");
          }
        }
      }
      return {shop};
    }
    if(p==="/v1/shops/batch-groups"&&method==="POST"){
      try{
        const affected=await cloudRpc("ops_batch_update_shop_groups",{
          p_shop_ids:Array.isArray(payload.shop_ids)?payload.shop_ids:[],
          p_group_name:String(payload.group_name||""),
          p_action:String(payload.action||"add"),
        });
        return {affected:Number(affected||0),group_name:String(payload.group_name||""),action:String(payload.action||"add")};
      }catch(err){
        if(String(err.message||"").includes("ops_batch_update_shop_groups")){
          throw new Error("请先在 Supabase SQL Editor 执行「店铺分组与置顶升级.sql」后再使用批量分组");
        }
        throw err;
      }
    }
    if(p.startsWith("/v1/shops/")&&p.endsWith("/organization")&&method==="POST"){
      const shopId=decodeURIComponent(p.slice("/v1/shops/".length,-"/organization".length));
      try{
        const shop=await cloudRpc("ops_set_shop_organization",{
          p_shop_id:shopId,
          p_is_pinned:"is_pinned" in payload&&payload.is_pinned!==null?Boolean(payload.is_pinned):null,
          p_shop_groups:Array.isArray(payload.shop_groups)?payload.shop_groups:null,
        });
        return {shop};
      }catch(err){
        if(String(err.message||"").includes("ops_set_shop_organization")){
          throw new Error("请先在 Supabase SQL Editor 执行「店铺分组与置顶升级.sql」后再使用分组与置顶");
        }
        throw err;
      }
    }
    if(p.startsWith("/v1/shops/")&&method==="POST"){
      const shopId=decodeURIComponent(p.slice("/v1/shops/".length));
      let shop=await cloudRpc("ops_update_shop",{p_shop_id:shopId,p_name:payload.name||"",p_zhanfu_name:payload.zhanfu_name||"",p_site:payload.site||"菲律宾",p_erp_name:payload.erp_name||"",p_sku_prefix:payload.sku_prefix||""});
      if(Array.isArray(payload.product_categories)){
        shop=await cloudRpc("ops_set_shop_product_categories",{p_shop_id:shopId,p_product_categories:payload.product_categories});
      }
      if("is_pinned" in payload||"shop_groups" in payload){
        try{
          shop=await cloudRpc("ops_set_shop_organization",{
            p_shop_id:shopId,
            p_is_pinned:"is_pinned" in payload&&payload.is_pinned!==null?Boolean(payload.is_pinned):null,
            p_shop_groups:Array.isArray(payload.shop_groups)?payload.shop_groups:null,
          });
        }catch(err){
          if(!String(err.message||"").includes("ops_set_shop_organization"))throw err;
          if(payload.is_pinned||(Array.isArray(payload.shop_groups)&&payload.shop_groups.length)){
            throw new Error("请先在 Supabase SQL Editor 执行「店铺分组与置顶升级.sql」后再保存分组或置顶");
          }
        }
      }
      return {shop};
    }
    if(p.startsWith("/v1/shops/")&&method==="DELETE"){
      const shopId=decodeURIComponent(p.slice("/v1/shops/".length));
      const deleted=await cloudRpc("ops_delete_shop",{p_shop_id:shopId});
      return {deleted:Boolean(deleted)};
    }
    throw new Error("云端模式暂不支持该操作："+p);
  }
  async function request(path,options={}){if(IS_CLOUD_MODE)return cloudRequest(path,options);const headers={...(options.headers||{})};if(options.body)headers["Content-Type"]="application/json";const response=await fetch(path,{...options,headers,cache:"no-store"});const data=await response.json().catch(()=>({error:"服务响应格式异常"}));if(!response.ok)throw new Error(data.error||"请求失败（HTTP "+response.status+"）");return data}
  function showToast(message){const node=$("toast");node.textContent=message;node.classList.add("show");clearTimeout(toastTimer);toastTimer=setTimeout(()=>node.classList.remove("show"),3500)}
  function flashCopyButton(btn,doneLabel="✓ 已复制"){
    if(!btn)return;
    if(!btn.dataset.origLabel)btn.dataset.origLabel=btn.textContent;
    btn.textContent=doneLabel;
    btn.classList.add("is-copied");
    clearTimeout(btn._copyResetTimer);
    btn._copyResetTimer=setTimeout(()=>{
      btn.textContent=btn.dataset.origLabel||btn.textContent;
      btn.classList.remove("is-copied");
    },1800);
  }
  async function copyTextReliable(text,triggerBtn=null,toastMsg="已复制"){
    const value=String(text??"");
    if(!value){showToast("没有可复制的内容");return false}
    let copied=false;
    if(!IS_CLOUD_MODE){
      try{
        await request("/v1/clipboard",{method:"POST",body:JSON.stringify({text:value})});
        copied=true;
      }catch{}
    }
    if(!copied&&navigator.clipboard&&typeof navigator.clipboard.writeText==="function"){
      try{await navigator.clipboard.writeText(value);copied=true}catch{}
    }
    if(!copied){
      try{
        const host=(triggerBtn&&triggerBtn.closest("dialog[open]"))||document.querySelector("dialog[open]")||document.body;
        const ta=document.createElement("textarea");
        ta.value=value;
        ta.setAttribute("readonly","");
        ta.style.cssText="position:fixed;left:-9999px;top:0;opacity:0;pointer-events:none";
        host.appendChild(ta);
        ta.focus();
        ta.select();
        ta.setSelectionRange(0,value.length);
        copied=Boolean(document.execCommand&&document.execCommand("copy"));
        ta.remove();
      }catch{}
    }
    if(copied){
      flashCopyButton(triggerBtn);
      showToast(toastMsg);
      return true;
    }
    showToast("复制失败，请展开下方原始结果文本手动复制");
    return false;
  }
  function setupWorkbench(){
    const stylesheet=document.createElement("link");stylesheet.rel="stylesheet";stylesheet.href="static/workbench.css?v=20261228-1935";document.head.append(stylesheet);
    if(IS_CLOUD_MODE){
      document.body.classList.add("cloud-web-mode");
      if($("pet-open"))$("pet-open").hidden=true;
      if($("startup-toggle"))$("startup-toggle").hidden=true;
      const loginHint=document.querySelector("#token-form > p");
      if(loginHint)loginHint.textContent="请使用运营账号登录。建议在 Safari 中「添加到主屏幕」使用，登录状态比微信内置浏览器更持久稳定。";
      const remSpan=document.querySelector("#remember-login")?.nextElementSibling;
      if(remSpan)remSpan.textContent="记住登录状态（本浏览器持久保存，免频繁重登）";
      try{const lastEmail=localStorage.getItem(CLOUD_LAST_EMAIL_KEY);if(lastEmail&&$("admin-email")&&!$("admin-email").value)$("admin-email").value=lastEmail}catch{}
    }
    const sidebar=document.querySelector(".sidebar"),foot=sidebar.querySelector(".sidebar-foot");sidebar.querySelectorAll(".side-link,.side-caption").forEach(node=>node.remove());
    const navigation='<nav class="workbench-nav" aria-label="主导航"><span class="nav-caption">工作空间</span><a class="side-link" data-view-link="home" href="#home-overview">工作台</a><a class="side-link" data-view-link="create" href="#dispatch">新建任务</a><a class="side-link" data-view-link="history" href="#tasks">任务记录</a><span class="nav-caption nav-caption-secondary">管理</span><a class="side-link" data-view-link="shops" href="#shop-config">配置</a><a class="side-link" data-view-link="admin-alerts" href="#admin-alerts" id="nav-admin-alerts" hidden>全员异常<span class="admin-alert-badge" id="nav-admin-alerts-badge" hidden>0</span></a></nav>';
    sidebar.insertBefore(Object.assign(document.createElement("div"),{innerHTML:navigation}).firstElementChild,foot);
    const main=document.querySelector(".main-content"),header=main.querySelector(".topbar");document.body.append($("batch-detail-dialog"));const resultDialog=document.createElement("dialog");resultDialog.id="result-detail-dialog";resultDialog.className="result-detail-dialog";resultDialog.setAttribute("aria-labelledby","result-detail-title");resultDialog.innerHTML='<div class="result-detail-shell"><header class="result-detail-header"><div><span class="section-index">执行结果详情</span><h2 id="result-detail-title">结果说明</h2><p id="result-detail-subtitle"></p></div><button class="dialog-close" id="result-detail-close" type="button" aria-label="关闭结果详情">×</button></header><div id="result-detail-status" class="result-detail-status"></div><div id="result-detail-body" class="result-detail-body"><div id="result-detail-rich"></div><details id="result-raw-details" class="result-raw-details"><summary>查看原始结果文本</summary><pre id="result-detail-content" class="result-detail-content"></pre></details></div><div class="result-detail-actions"><button class="secondary-button" id="result-detail-copy" type="button">复制详情</button><button class="primary-button" id="result-detail-done" type="button">关闭</button></div></div>';document.body.append(resultDialog);
    header.insertAdjacentHTML("afterend",'<section class="workbench-home" id="home-overview"><div class="home-heading"><div><span class="home-kicker">运营计划</span><h2>选择计划并开始处理</h2><p>选择下方计划，填写任务信息后提交即可。</p></div></div><div class="home-dashboard-grid"><section class="card home-panel home-recent-panel"><div class="home-panel-heading"><h3>最近任务</h3><button class="text-link" type="button" data-view-link="history">查看近 3 天批次 →</button></div><div id="home-recent" class="home-list"></div></section></div></section>');
    const metrics=main.querySelector(".metrics");metrics.hidden=true;const dashboard=$("home-overview").querySelector(".home-dashboard-grid");dashboard.prepend(main.querySelector("#dispatch"));dashboard.append($("home-overview").querySelector(".home-recent-panel"));
    const mobile=document.createElement("nav");mobile.className="mobile-workbench-nav";mobile.setAttribute("aria-label","主导航");mobile.innerHTML='<a data-view-link="home" href="#home-overview"><span>⌂</span>工作台</a><a data-view-link="create" href="#dispatch"><span>＋</span>新建任务</a><a data-view-link="history" href="#tasks"><span>▤</span>任务记录</a><a data-view-link="shops" href="#shop-config"><span>⚙</span>配置</a><a data-view-link="admin-alerts" href="#admin-alerts" id="mobile-nav-admin-alerts" hidden><span>!</span>全员异常</a>';document.body.append(mobile);
    document.body.dataset.view="home";header.querySelector(".eyebrow").textContent="运营工作台 / 工作台";header.querySelector("h1").textContent="工作台";document.querySelectorAll('[data-view-link="home"]').forEach(item=>item.classList.add("active"));document.querySelectorAll(".metric-card").forEach((card,index)=>{card.tabIndex=0;card.setAttribute("role","button");card.addEventListener("click",()=>document.querySelector('.workbench-nav [data-view-link="history"]')?.click());card.addEventListener("keydown",event=>{if(event.key==="Enter"||event.key===" "){event.preventDefault();card.click()}})});
    document.addEventListener("click",event=>{const link=event.target.closest("[data-view-link]");if(!link)return;event.preventDefault();event.stopImmediatePropagation();const view=link.dataset.viewLink;if(view==="admin-alerts"&&!currentUserIsAdmin)return;document.body.dataset.view=view;$("shop-config").hidden=view!=="shops";if($("admin-alerts"))$("admin-alerts").hidden=view!=="admin-alerts";document.querySelectorAll("[data-view-link]").forEach(item=>item.classList.toggle("active",item.dataset.viewLink===view));const titles={home:["运营工作台 / 工作台","工作台"],create:["我的任务 / 新建任务","新建任务"],history:["我的任务 / 近 3 天批次","近 3 天任务批次"],shops:["配置中心 / 店铺配置","配置"],"admin-alerts":["管理员监控 / 全员异常","全员异常任务"]};const [crumb,title]=titles[view]||titles.home;header.querySelector(".eyebrow").textContent=crumb;header.querySelector("h1").textContent=title;if(view==="shops")renderShopConfig();if(view==="admin-alerts")loadAdminFailedTasks();window.scrollTo({top:0,behavior:"smooth"})},true);
  }
  const taskTypeNames={product_link_assignment:"产品链接分配",shopee_bid_adjustment:"Shopee 竞价调整",draft_box_publish:"采集箱自动上架",shop_discount_check:"检查店铺折扣",erp_loss_order:"ERP 亏损单处理",infringement_check:"侵权商品排查",unlisted_product_assignment:"未上架商品补全分配",shopee_ads_audit:"Shopee 广告排查"};
  const taskTypeDisplay=value=>taskTypeNames[value]||String(value||"产品链接分配");
  function batchStateInfo(batch){const queued=Number(batch.queued||0),paused=Number(batch.paused||0),running=Number(batch.running||0),succeeded=Number(batch.succeeded||0),attention=Number(batch.needs_attention||0),cancelled=Number(batch.cancelled||0);if(batch.is_complete){if(attention)return{label:"需处理",cls:"attention"};if(!succeeded&&cancelled)return{label:"已取消",cls:"cancelled"};return{label:"已完成",cls:"complete"}}if(running)return{label:paused?"执行中·部分暂停":"执行中",cls:"running"};if(queued)return{label:paused?"排队中·部分暂停":"排队中",cls:"queued"};if(paused)return{label:"已暂停",cls:"paused"};return{label:"排队中",cls:"queued"}}
  function renderHome(){const recent=batches.slice(0,3);const row=batch=>{const type=taskTypeDisplay(batch.task_type),info=batchStateInfo(batch),done=Number(batch.succeeded||0)+Number(batch.needs_attention||0)+Number(batch.cancelled||0),total=Number(batch.total||0),timing=getBatchTiming(batch),timeSuffix=timing.duration?(timing.running?" · 已耗时 "+timing.duration:" · 总耗时 "+timing.duration):"";return '<button class="home-task-row" type="button" data-batch-id="'+esc(batch.batch_id)+'" aria-label="查看 '+esc(type)+' 批次详情"><span class="home-task-state '+info.cls+'"></span><span class="home-task-copy"><strong>'+esc(type)+' · '+esc(String(batch.batch_id||"").slice(0,10))+'</strong><small>'+esc(formatDate(batch.created_at))+' · '+done+' / '+total+' 项已处理'+esc(timeSuffix)+'</small></span><span class="status '+esc(info.cls)+'">'+esc(info.label)+'</span></button>'};const latest=$("home-recent");if(latest)latest.innerHTML=recent.length?recent.map(row).join(""):'<p class="home-empty">还没有任务，创建一个任务开始处理。</p>';}
  let selectedShopIds=new Set();
  let dispatchShopGroupFilter="__all__";
  let dispatchShopSearchQuery="";
  let configShopGroupFilter="__all__";
  let configShopSearchQuery="";
  let configCheckedShopIds=new Set();
  let editorDraftGroups=[];

  function normalizeShopGroups(raw){
    if(!Array.isArray(raw))return [];
    const seen=new Set(),out=[];
    for(const item of raw){
      const clean=String(item||"").trim().slice(0,30);
      if(clean&&!seen.has(clean)){seen.add(clean);out.push(clean)}
    }
    return out.sort((a,b)=>a.localeCompare(b,"zh-CN"));
  }
  function sortShopsForDisplay(list){
    return [...(list||[])].sort((a,b)=>{
      const pa=a&&a.is_pinned?1:0, pb=b&&b.is_pinned?1:0;
      if(pa!==pb)return pb-pa;
      return String(a?.name||"").localeCompare(String(b?.name||""),"zh-CN");
    });
  }
  function getAllShopGroupsSummary(){
    const counts=new Map();
    let pinnedCount=0;
    for(const shop of shops){
      if(shop?.is_pinned)pinnedCount++;
      for(const g of normalizeShopGroups(shop?.shop_groups)){
        counts.set(g,(counts.get(g)||0)+1);
      }
    }
    const groups=Array.from(counts.entries())
      .map(([name,count])=>({name,count}))
      .sort((a,b)=>b.count-a.count||a.name.localeCompare(b.name,"zh-CN"));
    return {total:shops.length,pinnedCount,groups};
  }
  function isShopDisabledForTask(shop,taskType){
    const bidding=taskType==="shopee_bid_adjustment",draftPublish=taskType==="draft_box_publish",erpLoss=taskType==="erp_loss_order",infringeCheck=taskType==="infringement_check",unlistedAssign=taskType==="unlisted_product_assignment",adsAudit=taskType==="shopee_ads_audit";
    const missingZhanfu=!String(shop?.zhanfu_name||"").trim(),missingPrefix=!String(shop?.sku_prefix||"").trim(),missingErp=!String(shop?.erp_name||"").trim(),shopCats=Array.isArray(shop?.product_categories)?shop.product_categories.filter(Boolean):[],missingCats=!shopCats.length;
    return ((bidding||infringeCheck||unlistedAssign||adsAudit)&&missingZhanfu)||(draftPublish&&missingPrefix)||(erpLoss&&missingErp)||(unlistedAssign&&missingCats);
  }
  function filterShopsByGroupAndQuery(groupFilter,query){
    const ordered=sortShopsForDisplay(shops);
    const q=String(query||"").trim().toLowerCase();
    return ordered.filter(shop=>{
      if(groupFilter==="__pinned__"&&!shop?.is_pinned)return false;
      if(groupFilter!=="__all__"&&groupFilter!=="__pinned__"){
        const gs=normalizeShopGroups(shop?.shop_groups);
        if(!gs.includes(groupFilter))return false;
      }
      if(!q)return true;
      const hay=[
        shop?.name,shop?.site,shop?.zhanfu_name,shop?.erp_name,shop?.sku_prefix,
        ...(Array.isArray(shop?.product_categories)?shop.product_categories:[]),
        ...normalizeShopGroups(shop?.shop_groups),
      ].join(" ").toLowerCase();
      return hay.includes(q);
    });
  }
  function getSelectedShopIds(){
    const taskType=$("task-type").value;
    return sortShopsForDisplay(shops)
      .filter(shop=>selectedShopIds.has(String(shop.id))&&!isShopDisabledForTask(shop,taskType))
      .map(shop=>String(shop.id));
  }
  function renderGroupPills(containerId,activeFilter,attrName){
    const box=$(containerId);if(!box)return activeFilter;
    const summary=getAllShopGroupsSummary();
    let effective=activeFilter||"__all__";
    if(effective==="__pinned__"&&summary.pinnedCount===0)effective="__all__";
    if(effective!=="__all__"&&effective!=="__pinned__"&&!summary.groups.some(g=>g.name===effective))effective="__all__";
    const pills=[
      '<button type="button" class="shop-group-pill'+(effective==="__all__"?' active':'')+'" '+attrName+'="__all__">全部 <small>'+summary.total+'</small></button>',
    ];
    if(summary.pinnedCount>0){
      pills.push('<button type="button" class="shop-group-pill pin-pill'+(effective==="__pinned__"?' active':'')+'" '+attrName+'="__pinned__">★ 已置顶 <small>'+summary.pinnedCount+'</small></button>');
    }
    for(const g of summary.groups){
      pills.push('<button type="button" class="shop-group-pill'+(effective===g.name?' active':'')+'" '+attrName+'="'+esc(g.name)+'">'+esc(g.name)+' <small>'+g.count+'</small></button>');
    }
    box.innerHTML=pills.join("");
    const dl=$("shop-group-datalist");
    if(dl){dl.innerHTML=summary.groups.map(g=>'<option value="'+esc(g.name)+'"></option>').join("")}
    return effective;
  }
  function updateShopSelectAllState(){
    const button=$("shop-select-all"),clearBtn=$("shop-select-clear");if(!button)return;
    const enabled=Array.from(document.querySelectorAll('#shop-list input[name="shop"]:not(:disabled)'));
    const checkedVisible=enabled.filter(input=>input.checked).length;
    const allVisibleSelected=enabled.length>0&&checkedVisible===enabled.length;
    const totalSelected=getSelectedShopIds().length;
    const isFiltered=dispatchShopGroupFilter!=="__all__"||Boolean(dispatchShopSearchQuery.trim());
    button.disabled=!enabled.length;
    button.setAttribute("aria-pressed",String(allVisibleSelected));
    const scopeLabel=isFiltered?"当前组":"";
    button.textContent=!enabled.length?"全选":allVisibleSelected?"取消全选"+scopeLabel+"（"+checkedVisible+"/"+enabled.length+"）":checkedVisible?"全选"+scopeLabel+"（已选 "+checkedVisible+"/"+enabled.length+"）":"全选"+scopeLabel+"（"+enabled.length+"）";
    if(clearBtn){
      clearBtn.hidden=totalSelected===0;
      clearBtn.textContent="清空已选（共 "+totalSelected+" 家）";
    }
  }
  function renderShops(){
    const box=$("shop-list"),taskType=$("task-type").value,draftPublish=taskType==="draft_box_publish",discountCheck=taskType==="shop_discount_check",erpLoss=taskType==="erp_loss_order",unlistedAssign=taskType==="unlisted_product_assignment";
    // Prune deleted or now-disabled shop IDs from selection
    const validIds=new Set(shops.filter(s=>!isShopDisabledForTask(s,taskType)).map(s=>String(s.id)));
    for(const id of Array.from(selectedShopIds)){if(!validIds.has(id))selectedShopIds.delete(id)}
    dispatchShopGroupFilter=renderGroupPills("shop-group-pills",dispatchShopGroupFilter,"data-dispatch-group");
    if(!shops.length){box.innerHTML='<div class="shop-empty">暂无已配置店铺，请到“店铺配置”添加。</div>';updateShopSelectAllState();renderShopConfig();return}
    const visibleShops=filterShopsByGroupAndQuery(dispatchShopGroupFilter,dispatchShopSearchQuery);
    if(!visibleShops.length){
      box.innerHTML='<div class="shop-empty">当前筛选条件下没有匹配店铺，请切换分组或清空搜索词。</div>';
      updateShopSelectAllState();renderShopConfig();return;
    }
    box.innerHTML=visibleShops.map(shop=>{
      const missingZhanfu=!String(shop.zhanfu_name||"").trim(),missingPrefix=!String(shop.sku_prefix||"").trim(),missingErp=!String(shop.erp_name||"").trim(),shopCats=Array.isArray(shop.product_categories)?shop.product_categories.filter(Boolean):[],missingCats=!shopCats.length,disabled=isShopDisabledForTask(shop,taskType),groups=normalizeShopGroups(shop.shop_groups),pinned=Boolean(shop.is_pinned);
      const stateText=draftPublish?(missingPrefix?"待配置 SKU 前缀":"前缀 "+String(shop.sku_prefix||"").trim()):discountCheck?((shop.site||"菲律宾")==="越南"?"默认 34% OFF":"默认 53% OFF"):erpLoss?(missingErp?"待配置 ERP 店铺名":"ERP "+String(shop.erp_name||"").trim()):unlistedAssign?(missingZhanfu?"待配置战斧店铺名":missingCats?"待配置产品类":shopCats.join("、")):(missingZhanfu?"待配置战斧店铺名":"已配置");
      const groupHtml=groups.length?'<span class="shop-group-tags">'+groups.slice(0,2).map(g=>'<span class="shop-group-badge">'+esc(g)+'</span>').join("")+(groups.length>2?'<span class="shop-group-badge">+'+(groups.length-2)+'</span>':'')+'</span>':'<span class="shop-group-tags"></span>';
      return '<label class="shop-chip shop-select-row'+(disabled?' shop-chip-unmapped':'')+(pinned?' is-pinned':'')+'"><input type="checkbox" name="shop" value="'+esc(shop.id)+'"'+(selectedShopIds.has(String(shop.id))&&!disabled?' checked':'')+(disabled?' disabled':'')+'><span class="shop-select-main"><span class="shop-select-name">'+esc(shop.name)+'</span></span>'+groupHtml+'<span class="shop-select-site">'+esc(shop.site||"菲律宾")+'</span><span class="shop-select-state">'+esc(stateText)+'</span><button type="button" class="shop-pin-btn'+(pinned?' is-pinned':'')+'" data-pin-shop="'+esc(shop.id)+'" title="'+(pinned?'取消置顶':'置顶该店铺')+'" aria-label="'+(pinned?'取消置顶':'置顶该店铺')+'">'+(pinned?'★':'☆')+'</button></label>';
    }).join("");
    updateShopSelectAllState();renderShopConfig();
  }
  function renderShopGroupEditor(selectedList){
    const box=$("shop-group-picker");if(!box)return;
    const chosen=new Set(normalizeShopGroups(selectedList));
    const existing=getAllShopGroupsSummary().groups.map(g=>g.name);
    const merged=Array.from(new Set([...existing,...editorDraftGroups,...chosen])).sort((a,b)=>a.localeCompare(b,"zh-CN"));
    if(!merged.length){
      box.innerHTML='<span class="shop-cat-empty">还没有常用分组，可在下方输入分组名（如 主力店、泰国组）添加。</span>';
      return;
    }
    box.innerHTML=merged.map(name=>'<label class="shop-cat-option"><input type="checkbox" name="shop-group-opt" value="'+esc(name)+'"'+(chosen.has(name)?' checked':'')+'><span>'+esc(name)+'</span></label>').join("");
  }
  async function toggleShopPin(shopId){
    const shop=shops.find(item=>String(item.id)===String(shopId));
    if(!shop)return;
    const prev=Boolean(shop.is_pinned);
    const next=!prev;
    shop.is_pinned=next;
    lastShopConfigHtml="";
    renderShops();
    try{
      const res=await request("/v1/shops/"+encodeURIComponent(shop.id)+"/organization",{method:"POST",body:JSON.stringify({is_pinned:next})});
      if(res&&res.shop){Object.assign(shop,res.shop)}
      lastShopConfigHtml="";
      renderShops();
      showToast(next?"已置顶店铺「"+shop.name+"」":"已取消置顶「"+shop.name+"」");
    }catch(error){
      shop.is_pinned=prev;
      lastShopConfigHtml="";
      renderShops();
      showToast(error.message);
    }
  }
  function updateShopConfigBatchBar(){
    const bar=$("shop-batch-bar"),cnt=$("shop-batch-count");if(!bar||!cnt)return;
    const validIds=new Set(shops.map(s=>String(s.id)));
    for(const id of Array.from(configCheckedShopIds)){if(!validIds.has(id))configCheckedShopIds.delete(id)}
    const n=configCheckedShopIds.size;
    bar.hidden=n===0;
    cnt.textContent="已勾选 "+n+" 家店铺";
  }
  async function runBatchGroupAction(action){
    const ids=Array.from(configCheckedShopIds);
    const input=$("shop-batch-group-input");
    const groupName=String(input?.value||"").trim().slice(0,30);
    if(!ids.length)return showToast("请先勾选要分组的店铺");
    if(!groupName)return showToast("请输入或选择常用分组名称");
    const addBtn=$("shop-batch-group-add"),remBtn=$("shop-batch-group-remove");
    if(addBtn)addBtn.disabled=true;
    if(remBtn)remBtn.disabled=true;
    try{
      const res=await request("/v1/shops/batch-groups",{method:"POST",body:JSON.stringify({shop_ids:ids,group_name:groupName,action})});
      configCheckedShopIds.clear();
      if(input)input.value="";
      lastShopConfigHtml="";
      await refresh();
      showToast(action==="remove"?"已将 "+(res.affected||ids.length)+" 家店铺移出分组「"+groupName+"」":"已将 "+(res.affected||ids.length)+" 家店铺加入分组「"+groupName+"」");
    }catch(error){
      showToast(error.message);
    }finally{
      if(addBtn)addBtn.disabled=false;
      if(remBtn)remBtn.disabled=false;
      updateShopConfigBatchBar();
    }
  }
  let manageGroupMode={type:"",group:""};
  let manageGroupBusy=false;
  function renderShopGroupManageList(){
    const box=$("shop-group-manage-list"),fb=$("shop-group-manage-feedback");
    if(!box)return;
    const summary=getAllShopGroupsSummary();
    if(fb&&!manageGroupBusy)fb.textContent="";
    if(!summary.groups.length){
      manageGroupMode={type:"",group:""};
      box.innerHTML='<div class="shop-group-manage-empty">暂无常用分组。在店铺列表勾选店铺后可批量加入分组，或在编辑店铺时添加。</div>';
      return;
    }
    box.innerHTML=summary.groups.map(item=>{
      const g=item.name,cnt=item.count;
      if(manageGroupMode.type==="rename"&&manageGroupMode.group===g){
        return '<div class="shop-group-manage-row"><form class="shop-group-rename-form" data-rename-group-form="'+esc(g)+'"><input type="text" class="shop-group-rename-input" maxlength="30" value="'+esc(g)+'" placeholder="输入新分组名" aria-label="新分组名"><div class="shop-group-manage-actions"><button type="submit" class="small-primary"'+(manageGroupBusy?' disabled':'')+'>保存</button><button type="button" class="small-plain" data-group-cancel="1"'+(manageGroupBusy?' disabled':'')+'>取消</button></div></form></div>';
      }
      if(manageGroupMode.type==="delete"&&manageGroupMode.group===g){
        return '<div class="shop-group-manage-row is-confirm-delete"><span class="shop-group-delete-warn">仅删除分组「'+esc(g)+'」，保留组内 '+cnt+' 家店铺？</span><div class="shop-group-manage-actions"><button type="button" class="danger-button" data-group-delete-confirm="'+esc(g)+'"'+(manageGroupBusy?' disabled':'')+'>确认删除</button><button type="button" class="small-plain" data-group-cancel="1"'+(manageGroupBusy?' disabled':'')+'>取消</button></div></div>';
      }
      return '<div class="shop-group-manage-row"><div class="shop-group-manage-info"><span class="shop-group-badge">'+esc(g)+'</span><span class="shop-group-manage-count">'+cnt+' 家店铺</span></div><div class="shop-group-manage-actions"><button type="button" class="small-plain" data-group-rename-start="'+esc(g)+'"'+(manageGroupBusy?' disabled':'')+'>改名</button><button type="button" class="danger-button" data-group-delete-start="'+esc(g)+'"'+(manageGroupBusy?' disabled':'')+'>删除分组</button></div></div>';
    }).join("");
    if(manageGroupMode.type==="rename"){
      const inp=box.querySelector(".shop-group-rename-input");
      if(inp){inp.focus();inp.select()}
    }
  }
  function openShopGroupManageDialog(){
    const dialog=$("shop-group-manage-dialog");if(!dialog)return;
    manageGroupMode={type:"",group:""};
    manageGroupBusy=false;
    renderShopGroupManageList();
    if(!dialog.open)dialog.showModal();
  }
  async function renameShopGroup(oldName,newNameRaw){
    const oldG=String(oldName||"").trim(),newG=String(newNameRaw||"").trim().slice(0,30);
    const fb=$("shop-group-manage-feedback");
    if(!newG){if(fb)fb.textContent="新分组名不能为空";return}
    if(newG===oldG){manageGroupMode={type:"",group:""};renderShopGroupManageList();return}
    const memberIds=shops.filter(s=>normalizeShopGroups(s.shop_groups).includes(oldG)).map(s=>String(s.id));
    if(!memberIds.length){manageGroupMode={type:"",group:""};renderShopGroupManageList();return}
    const mergedIntoExisting=getAllShopGroupsSummary().groups.some(x=>x.name===newG);
    manageGroupBusy=true;
    if(fb)fb.textContent="正在更新分组名…";
    renderShopGroupManageList();
    try{
      for(let i=0;i<memberIds.length;i+=200){
        const chunk=memberIds.slice(i,i+200);
        await request("/v1/shops/batch-groups",{method:"POST",body:JSON.stringify({shop_ids:chunk,group_name:newG,action:"add"})});
      }
      await request("/v1/shops/batch-groups",{method:"POST",body:JSON.stringify({shop_ids:[],group_name:oldG,action:"delete_group"})});
      if(dispatchShopGroupFilter===oldG)dispatchShopGroupFilter=newG;
      if(configShopGroupFilter===oldG)configShopGroupFilter=newG;
      manageGroupMode={type:"",group:""};
      lastShopConfigHtml="";
      await refresh();
      if(fb)fb.textContent="";
      showToast(mergedIntoExisting?"已将分组「"+oldG+"」合并到「"+newG+"」（"+memberIds.length+" 家店铺）":"已将分组「"+oldG+"」改名为「"+newG+"」（"+memberIds.length+" 家店铺）");
    }catch(error){
      if(fb)fb.textContent=error.message||"修改分组名失败";
      showToast(error.message||"修改分组名失败");
    }finally{
      manageGroupBusy=false;
      renderShopGroupManageList();
    }
  }
  async function deleteShopGroupKeepShops(groupName){
    const target=String(groupName||"").trim();
    const fb=$("shop-group-manage-feedback");
    if(!target)return;
    manageGroupBusy=true;
    if(fb)fb.textContent="正在删除分组标签…";
    renderShopGroupManageList();
    try{
      const res=await request("/v1/shops/batch-groups",{method:"POST",body:JSON.stringify({shop_ids:[],group_name:target,action:"delete_group"})});
      if(dispatchShopGroupFilter===target)dispatchShopGroupFilter="__all__";
      if(configShopGroupFilter===target)configShopGroupFilter="__all__";
      manageGroupMode={type:"",group:""};
      lastShopConfigHtml="";
      await refresh();
      if(fb)fb.textContent="";
      showToast("已删除分组「"+target+"」，组内 "+(res.affected||0)+" 家店铺已全部保留");
    }catch(error){
      if(fb)fb.textContent=error.message||"删除分组失败";
      showToast(error.message||"删除分组失败");
    }finally{
      manageGroupBusy=false;
      renderShopGroupManageList();
    }
  }
  function renderShopCategoryPicker(selectedList){
    const box=$("shop-cat-picker");if(!box)return;
    const chosen=new Set((selectedList||[]).map(x=>String(x||"").trim()).filter(Boolean));
    if(!productCategories.length){box.innerHTML='<span class="shop-cat-empty">暂无产品类，请联系管理员在账号管理面板维护。</span>';return}
    box.innerHTML=productCategories.map(cat=>'<label class="shop-cat-option"><input type="checkbox" name="shop-cat" value="'+esc(cat.name)+'"'+(chosen.has(cat.name)?' checked':'')+'><span>'+esc(cat.name)+'</span><code>'+esc(cat.sku_prefix)+'</code></label>').join("");
  }
  async function ensureProductCategoriesLoaded(selectedList){
    if(productCategories.length||!loggedIn)return;
    try{
      const data=await request("/v1/product-categories");
      if(Array.isArray(data.product_categories)&&data.product_categories.length){
        productCategories=data.product_categories;
        const row=$("add-shop-row");
        if(row&&!row.hidden){
          const curChecked=Array.from(document.querySelectorAll('#shop-cat-picker input[name="shop-cat"]:checked')).map(n=>n.value);
          renderShopCategoryPicker(curChecked.length?curChecked:(selectedList||[]));
        }
      }
    }catch{}
  }
  let lastShopConfigHtml="";
  function renderShopConfig(){
    const box=$("shop-config-list");if(!box)return;
    const row=$("add-shop-row");
    if(row&&!row.hidden&&productCategories.length&&!document.querySelector('#shop-cat-picker input[name="shop-cat"]')){renderShopCategoryPicker([])}
    configShopGroupFilter=renderGroupPills("shop-config-group-pills",configShopGroupFilter,"data-config-group");
    const visibleShops=filterShopsByGroupAndQuery(configShopGroupFilter,configShopSearchQuery);
    const allChecked=visibleShops.length>0&&visibleShops.every(s=>configCheckedShopIds.has(String(s.id)));
    const nextHtml=!shops.length
      ?'<div class="shop-empty">还没有店铺配置。</div>'
      :!visibleShops.length
        ?'<div class="shop-empty">当前筛选条件下没有匹配店铺。</div>'
        :'<div class="shop-config-table"><div class="shop-config-row shop-config-header"><span><input type="checkbox" class="shop-config-check" id="shop-config-check-all" aria-label="全选当前列表"'+(allChecked?' checked':'')+'></span><span>置顶</span><span>店铺名称</span><span>站点</span><span>SKU 前缀</span><span>战斧店铺名</span><span>ERP 店铺名</span><span>产品类</span><span>常用分组</span><span>操作</span></div>'+visibleShops.map(shop=>{
          const cats=Array.isArray(shop.product_categories)?shop.product_categories.filter(Boolean):[];
          const catHtml=cats.length?cats.map(c=>'<span class="shop-cat-badge">'+esc(c)+'</span>').join(""):'<span style="color:#8b9bb0">未配置</span>';
          const groups=normalizeShopGroups(shop.shop_groups);
          const groupHtml=groups.length?groups.map(g=>'<span class="shop-group-badge">'+esc(g)+'</span>').join(""):'<span style="color:#8b9bb0">未分组</span>';
          const pinned=Boolean(shop.is_pinned);
          const checked=configCheckedShopIds.has(String(shop.id));
          return '<div class="shop-config-row'+(pinned?' is-pinned':'')+'"><span><input type="checkbox" class="shop-config-check" data-config-shop-check="'+esc(shop.id)+'"'+(checked?' checked':'')+'></span><span><button type="button" class="shop-pin-btn'+(pinned?' is-pinned':'')+'" data-pin-shop="'+esc(shop.id)+'" title="'+(pinned?'取消置顶':'置顶该店铺')+'" aria-label="'+(pinned?'取消置顶':'置顶该店铺')+'">'+(pinned?'★':'☆')+'</button></span><strong>'+esc(shop.name)+'</strong><span>'+esc(shop.site||"菲律宾")+'</span><span>'+esc(shop.sku_prefix||"未配置")+'</span><span>'+esc(shop.zhanfu_name||"未配置")+'</span><span>'+esc(shop.erp_name||"—")+'</span><span class="shop-cat-cell">'+catHtml+'</span><span class="shop-cat-cell">'+groupHtml+'</span><span class="shop-config-actions"><button type="button" data-edit-shop="'+esc(shop.id)+'">编辑</button><button type="button" class="danger-button" data-delete-shop="'+esc(shop.id)+'">删除</button></span></div>';
        }).join("")+'</div>';
    if(nextHtml!==lastShopConfigHtml){box.innerHTML=nextHtml;lastShopConfigHtml=nextHtml}
    updateShopConfigBatchBar();
  }
  function openShopEditor(shop){editingShopId=shop?String(shop.id):null;editorDraftGroups=[];$("shop-name").value=shop?.name||"";$("shop-zhanfu-name").value=shop?.zhanfu_name||"";$("shop-site").value=shop?.site||"菲律宾";$("shop-sku-prefix").value=shop?.sku_prefix||"";$("shop-erp-name").value=shop?.erp_name||"";if($("shop-is-pinned"))$("shop-is-pinned").checked=Boolean(shop?.is_pinned);if($("shop-group-new-input"))$("shop-group-new-input").value="";renderShopCategoryPicker(shop?.product_categories||[]);renderShopGroupEditor(shop?.shop_groups||[]);let title=$("shop-editor-title");if(!title){title=document.createElement("div");title.id="shop-editor-title";title.style.cssText="grid-column:1/-1;color:#385274;font-size:14px;font-weight:700";$("add-shop-row").prepend(title)}title.textContent=editingShopId?"修改店铺配置":"添加店铺配置";$("shop-save").textContent=editingShopId?"保存修改":"保存";$("add-shop-row").hidden=false;$("shop-name").focus();if(!productCategories.length)ensureProductCategoriesLoaded(shop?.product_categories||[])}
  function closeShopEditor(){$("add-shop-row").hidden=true;$("shop-name").value="";$("shop-zhanfu-name").value="";$("shop-site").value="菲律宾";$("shop-sku-prefix").value="";$("shop-erp-name").value="";if($("shop-is-pinned"))$("shop-is-pinned").checked=false;if($("shop-group-new-input"))$("shop-group-new-input").value="";editorDraftGroups=[];renderShopCategoryPicker([]);renderShopGroupEditor([]);editingShopId=null;$("shop-save").textContent="保存"}
  function openShopDeleteDialog(shop){deletingShop=shop;$("delete-shop-dialog").dataset.shopId=String(shop.id);$("delete-shop-name").textContent=shop.name;$("delete-shop-error").textContent="";$("delete-shop-confirm").disabled=false;$("delete-shop-confirm").textContent="删除店铺";$("delete-shop-dialog").showModal();$("delete-shop-cancel").focus()}
  const RECENT_RECORD_DAYS=3;
  function isWithinRecentDays(value, days=RECENT_RECORD_DAYS, now=new Date()){
    const date=new Date(value);
    if(Number.isNaN(date.getTime()))return false;
    const start=new Date(now.getFullYear(),now.getMonth(),now.getDate()-(days-1));
    return date>=start;
  }
  function recentBatches(){return batches.filter(batch=>!batch.is_complete||isWithinRecentDays(batch.created_at))}
  function parseTaskResult(task){
    const type=String((task&&task.task_type)||""), msg=String((task&&task.message)||"").trim(), status=String((task&&task.status)||"");
    const out={pills:[],kpis:[],callout:null,table:null,checklist:[],structured:false};
    if(!msg)return out;
    if(type==="shopee_bid_adjustment"){
      const bidOk=msg.match(/竞价提名结果[：:]\s*成功\s*(\d+)\s*个[，,]?\s*失败\s*(\d+)\s*个/);
      const cand=msg.match(/竞价候选文件\s*(\d+)\s*个[；;]?\s*退出候选\s*(\d+)\s*个/);
      const lock24=msg.match(/暂不可退出[^：:\n]*[：:]\s*(\d+)\s*个/);
      const items=[];
      const itemRe=/(\d{6,})(?:\s*\[([^\]\n]+)\])?\s*[：:]\s*([^；;\n]+)/g;
      let m;
      while((m=itemRe.exec(msg))!==null){
        const id=m[1], sku=String(m[2]||"").trim(), raw=m[3].trim();
        let badge="已处理", tone="info", detail=raw;
        const paren=raw.match(/^([^（(]+)[（(]([^）)]+)[）)]$/);
        if(/^失败/.test(raw)){badge="失败";tone="err";detail=raw.replace(/^失败[：:]?\s*/,"")}
        else if(/暂不可退出|24\s*小时/.test(raw)){badge="暂不可退出";tone="warn";detail=paren?paren[2]:raw}
        else if(/^已退出|已按.*退出/.test(raw)){badge="已退出";tone="ok";detail=paren?paren[2]:raw}
        else if(/未低于|销售额|跳过/.test(raw)){badge="已跳过";tone="muted";detail=raw}
        else if(paren){badge=paren[1].trim();detail=paren[2].trim()}
        items.push({id,sku,badge,tone,detail});
      }
      if(bidOk||cand||items.length){
        out.structured=true;
        const okN=bidOk?Number(bidOk[1]):0, failN=bidOk?Number(bidOk[2]):0;
        const exitedN=items.filter(x=>x.tone==="ok").length;
        const errN=items.filter(x=>x.tone==="err").length;
        const warnN=items.filter(x=>x.tone==="warn").length+(lock24&&!items.some(x=>x.tone==="warn")?Number(lock24[1]):0);
        if(bidOk)out.kpis.push({label:"竞价提名成功",value:okN,tone:okN>0?"ok":""},{label:"提名失败",value:failN,tone:failN>0?"err":""});
        else if(cand)out.kpis.push({label:"竞价候选文件",value:cand[1]+" 个",tone:Number(cand[1])>0?"info":""});
        out.kpis.push({label:"已退出低利润",value:exitedN,tone:exitedN>0?"info":""});
        if(errN>0||warnN>0)out.kpis.push({label:errN>0?"退出失败":"暂不可退出",value:errN>0?errN:warnN,tone:errN>0?"err":"warn"});
        else out.kpis.push({label:"退出异常",value:0,tone:"ok"});
        if(bidOk)out.pills.push({text:"提名成功 "+okN,tone:okN>0?"ok":""});
        if(failN>0)out.pills.push({text:"提名失败 "+failN,tone:"err"});
        if(exitedN>0)out.pills.push({text:"已退出 "+exitedN,tone:"info"});
        if(warnN>0)out.pills.push({text:"暂不可退 "+warnN,tone:"warn"});
        if(errN>0)out.pills.push({text:"异常 "+errN,tone:"err"});
        if(!out.pills.length&&cand)out.pills.push({text:"候选文件 "+cand[1]+" 个",tone:"info"});
        if(items.length){
          const hasSku=items.some(x=>x.sku);
          const allSkus=Array.from(new Set(items.map(x=>x.sku).filter(Boolean)));
          out.table={
            title:"低利润规格退出明细（共 "+items.length+" 条）",
            filterPlaceholder:hasSku?"筛选规格 ID / SKU…":"筛选规格 ID…",
            copyLabel:"复制全部规格 ID",
            copyText:items.map(x=>x.id).join("\n"),
            extraCopyLabel:allSkus.length?"复制全部 SKU":"",
            extraCopyText:allSkus.join("\n"),
            headers:hasSku?["#","规格 ID（点按复制）","SKU（点按复制）","结果","说明"]:["#","规格 ID（点按复制）","结果","说明"],
            rows:items.map((x,i)=>hasSku
              ?[String(i+1),{code:x.id},x.sku?{code:x.sku}:"—",{pill:x.badge,tone:x.tone},x.detail]
              :[String(i+1),{code:x.id},{pill:x.badge,tone:x.tone},x.detail]
            ),
          };
        }else if(warnN>0){
          out.callout={tone:"warn",text:"本轮有 "+warnN+" 个低利润候选规格受 Shopee 24 小时限制暂不可退出，实际退出 0 个（新版执行端将同步列出暂不可退出规格的 Variation ID 与 SKU）。"};
        }
        return out;
      }
    }
    if(type==="shopee_ads_audit"){
      const periodM=msg.match(/周期：([^；;\n]+)/);
      const rateM=msg.match(/汇率：([^；;\n]+)/);
      const filterM=msg.match(/筛选条件：([^；;\n]+)/);
      const scannedM=msg.match(/共排查\s*(\d+)\s*条在线广告链接/);
      const matchedM=msg.match(/命中符合条件\s*(\d+)\s*条/);
      const rows=[];
      const rowRe=/商品ID:\s*([^\s|]+)\s*\|\s*来源:\s*([^|\n]+?)\s*\|\s*点击:\s*([^|\n]+?)\s*\|\s*点击率:\s*([^|\n]+?)\s*\|\s*转化率:\s*([^|\n]+?)\s*\|\s*花费:\s*([^|\n]+?)\s*\|\s*订单:\s*([^|\n]+?)\s*\|\s*投产:\s*([^\n]+)/g;
      let rm;
      while((rm=rowRe.exec(msg))!==null){
        const src=rm[2].trim();
        const srcType=src.startsWith("广告组")?"ad_group":(src==="单品广告"?"individual":"shop_gmv_max");
        rows.push({
          id:rm[1].trim(),
          source:src,
          sourceType:srcType,
          clicks:rm[3].trim(),
          ctr:rm[4].trim(),
          cr:rm[5].trim(),
          expense:rm[6].trim(),
          orders:rm[7].trim(),
          roas:rm[8].trim(),
        });
      }
      if(scannedM||matchedM||rows.length){
        out.structured=true;
        const scannedN=Number(scannedM?scannedM[1]:0);
        const matchedN=Number(matchedM?matchedM[1]:rows.length);
        const groupRows=rows.filter(r=>r.sourceType==="ad_group");
        const indRows=rows.filter(r=>r.sourceType==="individual");
        const gmvRows=rows.filter(r=>r.sourceType==="shop_gmv_max");

        out.kpis.push({label:"命中总数",value:matchedN,tone:matchedN>0?"info":"ok",tabKey:"all"});
        out.kpis.push({label:"广告组命中",value:groupRows.length,tone:"info",tabKey:"ad_group"});
        out.kpis.push({label:"单品广告命中",value:indRows.length,tone:"",tabKey:"individual"});
        out.kpis.push({label:"全店推命中",value:gmvRows.length,tone:"ok",tabKey:"shop_gmv_max"});

        const metaParts=[];
        if(periodM)metaParts.push("周期："+periodM[1].trim());
        if(rateM)metaParts.push("汇率："+rateM[1].trim());
        if(filterM)metaParts.push("条件："+filterM[1].trim());
        if(scannedM)metaParts.push("共排查 "+scannedN+" 条在线广告");
        if(metaParts.length)out.callout={tone:"info",text:metaParts.join(" · ")};

        const toTableRows=list=>list.map((r,i)=>[
          String(i+1),
          {code:r.id},
          {pill:r.source,tone:r.sourceType==="shop_gmv_max"?"ok":(r.sourceType==="ad_group"?"info":"")},
          r.clicks,
          r.ctr,
          r.cr,
          r.expense,
          r.orders,
          r.roas,
        ]);
        const makeAdsTab=(key,title,list,emptyText)=>{
          if(!list.length)return {key,callout:{tone:"ok",text:emptyText}};
          return {
            key,
            table:{
              title:title+"（共 "+list.length+" 条，按美金花费降序）",
              copyLabel:"复制当前商品 ID",
              copyText:Array.from(new Set(list.map(x=>x.id))).join("\n"),
              filterPlaceholder:"筛选 ID / 来源…",
              headers:["#","商品 ID（点按复制）","广告来源","点击数","点击率","转化率","花费 (USD)","订单数","实际投产"],
              rows:toTableRows(list),
            },
          };
        };
        out.tabs={
          all:makeAdsTab("all","全部命中广告链接",rows,"当前筛选条件下暂无命中的在线广告链接。"),
          ad_group:makeAdsTab("ad_group","进行中广告组命中链接",groupRows,"进行中广告组中暂无符合筛选条件的链接。"),
          individual:makeAdsTab("individual","进行中单品广告命中链接",indRows,"进行中单品广告中暂无符合筛选条件的链接。"),
          shop_gmv_max:makeAdsTab("shop_gmv_max","全店推（Shop GMV Max）命中链接",gmvRows,"全店推中暂无符合筛选条件的链接（或该店未开启全店推）。"),
        };
        out.defaultTab="all";

        if(periodM)out.pills.push({text:periodM[1].trim(),tone:""});
        if(scannedM)out.pills.push({text:"排查 "+scannedN+" 条",tone:"info"});
        out.pills.push(matchedN>0?{text:"命中 "+matchedN+" 条",tone:"ok"}:{text:"无命中",tone:""});
        return out;
      }
    }
    if(type==="unlisted_product_assignment"){
      const eligible=msg.match(/非侵权达标\s*(\d+)\s*个/);
      const exOnline=msg.match(/排除在线已有\s*(\d+)\s*个/);
      const exDraft=msg.match(/采集箱已有\s*(\d+)\s*个/);
      const toAssign=msg.match(/待分配\s*(\d+)\s*个/);
      const okAssign=msg.match(/成功分配\s*(\d+)\s*个/);
      const failAssign=msg.match(/未分配\/无链接\s*(\d+)\s*个/);
      const failedRows=[];
      const failRe=/SKU:\s*([^\s|]+)\s*\|\s*库存:\s*([^|\n]+?)\s*\|\s*原因:\s*([^\n]+)/g;
      let m;
      while((m=failRe.exec(msg))!==null)failedRows.push({sku:m[1].trim(),stock:m[2].trim(),reason:m[3].trim()});
      const parseBucket=label=>{
        const re=new RegExp("\\["+label+"\\]\\s*([^\\n]+)");
        const bm=msg.match(re);
        if(!bm)return {items:[],truncated:0};
        let raw=bm[1].trim(), truncated=0;
        const tm=raw.match(/\s*\.\.\.\+(\d+)\s*$/);
        if(tm){truncated=Number(tm[1])||0;raw=raw.slice(0,tm.index).trim()}
        const items=[];
        raw.split(",").forEach(part=>{
          const seg=part.trim();if(!seg)return;
          const idx=seg.lastIndexOf(":");
          if(idx>0)items.push({sku:seg.slice(0,idx).trim(),stock:seg.slice(idx+1).trim()});
          else items.push({sku:seg,stock:"—"});
        });
        return {items,truncated};
      };
      const assignedB=parseBucket("分配成功"), draftB=parseBucket("采集箱已有"), onlineB=parseBucket("在线已有");
      const hasDetailIndex=/\[分类明细\]/.test(msg);
      const sortByStock=(a,b)=>(Number(b.stock)||0)-(Number(a.stock)||0)||String(a.sku).localeCompare(String(b.sku));
      if(eligible||toAssign){
        out.structured=true;
        const onlineCount=Number(exOnline?exOnline[1]:0), draftCount=Number(exDraft?exDraft[1]:0), skippedTotal=onlineCount+draftCount;
        const toAssignCount=Number(toAssign?toAssign[1]:0), okCount=Number(okAssign?okAssign[1]:0), failCount=Number(failAssign?failAssign[1]:failedRows.length);
        const eligibleCount=Number(eligible?eligible[1]:(skippedTotal+toAssignCount));

        const assignedList=assignedB.items.map(x=>({sku:x.sku,stock:x.stock,label:"已分配到采集箱",tone:"ok"}));
        const failedList=failedRows.map(x=>({sku:x.sku,stock:x.stock,label:x.reason||"SKU没有在线链接",tone:"err"}));
        const draftList=draftB.items.map(x=>({sku:x.sku,stock:x.stock,label:"采集箱已有",tone:"info"}));
        const onlineList=onlineB.items.map(x=>({sku:x.sku,stock:x.stock,label:"在线已有",tone:""}));
        const unlistedList=[...assignedList,...failedList].sort(sortByStock);
        const skippedList=[...draftList,...onlineList].sort(sortByStock);
        const eligibleList=[...assignedList,...failedList,...draftList,...onlineList].sort(sortByStock);
        const legacyHint="该条历史记录由旧版执行端生成，未保存该分类明细；新执行的任务可点击任意卡片切换查看全部 5 类清单。";

        const makeTab=(key,title,list,expectedCount,emptyOkText,truncCount)=>{
          const note=truncCount>0?("（已展示库存最高的 "+list.length+" 条，另有 "+truncCount+" 条因单条上限省略）"):"";
          if(!list.length){
            return {
              key,
              callout:expectedCount>0&&!hasDetailIndex?{tone:"warn",text:legacyHint}:{tone:"ok",text:emptyOkText},
            };
          }
          return {
            key,
            table:{
              title:title+"（共 "+expectedCount+" 个"+(list.length<expectedCount?"，当前显示 "+list.length+" 个":"")+"）"+note,
              copyLabel:"一键复制当前列表 SKU",
              copyText:list.map(x=>x.sku).join("\n"),
              headers:["#","SKU（点按复制）","可用库存","状态 / 原因"],
              rows:list.map((x,i)=>[String(i+1),{code:x.sku},x.stock,{pill:x.label,tone:x.tone}]),
            },
          };
        };

        out.kpis.push({label:"达标非侵权",value:eligibleCount,tone:"info",tabKey:"eligible"});
        out.kpis.push({label:"已有跳过(在线+采集箱)",value:skippedTotal,tone:"",tabKey:"skipped"});
        out.kpis.push({label:"待分配未上架",value:toAssignCount,tone:"info",tabKey:"unlisted"});
        out.kpis.push({label:"分配成功",value:okCount,tone:"ok",tabKey:"assigned"});
        out.kpis.push({label:"无链接/未分配",value:failCount,tone:failCount>0?"err":"",tabKey:"failed"});

        out.tabs={
          eligible:makeTab("eligible","达标非侵权 SKU 明细",eligibleList,eligibleCount,"没有符合产品类与库存条件的非侵权 SKU。",assignedB.truncated+draftB.truncated+onlineB.truncated),
          skipped:makeTab("skipped","已有跳过 SKU 明细（在线 "+onlineCount+" + 采集箱 "+draftCount+"）",skippedList,skippedTotal,"该店铺在线与采集箱中均无匹配的达标 SKU。",draftB.truncated+onlineB.truncated),
          unlisted:makeTab("unlisted","待分配未上架 SKU 明细",unlistedList,toAssignCount,"该店铺对应产品类的达标非侵权 SKU 已全部覆盖，无需补全分配。",assignedB.truncated),
          assigned:makeTab("assigned","成功分配到采集箱的 SKU 明细",assignedList,okCount,toAssignCount===0?"无需补全分配，本次未分配新 SKU。":"本次暂无成功分配的 SKU。",assignedB.truncated),
          failed:makeTab("failed","未能分配链接的 SKU 明细",failedList,failCount,"本次待分配的未上架 SKU 均已成功分配，无失败项。",0),
        };
        out.defaultTab=failCount>0?"failed":(okCount>0?"assigned":"eligible");

        if(toAssign)out.pills.push({text:"待分配 "+toAssign[1],tone:"info"});
        if(okAssign)out.pills.push({text:"成功 "+okAssign[1],tone:"ok"});
        if(failCount>0)out.pills.push({text:"无链接 "+failCount,tone:"err"});
        else if(toAssign&&toAssignCount===0)out.pills.push({text:"全部已覆盖",tone:"ok"});
        return out;
      }
    }
    if(type==="infringement_check"){
      const scan=msg.match(/共排查\s*(\d+)\s*个在线商品（(\d+)\s*条规格/);
      const hits=[];
      const hitRe=/商品ID:\s*([^\s|]+)\s*\|\s*商品货号:\s*([^|\n]+?)\s*\|\s*命中侵权SKU:\s*([^\n]+)/g;
      let m;
      while((m=hitRe.exec(msg))!==null)hits.push({pid:m[1].trim(),sku:m[2].trim(),matched:m[3].trim()});
      if(scan||hits.length||/未发现侵权商品/.test(msg)){
        out.structured=true;
        if(scan)out.kpis.push({label:"排查在线商品",value:scan[1],tone:"info"},{label:"扫描规格数",value:scan[2],tone:""});
        out.kpis.push({label:"命中疑似侵权",value:hits.length,tone:hits.length>0?"err":"ok"});
        if(scan)out.pills.push({text:"排查 "+scan[1]+" 商品",tone:"info"});
        out.pills.push(hits.length>0?{text:"命中侵权 "+hits.length+" 个",tone:"err"}:{text:"未发现侵权",tone:"ok"});
        if(hits.length){
          out.table={
            title:"疑似侵权商品清单（共 "+hits.length+" 个，同商品 ID 已去重）",
            copyLabel:"一键复制全部商品 ID",
            copyText:hits.map(x=>x.pid).join("\n"),
            headers:["#","商品 ID（点按复制）","商品货号","命中侵权 SKU"],
            rows:hits.map((x,i)=>[String(i+1),{code:x.pid},x.sku,{pill:x.matched,tone:"err"}]),
          };
        }else{
          out.callout={tone:"ok",text:"本次排查的在线商品均未命中侵权库 SKU，可放心继续售卖。"};
        }
        return out;
      }
    }
    if(type==="erp_loss_order"){
      const pg=msg.match(/共扫描\s*(\d+)\s*页/), cf=msg.match(/本次确认亏损单\s*(\d+)\s*单/), sk=msg.match(/跳过非亏本异常单\s*(\d+)\s*单/), td=msg.match(/今日累计亏损单\s*(\d+)\s*单/);
      const thrM=msg.match(/今日累计\s*≥\s*(\d+)\s*单亏损/);
      const thresholdTxt=thrM?thrM[1]:"5";
      const excItems=[];
      const excLineRe=/超标亏损\s*\|\s*ItemID:\s*([^|\n]+?)\s*\|\s*SKU:\s*([^|\n]+?)\s*\|\s*状态:\s*([^|\n]+?)\s*\|\s*累计\s*(\d+)\s*单\s*\|\s*订单号:\s*([^\n]+)/g;
      let em;
      while((em=excLineRe.exec(msg))!==null){
        excItems.push({
          id:em[1].trim(),
          sku:em[2].trim(),
          state:em[3].trim()||"未知",
          count:em[4].trim(),
          orders:em[5].trim(),
        });
      }
      // Backwards-compatible parser for historical single-line exceeded items
      if(!excItems.length){
        const excSec=msg.match(/今日累计\s*≥\s*(\d+)\s*单亏损的\s*Item ID[^：:\n]*[：:]([^\n]+)/);
        if(excSec){
          excSec[2].split(/[；;]/).forEach(seg=>{
            const s=seg.trim();
            const r1=s.match(/^(\d{5,})[（(]\s*(?:状态[：:]?\s*)?([^，,）)]+)[，,]\s*累计\s*(\d+)\s*单[）)]/);
            const r2=s.match(/^(\d{5,})[（(]\s*(\d+)\s*单[，,]?\s*(?:状态[：:]?\s*)?([^）)]*)[）)]/);
            if(r1)excItems.push({id:r1[1],sku:"—",state:(r1[2]||"—").trim(),count:r1[3],orders:"—"});
            else if(r2)excItems.push({id:r2[1],sku:"—",state:(r2[3]||"—").trim(),count:r2[2],orders:"—"});
          });
        }
      }
      const processedItems=[];
      const procLineRe=/已处理亏损\s*\|\s*订单号:\s*([^|\n]+?)\s*\|\s*ItemID:\s*([^|\n]+?)\s*\|\s*SKU:\s*([^|\n]+?)\s*\|\s*状态:\s*([^\n]+)/g;
      let pm;
      while((pm=procLineRe.exec(msg))!==null){
        processedItems.push({
          orderId:pm[1].trim(),
          itemId:pm[2].trim(),
          sku:pm[3].trim(),
          state:pm[4].trim()||"未知",
        });
      }
      if(pg||cf||td||excItems.length||processedItems.length){
        out.structured=true;
        const hasTabs=excItems.length>0||processedItems.length>0;
        if(pg)out.kpis.push({label:"扫描页数",value:pg[1]+" 页",tone:""});
        if(cf)out.kpis.push({label:"本次确认亏本",value:cf[1]+" 单",tone:Number(cf[1])>0?"info":"",tabKey:hasTabs?"processed":""});
        if(sk)out.kpis.push({label:"跳过非亏本异常",value:sk[1]+" 单",tone:"warn"});
        if(td)out.kpis.push({label:"今日累计亏损",value:td[1]+" 单",tone:excItems.length?"warn":"ok"});
        out.kpis.push({label:"今日 ≥ "+thresholdTxt+" 单超标",value:excItems.length+" 个",tone:excItems.length?"err":"ok",tabKey:hasTabs?"exceeded":""});
        if(cf)out.pills.push({text:"确认亏本 "+cf[1]+" 单",tone:"info"});
        if(td)out.pills.push({text:"今日累计 "+td[1]+" 单",tone:""});
        out.pills.push(excItems.length?{text:"超 "+thresholdTxt+" 单商品 "+excItems.length+" 个",tone:"err"}:{text:"无超标商品",tone:"ok"});
        if(hasTabs){
          const excSkus=Array.from(new Set(excItems.flatMap(x=>String(x.sku||"").split(/[、,，\s]+/)).filter(s=>s&&s!=="—")));
          const procSkus=Array.from(new Set(processedItems.flatMap(x=>String(x.sku||"").split(/[、,，\s]+/)).filter(s=>s&&s!=="—")));
          out.defaultTab=excItems.length?"exceeded":"processed";
          out.tabs={
            exceeded:excItems.length?{
              table:{
                title:"今日累计 ≥ "+thresholdTxt+" 单亏损商品（共 "+excItems.length+" 个，需运营核查）",
                filterPlaceholder:"筛选 Item ID / SKU / 订单号…",
                copyLabel:"复制全部 Item ID",
                copyText:excItems.map(x=>x.id).join("\n"),
                extraCopyLabel:excSkus.length?"复制全部 SKU":"",
                extraCopyText:excSkus.join("\n"),
                headers:["#","Item ID（点按复制）","SKU（点按复制）","累计单数","商品状态","订单号（点按复制）"],
                rows:excItems.map((x,i)=>[
                  String(i+1),
                  {code:x.id},
                  x.sku&&x.sku!=="—"?{code:x.sku}:"—",
                  {pill:x.count+" 单",tone:"err"},
                  {pill:x.state||"—",tone:"warn"},
                  x.orders&&x.orders!=="—"?{code:x.orders}:"—",
                ]),
              },
            }:{
              callout:{tone:"ok",text:"今日暂无累计 ≥ "+thresholdTxt+" 单亏损的商品，无需额外清理。"},
            },
            processed:processedItems.length?{
              table:{
                title:"本次已处理亏损单明细（共 "+processedItems.length+" 条）",
                filterPlaceholder:"筛选订单号 / Item ID / SKU…",
                copyLabel:"复制全部订单号",
                copyText:Array.from(new Set(processedItems.map(x=>x.orderId).filter(s=>s&&s!=="—"))).join("\n"),
                extraCopyLabel:procSkus.length?"复制全部 SKU":"",
                extraCopyText:procSkus.join("\n"),
                headers:["#","订单号（点按复制）","Item ID（点按复制）","SKU（点按复制）","商品状态"],
                rows:processedItems.map((x,i)=>[
                  String(i+1),
                  x.orderId&&x.orderId!=="—"?{code:x.orderId}:"—",
                  x.itemId&&x.itemId!=="—"?{code:x.itemId}:"—",
                  x.sku&&x.sku!=="—"?{code:x.sku}:"—",
                  {pill:x.state||"未知",tone:"info"},
                ]),
              },
            }:{
              callout:{tone:"info",text:"本次未确认新的亏损单（或该记录为升级前的历史任务）。"},
            },
          };
        }else{
          out.callout={tone:"ok",text:"今日暂无累计 ≥ "+thresholdTxt+" 单亏损的商品，本次也未产生新的亏损单。"};
        }
        return out;
      }
    }
    if(type==="shop_discount_check"){
      const [summaryLine,...detailLines]=msg.split(/\r?\n/);
      const valid=summaryLine.match(/当前有效折扣活动(?:已达)?\s*(\d+)(?:\/(\d+))?\s*条/);
      const fixed=summaryLine.match(/(?:已)?修复自动延续\s*(\d+)\s*条/);
      const created=summaryLine.match(/新建活动\s*(\d+)\s*条/);
      const copied=summaryLine.match(/复制补齐\s*(\d+)\s*条/);
      const stillLowItems=[];
      for(const ln of detailLines){
        const m=ln.match(/^\-\s*活动=([^|]+)\|\s*商品ID=([^|]+)\|\s*SKU=([^|]+)\|\s*原价=([^|]+)\|\s*促销价=([^|]+)\|\s*毛利=(.+)$/);
        if(m){
          stillLowItems.push({
            activity_id:m[1].trim(),
            product_id:m[2].trim(),
            sku:m[3].trim(),
            orig_price:m[4].trim(),
            promo_price:m[5].trim(),
            margin:m[6].trim(),
          });
        }
      }
      const stillLowCountMatch=summaryLine.match(/另有\s*(\d+)\s*个\s*SKU\s*回填（99折兜底）后仍低于/);
      const stillLowCount=stillLowItems.length||(stillLowCountMatch?Number(stillLowCountMatch[1]):0);
      if(valid||fixed||created||copied||stillLowCount){
        out.structured=true;
        if(valid)out.kpis.push({label:"有效折扣 (<700)",value:valid[2]?valid[1]+" / "+valid[2]:valid[1]+" 条",tone:valid[2]&&Number(valid[1])<Number(valid[2])?"warn":"ok"});
        out.kpis.push({label:"修复自动延续",value:(fixed?fixed[1]:"0")+" 条",tone:fixed?"info":""});
        if(stillLowCount){
          out.kpis.push({label:"回填后仍低毛利",value:stillLowCount+" 个 SKU",tone:"warn"});
        }else{
          out.kpis.push({label:"新建活动",value:(created?created[1]:"0")+" 条",tone:created?"ok":""});
        }
        out.kpis.push({label:"复制补齐",value:(copied?copied[1]:"0")+" 条",tone:copied?"ok":""});
        if(valid)out.pills.push({text:"有效活动 "+valid[1]+" 条",tone:valid[2]&&Number(valid[1])<Number(valid[2])?"warn":"ok"});
        if(stillLowCount)out.pills.push({text:"仍低毛利 "+stillLowCount,tone:"warn"});
        if(fixed)out.pills.push({text:"修复续期 "+fixed[1],tone:"info"});
        if(created)out.pills.push({text:"新建 "+created[1],tone:"ok"});
        if(copied)out.pills.push({text:"复制 "+copied[1],tone:"ok"});
        const segs=summaryLine.split(/[；;。]+/).map(s=>s.trim()).filter(Boolean);
        out.checklist=segs.map(text=>({text,tone:/失败|异常|未找到|不足/.test(text)?"err":/跳过|提示|仍低于|未匹配|移除/.test(text)?"warn":"ok"}));
        if(stillLowItems.length){
          const uniqPids=Array.from(new Set(stillLowItems.map(x=>x.product_id).filter(v=>v&&v!=="—")));
          const uniqSkus=Array.from(new Set(stillLowItems.map(x=>x.sku).filter(v=>v&&v!=="—")));
          out.table={
            title:"回填（99折兜底）后仍低毛利明细（共 "+stillLowItems.length+" 个 SKU"+(uniqPids.length?" · 涉及 "+uniqPids.length+" 个商品":"")+" · 建议调原价或移除）",
            headers:["#","商品 ID（点按复制）","SKU（点按复制）","原价 → 促销价","当前毛利率","活动 ID（点按复制）"],
            rows:stillLowItems.map((it,idx)=>[
              String(idx+1),
              it.product_id&&it.product_id!=="—"?{code:it.product_id}:"—",
              it.sku&&it.sku!=="—"?{code:it.sku}:"—",
              (it.orig_price||"—")+" → "+(it.promo_price||"—"),
              {pill:it.margin,tone:/^-/.test(it.margin)?"err":"warn"},
              it.activity_id&&it.activity_id!=="—"?{code:it.activity_id}:"—",
            ]),
            copyText:uniqPids.join("\n"),
            copyLabel:"复制全部商品 ID",
            extraCopyText:uniqSkus.join("\n"),
            extraCopyLabel:"复制全部 SKU",
            filterPlaceholder:"筛选商品 ID / SKU / 活动 ID…",
          };
        }
        if(out.checklist.some(c=>c.tone==="err"))out.pills.push({text:"有异常项",tone:"err"});
        return out;
      }
    }
    if(type==="draft_box_publish"){
      const tgt=msg.match(/目标\s*(\d+)\s*条/), pub=msg.match(/(?:实际)?已提交发布\s*(\d+)(?:\/(\d+))?\s*条/), pfx=msg.match(/前缀\s*([^，,）)]+)/), mgn=msg.match(/利润率\s*([\d.]+%)/), skp=msg.match(/跳过\s*(\d+)\s*条/);
      if(tgt||pub){
        out.structured=true;
        const pubN=pub?Number(pub[1]):0, tgtN=tgt?Number(tgt[1]):(pub&&pub[2]?Number(pub[2]):0);
        out.kpis.push({label:"已提交发布 / 目标",value:pubN+(tgtN?" / "+tgtN:" 条"),tone:pubN>0&&(!tgtN||pubN>=tgtN)?"ok":pubN>0?"info":"err"});
        if(pfx)out.kpis.push({label:"SKU 前缀",value:pfx[1].trim(),tone:""});
        if(mgn)out.kpis.push({label:"目标利润率",value:mgn[1],tone:""});
        if(skp)out.kpis.push({label:"跳过条数",value:skp[1]+" 条",tone:"warn"});
        out.pills.push({text:"已上架 "+pubN+(tgtN?"/"+tgtN:"")+" 条",tone:pubN>0?"ok":"err"});
        if(skp)out.pills.push({text:"跳过 "+skp[1]+" 条",tone:"warn"});
        const segs=msg.split(/[；;。]+/).map(s=>s.trim()).filter(Boolean);
        out.checklist=segs.map(text=>({text,tone:/失效|未找到|未检测|上限|停止|失败|跳过/.test(text)?(status==="needs_attention"?"err":"warn"):"ok"}));
        return out;
      }
    }
    // Generic structured callout for errors / simple completions
    out.callout={tone:status==="succeeded"?"ok":status==="needs_attention"?"err":status==="cancelled"?"warn":"info",text:msg};
    return out;
  }
  function renderInlineResultCell(task){
    const msg=String(task.message||""), parsed=parseTaskResult(task);
    if(parsed.pills.length){
      const pillsHtml=parsed.pills.slice(0,4).map(p=>'<span class="result-inline-pill '+(p.tone||"")+'">'+esc(p.text)+'</span>').join("");
      return '<div class="result-inline-pills">'+pillsHtml+'</div><span class="result-more-link">查看明细 →</span>';
    }
    const summary=msg.length>72?msg.slice(0,72)+"…":msg;
    return '<div class="result-inline-text">'+esc(summary||"暂无说明")+'</div><span class="result-more-link">查看详情</span>';
  }
  function renderResultTableSection(t,filterText=""){
    const q=String(filterText||"").trim().toUpperCase();
    const cellPlain=cell=>cell&&typeof cell==="object"?String(cell.code||cell.pill||""):String(cell??"");
    const visibleRows=q?t.rows.filter(r=>r.some(cell=>cellPlain(cell).toUpperCase().includes(q))):t.rows;
    const headHtml='<tr>'+t.headers.map(h=>'<th>'+esc(h)+'</th>').join("")+'</tr>';
    const bodyHtml=visibleRows.length?visibleRows.map(r=>'<tr>'+r.map(cell=>{
      if(cell&&typeof cell==="object"&&cell.code)return '<td><button class="result-code-btn" type="button" data-copy-text="'+esc(cell.code)+'" title="点击复制">'+esc(cell.code)+'</button></td>';
      if(cell&&typeof cell==="object"&&cell.pill)return '<td><span class="result-inline-pill '+(cell.tone||"")+'">'+esc(cell.pill)+'</span></td>';
      return '<td>'+esc(String(cell??""))+'</td>';
    }).join("")+'</tr>').join(""):'<tr><td colspan="'+t.headers.length+'" class="result-empty-row">没有匹配“'+esc(filterText)+'”的记录</td></tr>';
    const copyCodes=visibleRows.map(r=>{const c=r.find(cell=>cell&&typeof cell==="object"&&cell.code);return c?c.code:""}).filter(Boolean);
    const effectiveCopy=q?Array.from(new Set(copyCodes)).join("\n"):(t.copyText||"");
    const cleanHeaders=t.headers.map(h=>String(h||"").replace(/（点按复制）/g,"").replace(/\t|\r|\n/g," ").trim());
    const tsvAll=visibleRows.length?[cleanHeaders.join("\t"),...visibleRows.map(r=>r.map(c=>cellPlain(c).replace(/\t|\r|\n/g," ").trim()).join("\t"))].join("\n"):"";
    const placeholder=t.filterPlaceholder||"筛选 SKU…";
    const searchHtml=t.rows.length>10?'<input class="result-filter-input" type="search" data-result-filter value="'+esc(filterText)+'" placeholder="'+esc(placeholder)+'">':"";
    const copyAllBtn=tsvAll?'<button class="result-mini-btn result-mini-btn-primary" type="button" data-copy-text="'+esc(tsvAll)+'" data-copy-kind="table">复制全部结果（可粘 Excel）</button>':"";
    const copyExtraBtn=(!q&&t.extraCopyLabel&&t.extraCopyText)?'<button class="result-mini-btn" type="button" data-copy-text="'+esc(t.extraCopyText)+'">'+esc(t.extraCopyLabel)+'</button>':"";
    const copyIdBtn=effectiveCopy?'<button class="result-mini-btn" type="button" data-copy-text="'+esc(effectiveCopy)+'">'+esc(q?"复制筛选结果 ID/SKU":(t.copyLabel||"一键复制"))+'</button>':"";
    return '<section class="result-section"><div class="result-section-head"><h3>'+esc(t.title)+(q?'（筛选命中 '+visibleRows.length+' 条）':'')+'</h3><div class="result-section-tools">'+searchHtml+copyAllBtn+copyExtraBtn+copyIdBtn+'</div></div><div class="result-table-wrap"><table class="result-table"><thead>'+headHtml+'</thead><tbody>'+bodyHtml+'</tbody></table></div></section>';
  }
  function renderRichResultBody(task,activeTabKey="",filterText=""){
    const parsed=parseTaskResult(task), parts=[];
    const selectedTab=parsed.tabs?(parsed.tabs[activeTabKey]?activeTabKey:(parsed.defaultTab||Object.keys(parsed.tabs)[0])):"";
    if(parsed.kpis.length){
      parts.push('<div class="result-kpi-grid">'+parsed.kpis.map(k=>{
        if(k.tabKey&&parsed.tabs){
          const active=k.tabKey===selectedTab;
          return '<button type="button" class="result-kpi-card result-kpi-tab '+(k.tone||"")+(active?" is-active":"")+'" data-result-tab="'+esc(k.tabKey)+'" aria-pressed="'+(active?"true":"false")+'"><span>'+esc(k.label)+'</span><strong>'+esc(String(k.value))+'</strong><em class="result-kpi-hint">'+(active?"当前查看":"点击查看")+'</em></button>';
        }
        return '<div class="result-kpi-card '+(k.tone||"")+'"><span>'+esc(k.label)+'</span><strong>'+esc(String(k.value))+'</strong></div>';
      }).join("")+'</div>');
    }
    if(parsed.tabs&&selectedTab&&parsed.tabs[selectedTab]){
      if(parsed.callout)parts.push('<div class="result-callout '+(parsed.callout.tone||"")+'">'+esc(parsed.callout.text)+'</div>');
      const pane=parsed.tabs[selectedTab];
      if(pane.callout)parts.push('<div class="result-callout '+(pane.callout.tone||"")+'">'+esc(pane.callout.text)+'</div>');
      if(pane.table)parts.push(renderResultTableSection(pane.table,filterText));
    }else{
      if(parsed.callout){
        parts.push('<div class="result-callout '+(parsed.callout.tone||"")+'">'+esc(parsed.callout.text)+'</div>');
      }
      if(parsed.table){
        parts.push(renderResultTableSection(parsed.table,filterText));
      }
    }
    if(parsed.checklist.length){
      parts.push('<section class="result-section"><div class="result-section-head"><h3>执行要点明细</h3></div><ul class="result-checklist">'+parsed.checklist.map(item=>'<li><span class="result-check-dot '+(item.tone||"ok")+'">'+(item.tone==="err"?"!":item.tone==="warn"?"·":"✓")+'</span><span>'+esc(item.text)+'</span></li>').join("")+'</ul></section>');
    }
    return {html:parts.join(""),structured:parsed.structured,activeTab:selectedTab};
  }
  function formatClock(value,withSec=false){
    if(!value)return "—";
    const d=new Date(value);
    if(Number.isNaN(d.getTime()))return String(value);
    const pad=n=>String(n).padStart(2,"0");
    return withSec?pad(d.getHours())+":"+pad(d.getMinutes())+":"+pad(d.getSeconds()):pad(d.getHours())+":"+pad(d.getMinutes());
  }
  function formatDurationMs(ms){
    if(!Number.isFinite(ms)||ms<0)return "";
    const sec=Math.round(ms/1000);
    if(sec<60)return sec+" 秒";
    const min=Math.floor(sec/60), remSec=sec%60;
    if(min<60)return remSec?min+" 分 "+remSec+" 秒":min+" 分钟";
    const hr=Math.floor(min/60), remMin=min%60;
    return remMin?hr+" 小时 "+remMin+" 分":hr+" 小时";
  }
  function getTaskTiming(task){
    const start=task&&task.started_at?new Date(task.started_at):null;
    const end=task&&(task.finished_at||(task.status!=="queued"&&task.status!=="running"&&task.status!=="paused"?task.updated_at:null))?new Date(task.finished_at||task.updated_at):null;
    const validStart=start&&!Number.isNaN(start.getTime())?start:null;
    const validEnd=end&&!Number.isNaN(end.getTime())?end:null;
    if(validStart&&validEnd){
      return {startText:formatClock(validStart,true),endText:formatClock(validEnd,true),duration:formatDurationMs(validEnd.getTime()-validStart.getTime()),running:false};
    }
    if(validStart&&task&&task.status==="running"){
      return {startText:formatClock(validStart,true),endText:"",duration:formatDurationMs(Date.now()-validStart.getTime()),running:true};
    }
    return {startText:validStart?formatClock(validStart,true):"",endText:"",duration:"",running:false};
  }
  function getBatchTiming(batch){
    const items=tasks.filter(item=>item.batch_id===batch.batch_id);
    let minStart=batch.started_at?new Date(batch.started_at).getTime():Infinity;
    let maxEnd=batch.finished_at?new Date(batch.finished_at).getTime():0;
    let hasRunning=Number(batch.running||0)>0;
    for(const t of items){
      if(t.started_at){const s=new Date(t.started_at).getTime();if(Number.isFinite(s)&&s<minStart)minStart=s}
      const fin=t.finished_at||(t.status!=="queued"&&t.status!=="running"&&t.status!=="paused"?t.updated_at:null);
      if(fin){const e=new Date(fin).getTime();if(Number.isFinite(e)&&e>maxEnd)maxEnd=e}
      if(t.status==="running")hasRunning=true;
    }
    const created=batch.created_at?new Date(batch.created_at).getTime():NaN;
    if(Number.isFinite(minStart)&&minStart<Infinity){
      if(batch.is_complete&&maxEnd>=minStart){
        return {createdClock:formatClock(batch.created_at),range:formatClock(minStart)+" → "+formatClock(maxEnd),duration:formatDurationMs(maxEnd-minStart),running:false};
      }
      if(hasRunning||!batch.is_complete){
        return {createdClock:formatClock(batch.created_at),range:formatClock(minStart)+" 开始",duration:formatDurationMs(Date.now()-minStart),running:true};
      }
    }
    return {createdClock:Number.isFinite(created)?formatClock(created):"—",range:"",duration:"",running:false};
  }
  function dayBucketFor(value){
    const d=new Date(value);
    if(Number.isNaN(d.getTime()))return "earlier";
    const now=new Date();
    const todayStart=new Date(now.getFullYear(),now.getMonth(),now.getDate()).getTime();
    const itemStart=new Date(d.getFullYear(),d.getMonth(),d.getDate()).getTime();
    const diffDays=Math.round((todayStart-itemStart)/86400000);
    if(diffDays<=0)return "today";
    if(diffDays===1)return "yesterday";
    if(diffDays===2)return "day_before";
    return "earlier";
  }
  function renderTaskTimeCell(task){
    const timing=getTaskTiming(task);
    if(timing.duration&&!timing.running){
      return '<div class="task-time-cell"><strong class="task-duration-badge">耗时 '+esc(timing.duration)+'</strong><span>'+esc(timing.startText)+' → '+esc(timing.endText)+'</span></div>';
    }
    if(timing.running&&timing.duration){
      return '<div class="task-time-cell"><strong class="task-duration-badge running">已跑 '+esc(timing.duration)+'</strong><span>'+esc(timing.startText)+' 开始</span></div>';
    }
    return '<div class="task-time-cell"><span>'+esc(formatDate(task.updated_at||task.created_at))+'</span></div>';
  }
  function openResultDetails(taskId){
    const task=tasks.find(item=>String(item.id)===String(taskId))||(adminFailedData.tasks||[]).find(item=>String(item.id)===String(taskId));if(!task)return;
    const dialog=$("result-detail-dialog"),message=String(task.message||"暂无结果说明"),sku=task.sku||taskTypeDisplay(task.task_type);
    const timing=getTaskTiming(task);
    const timePart=timing.duration?(timing.running?("开始 "+timing.startText+" · 已耗时 "+timing.duration):(timing.startText+" → "+timing.endText+" · 耗时 "+timing.duration)):formatDate(task.updated_at);
    const ownerPart=task.owner_email?(" · 运营："+task.owner_email):"";
    const workerPart=task.worker_id?(" · 执行端："+task.worker_id):"";
    $("result-detail-title").textContent=sku;
    $("result-detail-subtitle").textContent=(task.shop_name||"未知店铺")+ownerPart+workerPart+" · "+timePart;
    $("result-detail-status").innerHTML='<span class="status '+esc(task.status)+'">'+esc(statusNames[task.status]||task.status)+'</span>';
    const rich=renderRichResultBody(task);
    $("result-detail-rich").innerHTML=rich.html;
    $("result-detail-content").textContent=message;
    const rawBox=$("result-raw-details");if(rawBox){rawBox.open=false;rawBox.hidden=!rich.structured&&message.length<120}
    dialog.dataset.taskId=String(task.id);
    dialog.dataset.activeTab=rich.activeTab||"";
    dialog.dataset.message=message;dialog.showModal();
  }
  function renderBatchControlButtons(batch, prefix=""){
    if(!batch||batch.is_complete)return "";
    const parts=[], queued=Number(batch.queued||0), paused=Number(batch.paused||0), running=Number(batch.running||0), bid=esc(batch.batch_id);
    if(queued>0)parts.push('<button class="ctrl-btn ctrl-pause" type="button" data-batch-action="pause" data-target-batch-id="'+bid+'">'+esc(prefix?prefix+"暂停":"暂停")+'</button>');
    if(paused>0)parts.push('<button class="ctrl-btn ctrl-resume" type="button" data-batch-action="resume" data-target-batch-id="'+bid+'">'+esc(prefix?prefix+"继续":"继续")+'</button>');
    parts.push('<button class="ctrl-btn ctrl-cancel" type="button" data-batch-action="cancel" data-target-batch-id="'+bid+'" data-has-running="'+(running>0?"1":"0")+'">'+esc(prefix?prefix+"取消":"取消")+'</button>');
    return parts.join("");
  }
  function renderRowControlButtons(task){
    const tid=esc(task.id), st=task.status;
    if(st==="queued")return '<div class="row-actions"><button class="ctrl-btn ctrl-pause" type="button" data-task-action="pause" data-target-task-id="'+tid+'">暂停</button><button class="ctrl-btn ctrl-cancel" type="button" data-task-action="cancel" data-target-task-id="'+tid+'" data-is-running="0">取消</button></div>';
    if(st==="paused")return '<div class="row-actions"><button class="ctrl-btn ctrl-resume" type="button" data-task-action="resume" data-target-task-id="'+tid+'">继续</button><button class="ctrl-btn ctrl-cancel" type="button" data-task-action="cancel" data-target-task-id="'+tid+'" data-is-running="0">取消</button></div>';
    if(st==="running")return '<div class="row-actions"><button class="ctrl-btn ctrl-cancel" type="button" data-task-action="cancel" data-target-task-id="'+tid+'" data-is-running="1">强停取消</button></div>';
    return '<span class="row-action-muted">—</span>';
  }
  function reconcileBatchFromTasks(batchId){
    const batch=batches.find(item=>item.batch_id===batchId);
    if(!batch)return null;
    const items=tasks.filter(task=>task.batch_id===batchId);
    if(!items.length)return batch;
    const counts={queued:0,paused:0,running:0,succeeded:0,needs_attention:0,cancelled:0};
    let startedAt=batch.started_at||null, finishedAt=batch.finished_at||null;
    for(const item of items){
      const st=String(item.status||"queued");
      if(Object.prototype.hasOwnProperty.call(counts,st))counts[st]++;
      if(item.id)realtimeTaskStates.set(item.id,st);
      if(item.started_at&&(!startedAt||String(item.started_at)<String(startedAt)))startedAt=item.started_at;
      if(item.finished_at&&(!finishedAt||String(item.finished_at)>String(finishedAt)))finishedAt=item.finished_at;
    }
    batch.total=items.length;
    batch.queued=counts.queued;
    batch.paused=counts.paused;
    batch.running=counts.running;
    batch.succeeded=counts.succeeded;
    batch.needs_attention=counts.needs_attention;
    batch.cancelled=counts.cancelled;
    batch.is_complete=(counts.queued+counts.paused+counts.running)===0;
    if(startedAt)batch.started_at=startedAt;
    if(batch.is_complete&&finishedAt)batch.finished_at=finishedAt;
    return batch;
  }
  function batchTasksNeedReload(batchId){
    if(!loadedBatchIds.has(batchId))return true;
    const items=tasks.filter(t=>t.batch_id===batchId);
    const batch=batches.find(b=>b.batch_id===batchId);
    if(!items.length)return true;
    if(batch&&Number(batch.total||0)>items.length)return true;
    if(items.some(t=>t.status==="queued"||t.status==="running"||t.status==="paused"))return true;
    return false;
  }
  async function loadBatchTasks(batchId, force=false){
    if(!force&&!batchTasksNeedReload(batchId))return;
    const detail=await request("/v1/batches/"+encodeURIComponent(batchId)+"/tasks");
    const taskById=new Map(tasks.map(task=>[task.id,task]));
    for(const task of detail.tasks||[])taskById.set(task.id,task);
    tasks=[...taskById.values()];
    loadedBatchIds.add(batchId);
    reconcileBatchFromTasks(batchId);
  }
  function formatControlFeedback(action, result, isBatch){
    const affected=Number(result?.affected_count||0), runningKept=Number(result?.running_kept||0), cancelledRunning=Number(result?.cancelled_running||0), scope=isBatch?"批次":"任务";
    if(action==="pause"){
      if(affected>0&&runningKept>0)return "已暂停 "+affected+" 条排队任务；"+runningKept+" 条执行中任务将在本条完成后停下";
      if(affected>0)return "已暂停 "+affected+" 条排队任务";
      if(runningKept>0)return "当前任务正在执行中，做完本条后将自动停下";
      return "没有可暂停的排队中"+scope;
    }
    if(action==="resume")return affected>0?"已恢复 "+affected+" 条暂停任务继续排队":"没有可继续的已暂停"+scope;
    if(affected>0&&cancelledRunning>0)return "已取消 "+affected+" 条任务，已向执行端发送立即强停指令（"+cancelledRunning+" 条执行中）";
    if(affected>0)return "已取消 "+affected+" 条任务";
    return "没有可取消的未完成"+scope;
  }
  async function executeControlAction(kind, id, action){
    const endpoint=kind==="batch"?"/v1/batches/"+encodeURIComponent(id)+"/"+action:"/v1/tasks/"+encodeURIComponent(id)+"/"+action;
    const result=await request(endpoint,{method:"POST",body:"{}"});
    showToast(formatControlFeedback(action,result,kind==="batch"));
    const dialog=$("batch-detail-dialog"), openBatchId=dialog&&dialog.open?dialog.dataset.batchId:"";
    if(kind==="batch")loadedBatchIds.delete(id);
    if(openBatchId)loadedBatchIds.delete(openBatchId);
    await refresh();
    if(openBatchId){try{await loadBatchTasks(openBatchId,true);const current=batches.find(item=>item.batch_id===openBatchId);if(current&&dialog.open&&dialog.dataset.batchId===openBatchId)renderBatchDetails(current)}catch{}}
  }
  function openConfirmActionDialog(title, message, okLabel, onConfirm){
    pendingConfirmAction=onConfirm;
    $("confirm-action-title").textContent=title;
    $("confirm-action-message").textContent=message;
    $("confirm-action-ok").textContent=okLabel||"确定取消";
    $("confirm-action-ok").disabled=false;
    $("confirm-action-dialog").showModal();
  }
  function renderBatchDetails(batch){
    const dialog=$("batch-detail-dialog"),items=tasks.filter(task=>task.batch_id===batch.batch_id),filteredItems=batchStatusFilter?items.filter(task=>task.status===batchStatusFilter):items,total=Number(batch.total||0),paused=Number(batch.paused||0),cancelled=Number(batch.cancelled||0),processed=Math.min(total,Number(batch.succeeded||0)+Number(batch.needs_attention||0)+cancelled),progress=total?Math.min(100,Math.round(processed*100/total)):0;
    const info=batchStateInfo(batch), timing=getBatchTiming(batch);
    $("batch-detail-title").textContent=taskTypeDisplay(batch.task_type)+"批次";
    const subTiming=timing.duration
      ? (timing.running ? (" · 执行中 "+timing.range+" · 已耗时 "+timing.duration) : (" · 执行 "+timing.range+" · 总耗时 "+timing.duration))
      : " · 尚未开始执行";
    $("batch-detail-subtitle").textContent="批次 "+String(batch.batch_id||"").slice(0,12)+" · 提交 "+formatDate(batch.created_at)+subTiming;
    const ctrlHost=$("batch-detail-controls");if(ctrlHost)ctrlHost.innerHTML=renderBatchControlButtons(batch,"整批");
    $("batch-detail-state").innerHTML='<span class="batch-state '+info.cls+'">'+esc(info.label)+'</span>';
    let statsHtml='<button class="batch-detail-stat-filter'+(!batchStatusFilter?' active':'')+'" type="button" data-batch-filter="all" aria-label="显示全部任务" aria-pressed="'+String(!batchStatusFilter)+'"><span>总任务</span><strong>'+total+'</strong></button><button class="batch-detail-stat-filter'+(batchStatusFilter==='queued'?' active':'')+'" type="button" data-batch-filter="queued" aria-label="筛选排队中任务" aria-pressed="'+String(batchStatusFilter==='queued')+'"><span>排队中</span><strong>'+Number(batch.queued||0)+'</strong></button>';
    if(paused>0||batchStatusFilter==="paused")statsHtml+='<button class="batch-detail-stat-filter'+(batchStatusFilter==='paused'?' active':'')+'" type="button" data-batch-filter="paused" aria-label="筛选已暂停任务" aria-pressed="'+String(batchStatusFilter==='paused')+'"><span>已暂停</span><strong>'+paused+'</strong></button>';
    statsHtml+='<button class="batch-detail-stat-filter'+(batchStatusFilter==='running'?' active':'')+'" type="button" data-batch-filter="running" aria-label="筛选执行中任务" aria-pressed="'+String(batchStatusFilter==='running')+'"><span>执行中</span><strong>'+Number(batch.running||0)+'</strong></button><button class="batch-detail-stat-filter'+(batchStatusFilter==='succeeded'?' active':'')+'" type="button" data-batch-filter="succeeded" aria-label="筛选已完成任务" aria-pressed="'+String(batchStatusFilter==='succeeded')+'"><span>已完成</span><strong>'+Number(batch.succeeded||0)+'</strong></button><button class="batch-detail-stat-filter'+(batchStatusFilter==='needs_attention'?' active':'')+'" type="button" data-batch-filter="needs_attention" aria-label="筛选需处理任务" aria-pressed="'+String(batchStatusFilter==='needs_attention')+'"><span>需处理</span><strong>'+Number(batch.needs_attention||0)+'</strong></button>';
    if(cancelled>0||batchStatusFilter==="cancelled")statsHtml+='<button class="batch-detail-stat-filter'+(batchStatusFilter==='cancelled'?' active':'')+'" type="button" data-batch-filter="cancelled" aria-label="筛选已取消任务" aria-pressed="'+String(batchStatusFilter==='cancelled')+'"><span>已取消</span><strong>'+cancelled+'</strong></button>';
    statsHtml+='<div class="batch-detail-stat-time"><span>'+(timing.running?"已执行时间":"总执行时间")+'</span><strong>'+esc(timing.duration||"未开始")+'</strong>'+(timing.range?'<small>'+esc(timing.range)+'</small>':'')+'</div>';
    statsHtml+='<div><span>完成进度</span><strong>'+progress+'%</strong></div>';
    $("batch-detail-stats").innerHTML=statsHtml;
    const content=$("batch-detail-content");
    if(!loadedBatchIds.has(batch.batch_id)){content.innerHTML='<div class="batch-detail-notice">正在加载本批次商品明细…</div>';return}
    if(!items.length){content.innerHTML='<div class="batch-detail-notice">此批次没有商品明细。</div>';return}
    if(!filteredItems.length){content.innerHTML='<div class="batch-detail-notice">此批次没有符合当前筛选状态的商品。</div>';return}
    const rows=filteredItems.map(task=>{const sku=task.sku||(task.task_type==="draft_box_publish"?"采集箱自动上架（"+((task.payload||{}).publish_count||"—")+" 条）":task.task_type==="shop_discount_check"?((task.payload||{}).target_profit_margin!=null?"检查店铺折扣（毛利<"+((task.payload||{}).min_profit_margin??10)+"%→"+((task.payload||{}).target_profit_margin)+"%）":"检查店铺折扣"):task.task_type==="erp_loss_order"?"ERP 亏损单处理":task.task_type==="infringement_check"?"侵权商品排查":task.task_type==="unlisted_product_assignment"?"未上架商品补全分配（库存≥"+((task.payload||{}).min_stock??10)+"）":task.task_type==="shopee_ads_audit"?"Shopee 广告排查（"+((task.payload||{}).period==="past_7_days"?"近 7 天":"近 30 天")+"）":task.task_type==="shopee_bid_adjustment"?"Shopee 竞价调整":"—");const ctrlHtml=renderRowControlButtons(task);return '<tr><td class="col-task">'+esc(sku)+'</td><td class="col-shop">'+esc(task.shop_name||"—")+'</td><td class="col-status"><span class="status '+esc(task.status)+'">'+esc(statusNames[task.status]||task.status)+'</span></td><td class="col-worker">'+esc(task.worker_id||"—")+'</td><td class="col-result"><button class="batch-detail-result" type="button" data-result-detail-id="'+esc(task.id)+'" title="查看完整结果说明">'+renderInlineResultCell(task)+'</button></td><td class="col-actions'+(ctrlHtml==="—"?" is-empty":"")+'">'+ctrlHtml+'</td></tr>'}).join("");
    content.innerHTML='<div class="batch-detail-table-wrap"><table class="batch-detail-table"><thead><tr><th>SKU / 任务</th><th>目标店铺</th><th>状态</th><th>执行端</th><th>结果说明</th><th>操作</th></tr></thead><tbody>'+rows+'</tbody></table></div><p class="batch-detail-footnote">'+(batchStatusFilter?'筛选结果 '+filteredItems.length+' / '+items.length+' 条':'共 '+items.length+' 条')+' 商品任务明细</p>';
  }
  async function openBatchDetails(batchId){
    const batch=batches.find(item=>item.batch_id===batchId);if(!batch)return;
    const dialog=$("batch-detail-dialog");dialog.dataset.batchId=batchId;batchStatusFilter="";renderBatchDetails(batch);dialog.showModal();
    if(batch.is_complete&&!batchTasksNeedReload(batchId))return;
    if(!loadedBatchIds.has(batchId))$("batch-detail-content").innerHTML='<div class="batch-detail-notice">正在加载本批次商品明细…</div>';
    try{
      await loadBatchTasks(batchId,true);
      renderTasks();
      const current=batches.find(item=>item.batch_id===batchId);if(current&&dialog.open&&dialog.dataset.batchId===batchId)renderBatchDetails(current);
    }catch(error){if(dialog.open&&dialog.dataset.batchId===batchId)$("batch-detail-content").innerHTML='<div class="batch-detail-notice error">明细加载失败：'+esc(error.message)+'。关闭弹窗后可重新打开重试。</div>'}
  }
  function renderBatchCardHtml(batch){
    const taskType=batch.task_type==="product_link_assignment"?"分配产品链接到店铺采集箱":batch.task_type==="shopee_bid_adjustment"?"Shopee 竞价调整":batch.task_type==="draft_box_publish"?"采集箱自动上架":batch.task_type==="shop_discount_check"?"检查店铺折扣":batch.task_type==="erp_loss_order"?"ERP 亏损单处理":batch.task_type==="infringement_check"?"侵权商品排查":batch.task_type==="unlisted_product_assignment"?"未上架商品补全分配":batch.task_type==="shopee_ads_audit"?"Shopee 广告排查":String(batch.task_type||"未标注任务类型");
    const total=Number(batch.total||0),paused=Number(batch.paused||0),cancelled=Number(batch.cancelled||0),processed=Math.min(total,Number(batch.succeeded||0)+Number(batch.needs_attention||0)+cancelled),progress=total?Math.min(100,Math.round(processed*100/total)):0,info=batchStateInfo(batch),controls=renderBatchControlButtons(batch,""),timing=getBatchTiming(batch);
    const timeMeta=timing.duration
      ? (timing.running?'<span class="batch-time-chip running">执行中 · 已耗时 '+esc(timing.duration)+'</span>':'<span class="batch-time-chip">执行 '+esc(timing.range)+' · 耗时 '+esc(timing.duration)+'</span>')
      : '<span class="batch-time-chip muted">提交时间 '+esc(timing.createdClock)+'</span>';
    return '<div class="batch-summary-card"><button class="batch-summary '+(!batch.is_complete?'batch-summary-live ':'')+'" type="button" data-batch-id="'+esc(batch.batch_id)+'" aria-label="查看批次 '+esc(String(batch.batch_id).slice(0,12))+' 详情"><span class="batch-summary-top"><span class="batch-task-type">'+esc(taskType)+'</span><span class="batch-state '+info.cls+'">'+(!batch.is_complete&&batch.running?'<i></i>':'')+esc(info.label)+'</span></span><span class="batch-summary-title"><strong>批次 '+esc(String(batch.batch_id).slice(0,12))+'</strong><span>'+processed+' / '+total+' 项 · '+progress+'%</span></span><span class="batch-time-row">'+timeMeta+'</span><span class="batch-progress"><i style="width:'+progress+'%"></i></span><span class="batch-summary-counts"><span>排队 '+Number(batch.queued||0)+'</span>'+(paused?'<span>暂停 '+paused+'</span>':'')+'<span>执行中 '+Number(batch.running||0)+'</span><span>已完成 '+Number(batch.succeeded||0)+'</span><span>需处理 '+Number(batch.needs_attention||0)+'</span>'+(cancelled?'<span>已取消 '+cancelled+'</span>':'')+'</span></button>'+(controls?'<div class="batch-card-controls">'+controls+'</div>':'')+'</div>';
  }
  function renderTasks(){
    const daily=recentBatches().sort((left,right)=>String(right.created_at||"").localeCompare(String(left.created_at||""))),counts={queued:0,running:0,succeeded:0,needs_attention:0};daily.forEach(batch=>{for(const key of Object.keys(counts))counts[key]+=Number(batch[key]||0)});
    $("metric-queued").textContent=counts.queued;$("metric-running").textContent=counts.running;$("metric-succeeded").textContent=counts.succeeded;$("metric-attention").textContent=counts.needs_attention;
    const now=new Date(), fmtDay=d=>d.toLocaleDateString("zh-CN",{year:"numeric",month:"2-digit",day:"2-digit"});
    const dayDate=offset=>new Date(now.getFullYear(),now.getMonth(),now.getDate()-offset);
    const groups=[
      {key:"today",label:"今天",dateText:fmtDay(dayDate(0)),items:[]},
      {key:"yesterday",label:"昨天",dateText:fmtDay(dayDate(1)),items:[]},
      {key:"day_before",label:"前天",dateText:fmtDay(dayDate(2)),items:[]},
      {key:"earlier",label:"更早未完成",dateText:"进行中",items:[]},
    ];
    const byKey=Object.fromEntries(groups.map(g=>[g.key,g]));
    daily.forEach(batch=>byKey[dayBucketFor(batch.created_at)].items.push(batch));
    const tabs=[
      {key:"all",label:"全部",count:daily.length},
      {key:"today",label:"今天",count:byKey.today.items.length},
      {key:"yesterday",label:"昨天",count:byKey.yesterday.items.length},
      {key:"day_before",label:"前天",count:byKey.day_before.items.length},
    ];
    if(byKey.earlier.items.length)tabs.push({key:"earlier",label:"更早未完成",count:byKey.earlier.items.length});
    if(historyDayFilter!=="all"&&!tabs.some(t=>t.key===historyDayFilter))historyDayFilter="all";
    const tabsHtml='<div class="history-day-tabs" role="tablist" aria-label="按日期筛选批次">'+tabs.map(t=>'<button class="history-day-tab'+(historyDayFilter===t.key?' active':'')+'" type="button" data-history-day="'+t.key+'" aria-pressed="'+String(historyDayFilter===t.key)+'">'+t.label+'<span>'+t.count+'</span></button>').join("")+'</div>';
    let sectionsHtml="";
    if(!daily.length){
      sectionsHtml='<div class="batch-summary-empty">近 '+RECENT_RECORD_DAYS+' 天还没有任务批次。</div>';
    }else{
      const visibleGroups=groups.filter(g=>{
        if(historyDayFilter!=="all")return g.key===historyDayFilter;
        return g.key==="today"||g.items.length>0;
      });
      sectionsHtml=visibleGroups.map(g=>{
        const body=g.items.length?'<div class="batch-active-list">'+g.items.map(renderBatchCardHtml).join("")+'</div>':'<div class="batch-day-empty">'+g.label+'还没有任务批次。</div>';
        return '<section class="batch-day-section" data-day-section="'+g.key+'"><div class="batch-day-section-head"><h4>'+g.label+'</h4><span>'+g.dateText+' · '+g.items.length+' 个批次</span></div>'+body+'</section>';
      }).join("");
    }
    $("batch-summaries").innerHTML='<div class="batch-day-heading"><div><h3>近 '+RECENT_RECORD_DAYS+' 天批次</h3><span>'+fmtDay(dayDate(RECENT_RECORD_DAYS-1))+' — '+fmtDay(now)+' · 共 '+daily.length+' 个批次</span></div>'+tabsHtml+'</div>'+sectionsHtml;
    const dialog=$("batch-detail-dialog");if(dialog.open&&dialog.dataset.batchId){const active=batches.find(batch=>batch.batch_id===dialog.dataset.batchId);if(active)renderBatchDetails(active)}
    renderHome();
  }
  let currentUserIsAdmin=false;
  let adminFailedHours=24;
  let adminFailedData={hours:24,total:0,operator_count:0,shop_count:0,tasks:[]};
  let adminFailedOwnerFilter="";
  let adminFailedTypeFilter="";
  let adminFailedSearchQuery="";
  let adminFailedLoading=false;
  let adminFailedError="";
  let adminFailedFetchedAt="";
  function updateAdminNavVisibility(){
    const side=$("nav-admin-alerts"), mob=$("mobile-nav-admin-alerts");
    if(side)side.hidden=!currentUserIsAdmin;
    if(mob)mob.hidden=!currentUserIsAdmin;
    if(!currentUserIsAdmin&&document.body.dataset.view==="admin-alerts"){
      document.querySelector('.workbench-nav [data-view-link="home"]')?.click();
    }
  }
  function updateAdminAlertBadge(count){
    const badge=$("nav-admin-alerts-badge");
    if(!badge)return;
    const n=Number(count||0);
    badge.hidden=n<=0||!currentUserIsAdmin;
    badge.textContent=n>99?"99+":String(n);
  }
  function getFilteredAdminFailedTasks(){
    const q=String(adminFailedSearchQuery||"").trim().toLowerCase();
    return (adminFailedData.tasks||[]).filter(t=>{
      if(adminFailedOwnerFilter&&String(t.owner_email||t.owner_name||"")!==adminFailedOwnerFilter)return false;
      if(adminFailedTypeFilter&&String(t.task_type||"")!==adminFailedTypeFilter)return false;
      if(!q)return true;
      const hay=[t.shop_name,t.zhanfu_name,t.site,t.owner_email,t.owner_name,t.worker_id,taskTypeDisplay(t.task_type),t.message].join(" ").toLowerCase();
      return hay.includes(q);
    });
  }
  function renderAdminFailedTasks(){
    const kpiBox=$("admin-alerts-kpis"), listBox=$("admin-alerts-list");
    if(!kpiBox||!listBox)return;
    document.querySelectorAll("#admin-alerts-hours [data-admin-hours]").forEach(btn=>{
      btn.classList.toggle("active",Number(btn.dataset.adminHours)===Number(adminFailedHours));
    });
    const all=adminFailedData.tasks||[];
    const ownerSel=$("admin-alerts-owner-filter");
    if(ownerSel){
      const owners=Array.from(new Map(all.map(t=>[String(t.owner_email||t.owner_name||"未知运营"),String(t.owner_name||t.owner_email||"未知运营")])).entries()).sort((a,b)=>a[0].localeCompare(b[0],"zh-CN"));
      const cur=adminFailedOwnerFilter;
      ownerSel.innerHTML='<option value="">全部运营（'+owners.length+'）</option>'+owners.map(([val,label])=>'<option value="'+esc(val)+'"'+(val===cur?' selected':'')+'>'+esc(label+(val&&label!==val?' ('+val+')':''))+'</option>').join("");
    }
    const typeSel=$("admin-alerts-type-filter");
    if(typeSel){
      const types=Array.from(new Set(all.map(t=>String(t.task_type||"")).filter(Boolean)));
      const cur=adminFailedTypeFilter;
      typeSel.innerHTML='<option value="">全部任务类型</option>'+types.map(tp=>'<option value="'+esc(tp)+'"'+(tp===cur?' selected':'')+'>'+esc(taskTypeDisplay(tp))+'</option>').join("");
    }
    const filtered=getFilteredAdminFailedTasks();
    const filtOps=new Set(filtered.map(t=>String(t.owner_email||t.owner_user_id||"")).filter(Boolean)).size;
    const filtShops=new Set(filtered.map(t=>String(t.shop_name||"")).filter(Boolean)).size;
    kpiBox.innerHTML=
      '<div class="result-kpi-card '+(filtered.length?'err':'ok')+'"><span>异常任务数</span><strong>'+filtered.length+'</strong></div>'+
      '<div class="result-kpi-card"><span>涉及运营</span><strong>'+filtOps+'</strong></div>'+
      '<div class="result-kpi-card"><span>涉及店铺</span><strong>'+filtShops+'</strong></div>'+
      '<div class="result-kpi-card info"><span>最近刷新</span><strong style="font-size:15px">'+esc(adminFailedFetchedAt||"—")+'</strong></div>';
    if(adminFailedLoading&&!all.length){
      listBox.innerHTML='<div class="admin-alert-empty">正在拉取全团队异常任务…</div>';
      return;
    }
    if(adminFailedError){
      listBox.innerHTML='<div class="result-callout err">'+esc(adminFailedError)+'</div>';
      return;
    }
    if(!filtered.length){
      listBox.innerHTML='<div class="admin-alert-empty">🎉 所选条件下暂无失败或需处理的任务！</div>';
      return;
    }
    listBox.innerHTML=filtered.map((t,idx)=>{
      const timing=getTaskTiming(t);
      const timeLabel=formatDate(t.finished_at||t.updated_at||t.created_at)+(timing.duration?' · 耗时 '+timing.duration:'');
      const ownerLabel=t.owner_name&&t.owner_email&&t.owner_name!==t.owner_email?(t.owner_name+' · '+t.owner_email):(t.owner_email||t.owner_name||'未知运营');
      return '<article class="admin-alert-card" data-admin-alert-idx="'+idx+'"><div class="admin-alert-card-head"><div class="admin-alert-meta"><span class="admin-alert-shop">'+esc(t.shop_name||'未知店铺')+'</span>'+(t.site?'<span class="result-inline-pill">'+esc(t.site)+'</span>':'')+'<span class="result-inline-pill info">'+esc(taskTypeDisplay(t.task_type))+'</span><span class="result-inline-pill warn">'+esc(ownerLabel)+'</span>'+(t.worker_id?'<span class="result-inline-pill">执行端：'+esc(t.worker_id)+'</span>':'')+'</div><span class="admin-alert-time">'+esc(timeLabel)+'</span></div><p class="admin-alert-msg">'+esc(String(t.message||'无报错详情').replace(/\s+/g,' ').trim())+'</p><div class="admin-alert-foot"><span style="font-size:11px;color:#8292a8">批次 '+esc(String(t.batch_id||'').slice(0,12))+(t.sku?' · SKU '+esc(t.sku):'')+'</span><div style="display:flex;gap:6px"><button type="button" class="result-mini-btn" data-admin-alert-copy="'+idx+'">复制此条</button><button type="button" class="result-mini-btn result-mini-btn-primary" data-admin-alert-detail="'+idx+'">查看完整详情</button></div></div></article>';
    }).join("");
  }
  async function loadAdminFailedTasks(silent=false){
    if(!loggedIn||!currentUserIsAdmin)return;
    adminFailedLoading=true;
    adminFailedError="";
    if(!silent)renderAdminFailedTasks();
    try{
      const data=await request("/v1/admin/failed-tasks?hours="+encodeURIComponent(adminFailedHours)+"&limit=300");
      adminFailedData=data||{hours:adminFailedHours,total:0,operator_count:0,shop_count:0,tasks:[]};
      adminFailedFetchedAt=new Date().toLocaleTimeString("zh-CN",{hour:"2-digit",minute:"2-digit",second:"2-digit"});
      updateAdminAlertBadge(adminFailedData.total||0);
    }catch(error){
      adminFailedError=error.message||"读取全员异常失败";
      if(!silent)showToast(adminFailedError);
    }finally{
      adminFailedLoading=false;
      if(document.body.dataset.view==="admin-alerts"||!silent)renderAdminFailedTasks();
    }
  }
  function formatDate(value){if(!value)return"—";const date=new Date(value);return Number.isNaN(date.getTime())?value:date.toLocaleString("zh-CN",{month:"2-digit",day:"2-digit",hour:"2-digit",minute:"2-digit"})}
  async function refresh(){
    if(!loggedIn)return;if(deleteInFlight){refreshPending=true;return}if(refreshInFlight){refreshPending=true;return}
    refreshInFlight=true;
    try{
      const dashboard=await request("/v1/dashboard");
      currentUserIsAdmin=Boolean(dashboard&&dashboard.is_admin);
      updateAdminNavVisibility();
      shops=dashboard.shops||[];productCategories=dashboard.product_categories||[];batches=dashboard.batches||[];const recentIds=new Set(recentBatches().map(batch=>batch.batch_id));tasks=tasks.filter(task=>recentIds.has(task.batch_id)||isWithinRecentDays(task.created_at));for(const id of loadedBatchIds)if(!recentIds.has(id))loadedBatchIds.delete(id);for(const id of batchStates.keys())if(!batches.some(batch=>batch.batch_id===id))batchStates.delete(id);realtimeTaskStates.clear();realtimeBatches.clear();
      const completed=recentBatches().filter(batch=>batch.is_complete&&batchTasksNeedReload(batch.batch_id)).slice(0,12);
      const newlyCompleted=completed.filter(batch=>batchesInitialized&&batchStates.get(batch.batch_id)!==true);
      if(completed.length){
        const ids=completed.map(batch=>batch.batch_id);
        const resultData=await request("/v1/batches/results?ids="+encodeURIComponent(ids.join(",")));
        const taskById=new Map(tasks.map(task=>[task.id,task]));
        for(const result of resultData.results||[]){loadedBatchIds.add(result.batch_id);for(const task of result.tasks||[])taskById.set(task.id,task)}
        tasks=[...taskById.values()];
        if(newlyCompleted.length){const notifications=newlyCompleted.map(batch=>batch.batch_id.slice(0,12));showToast("批次已全部执行完成，已拉取 "+newlyCompleted.reduce((sum,batch)=>sum+Number(batch.total||0),0)+" 条 SKU 结果（"+notifications.join("、")+"）")}
      }
      const openDialog=$("batch-detail-dialog");
      const openBatchId=openDialog&&openDialog.open?openDialog.dataset.batchId:"";
      if(openBatchId&&batchTasksNeedReload(openBatchId)){
        try{await loadBatchTasks(openBatchId,true)}catch{}
      }
      batches.forEach(batch=>batchStates.set(batch.batch_id,Boolean(batch.is_complete)));batchesInitialized=true;renderShops();renderTasks();$("last-sync").textContent="最近同步 "+new Date().toLocaleTimeString("zh-CN");
      if(currentUserIsAdmin){loadAdminFailedTasks(document.body.dataset.view!=="admin-alerts").catch(()=>{})}
    }catch(error){
      $("last-sync").textContent="同步失败 · 可点击手动刷新";
      if(error.message.includes("请先登录")){loggedIn=false;closeRealtime();$("token-dialog").showModal()}
      else showToast("云端同步失败："+error.message);
    }finally{refreshInFlight=false;if(refreshPending){refreshPending=false;refresh()}}
  }
  function closeRealtime(){
    if(realtimeSource){realtimeSource.close();realtimeSource=null}
    clearInterval(cloudWsHeartbeat);cloudWsHeartbeat=null;
    clearTimeout(cloudWsRetry);cloudWsRetry=null;
    if(cloudWs){try{cloudWs.onclose=null;cloudWs.onerror=null;cloudWs.onmessage=null;cloudWs.close()}catch{}cloudWs=null}
  }
  function scheduleRealtimeRender(){
    if(realtimeRenderTimer)return;
    realtimeRenderTimer=setTimeout(()=>{
      realtimeRenderTimer=null;
      batches.sort((left,right)=>String(right.created_at||"").localeCompare(String(left.created_at||"")));
      renderTasks();
      schedulePetBatchSync();
    },150);
  }
  function scheduleRealtimeRefresh(){
    clearTimeout(realtimeRefreshTimer);
    realtimeRefreshTimer=setTimeout(()=>{realtimeRefreshTimer=null;refresh()},400);
  }
  function onTaskChange(payload){
    const change=payload.data||payload;
    if(change.type==="DELETE"){
      if(!deleteInFlight)scheduleRealtimeRefresh();
      return;
    }
    const record=change.record||{};
    const previous=change.old_record||{};
    if(!record.batch_id||!record.id)return;
    let batch=batches.find(item=>item.batch_id===record.batch_id);
    const isInsert=change.type==="INSERT";
    const alreadyTracked=realtimeTaskStates.has(record.id);
    if(isInsert&&alreadyTracked)return;
    if(!batch){
      if(!isInsert)return;
      batch={batch_id:record.batch_id,task_type:record.task_type||"",created_at:record.created_at,total:0,queued:0,paused:0,running:0,succeeded:0,needs_attention:0,cancelled:0,is_complete:false};
      batches.push(batch);
      realtimeBatches.add(record.batch_id);
    }
    const existingIdx=tasks.findIndex(item=>String(item.id)===String(record.id));
    const existingStatus=existingIdx>=0?tasks[existingIdx].status:null;
    if(isInsert){
      realtimeTaskStates.set(record.id,record.status||"queued");
      if(realtimeBatches.has(record.batch_id)){
        batch.total++;
        const status=record.status||"queued";
        if(Object.prototype.hasOwnProperty.call(batch,status))batch[status]++;
      }
    }else{
      const oldStatus=alreadyTracked?realtimeTaskStates.get(record.id):(existingStatus||previous.status);
      if(!alreadyTracked&&realtimeBatches.has(record.batch_id)){
        batch.total++;
        if(oldStatus&&Object.prototype.hasOwnProperty.call(batch,oldStatus))batch[oldStatus]++;
      }
      if(oldStatus&&oldStatus!==record.status){
        const prevCount=Object.prototype.hasOwnProperty.call(batch,oldStatus)?Number(batch[oldStatus]||0):0;
        if(prevCount>0){
          batch[oldStatus]=prevCount-1;
          if(Object.prototype.hasOwnProperty.call(batch,record.status))batch[record.status]=Number(batch[record.status]||0)+1;
        }else{
          scheduleRealtimeRefresh();
        }
        realtimeTaskStates.set(record.id,record.status);
      }else if(!oldStatus&&record.status){
        realtimeTaskStates.set(record.id,record.status);
        if(!loadedBatchIds.has(record.batch_id))scheduleRealtimeRefresh();
      }else if(record.status){
        realtimeTaskStates.set(record.id,record.status);
      }
    }
    if(existingIdx>=0)tasks[existingIdx]={...tasks[existingIdx],...record};
    else if(loadedBatchIds.has(record.batch_id))tasks.push(record);
    if(loadedBatchIds.has(record.batch_id)){
      reconcileBatchFromTasks(record.batch_id);
    }else{
      batch.is_complete=Number(batch.queued||0)+Number(batch.paused||0)+Number(batch.running||0)===0;
    }
    scheduleRealtimeRender();
    if(batch.is_complete&&!loadedBatchIds.has(record.batch_id))scheduleRealtimeRefresh();
  }
  async function connectCloudRealtime(){
    closeRealtime();if(!loggedIn)return;
    let session;
    try{session=await cloudEnsureSession()}catch{return}
    const wsUrl=CLOUD_URL.replace(/^https:/,"wss:")+"/realtime/v1/websocket?apikey="+encodeURIComponent(CLOUD_KEY)+"&vsn=1.0.0";
    const topic="realtime:public:ops_tasks";
    let refCounter=1, joinRef="1";
    const send=(eventName,payload)=>{
      if(!cloudWs||cloudWs.readyState!==WebSocket.OPEN)return "";
      const ref=String(refCounter++);
      cloudWs.send(JSON.stringify({topic:eventName==="heartbeat"?"phoenix":topic,event:eventName,payload,ref,join_ref:eventName==="heartbeat"?null:(joinRef||ref)}));
      return ref;
    };
    const ws=new WebSocket(wsUrl);
    cloudWs=ws;
    ws.onopen=()=>{
      joinRef=send("phx_join",{config:{broadcast:{ack:false,self:false},presence:{enabled:false,key:""},postgres_changes:[{event:"*",schema:"public",table:"ops_tasks"}],private:false},access_token:session.access_token});
      clearInterval(cloudWsHeartbeat);
      cloudWsHeartbeat=setInterval(()=>{send("heartbeat",{})},25000);
    };
    ws.onmessage=ev=>{
      try{
        const msg=JSON.parse(ev.data);
        if(msg.event==="phx_reply"&&msg.ref===joinRef&&msg.payload&&msg.payload.status==="ok"){
          cloudWsBackoff=1500;
          $("last-sync").textContent="云端实时已连接";
        }else if(msg.event==="postgres_changes"&&msg.payload){
          const data=msg.payload.data||msg.payload;
          onTaskChange(data);
        }
      }catch{}
    };
    const scheduleReconnect=()=>{
      if(!loggedIn||cloudWs!==ws)return;
      closeRealtime();
      $("last-sync").textContent="实时连接断开 · 自动重连中";
      const delay=cloudWsBackoff;
      cloudWsBackoff=Math.min(cloudWsBackoff*2,30000);
      cloudWsRetry=setTimeout(()=>{if(loggedIn)connectCloudRealtime()},delay);
    };
    ws.onerror=scheduleReconnect;
    ws.onclose=scheduleReconnect;
  }
  function connectRealtime(){
    if(IS_CLOUD_MODE){connectCloudRealtime();return}
    closeRealtime();if(!loggedIn)return;
    realtimeSource=new EventSource("/v1/events");
    realtimeSource.addEventListener("ready",()=>{refresh();$("last-sync").textContent="实时通知已连接"});
    realtimeSource.addEventListener("task_change",event=>{try{onTaskChange(JSON.parse(event.data))}catch(error){showToast("收到无法识别的任务通知，请手动刷新")}});
    realtimeSource.addEventListener("app_update",event=>{try{const data=JSON.parse(event.data);latestUpdateInfo=data;renderDesktopUpdateBanner(data);if(data&&data.update_available&&dismissedUpdateVersion!==data.latest_version){showToast("发现运营端新版本 v"+data.latest_version+"，点击顶部横幅即可一键更新")}}catch{}});
    realtimeSource.addEventListener("reconnecting",()=>{$("last-sync").textContent="实时通知暂不可用 · 正在重连"});
    realtimeSource.onerror=()=>{$("last-sync").textContent="实时通知断开 · 正在自动重连"};
  }
  let petSyncTimer=null, petMeta={task_types:[],last_runs:{}};
  function schedulePetBatchSync(){if(IS_CLOUD_MODE)return;clearTimeout(petSyncTimer);petSyncTimer=setTimeout(()=>{request("/v1/pet/event",{method:"POST",body:JSON.stringify({type:"sync_batches",batches})}).catch(()=>{})},350)}
  function renderPetRuleTimes(card,count,existingTimes){
    const defaults=["10:00","15:00","19:00","21:00"], wrap=card.querySelector(".pet-times-wrap");
    if(!wrap)return;
    const vals=Array.from({length:count},(_,idx)=>existingTimes[idx]||defaults[idx]||"10:00");
    wrap.innerHTML=vals.map((val,idx)=>'<input type="time" data-pet-time="'+idx+'" value="'+esc(val)+'" required>').join("");
  }
  function renderPetRules(settings,lastRuns,taskTypes){
    const list=$("pet-rules-list"); if(!list)return;
    const types=taskTypes&&taskTypes.length?taskTypes:Object.entries(taskTypeNames).map(([id,label])=>({id,label}));
    list.innerHTML=types.map(item=>{
      const rule=(settings.rules&&settings.rules[item.id])||{enabled:false,mode:"daily",times:["10:00"],interval_days:1};
      const times=Array.isArray(rule.times)&&rule.times.length?rule.times:["10:00"];
      const lastLabel=lastRuns&&lastRuns[item.id]?"上次执行："+formatDate(lastRuns[item.id]):"尚无执行记录";
      const isDaily=rule.mode!=="interval_days";
      const dailyCount=Math.max(1,Math.min(3,times.length));
      return '<div class="pet-rule-card'+(rule.enabled?'':' is-disabled')+'" data-pet-task="'+esc(item.id)+'"><div class="pet-rule-head"><label class="pet-rule-title"><input type="checkbox" data-pet-enabled'+(rule.enabled?' checked':'')+'><span>'+esc(item.label)+'</span></label><span class="pet-rule-last">'+esc(lastLabel)+'</span></div><div class="pet-rule-body"><select data-pet-mode aria-label="提醒方式"><option value="daily"'+(isDaily?' selected':'')+'>每天定时提醒</option><option value="interval_days"'+(!isDaily?' selected':'')+'>每隔几天提醒</option></select><div class="pet-daily-box" '+(isDaily?'':'hidden')+'><select data-pet-daily-count aria-label="每天次数"><option value="1"'+(dailyCount===1?' selected':'')+'>每天 1 次</option><option value="2"'+(dailyCount===2?' selected':'')+'>每天 2 次</option><option value="3"'+(dailyCount===3?' selected':'')+'>每天 3 次</option></select><span class="pet-times-wrap"></span></div><div class="pet-interval-box" '+(isDaily?'hidden':'')+'><span class="pet-inline-text">每</span><input type="number" data-pet-days min="1" max="30" step="1" value="'+esc(rule.interval_days||3)+'"><span class="pet-inline-text">天未执行，在</span><input type="time" data-pet-interval-time value="'+esc(times[0]||"10:00")+'"><span class="pet-inline-text">提醒</span></div></div></div>';
    }).join("");
    list.querySelectorAll(".pet-rule-card").forEach(card=>{
      const id=card.dataset.petTask, rule=(settings.rules&&settings.rules[id])||{times:["10:00"]};
      const times=Array.isArray(rule.times)&&rule.times.length?rule.times:["10:00"];
      renderPetRuleTimes(card,Math.max(1,Math.min(3,times.length)),times);
      const toggleCardDisabled=()=>card.classList.toggle("is-disabled",!card.querySelector("[data-pet-enabled]").checked);
      card.querySelector("[data-pet-enabled]").addEventListener("change",toggleCardDisabled);
      card.querySelector("[data-pet-mode]").addEventListener("change",event=>{
        const daily=event.target.value==="daily";
        card.querySelector(".pet-daily-box").hidden=!daily;
        card.querySelector(".pet-interval-box").hidden=daily;
      });
      card.querySelector("[data-pet-daily-count]").addEventListener("change",event=>{
        const cur=Array.from(card.querySelectorAll("[data-pet-time]"),inp=>inp.value).filter(Boolean);
        renderPetRuleTimes(card,Number(event.target.value)||1,cur);
      });
    });
  }
  async function openPetSettings(){
    try{
      const data=await request("/v1/pet/settings");
      petMeta=data;
      const settings=data.settings||{};
      $("pet-enabled").checked=settings.enabled!==false;
      if($("pet-auto-hide"))$("pet-auto-hide").checked=settings.auto_hide!==false;
      $("pet-sound").checked=settings.sound_enabled!==false;
      renderPetRules(settings,data.last_runs||{},data.task_types||[]);
      $("pet-dialog").showModal();
    }catch(error){showToast("读取萌宠设置失败："+error.message)}
  }
  function collectPetSettings(){
    const rules={};
    document.querySelectorAll("#pet-rules-list .pet-rule-card").forEach(card=>{
      const id=card.dataset.petTask, mode=card.querySelector("[data-pet-mode]").value;
      const times=mode==="daily"
        ? Array.from(card.querySelectorAll("[data-pet-time]"),inp=>inp.value).filter(Boolean)
        : [card.querySelector("[data-pet-interval-time]").value||"10:00"];
      rules[id]={
        enabled:card.querySelector("[data-pet-enabled]").checked,
        mode,
        times:times.length?times:["10:00"],
        interval_days:Math.max(1,Math.min(30,Number(card.querySelector("[data-pet-days]").value)||1)),
      };
    });
    return {enabled:$("pet-enabled").checked,auto_hide:$("pet-auto-hide")?$("pet-auto-hide").checked:true,sound_enabled:$("pet-sound").checked,rules};
  }
  $("pet-open")?.addEventListener("click",openPetSettings);
  $("pet-close")?.addEventListener("click",()=>$("pet-dialog").close());
  $("pet-cancel")?.addEventListener("click",()=>$("pet-dialog").close());
  $("pet-test")?.addEventListener("click",async()=>{try{await request("/v1/pet/event",{method:"POST",body:JSON.stringify({type:"test_remind"})});showToast("小橘猫已跑出来弹出暖橙色定时提醒 🐱")}catch(error){showToast("测试失败："+error.message)}});
  $("pet-test-complete")?.addEventListener("click",async()=>{try{await request("/v1/pet/event",{method:"POST",body:JSON.stringify({type:"test_complete"})});showToast("小橘猫已跑出来弹出薄荷绿完成通知 🐱")}catch(error){showToast("测试失败："+error.message)}});
  $("pet-form")?.addEventListener("submit",async event=>{event.preventDefault();const button=$("pet-save");button.disabled=true;try{await request("/v1/pet/settings",{method:"POST",body:JSON.stringify(collectPetSettings())});$("pet-dialog").close();showToast("小橘猫提醒设置已保存 🐱")}catch(error){showToast("保存失败："+error.message)}finally{button.disabled=false}});
  window.__opsPetNavigate=function(action){
    if(!action||typeof action!=="object")return;
    if(action.view==="apply_update"){applyDesktopUpdate();return}
    if(action.view==="pet_settings"){openPetSettings();return}
    if(action.view==="create"){
      document.querySelector('.workbench-nav [data-view-link="create"]')?.click();
      if(action.taskType){document.querySelector('[data-task-plan="'+action.taskType+'"]')?.click()}
      return;
    }
    if(action.view==="history"){
      document.querySelector('.workbench-nav [data-view-link="history"]')?.click();
      if(action.batchId){setTimeout(()=>openBatchDetails(action.batchId),120)}
    }
  };
  let latestUpdateInfo=null, dismissedUpdateVersion="", updateApplying=false, updateCheckTimer=null;
  function renderDesktopUpdateBanner(info){
    const banner=$("app-update-banner"), title=$("app-update-title"), desc=$("app-update-desc"), applyBtn=$("app-update-apply"), verBtn=$("app-version-btn");
    if(!banner)return;
    if(verBtn&&!IS_CLOUD_MODE&&info){
      const hasVer=Boolean(info.current_version&&info.current_version!=="0.0.0");
      if(hasVer||info.supported||info.update_available){
        verBtn.hidden=false;
        verBtn.textContent=info.update_available?("有新版 v"+info.latest_version+" · 点击更新"):(hasVer?("v"+info.current_version+" · 检查更新"):"检查软件更新");
      }
    }
    if(!info||!info.update_available||dismissedUpdateVersion===info.latest_version){
      banner.hidden=true;
      return;
    }
    title.textContent=info.can_auto_update?("发现运营端新版本 v"+info.latest_version+(info.size_label?"（仅 "+info.size_label+"）":"")):("发现底层大版本更新 v"+info.latest_version);
    const notesText=info.notes?("更新内容："+info.notes+"。"):"";
    desc.textContent=info.can_auto_update?(notesText+"点击右侧按钮即可自动下载替换并重启，登录状态会自动保留。"):(notesText+"本次包含底层运行组件升级，请联系管理员获取完整文件夹覆盖更新。");
    applyBtn.hidden=!info.can_auto_update;
    applyBtn.disabled=updateApplying;
    applyBtn.textContent=updateApplying?"正在下载更新并准备重启…":"立即更新并重启";
    banner.hidden=false;
  }
  async function checkDesktopUpdate(manual=false){
    if(IS_CLOUD_MODE||!loggedIn)return;
    try{
      const data=await request("/v1/app/update-status"+(manual?"?refresh=1":""));
      latestUpdateInfo=data;
      if(manual)dismissedUpdateVersion="";
      renderDesktopUpdateBanner(data);
      if(manual){
        if(data.error)showToast("检查更新失败："+data.error);
        else if(data.update_available)showToast("发现新版本 v"+data.latest_version+"，点击顶部横幅即可一键更新");
        else showToast("当前已是最新版本"+(data.current_version&&data.current_version!=="0.0.0"?"（v"+data.current_version+"）":""));
      }
    }catch(error){
      if(manual)showToast("检查更新失败："+error.message);
    }
  }
  async function applyDesktopUpdate(){
    if(IS_CLOUD_MODE||updateApplying)return;
    updateApplying=true;
    const applyBtn=$("app-update-apply");
    if(applyBtn){applyBtn.disabled=true;applyBtn.textContent="正在下载并校验更新包…"}
    if($("app-update-banner"))$("app-update-banner").hidden=false;
    showToast("正在下载并校验更新包，请稍候…");
    try{
      const res=await request("/v1/app/update-apply",{method:"POST",body:"{}"});
      if(applyBtn)applyBtn.textContent="下载完成，正在重启更新…";
      showToast("更新包已就绪（v"+(res.version||"")+"），面板即将自动重启完成更新…");
    }catch(error){
      updateApplying=false;
      if(applyBtn){applyBtn.disabled=false;applyBtn.textContent="立即更新并重启"}
      showToast("自动更新失败："+error.message);
    }
  }
  window.__opsCheckUpdate=function(manual){checkDesktopUpdate(Boolean(manual))};
  window.__opsShowToast=function(text){if(text)showToast(String(text))};
  let lastDownloadedPath="";
  window.__opsShowDownloadDone=function(info){
    const dialog=$("download-done-dialog");
    if(!dialog||!info||!info.path){if(info&&info.path)showToast("下载成功："+info.path);return}
    lastDownloadedPath=String(info.path);
    if($("download-done-name"))$("download-done-name").textContent=String(info.name||"导出文件");
    if($("download-done-path"))$("download-done-path").textContent=lastDownloadedPath;
    if(!dialog.open)dialog.showModal();
  };
  $("download-done-close")?.addEventListener("click",()=>$("download-done-dialog")?.close());
  $("download-done-dismiss")?.addEventListener("click",()=>$("download-done-dialog")?.close());
  $("download-done-open")?.addEventListener("click",async()=>{
    if(!lastDownloadedPath)return;
    try{await request("/v1/app/open-file",{method:"POST",body:JSON.stringify({path:lastDownloadedPath,reveal:false})});$("download-done-dialog")?.close()}
    catch(err){showToast("打开文件失败："+err.message)}
  });
  $("download-done-reveal")?.addEventListener("click",async()=>{
    if(!lastDownloadedPath)return;
    try{await request("/v1/app/open-file",{method:"POST",body:JSON.stringify({path:lastDownloadedPath,reveal:true})});$("download-done-dialog")?.close()}
    catch(err){showToast("打开文件夹失败："+err.message)}
  });
  $("app-update-apply")?.addEventListener("click",applyDesktopUpdate);
  $("app-update-dismiss")?.addEventListener("click",()=>{if(latestUpdateInfo?.latest_version)dismissedUpdateVersion=latestUpdateInfo.latest_version;if($("app-update-banner"))$("app-update-banner").hidden=true});
  $("app-version-btn")?.addEventListener("click",()=>checkDesktopUpdate(true));
  function scheduleDesktopUpdateChecks(){
    if(IS_CLOUD_MODE)return;
    setTimeout(()=>checkDesktopUpdate(false),300);
    if(!updateCheckTimer)updateCheckTimer=setInterval(()=>checkDesktopUpdate(false),2*60*1000);
  }
  async function loadStartupStatus(){const button=$("startup-toggle");if(!button)return;try{const data=await request("/v1/app/startup");if(!data.supported){button.hidden=true;return}const enabled=Boolean(data.enabled);button.hidden=false;button.setAttribute("aria-pressed",String(enabled));button.textContent=enabled?"开机自启：已开启":"开机自启：未开启"}catch{}}
  $("startup-toggle")?.addEventListener("click",async()=>{const button=$("startup-toggle");if(!button)return;const next=button.getAttribute("aria-pressed")!=="true";button.disabled=true;try{const data=await request("/v1/app/startup",{method:"POST",body:JSON.stringify({enabled:next})});const enabled=Boolean(data.enabled);button.setAttribute("aria-pressed",String(enabled));button.textContent=enabled?"开机自启：已开启":"开机自启：未开启";showToast(enabled?"已开启运营面板开机自动启动":"已关闭运营面板开机自动启动")}catch(error){showToast("设置开机自启失败："+error.message)}finally{button.disabled=false}});
  function scheduleCloudResumeSync(){
    if(!IS_CLOUD_MODE||!loggedIn)return;
    clearTimeout(cloudResumeTimer);
    cloudResumeTimer=setTimeout(async()=>{
      if(!loggedIn||document.hidden)return;
      try{await cloudEnsureSession(false)}catch{}
      refresh();
      if(!cloudWs||cloudWs.readyState!==WebSocket.OPEN)connectCloudRealtime();
    },350);
  }
  window.addEventListener("focus",()=>{if(!IS_CLOUD_MODE){loadStartupStatus();if(loggedIn)checkDesktopUpdate(false)}else if(loggedIn)scheduleCloudResumeSync()});
  document.addEventListener("visibilitychange",()=>{if(!document.hidden){if(!IS_CLOUD_MODE){loadStartupStatus();if(loggedIn){refresh();checkDesktopUpdate(false)}}else if(loggedIn){scheduleCloudResumeSync()}}});
  window.addEventListener("online",()=>{if(IS_CLOUD_MODE&&loggedIn){$("last-sync").textContent="网络已恢复 · 正在重连";scheduleCloudResumeSync()}});
  setInterval(()=>{if(loggedIn&&!document.hidden&&batches.some(b=>!b.is_complete))refresh()},30*1000);
  if(IS_CLOUD_MODE){setInterval(()=>{if(!loggedIn||document.hidden)return;const s=cloudLoadSession();if(s&&s.expires_at&&Date.now()/1000>s.expires_at-600){cloudEnsureSession(false).catch(()=>{})}},5*60*1000)}
  let currentOperatorEmail="", savedAccounts=[];
  function renderSavedAccounts(){
    const wrap=$("saved-accounts-wrap"), list=$("saved-accounts-list");
    if(!wrap||!list)return;
    if(IS_CLOUD_MODE||!savedAccounts.length){wrap.hidden=true;list.innerHTML="";return}
    wrap.hidden=false;
    list.innerHTML=savedAccounts.map(item=>{
      const isCurrent=loggedIn&&currentOperatorEmail&&item.email.toLowerCase()===currentOperatorEmail.toLowerCase();
      return '<div class="saved-account-row"><button type="button" class="saved-account-pick" data-saved-email="'+esc(item.email)+'"><span>'+esc(item.email)+'</span>'+(isCurrent?'<em>当前</em>':'')+'</button><button type="button" class="saved-account-remove" data-remove-email="'+esc(item.email)+'" title="移除已记住密码" aria-label="移除已记住密码">×</button></div>';
    }).join("");
  }
  async function loadSavedAccounts(){
    if(IS_CLOUD_MODE)return;
    try{
      const data=await request("/v1/auth/saved-accounts");
      savedAccounts=Array.isArray(data?.accounts)?data.accounts:[];
      renderSavedAccounts();
    }catch{}
  }
  async function performOperatorLogin({email,password="",remember=true,rememberPassword=true,useSaved=false}){
    const button=$("token-save"), feedback=$("login-feedback");
    if(button){button.disabled=true;button.textContent="正在登录…"}
    if(feedback){feedback.className="login-feedback";feedback.textContent="正在登录，请稍候…"}
    try{
      const data=await request("/v1/auth/login",{method:"POST",body:JSON.stringify({email,password,remember,remember_password:rememberPassword,use_saved:useSaved})});
      loggedIn=true;
      currentOperatorEmail=data.email||email;
      if(Array.isArray(data.saved_accounts)){savedAccounts=data.saved_accounts;renderSavedAccounts()}else{loadSavedAccounts()}
      if($("admin-password"))$("admin-password").value="";
      if($("token-dialog").open)$("token-dialog").close();
      $("token-open").textContent=currentOperatorEmail+"　·　账号设置";
      $("logout-button").hidden=false;
      $("last-sync").textContent="已登录 · 正在同步数据";
      shops=[];batches=[];tasks=[];lastShopConfigHtml="";
      scheduleDesktopUpdateChecks();
      await refresh();
      connectRealtime();
      showToast("已登录 "+currentOperatorEmail);
    }catch(error){
      if(feedback){feedback.classList.add("error");feedback.textContent=error.message||"登录失败，请检查账号、密码和网络连接"}
    }finally{
      if(button){button.disabled=false;button.textContent="登录"}
    }
  }
  $("saved-accounts-list")?.addEventListener("click",async event=>{
    const removeBtn=event.target.closest("button[data-remove-email]");
    if(removeBtn){
      const email=removeBtn.dataset.removeEmail;
      try{
        const res=await request("/v1/auth/saved-accounts/remove",{method:"POST",body:JSON.stringify({email})});
        savedAccounts=Array.isArray(res?.accounts)?res.accounts:savedAccounts.filter(a=>a.email!==email);
        renderSavedAccounts();
        showToast("已移除 "+email+" 的本机保存密码");
      }catch(error){showToast("移除失败："+error.message)}
      return;
    }
    const pickBtn=event.target.closest("button[data-saved-email]");
    if(pickBtn){
      const email=pickBtn.dataset.savedEmail;
      if($("admin-email"))$("admin-email").value=email;
      await performOperatorLogin({email,remember:true,rememberPassword:true,useSaved:true});
    }
  });
  async function checkLogin(){loadSavedAccounts();try{const data=await request("/v1/auth/status");loggedIn=data.authenticated;currentOperatorEmail=loggedIn?(data.email||""):"";$("token-open").textContent=loggedIn?currentOperatorEmail+"　·　账号设置":"登录运营账号";$("logout-button").hidden=!loggedIn;$("remember-login").checked=Boolean(data.remembered||true);renderSavedAccounts();if(loggedIn){$("last-sync").textContent="已登录 · 正在连接实时通知";scheduleDesktopUpdateChecks();await refresh();connectRealtime()}else{$("token-dialog").showModal()}}catch(error){loggedIn=false;currentOperatorEmail="";renderSavedAccounts();$("token-dialog").showModal()}}
  $("token-open").addEventListener("click",()=>{$("logout-button").hidden=!loggedIn;if($("login-feedback"))$("login-feedback").textContent="";loadSavedAccounts();$("token-dialog").showModal()});
  $("login-close").addEventListener("click",()=>$("token-dialog").close());
  $("logout-button").addEventListener("click",async()=>{try{await request("/v1/auth/logout",{method:"POST",body:"{}"});loggedIn=false;currentOperatorEmail="";currentUserIsAdmin=false;adminFailedData={hours:24,total:0,operator_count:0,shop_count:0,tasks:[]};updateAdminNavVisibility();updateAdminAlertBadge(0);closeRealtime();shops=[];batches=[];tasks=[];lastShopConfigHtml="";renderShops();renderTasks();$("remember-login").checked=true;$("token-dialog").close();$("token-open").textContent="登录运营账号";$("last-sync").textContent="已退出登录";renderSavedAccounts()}catch(error){showToast("退出登录失败："+error.message)}});
  $("token-form").addEventListener("submit",async event=>{event.preventDefault();const email=$("admin-email").value.trim(),password=$("admin-password").value,remember=$("remember-login").checked;const hasSaved=savedAccounts.some(a=>a.email.toLowerCase()===email.toLowerCase());if(!password&&!hasSaved){const fb=$("login-feedback");if(fb){fb.className="login-feedback error";fb.textContent="请输入密码"}return}await performOperatorLogin({email,password,remember,rememberPassword:remember,useSaved:!password&&hasSaved})});
  function updateTaskMode(){
    const taskType=$("task-type").value,bidding=taskType==="shopee_bid_adjustment",draftPublish=taskType==="draft_box_publish",discountCheck=taskType==="shop_discount_check",erpLoss=taskType==="erp_loss_order",infringeCheck=taskType==="infringement_check",unlistedAssign=taskType==="unlisted_product_assignment",adsAudit=taskType==="shopee_ads_audit",selected=taskType==="product_link_assignment"||bidding||draftPublish||discountCheck||erpLoss||infringeCheck||unlistedAssign||adsAudit;
    $("task-title").textContent=bidding?"Shopee 竞价调整":draftPublish?"采集箱自动上架":discountCheck?"检查店铺折扣":erpLoss?"ERP 亏损单处理":infringeCheck?"侵权商品排查":unlistedAssign?"未上架商品补全分配":adsAudit?"Shopee 广告排查":selected?"分配产品链接":"选择运营计划";
    $("plan-hint").hidden=selected;
    $("link-fields").hidden=!selected||bidding||draftPublish||discountCheck||erpLoss||infringeCheck||unlistedAssign||adsAudit;
    $("bid-fields").hidden=!bidding;
    $("draft-publish-fields").hidden=!draftPublish;
    $("discount-check-fields").hidden=!discountCheck;
    $("erp-loss-fields").hidden=!erpLoss;
    $("infringement-check-fields").hidden=!infringeCheck;
    $("unlisted-assignment-fields").hidden=!unlistedAssign;
    $("shopee-ads-audit-fields").hidden=!adsAudit;
    $("shop-heading").hidden=!selected;
    document.querySelector(".shop-hint").hidden=!selected;
    if($("shop-filter-bar"))$("shop-filter-bar").hidden=!selected;
    $("shop-list").hidden=!selected;
    $("submit-batch").closest(".submit-row").hidden=!selected;
    $("form-result").hidden=true;
    $("sku-input").required=selected&&!bidding&&!draftPublish&&!discountCheck&&!erpLoss&&!infringeCheck&&!unlistedAssign&&!adsAudit;
    $("form-hint").textContent=!selected?"请先选择上方运营计划。":bidding?"按店铺站点进入对应 Shopee 卖家中心；未配置战斧店铺名的店铺不可选。":draftPublish?"每个选中店铺将按设定条数从采集箱逐条上架；未配置 SKU 前缀的店铺不可选。":discountCheck?"选择目标店铺即可提交；自动修复自动延续、给未打折商品建活动并补足至少 3 条有效折扣活动。":erpLoss?"选择已配置 ERP 店铺名的目标店铺即可提交；确认全部亏本单并汇总当日累计 ≥ 5 单亏损的 Item ID 与状态。":infringeCheck?"选择已配置战斧店铺名的目标店铺即可提交；自动下载在线商品报表并比对共享侵权产品表。":unlistedAssign?"选择已配置战斧店铺名与产品类的店铺，设定最低可用库存后提交，系统自动排除侵权、在线已有和采集箱已有 SKU，全部自动批量分配。":adsAudit?"选择已配置战斧店铺名的店铺，选好统计周期与选填指标后提交；纯只读排查广告组、单品广告与全店推，不改动后台任何广告。":"每个合格 SKU 将分配到所有选中的店铺。";
    const note=document.querySelector("#bid-fields .bid-note");
    if(note)note.textContent="支持菲律宾、马来西亚、印度尼西亚、泰国、越南；竞价页面按实际显示语言识别控件。新竞价先处理，再按获胜状态和 Best 利润率检查退出条件。";
    const hint=document.querySelector(".shop-hint");
    if(hint)hint.textContent=draftPublish?"按店小秘店铺名筛选采集箱；自动上架需先在“店铺配置”填写对应 SKU 前缀。":discountCheck?"按店小秘店铺名筛选折扣活动；站点为越南时默认设置 34% OFF，其余站点默认 53% OFF。":erpLoss?"按「ERP 店铺名」在弗睿 ERP 筛选待检查订单；未配置 ERP 店铺名的店铺不可选。":infringeCheck?"按「战斧店铺名」与站点打开对应 Shopee 卖家中心下载商品报表；未配置战斧店铺名的店铺不可选。":unlistedAssign?"需在“店铺配置”中同时填写战斧店铺名与所属产品类；未配置的店铺不可选。":adsAudit?"按「战斧店铺名」与站点打开 Shopee Ads 排查进行中广告组、单品广告与全店推；未配置战斧店铺名的店铺不可选。":"店铺名称填写店小秘名称；竞价任务还需配置对应战斧店铺名及站点。商品链接认领/分配不区分站点。";
    renderShops();
  }
  async function submitBidTask(){const button=$("submit-batch"),result=$("form-result"),shop_ids=getSelectedShopIds(),minimum=Number($("bid-min-margin").value),exit=Number($("bid-exit-margin").value);result.hidden=true;if(!shop_ids.length)return showToast("至少选择一个已配置战斧店铺的店铺");if(!Number.isFinite(minimum)||minimum<0||minimum>=100)return showToast("参与竞价最低利润率必须在 0 到 100 之间（不含 100）");if(!Number.isFinite(exit)||exit<0||exit>100)return showToast("退出利润率必须在 0 到 100 之间");button.disabled=true;button.textContent="正在创建竞价任务…";try{const data=await request("/v1/bids/batches",{method:"POST",body:JSON.stringify({shop_ids,minimum_bid_margin_percent:minimum,exit_below_margin_percent:exit,require_sales:$("bid-require-sales").checked})});result.classList.remove("error");result.innerHTML='已提交 Shopee 竞价调整任务：<strong>'+data.tasks.length+'</strong> 个店铺；批次号 <code>'+esc(String(data.batch_id).slice(0,12))+'</code>。';result.hidden=false;await refresh();$("tasks").scrollIntoView({behavior:"smooth",block:"start"})}catch(error){result.classList.add("error");result.textContent="竞价任务提交失败："+error.message;result.hidden=false}finally{button.disabled=false;button.textContent="提交执行任务　→"}}
  async function submitDraftPublishTask(){const button=$("submit-batch"),result=$("form-result"),shop_ids=getSelectedShopIds(),publish_count=Number($("draft-publish-count").value),profit_margin_percent=Number($("draft-profit-margin").value);result.hidden=true;if(!shop_ids.length)return showToast("至少选择一个已配置 SKU 前缀的店铺");if(!Number.isInteger(publish_count)||publish_count<1||publish_count>100)return showToast("每店上架条数必须是 1 到 100 之间的整数");if(!Number.isFinite(profit_margin_percent)||profit_margin_percent<0||profit_margin_percent>95)return showToast("目标利润率必须在 0 到 95 之间");button.disabled=true;button.textContent="正在创建上架任务…";try{const data=await request("/v1/draft-publish/batches",{method:"POST",body:JSON.stringify({shop_ids,publish_count,profit_margin_percent})});result.classList.remove("error");result.innerHTML='已提交采集箱自动上架任务：<strong>'+data.tasks.length+'</strong> 个店铺（每店 '+publish_count+' 条，利润率 '+profit_margin_percent+'%）；批次号 <code>'+esc(String(data.batch_id).slice(0,12))+'</code>。';result.hidden=false;await refresh();$("tasks").scrollIntoView({behavior:"smooth",block:"start"})}catch(error){result.classList.add("error");result.textContent="采集箱上架任务提交失败："+error.message;result.hidden=false}finally{button.disabled=false;button.textContent="提交执行任务　→"}}
  async function submitDiscountCheckTask(){
    const button=$("submit-batch"),result=$("form-result"),shop_ids=getSelectedShopIds();
    const min_profit_margin=Number($("discount-min-margin")?.value);
    const target_profit_margin=Number($("discount-target-margin")?.value);
    result.hidden=true;
    if(!shop_ids.length)return showToast("至少选择一个目标店铺");
    if(!Number.isFinite(min_profit_margin)||min_profit_margin<0||min_profit_margin>95)return showToast("请填写 0–95 之间的筛选毛利率");
    if(!Number.isFinite(target_profit_margin)||target_profit_margin<0||target_profit_margin>95)return showToast("请填写 0–95 之间的目标毛利率");
    try{localStorage.setItem("ops_discount_min_margin",String(min_profit_margin));localStorage.setItem("ops_discount_target_margin",String(target_profit_margin))}catch{}
    button.disabled=true;button.textContent="正在创建折扣检查任务…";
    try{
      const data=await request("/v1/discount-check/batches",{method:"POST",body:JSON.stringify({shop_ids,min_profit_margin,target_profit_margin})});
      result.classList.remove("error");
      result.innerHTML='已提交检查店铺折扣任务：<strong>'+data.tasks.length+'</strong> 个店铺（毛利 &lt; '+esc(min_profit_margin)+'% → '+esc(target_profit_margin)+'%）；批次号 <code>'+esc(String(data.batch_id).slice(0,12))+'</code>。';
      result.hidden=false;await refresh();$("tasks").scrollIntoView({behavior:"smooth",block:"start"});
    }catch(error){
      result.classList.add("error");result.textContent="折扣检查任务提交失败："+error.message;result.hidden=false;
    }finally{
      button.disabled=false;button.textContent="提交执行任务　→";
    }
  }
  async function submitErpLossTask(){const button=$("submit-batch"),result=$("form-result"),shop_ids=getSelectedShopIds();result.hidden=true;if(!shop_ids.length)return showToast("至少选择一个已配置 ERP 店铺名的店铺");button.disabled=true;button.textContent="正在创建 ERP 亏损单任务…";try{const data=await request("/v1/erp-loss/batches",{method:"POST",body:JSON.stringify({shop_ids})});result.classList.remove("error");result.innerHTML='已提交 ERP 亏损单处理任务：<strong>'+data.tasks.length+'</strong> 个店铺；批次号 <code>'+esc(String(data.batch_id).slice(0,12))+'</code>。';result.hidden=false;await refresh();$("tasks").scrollIntoView({behavior:"smooth",block:"start"})}catch(error){result.classList.add("error");result.textContent="ERP 亏损单任务提交失败："+error.message;result.hidden=false}finally{button.disabled=false;button.textContent="提交执行任务　→"}}
  async function submitInfringementCheckTask(){const button=$("submit-batch"),result=$("form-result"),shop_ids=getSelectedShopIds();result.hidden=true;if(!shop_ids.length)return showToast("至少选择一个已配置战斧店铺名的店铺");button.disabled=true;button.textContent="正在创建侵权排查任务…";try{const data=await request("/v1/infringement-check/batches",{method:"POST",body:JSON.stringify({shop_ids})});result.classList.remove("error");result.innerHTML='已提交侵权商品排查任务：<strong>'+data.tasks.length+'</strong> 个店铺；批次号 <code>'+esc(String(data.batch_id).slice(0,12))+'</code>。';result.hidden=false;await refresh();$("tasks").scrollIntoView({behavior:"smooth",block:"start"})}catch(error){result.classList.add("error");result.textContent="侵权排查任务提交失败："+error.message;result.hidden=false}finally{button.disabled=false;button.textContent="提交执行任务　→"}}
  async function submitUnlistedAssignmentTask(){const button=$("submit-batch"),result=$("form-result"),shop_ids=getSelectedShopIds(),min_stock=Number($("unlisted-min-stock").value);result.hidden=true;if(!shop_ids.length)return showToast("至少选择一个已配置战斧店铺名与产品类的店铺");if(!Number.isInteger(min_stock)||min_stock<0||min_stock>1000000)return showToast("最低可用库存必须是 0 到 1000000 之间的整数");button.disabled=true;button.textContent="正在创建补全分配任务…";try{const data=await request("/v1/unlisted-assignment/batches",{method:"POST",body:JSON.stringify({shop_ids,min_stock})});result.classList.remove("error");result.innerHTML='已提交未上架商品补全分配任务：<strong>'+data.tasks.length+'</strong> 个店铺（最低可用库存 ≥ '+min_stock+'）；批次号 <code>'+esc(String(data.batch_id).slice(0,12))+'</code>。';result.hidden=false;await refresh();$("tasks").scrollIntoView({behavior:"smooth",block:"start"})}catch(error){result.classList.add("error");result.textContent="补全分配任务提交失败："+error.message;result.hidden=false}finally{button.disabled=false;button.textContent="提交执行任务　→"}}
  async function submitShopeeAdsAuditTask(){
    const button=$("submit-batch"),result=$("form-result"),shop_ids=getSelectedShopIds();
    const period=$("ads-audit-period").value||"past_30_days";
    result.hidden=true;
    if(!shop_ids.length)return showToast("至少选择一个已配置战斧店铺名的店铺");
    const fieldSpecs=[
      ["clicks","ads-filter-clicks-op","ads-filter-clicks-val","点击数"],
      ["ctr","ads-filter-ctr-op","ads-filter-ctr-val","点击率"],
      ["conversion_rate","ads-filter-cr-op","ads-filter-cr-val","转化率"],
      ["expense_usd","ads-filter-expense-op","ads-filter-expense-val","花费（USD）"],
      ["conversions","ads-filter-orders-op","ads-filter-orders-val","订单数"],
      ["roas","ads-filter-roas-op","ads-filter-roas-val","实际投产"],
    ];
    const filters={};
    for(const [key,opId,valId,label] of fieldSpecs){
      const raw=String($(valId).value||"").trim();
      if(!raw)continue;
      const num=Number(raw);
      if(!Number.isFinite(num)||num<0)return showToast(label+" 必须是大于等于 0 的有效数字");
      filters[key]={op:$(opId).value||"gte",value:num};
    }
    button.disabled=true;button.textContent="正在创建广告排查任务…";
    try{
      const data=await request("/v1/shopee-ads-audit/batches",{method:"POST",body:JSON.stringify({shop_ids,period,filters})});
      const periodLabel=period==="past_7_days"?"近 7 天":"近 30 天";
      result.classList.remove("error");
      result.innerHTML='已提交 Shopee 广告排查任务：<strong>'+data.tasks.length+'</strong> 个店铺（'+periodLabel+'）；批次号 <code>'+esc(String(data.batch_id).slice(0,12))+'</code>。';
      result.hidden=false;await refresh();$("tasks").scrollIntoView({behavior:"smooth",block:"start"});
    }catch(error){
      result.classList.add("error");result.textContent="Shopee 广告排查任务提交失败："+error.message;result.hidden=false;
    }finally{button.disabled=false;button.textContent="提交执行任务　→"}
  }
  $("task-type").addEventListener("change",updateTaskMode);document.querySelectorAll("[data-task-plan]").forEach(button=>button.addEventListener("click",()=>{$("task-type").value=button.dataset.taskPlan;document.querySelectorAll("[data-task-plan]").forEach(item=>{const active=item===button;item.classList.toggle("active",active);item.setAttribute("aria-pressed",String(active))});updateTaskMode()}));
  $("shop-select-all")?.addEventListener("click",()=>{
    const enabled=Array.from(document.querySelectorAll('#shop-list input[name="shop"]:not(:disabled)'));
    if(!enabled.length)return;
    const shouldSelectAll=!enabled.every(input=>input.checked);
    enabled.forEach(input=>{
      input.checked=shouldSelectAll;
      if(shouldSelectAll)selectedShopIds.add(String(input.value));
      else selectedShopIds.delete(String(input.value));
    });
    updateShopSelectAllState();
  });
  $("shop-select-clear")?.addEventListener("click",()=>{
    selectedShopIds.clear();
    document.querySelectorAll('#shop-list input[name="shop"]').forEach(input=>{input.checked=false});
    updateShopSelectAllState();
  });
  $("shop-group-pills")?.addEventListener("click",event=>{
    const btn=event.target.closest("[data-dispatch-group]");
    if(!btn)return;
    dispatchShopGroupFilter=btn.dataset.dispatchGroup||"__all__";
    renderShops();
  });
  $("shop-search-input")?.addEventListener("input",event=>{
    dispatchShopSearchQuery=event.target.value||"";
    renderShops();
  });
  $("shop-list").addEventListener("click",event=>{
    const pinBtn=event.target.closest("[data-pin-shop]");
    if(pinBtn){
      event.preventDefault();
      event.stopPropagation();
      toggleShopPin(pinBtn.dataset.pinShop);
    }
  });
  $("shop-list").addEventListener("change",event=>{
    if(event.target.matches('input[name="shop"]')){
      if(event.target.checked)selectedShopIds.add(String(event.target.value));
      else selectedShopIds.delete(String(event.target.value));
      updateShopSelectAllState();
    }
  });
  $("shop-config-group-pills")?.addEventListener("click",event=>{
    const btn=event.target.closest("[data-config-group]");
    if(!btn)return;
    configShopGroupFilter=btn.dataset.configGroup||"__all__";
    lastShopConfigHtml="";
    renderShopConfig();
  });
  $("shop-config-search")?.addEventListener("input",event=>{
    configShopSearchQuery=event.target.value||"";
    lastShopConfigHtml="";
    renderShopConfig();
  });
  $("shop-batch-group-add")?.addEventListener("click",()=>runBatchGroupAction("add"));
  $("shop-batch-group-remove")?.addEventListener("click",()=>runBatchGroupAction("remove"));
  $("shop-batch-clear")?.addEventListener("click",()=>{
    configCheckedShopIds.clear();
    lastShopConfigHtml="";
    renderShopConfig();
  });
  $("admin-alerts-hours")?.addEventListener("click",event=>{
    const btn=event.target.closest("[data-admin-hours]");
    if(!btn)return;
    adminFailedHours=Number(btn.dataset.adminHours)||24;
    loadAdminFailedTasks();
  });
  $("admin-alerts-owner-filter")?.addEventListener("change",event=>{adminFailedOwnerFilter=event.target.value||"";renderAdminFailedTasks()});
  $("admin-alerts-type-filter")?.addEventListener("change",event=>{adminFailedTypeFilter=event.target.value||"";renderAdminFailedTasks()});
  $("admin-alerts-search")?.addEventListener("input",event=>{adminFailedSearchQuery=event.target.value||"";renderAdminFailedTasks()});
  $("admin-alerts-refresh")?.addEventListener("click",()=>loadAdminFailedTasks());
  $("admin-alerts-copy-all")?.addEventListener("click",async event=>{
    const rows=getFilteredAdminFailedTasks();
    if(!rows.length)return showToast("当前没有可复制的异常任务");
    const lines=rows.map((t,i)=>`${i+1}. [${formatDate(t.finished_at||t.updated_at||t.created_at)}] 运营=${t.owner_email||t.owner_name} | 店铺=${t.shop_name}(${t.site||"?"}) | 任务=${taskTypeDisplay(t.task_type)} | 执行端=${t.worker_id||"—"} | 报错=${String(t.message||"").replace(/\s+/g," ").trim()}`);
    await copyTextReliable(lines.join("\n"),event.currentTarget,"已复制 "+rows.length+" 条异常汇总");
  });
  $("admin-alerts-list")?.addEventListener("click",async event=>{
    const copyBtn=event.target.closest("[data-admin-alert-copy]");
    if(copyBtn){
      const t=getFilteredAdminFailedTasks()[Number(copyBtn.dataset.adminAlertCopy)];
      if(!t)return;
      const text=`[${formatDate(t.finished_at||t.updated_at||t.created_at)}] 运营=${t.owner_email||t.owner_name} | 店铺=${t.shop_name}(${t.site||"?"}) | 任务=${taskTypeDisplay(t.task_type)} | 执行端=${t.worker_id||"—"}\n${t.message||""}`;
      await copyTextReliable(text,copyBtn,"已复制该条异常详情");
      return;
    }
    const detailBtn=event.target.closest("[data-admin-alert-detail]");
    if(detailBtn){
      const t=getFilteredAdminFailedTasks()[Number(detailBtn.dataset.adminAlertDetail)];
      if(!t)return;
      openResultDetails(t.id);
    }
  });
  $("shop-group-manage-open")?.addEventListener("click",openShopGroupManageDialog);
  $("shop-group-manage-close")?.addEventListener("click",()=>$("shop-group-manage-dialog")?.close());
  $("shop-group-manage-done")?.addEventListener("click",()=>$("shop-group-manage-dialog")?.close());
  $("shop-group-manage-list")?.addEventListener("click",event=>{
    if(manageGroupBusy)return;
    const renameBtn=event.target.closest("[data-group-rename-start]");
    if(renameBtn){manageGroupMode={type:"rename",group:renameBtn.dataset.groupRenameStart||""};renderShopGroupManageList();return}
    const delStart=event.target.closest("[data-group-delete-start]");
    if(delStart){manageGroupMode={type:"delete",group:delStart.dataset.groupDeleteStart||""};renderShopGroupManageList();return}
    const delConfirm=event.target.closest("[data-group-delete-confirm]");
    if(delConfirm){deleteShopGroupKeepShops(delConfirm.dataset.groupDeleteConfirm||"");return}
    if(event.target.closest("[data-group-cancel]")){manageGroupMode={type:"",group:""};renderShopGroupManageList()}
  });
  $("shop-group-manage-list")?.addEventListener("submit",event=>{
    const form=event.target.closest("[data-rename-group-form]");
    if(!form)return;
    event.preventDefault();
    if(manageGroupBusy)return;
    const inp=form.querySelector(".shop-group-rename-input");
    renameShopGroup(form.dataset.renameGroupForm||"",inp?.value||"");
  });
  $("shop-group-manage-list")?.addEventListener("keydown",event=>{
    if(event.key==="Escape"&&manageGroupMode.type){
      event.preventDefault();
      event.stopPropagation();
      manageGroupMode={type:"",group:""};
      renderShopGroupManageList();
    }
  });
  function addNewEditorGroup(){
    const inp=$("shop-group-new-input");if(!inp)return;
    const val=String(inp.value||"").trim().slice(0,30);
    if(!val)return showToast("请先输入分组名称");
    const cur=Array.from(document.querySelectorAll('#shop-group-picker input[name="shop-group-opt"]:checked')).map(n=>n.value);
    if(!editorDraftGroups.includes(val))editorDraftGroups.push(val);
    if(!cur.includes(val))cur.push(val);
    inp.value="";
    renderShopGroupEditor(cur);
  }
  $("shop-group-new-add")?.addEventListener("click",addNewEditorGroup);
  $("shop-group-new-input")?.addEventListener("keydown",event=>{
    if(event.key==="Enter"){event.preventDefault();addNewEditorGroup()}
  });
  updateTaskMode();
  $("shop-manage").addEventListener("click",()=>openShopEditor(null));$("shop-cancel").addEventListener("click",closeShopEditor);
  const SHOP_CSV_HEADERS=["店小秘店铺名","站点","SKU前缀","战斧店铺名","ERP店铺名","产品类","产品类2（选填）","产品类3（选填）"];
  const SITE_ALIAS_MAP={"菲律宾":"菲律宾","菲":"菲律宾","ph":"菲律宾","philippines":"菲律宾","马来西亚":"马来西亚","马来":"马来西亚","my":"马来西亚","malaysia":"马来西亚","印度尼西亚":"印度尼西亚","印尼":"印度尼西亚","id":"印度尼西亚","indonesia":"印度尼西亚","泰国":"泰国","泰":"泰国","th":"泰国","thailand":"泰国","越南":"越南","越":"越南","vn":"越南","vietnam":"越南"};
  function normalizeImportSite(raw){
    const text=String(raw||"").trim();
    if(!text)return "";
    return SITE_ALIAS_MAP[text.toLowerCase()]||SITE_ALIAS_MAP[text]||"";
  }
  function csvCell(value){
    const s=String(value??"");
    return /[",\r\n]/.test(s)?'"'+s.replace(/"/g,'""')+'"':s;
  }
  function triggerCsvDownload(filename,rows){
    const content="\uFEFF"+rows.map(r=>r.map(csvCell).join(",")).join("\r\n")+"\r\n";
    const blob=new Blob([content],{type:"text/csv;charset=utf-8"});
    const url=URL.createObjectURL(blob);
    const a=document.createElement("a");a.href=url;a.download=filename;document.body.append(a);a.click();a.remove();
    setTimeout(()=>URL.revokeObjectURL(url),4000);
  }
  function downloadShopTemplate(){
    if(!IS_CLOUD_MODE){
      const a=document.createElement("a");
      a.href="/v1/shops/import-template.xlsx?_t="+Date.now();
      a.download="店铺批量导入模板.xlsx";
      document.body.append(a);a.click();a.remove();
      return;
    }
    const sampleCat=productCategories.length?productCategories[0].name:"菲律宾家居";
    triggerCsvDownload("店铺批量导入模板.csv",[
      SHOP_CSV_HEADERS,
      ["示例店铺-填写时可删除此行","菲律宾","AB1","ls7r_ulxtk","一组科捷菲律宾-ls7r_ulxtk",sampleCat,"",""],
    ]);
    showToast("已开始下载「店铺批量导入模板.csv」（可用 Excel 打开填写）");
  }
  function exportCurrentShopsCsv(){
    if(!shops.length)return showToast("当前还没有可导出的店铺配置");
    const stamp=new Date().toISOString().slice(0,10);
    const rows=[SHOP_CSV_HEADERS,...shops.map(s=>[s.name||"",s.site||"菲律宾",s.sku_prefix||"",s.zhanfu_name||"",s.erp_name||"",Array.isArray(s.product_categories)?s.product_categories.join("、"):""])];
    triggerCsvDownload("店铺配置导出_"+stamp+".csv",rows);
    if(IS_CLOUD_MODE)showToast("已导出 "+shops.length+" 个店铺配置（CSV 表格）");
  }
  function parseDelimitedTable(text){
    const clean=String(text||"").replace(/^\uFEFF/,"").replace(/\r\n/g,"\n").replace(/\r/g,"\n");
    const firstNonEmpty=clean.split("\n").find(line=>line.trim());
    if(!firstNonEmpty)return [];
    const delimiter=firstNonEmpty.includes("\t")?"\t":",";
    const rows=[];let row=[],cell="",inQuotes=false;
    for(let i=0;i<clean.length;i++){
      const ch=clean[i];
      if(inQuotes){
        if(ch==='"'){if(clean[i+1]==='"'){cell+='"';i++}else inQuotes=false}
        else cell+=ch;
      }else if(ch==='"'&&!cell){inQuotes=true}
      else if(ch===delimiter){row.push(cell.trim());cell=""}
      else if(ch==="\n"){row.push(cell.trim());if(row.some(Boolean))rows.push(row);row=[];cell=""}
      else cell+=ch;
    }
    row.push(cell.trim());
    if(row.some(Boolean))rows.push(row);
    return rows;
  }
  function detectShopColumnMap(headerRow){
    const map={name:-1,site:-1,sku_prefix:-1,zhanfu_name:-1,erp_name:-1,product_category_cols:[]};
    headerRow.forEach((raw,idx)=>{
      const k=String(raw||"").replace(/\s+/g,"").replace(/[（(][^）)]*[）)]/g,"").toLowerCase();
      if(map.name<0&&/^(店小秘店铺名|店小秘店铺名称|店铺名称|店铺名|name|shop_name)$/.test(k))map.name=idx;
      else if(map.site<0&&/^(站点|国家|site)$/.test(k))map.site=idx;
      else if(map.sku_prefix<0&&/^(sku前缀|前缀|货号前缀|sku_prefix|prefix)$/.test(k))map.sku_prefix=idx;
      else if(map.zhanfu_name<0&&/^(战斧店铺名|对应战斧店铺名|战斧名称|战斧名|zhanfu_name|zhanfu)$/.test(k))map.zhanfu_name=idx;
      else if(map.erp_name<0&&/^(erp店铺名|erp名称|erp|erp_name)$/.test(k))map.erp_name=idx;
      else if(/^(产品类|产品类目|类目|所属产品类|product_categories|category)\d*$/.test(k))map.product_category_cols.push(idx);
    });
    const matched=(map.name>=0?1:0)+(map.site>=0?1:0)+(map.sku_prefix>=0?1:0)+(map.zhanfu_name>=0?1:0)+(map.erp_name>=0?1:0)+(map.product_category_cols.length?1:0);
    return matched>=2?map:null;
  }
  let parsedShopImportItems=[];
  function renderShopImportPreview(){
    const raw=$("shop-import-paste").value, preview=$("shop-import-preview"), confirmBtn=$("shop-import-confirm"), fb=$("shop-import-feedback");
    fb.className="login-feedback";fb.textContent="";
    const rows=parseDelimitedTable(raw);
    if(!rows.length){parsedShopImportItems=[];preview.hidden=true;confirmBtn.disabled=true;return}
    const detected=detectShopColumnMap(rows[0]);
    const colMap=detected||{name:0,site:1,sku_prefix:2,zhanfu_name:3,erp_name:4,product_category_cols:[5,6,7]};
    const dataRows=detected?rows.slice(1):rows;
    const keepExisting=$("shop-import-keep-existing").checked;
    const existingByName=new Map(shops.map(s=>[String(s.name||"").trim(),s]));
    const allowedCatNames=new Set(productCategories.map(c=>String(c.name||"").trim()).filter(Boolean));
    const items=[], seenNames=new Set();
    dataRows.forEach((cols,idx)=>{
      const lineNo=idx+(detected?2:1);
      const get=i=>i>=0&&i<cols.length?String(cols[i]||"").trim():"";
      const name=get(colMap.name), rawSite=get(colMap.site), rawPrefix=get(colMap.sku_prefix), rawZhanfu=get(colMap.zhanfu_name), rawErp=get(colMap.erp_name);
      const rawCatParts=(colMap.product_category_cols||[]).map(cIdx=>get(cIdx)).filter(Boolean);
      const rawCats=rawCatParts.join("、");
      if(!name||name.startsWith("示例")){
        if(name.startsWith("示例"))return;
        items.push({lineNo,valid:false,mode:"error",name:"（空）",site:rawSite,sku_prefix:rawPrefix,zhanfu_name:rawZhanfu,erp_name:rawErp,product_categories:[],error:"缺少店小秘店铺名"});
        return;
      }
      if(name.length>120){items.push({lineNo,valid:false,mode:"error",name,site:rawSite,sku_prefix:rawPrefix,zhanfu_name:rawZhanfu,erp_name:rawErp,product_categories:[],error:"店铺名超过 120 字符"});return}
      const existing=existingByName.get(name);
      const normSite=rawSite?normalizeImportSite(rawSite):(existing&&keepExisting?(existing.site||"菲律宾"):"菲律宾");
      if(rawSite&&!normSite){items.push({lineNo,valid:false,mode:"error",name,site:rawSite,sku_prefix:rawPrefix,zhanfu_name:rawZhanfu,erp_name:rawErp,product_categories:[],error:"不支持的站点「"+rawSite+"」"});return}
      const sku_prefix=(!rawPrefix&&existing&&keepExisting)?(existing.sku_prefix||""):rawPrefix;
      const zhanfu_name=(!rawZhanfu&&existing&&keepExisting)?(existing.zhanfu_name||""):rawZhanfu;
      const erp_name=(!rawErp&&existing&&keepExisting)?(existing.erp_name||""):rawErp;
      const parsedCats=rawCats?Array.from(new Set(rawCats.split(/[、,，;；/]+/).map(s=>s.trim()).filter(Boolean))):[];
      if(parsedCats.length&&allowedCatNames.size){
        const invalidCats=parsedCats.filter(c=>!allowedCatNames.has(c));
        if(invalidCats.length){
          items.push({lineNo,valid:false,mode:"error",name,site:normSite||"菲律宾",sku_prefix,zhanfu_name,erp_name,product_categories:parsedCats,error:"产品类无效：「"+invalidCats.join("、")+"」（请使用模板下拉选项中的标准名称）"});
          return;
        }
      }
      const product_categories=(!rawCats&&existing&&keepExisting)?(Array.isArray(existing.product_categories)?existing.product_categories:[]):parsedCats;
      if(sku_prefix.length>40){items.push({lineNo,valid:false,mode:"error",name,site:normSite,sku_prefix,zhanfu_name,erp_name,product_categories,error:"SKU 前缀超过 40 字符"});return}
      const isDup=seenNames.has(name);seenNames.add(name);
      items.push({lineNo,valid:true,mode:existing?"update":"create",isDup,name,site:normSite||"菲律宾",sku_prefix,zhanfu_name,erp_name,product_categories,error:""});
    });
    parsedShopImportItems=items;
    const validItems=items.filter(x=>x.valid), createN=validItems.filter(x=>x.mode==="create").length, updateN=validItems.filter(x=>x.mode==="update").length, errN=items.length-validItems.length;
    preview.innerHTML='<div class="shop-import-summary"><span>解析共 '+items.length+' 行</span><span class="result-inline-pill ok">新增 '+createN+'</span><span class="result-inline-pill info">更新 '+updateN+'</span>'+(errN?'<span class="result-inline-pill err">异常跳过 '+errN+'</span>':'')+'</div><div class="shop-import-table-wrap"><table class="result-table"><thead><tr><th>行</th><th>操作</th><th>店小秘店铺名</th><th>站点</th><th>SKU 前缀</th><th>战斧店铺名</th><th>ERP 店铺名</th><th>产品类</th></tr></thead><tbody>'+items.map(it=>'<tr><td>'+it.lineNo+'</td><td>'+(it.valid?'<span class="result-inline-pill '+(it.mode==="create"?"ok":"info")+'">'+(it.mode==="create"?"新增":"更新")+'</span>':'<span class="result-inline-pill err">跳过</span>')+'</td><td>'+esc(it.name)+(it.error?'<div style="color:#c42828;font-size:11px">'+esc(it.error)+'</div>':'')+'</td><td>'+esc(it.site||"—")+'</td><td>'+esc(it.sku_prefix||"—")+'</td><td>'+esc(it.zhanfu_name||"—")+'</td><td>'+esc(it.erp_name||"—")+'</td><td>'+esc((it.product_categories||[]).join("、")||"—")+'</td></tr>').join("")+'</tbody></table></div>';
    preview.hidden=false;
    confirmBtn.disabled=!validItems.length;
    confirmBtn.textContent=validItems.length?"确认导入 "+validItems.length+" 个店铺":"确认批量导入";
  }
  $("shop-download-tpl")?.addEventListener("click",downloadShopTemplate);
  $("shop-import-dl-tpl")?.addEventListener("click",downloadShopTemplate);
  $("shop-export-csv")?.addEventListener("click",exportCurrentShopsCsv);
  $("shop-import-copy-tpl")?.addEventListener("click",async event=>{
    const tsv=[SHOP_CSV_HEADERS.join("\t"),"ls7r_ulxtk菲律宾本土号\t菲律宾\tAB1\tls7r_ulxtk\t一组科捷菲律宾-ls7r_ulxtk"].join("\n");
    await copyTextReliable(tsv,event.currentTarget,"已复制 Excel 表头与示例行，可直接粘贴到 Excel A1 单元格");
  });
  $("shop-import-open")?.addEventListener("click",()=>{
    $("shop-import-paste").value="";$("shop-import-file").value="";$("shop-import-preview").hidden=true;$("shop-import-feedback").textContent="";$("shop-import-confirm").disabled=true;$("shop-import-confirm").textContent="确认批量导入";parsedShopImportItems=[];
    $("shop-import-dialog").showModal();
  });
  $("shop-import-close")?.addEventListener("click",()=>$("shop-import-dialog").close());
  $("shop-import-cancel")?.addEventListener("click",()=>$("shop-import-dialog").close());
  $("shop-import-dialog")?.addEventListener("click",e=>{if(e.target===$("shop-import-dialog"))$("shop-import-dialog").close()});
  $("shop-import-paste")?.addEventListener("input",renderShopImportPreview);
  $("shop-import-keep-existing")?.addEventListener("change",renderShopImportPreview);
  function arrayBufferToBase64(buffer){
    const bytes=new Uint8Array(buffer);
    let binary="", chunk=0x8000;
    for(let i=0;i<bytes.length;i+=chunk){
      binary+=String.fromCharCode.apply(null,bytes.subarray(i,i+chunk));
    }
    return btoa(binary);
  }
  $("shop-import-file")?.addEventListener("change",async e=>{
    const file=e.target.files&&e.target.files[0];if(!file)return;
    const fb=$("shop-import-feedback");
    if(fb){fb.className="login-feedback";fb.textContent="正在读取文件："+file.name+"…"}
    try{
      const buf=await file.arrayBuffer();
      if(/\.xlsx$/i.test(file.name||"")){
        if(IS_CLOUD_MODE){showToast("手机网页端暂不支持直接上传 .xlsx，请直接复制 Excel 表格内容粘贴到下方输入框");return}
        const data=await request("/v1/shops/parse-xlsx",{method:"POST",body:JSON.stringify({filename:file.name,content_base64:arrayBufferToBase64(buf)})});
        const rows=Array.isArray(data?.rows)?data.rows:[];
        $("shop-import-paste").value=rows.map(r=>r.map(v=>String(v??"").replace(/[\t\r\n]+/g," ")).join("\t")).join("\n");
        if(fb){fb.className="login-feedback";fb.textContent=""}
        renderShopImportPreview();
        return;
      }
      let text=new TextDecoder("utf-8").decode(buf);
      if(text.includes("\uFFFD")){try{text=new TextDecoder("gb18030").decode(buf)}catch{}}
      $("shop-import-paste").value=text;
      if(fb){fb.className="login-feedback";fb.textContent=""}
      renderShopImportPreview();
    }catch(err){
      const msg="读取导入文件失败："+(err?.message||err)+"（也可直接在 Excel/WPS 中复制内容粘贴到下方输入框）";
      if(fb){fb.className="login-feedback error";fb.textContent=msg}
      showToast(msg);
    }finally{
      e.target.value="";
    }
  });
  $("shop-import-confirm")?.addEventListener("click",async()=>{
    const valid=parsedShopImportItems.filter(x=>x.valid);
    if(!valid.length)return;
    const btn=$("shop-import-confirm"), fb=$("shop-import-feedback");
    btn.disabled=true;fb.className="login-feedback";
    let okCount=0;const failed=[];
    try{
      for(let i=0;i<valid.length;i++){
        const item=valid[i];
        btn.textContent="正在导入 "+(i+1)+"/"+valid.length+"…";
        fb.textContent="正在保存："+item.name+"（"+(i+1)+"/"+valid.length+"）";
        try{
          await request("/v1/shops",{method:"POST",body:JSON.stringify({name:item.name,zhanfu_name:item.zhanfu_name,site:item.site,erp_name:item.erp_name,sku_prefix:item.sku_prefix,product_categories:item.product_categories||[]})});
          okCount++;
        }catch(err){failed.push(item.name+"："+err.message)}
      }
      await refresh();
      if(failed.length){
        fb.className="login-feedback error";
        fb.textContent="成功导入 "+okCount+" 个，失败 "+failed.length+" 个："+failed.slice(0,4).join("；");
        btn.disabled=false;btn.textContent="重新导入";
      }else{
        $("shop-import-dialog").close();
        showToast("已成功批量导入 "+okCount+" 个店铺配置");
      }
    }catch(err){
      fb.className="login-feedback error";fb.textContent="导入中止："+err.message;
      btn.disabled=false;btn.textContent="确认批量导入";
    }
  });$("delete-shop-close").addEventListener("click",()=>{if(!deleteInFlight)$("delete-shop-dialog").close()});$("delete-shop-cancel").addEventListener("click",()=>{if(!deleteInFlight)$("delete-shop-dialog").close()});const deleteShopDialog=$("delete-shop-dialog");deleteShopDialog.addEventListener("close",()=>{deletingShop=null;deleteInFlight=false;deleteShopDialog.dataset.shopId="";if(refreshPending){refreshPending=false;refresh()}});deleteShopDialog.addEventListener("click",async event=>{if(!event.target.closest("#delete-shop-confirm"))return;const shop=deletingShop||shops.find(item=>String(item.id)===deleteShopDialog.dataset.shopId);const button=$("delete-shop-confirm"),cancelBtn=$("delete-shop-cancel"),closeBtn=$("delete-shop-close"),errorNode=$("delete-shop-error");if(!shop){errorNode.textContent="店铺信息已失效，请关闭后重新操作。";return}if(deleteInFlight)return;deletingShop=shop;deleteInFlight=true;button.disabled=true;if(cancelBtn)cancelBtn.disabled=true;if(closeBtn)closeBtn.disabled=true;button.textContent="正在删除…";errorNode.textContent="正在提交删除请求…";try{await request("/v1/shops/"+encodeURIComponent(shop.id),{method:"DELETE"});deleteInFlight=false;if(cancelBtn)cancelBtn.disabled=false;if(closeBtn)closeBtn.disabled=false;deleteShopDialog.close();await refresh();showToast("店铺及其历史任务已删除")}catch(error){deleteInFlight=false;if(cancelBtn)cancelBtn.disabled=false;if(closeBtn)closeBtn.disabled=false;if(deleteShopDialog.open){errorNode.textContent=error.message;button.disabled=false;button.textContent="删除店铺"}else showToast(error.message)}});$("shop-config-list").addEventListener("change",event=>{
    if(event.target.id==="shop-config-check-all"){
      const visibleShops=filterShopsByGroupAndQuery(configShopGroupFilter,configShopSearchQuery);
      if(event.target.checked)visibleShops.forEach(s=>configCheckedShopIds.add(String(s.id)));
      else visibleShops.forEach(s=>configCheckedShopIds.delete(String(s.id)));
      lastShopConfigHtml="";
      renderShopConfig();
      return;
    }
    if(event.target.matches("[data-config-shop-check]")){
      const id=String(event.target.dataset.configShopCheck||"");
      if(event.target.checked)configCheckedShopIds.add(id);
      else configCheckedShopIds.delete(id);
      lastShopConfigHtml="";
      renderShopConfig();
    }
  });
  $("shop-config-list").addEventListener("click",async event=>{
    const pinBtn=event.target.closest("[data-pin-shop]");
    if(pinBtn){toggleShopPin(pinBtn.dataset.pinShop);return}
    const edit=event.target.closest("[data-edit-shop]"),remove=event.target.closest("[data-delete-shop]");
    if(edit){const shop=shops.find(item=>String(item.id)===edit.dataset.editShop);if(shop)openShopEditor(shop);return}
    if(remove){const shop=shops.find(item=>String(item.id)===remove.dataset.deleteShop);if(shop)openShopDeleteDialog(shop)}
  });
  $("shop-save").addEventListener("click",async()=>{
    const name=$("shop-name").value.trim(),zhanfu_name=$("shop-zhanfu-name").value.trim(),sku_prefix=$("shop-sku-prefix").value.trim(),product_categories=Array.from(document.querySelectorAll('#shop-cat-picker input[name="shop-cat"]:checked')).map(n=>n.value),is_pinned=Boolean($("shop-is-pinned")?.checked),shop_groups=Array.from(document.querySelectorAll('#shop-group-picker input[name="shop-group-opt"]:checked')).map(n=>n.value),isEditing=Boolean(editingShopId);
    const pendingGroup=String($("shop-group-new-input")?.value||"").trim().slice(0,30);
    if(pendingGroup&&!shop_groups.includes(pendingGroup))shop_groups.push(pendingGroup);
    if(!name)return showToast("请填写店小秘店铺名称");
    const path=isEditing?"/v1/shops/"+encodeURIComponent(editingShopId):"/v1/shops";
    try{
      await request(path,{method:"POST",body:JSON.stringify({name,zhanfu_name,site:$("shop-site").value,erp_name:$("shop-erp-name").value.trim(),sku_prefix,product_categories,is_pinned,shop_groups})});
      closeShopEditor();lastShopConfigHtml="";await refresh();showToast(isEditing?"店铺配置已更新":"店铺映射已保存");
    }catch(error){showToast(error.message)}
  });
  document.querySelectorAll("[data-view-link]").forEach(link=>link.addEventListener("click",()=>{const view=link.dataset.viewLink;document.body.dataset.view=view;$("shop-config").hidden=view!=="shops";document.querySelectorAll("[data-view-link]").forEach(item=>item.classList.toggle("active",item.dataset.viewLink===view));const title=document.querySelector(".topbar h1");if(title)title.textContent=view==="shops"?"管理运营店铺配置":view==="history"?"任务执行记录":"把重复操作，交给执行端";if(view==="shops")renderShopConfig()}));  $("batch-form").addEventListener("submit",async event=>{
    event.preventDefault();
    if(!$("task-type").value)return showToast("请先选择运营计划");if($("task-type").value==="shopee_bid_adjustment"){await submitBidTask();return}if($("task-type").value==="draft_box_publish"){await submitDraftPublishTask();return}if($("task-type").value==="shop_discount_check"){await submitDiscountCheckTask();return}if($("task-type").value==="erp_loss_order"){await submitErpLossTask();return}if($("task-type").value==="infringement_check"){await submitInfringementCheckTask();return}if($("task-type").value==="unlisted_product_assignment"){await submitUnlistedAssignmentTask();return}if($("task-type").value==="shopee_ads_audit"){await submitShopeeAdsAuditTask();return}
    const button=$("submit-batch"),result=$("form-result"),rawSkus=$("sku-input").value.split(/[\s,，;；]+/).map(value=>value.trim()).filter(Boolean),shop_ids=getSelectedShopIds();
    const skus=Array.from(new Set(rawSkus.map(value=>value.toUpperCase()))),eligible=skus.filter(sku=>sku.endsWith("1")||sku.endsWith("00")),ignored=skus.length-eligible.length,duplicates=rawSkus.length-skus.length,chunkSize=500;
    result.hidden=true;
    if(!skus.length)return showToast("请填写 SKU");
    if(!eligible.length)return showToast("没有以 1 或 00 结尾的 SKU");
    if(!shop_ids.length)return showToast("至少选择一个目标店铺");
    const chunks=[];for(let index=0;index<eligible.length;index+=chunkSize)chunks.push(eligible.slice(index,index+chunkSize));
    button.disabled=true;button.textContent=chunks.length>1?`正在提交第 1/${chunks.length} 批…`:"正在提交…";
    const created=[];
    try{
      for(let index=0;index<chunks.length;index++){
        button.textContent=chunks.length>1?`正在提交第 ${index+1}/${chunks.length} 批…`:"正在提交…";
        const data=await request("/v1/batches",{method:"POST",body:JSON.stringify({skus:chunks[index],shop_ids})});
        created.push(data);
      }
      const totalTasks=created.reduce((sum,batch)=>sum+batch.tasks.length,0);
      const batchLabels=created.map(batch=>'<code>'+esc(batch.batch_id.slice(0,12))+'</code>').join("、");
      result.classList.remove("error");
      result.innerHTML='已提交 <strong>'+totalTasks+'</strong> 个 SKU × 店铺任务；共 '+created.length+' 个批次；筛除 '+ignored+' 个不以 1/00 结尾的 SKU，去重 '+duplicates+' 项。批次号：'+batchLabels;
      result.hidden=false;$("sku-input").value="";await refresh();$("tasks").scrollIntoView({behavior:"smooth",block:"start"});
    }catch(error){
      result.classList.add("error");
      const completed=created.length,labels=created.map(batch=>batch.batch_id.slice(0,12)).join("、"),totalTasks=created.reduce((sum,batch)=>sum+batch.tasks.length,0);
      result.textContent=completed===chunks.length?`已成功提交全部 ${completed} 批（${totalTasks} 个 SKU × 店铺任务），但刷新状态失败：${error.message}`:completed?`提交中断：已成功提交 ${completed}/${chunks.length} 批（${totalTasks} 个 SKU × 店铺任务，批次 ${labels}）；其余未提交。请不要重复提交整份清单，以免重复创建任务。原因：${error.message}`:`提交失败，云端批次状态可能尚未同步；请先查看批次列表，避免重复提交。原因：${error.message}`;
      result.hidden=false;
      if(completed)refresh().catch(()=>{});
    }finally{button.disabled=false;button.textContent="提交执行任务　→"}
  });
  document.addEventListener("click",async event=>{
    const batchCtrl=event.target.closest("button[data-batch-action]");
    if(batchCtrl){
      event.stopPropagation();
      const action=batchCtrl.dataset.batchAction, bid=batchCtrl.dataset.targetBatchId, hasRunning=batchCtrl.dataset.hasRunning==="1";
      const runNow=async()=>{batchCtrl.disabled=true;try{await executeControlAction("batch",bid,action)}catch(error){showToast("操作失败："+error.message)}finally{batchCtrl.disabled=false}};
      if(action==="cancel"){
        openConfirmActionDialog("确认取消整批任务",hasRunning?"该批次包含正在执行中的任务，取消后会立即强停执行端当前操作，并取消剩余排队/暂停任务。确定继续吗？":"确定取消该批次中所有未完成的任务吗？取消后无法恢复。","确定取消批次",runNow);
      }else{await runNow()}
      return;
    }
    const taskCtrl=event.target.closest("button[data-task-action]");
    if(taskCtrl){
      event.stopPropagation();
      const action=taskCtrl.dataset.taskAction, tid=taskCtrl.dataset.targetTaskId, isRunning=taskCtrl.dataset.isRunning==="1";
      const runNow=async()=>{taskCtrl.disabled=true;try{await executeControlAction("task",tid,action)}catch(error){showToast("操作失败："+error.message)}finally{taskCtrl.disabled=false}};
      if(action==="cancel"){
        openConfirmActionDialog(isRunning?"确认立即强停并取消":"确认取消单条任务",isRunning?"该任务正在执行中，点击确定后会立即强停当前 Ego / 战斧操作并标为「已取消」。确定取消吗？":"确定取消这条未执行的任务吗？取消后无法恢复。",isRunning?"立即强停并取消":"确定取消",runNow);
      }else{await runNow()}
      return;
    }
    const dayBtn=event.target.closest("button[data-history-day]");if(dayBtn){historyDayFilter=dayBtn.dataset.historyDay||"all";renderTasks();return}
    const resultButton=event.target.closest("button[data-result-detail-id]");if(resultButton){event.stopPropagation();openResultDetails(resultButton.dataset.resultDetailId);return}
    const button=event.target.closest("button[data-batch-id]");if(button)openBatchDetails(button.dataset.batchId);
  });
  $("confirm-action-close")?.addEventListener("click",()=>{pendingConfirmAction=null;$("confirm-action-dialog").close()});
  $("confirm-action-cancel")?.addEventListener("click",()=>{pendingConfirmAction=null;$("confirm-action-dialog").close()});
  $("confirm-action-dialog")?.addEventListener("click",event=>{if(event.target===$("confirm-action-dialog")){pendingConfirmAction=null;$("confirm-action-dialog").close()}});
  $("confirm-action-ok")?.addEventListener("click",async()=>{const fn=pendingConfirmAction;pendingConfirmAction=null;$("confirm-action-dialog").close();if(fn)await fn()});
  $("batch-detail-stats").addEventListener("click",event=>{const button=event.target.closest("button[data-batch-filter]");if(!button)return;const dialog=$("batch-detail-dialog"),batch=batches.find(item=>item.batch_id===dialog.dataset.batchId);if(!dialog.open||!batch)return;const nextFilter=button.dataset.batchFilter;batchStatusFilter=nextFilter==="all"||batchStatusFilter===nextFilter?"":nextFilter;renderBatchDetails(batch)});
  $("batch-detail-close").addEventListener("click",()=>$("batch-detail-dialog").close());$("batch-detail-dialog").addEventListener("click",event=>{if(event.target===$("batch-detail-dialog"))$("batch-detail-dialog").close()});$("refresh-now").addEventListener("click",refresh);try{const dm=localStorage.getItem("ops_discount_min_margin"),dt=localStorage.getItem("ops_discount_target_margin");if(dm!==null&&$("discount-min-margin"))$("discount-min-margin").value=dm;if(dt!==null&&$("discount-target-margin"))$("discount-target-margin").value=dt}catch{}setupWorkbench();renderHome();loadStartupStatus();checkLogin();
  $("result-detail-close").addEventListener("click",()=> $("result-detail-dialog").close());
  $("result-detail-done").addEventListener("click",()=> $("result-detail-dialog").close());
  $("result-detail-dialog").addEventListener("click",async event=>{
    const dialog=$("result-detail-dialog");
    if(event.target===dialog){dialog.close();return}
    const tabBtn=event.target.closest("[data-result-tab]");
    if(tabBtn){
      const task=tasks.find(item=>String(item.id)===String(dialog.dataset.taskId||""));
      if(task){
        const nextTab=tabBtn.dataset.resultTab||"";
        const rich=renderRichResultBody(task,nextTab,"");
        $("result-detail-rich").innerHTML=rich.html;
        dialog.dataset.activeTab=rich.activeTab||nextTab;
      }
      return;
    }
    const copyBtn=event.target.closest("[data-copy-text]");
    if(copyBtn){
      const text=copyBtn.dataset.copyText||"";
      const isTable=copyBtn.dataset.copyKind==="table";
      const lineCount=text.split("\n").length;
      const msg=isTable?("已复制全部 "+Math.max(0,lineCount-1)+" 条结果，可直接粘贴到 Excel"):(text.includes("\n")?"已复制全部 "+lineCount+" 条编号":"已复制："+text);
      await copyTextReliable(text,copyBtn,msg);
    }
  });
  $("result-detail-dialog").addEventListener("input",event=>{
    const filterInput=event.target.closest("[data-result-filter]");
    if(!filterInput)return;
    const dialog=$("result-detail-dialog"), task=tasks.find(item=>String(item.id)===String(dialog.dataset.taskId||""));
    if(!task)return;
    const q=filterInput.value, pos=filterInput.selectionStart;
    const rich=renderRichResultBody(task,dialog.dataset.activeTab||"",q);
    $("result-detail-rich").innerHTML=rich.html;
    const nextInput=$("result-detail-rich").querySelector("[data-result-filter]");
    if(nextInput){nextInput.focus();if(pos!=null)nextInput.setSelectionRange(pos,pos)}
  });
  $("result-detail-copy").addEventListener("click",async event=>{
    await copyTextReliable($("result-detail-dialog").dataset.message||"",event.currentTarget,"全部结果详情已复制");
  });
})();



