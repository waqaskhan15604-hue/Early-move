(() => {
"use strict";

const API = "https://api.binance.com";
const CFG = {
  maxMarkets: 100,
  minQuoteVolume: 3000000,
  historyDays: 30,
  minSamples: 25,
  minWinRate: 58,
  minAverageNet: 0.05,
  maxSpreadPct: 0.15,
  refreshMs: 30000,
  concurrency: 2
};

const state = {
  markets: new Map(),
  feeSidePct: 0.10,
  slippageSidePct: 0.05,
  busy: false,
  socket: null,
  refreshTimer: null,
  lastRefresh: 0
};

const $ = id => document.getElementById(id);
const n = x => Number.isFinite(Number(x)) ? Number(x) : 0;
const pct = (a,b) => b ? (a/b-1)*100 : 0;
const sleep = ms => new Promise(resolve => setTimeout(resolve,ms));

function status(message, live=false) {
  $("status").textContent = message;
  $("dot").classList.toggle("live", live);
}

async function getJSON(url) {
  const response = await fetch(url);
  if (!response.ok) throw new Error(`Binance request failed (${response.status})`);
  return response.json();
}

function candleFromKline(k) {
  return {
    time:n(k[0]), open:n(k[1]), high:n(k[2]), low:n(k[3]),
    close:n(k[4]), volume:n(k[5]), closeTime:n(k[6]), quoteVolume:n(k[7])
  };
}

async function loadUniverse() {
  const tickers = await getJSON(`${API}/api/v3/ticker/24hr`);
  return tickers
    .filter(t => t.symbol.endsWith("USDT") && n(t.quoteVolume) >= CFG.minQuoteVolume)
    .sort((a,b) => n(b.quoteVolume)-n(a.quoteVolume))
    .slice(0,CFG.maxMarkets);
}

async function fetchHistory(symbol) {
  const end = Date.now();
  const start = end - CFG.historyDays*24*60*60*1000;
  const candles = [];
  let cursor = start;
  let guard = 0;

  while (cursor < end && guard++ < 12) {
    const url = `${API}/api/v3/klines?symbol=${symbol}&interval=5m&startTime=${cursor}&endTime=${end}&limit=1000`;
    const batch = await getJSON(url);
    if (!Array.isArray(batch) || !batch.length) break;
    candles.push(...batch.map(candleFromKline));
    const next = n(batch[batch.length-1][6])+1;
    if (next <= cursor) break;
    cursor = next;
    if (batch.length < 1000) break;
    await sleep(200);
  }

  const unique = new Map(candles.map(c => [c.time,c]));
  return [...unique.values()].sort((a,b)=>a.time-b.time)
    .filter(c => c.closeTime < Date.now()-500);
}

function rsiAt(candles, index, period=14) {
  if (index < period) return 50;
  let gains=0, losses=0;
  for(let i=index-period+1;i<=index;i++){
    const d=candles[i].close-candles[i-1].close;
    if(d>0) gains+=d; else losses-=d;
  }
  if(losses===0) return 100;
  const rs=(gains/period)/(losses/period);
  return 100-100/(1+rs);
}

function featuresAt(candles, i) {
  if(i<22 || i>=candles.length) return null;
  const c=candles[i], prev=candles[i-1];
  const range=Math.max(c.high-c.low,c.close*0.000001);
  const body=(c.close-c.open)/c.open*100;
  const rangePct=range/c.close*100;
  const closeLocation=(c.close-c.low)/range;
  const avgVol=candles.slice(i-20,i).reduce((s,x)=>s+x.quoteVolume,0)/20;
  const volumeRatio=avgVol ? c.quoteVolume/avgVol : 1;
  const momentum3=pct(c.close,candles[i-3].close);
  const momentum6=pct(c.close,candles[i-6].close);
  const rsi=rsiAt(candles,i);
  const prevBody=(prev.close-prev.open)/prev.open*100;
  return [body,rangePct,Math.log(Math.max(volumeRatio,0.05)),momentum3,momentum6,(rsi-50)/10,closeLocation-0.5,prevBody];
}

function standardize(vectors) {
  const dims=vectors[0].length, means=[], stds=[];
  for(let d=0;d<dims;d++){
    const vals=vectors.map(v=>v[d]);
    const mean=vals.reduce((a,b)=>a+b,0)/vals.length;
    const variance=vals.reduce((s,x)=>s+(x-mean)**2,0)/Math.max(1,vals.length-1);
    means.push(mean); stds.push(Math.sqrt(variance)||1e-9);
  }
  return {means,stds};
}

function distance(a,b,scale) {
  let sum=0;
  for(let i=0;i<a.length;i++){
    const z=(a[i]-b[i])/scale.stds[i];
    sum+=z*z;
  }
  return Math.sqrt(sum/a.length);
}

function analyseHistory(candles, feeSidePct, slippageSidePct) {
  if(candles.length<150) return {ready:false,reason:"Not enough history",samples:0};
  const rows=[];
  for(let i=22;i<candles.length-1;i++){
    const f=featuresAt(candles,i);
    if(!f) continue;
    const nextReturn=pct(candles[i+1].close,candles[i].close);
    const cost=2*(feeSidePct+slippageSidePct);
    rows.push({f,net:nextReturn-cost,raw:nextReturn});
  }
  if(rows.length<80) return {ready:false,reason:"Not enough samples",samples:rows.length};

  const currentIndex=candles.length-1;
  const current=featuresAt(candles,currentIndex);
  if(!current) return {ready:false,reason:"Waiting for candles",samples:rows.length};

  // Exclude the most recent 12 candles to avoid using overlapping outcomes
  // from the immediately preceding market regime.
  const candidates=rows.slice(0,Math.max(0,rows.length-12));
  const scale=standardize(candidates.map(x=>x.f));
  const nearest=candidates
    .map(x=>({...x,d:distance(x.f,current,scale)}))
    .filter(x=>x.d<=1.15)
    .sort((a,b)=>a.d-b.d)
    .slice(0,80);

  if(nearest.length<CFG.minSamples){
    return {ready:true,samples:nearest.length,winRate:0,avgNet:0,p25:0,confidence:"LOW",signal:"WAIT",reason:"Too few similar historical setups",volumeRatio:Math.exp(current[2]),features:current};
  }

  const wins=nearest.filter(x=>x.net>0).length;
  const winRate=wins/nearest.length*100;
  const avgNet=nearest.reduce((s,x)=>s+x.net,0)/nearest.length;
  const sorted=nearest.map(x=>x.net).sort((a,b)=>a-b);
  const p25=sorted[Math.floor((sorted.length-1)*0.25)];
  const confidence=nearest.length>=60 && winRate>=65 ? "HIGH" : nearest.length>=40 ? "MEDIUM" : "LOW";
  const volumeRatio=Math.exp(current[2]);

  let signal="WAIT", reason="Historical edge not strong enough";
  if(winRate>=CFG.minWinRate && avgNet>=CFG.minAverageNet && p25>-0.25 && volumeRatio>=1.15){
    signal="POTENTIAL BUY SETUP";
    reason="Similar historical setups had a positive average next-candle net return";
  } else if(winRate>=CFG.minWinRate && avgNet>0){
    signal="WATCH";
    reason="Historical pattern is positive, but confirmation is incomplete";
  }

  return {ready:true,samples:nearest.length,winRate,avgNet,p25,confidence,signal,reason,volumeRatio,features:current};
}

function marketTemplate(symbol, volume) {
  return {symbol,quoteVolume:n(volume),candles:[],analysis:null,lastPrice:0,bid:0,ask:0,bidQty:0,askQty:0,spread:0,liveMove:0};
}

async function mapLimit(items, limit, task, onProgress) {
  let next=0, done=0;
  const workers=Array.from({length:Math.min(limit,items.length)},async()=>{
    while(true){
      const i=next++;
      if(i>=items.length) return;
      try { await task(items[i],i); }
      catch(err){ console.warn("Skipped market",items[i].symbol,err.message); }
      done++;
      if(onProgress) onProgress(done,items.length);
    }
  });
  await Promise.all(workers);
}

async function loadAllHistory() {
  if(state.busy) return;
  state.busy=true;
  $("refresh").disabled=true;
  status("Loading Binance markets…");
  try {
    const universe=await loadUniverse();
    state.markets.clear();
    universe.forEach(t=>{
      const symbol=t.symbol.replace("USDT","");
      state.markets.set(symbol,marketTemplate(t.symbol,t.quoteVolume));
    });
    render();

    await mapLimit([...state.markets.values()],CFG.concurrency,async market=>{
      market.candles=await fetchHistory(market.symbol);
      market.analysis=analyseHistory(market.candles,state.feeSidePct,state.slippageSidePct);
      if(market.candles.length) market.lastPrice=market.candles.at(-1).close;
    },(done,total)=>status(`Historical scan ${done}/${total} markets…`));

    connectLive();
    state.lastRefresh=Date.now();
    updateSummary();
    render();
    status(`Live · ${state.markets.size} markets`,true);
  } catch(err) {
    status(`Error: ${err.message}`);
    $("rows").innerHTML=`<tr><td colspan="9" class="empty">${escapeHTML(err.message)}. Tap Refresh history to retry.</td></tr>`;
  } finally {
    state.busy=false;
    $("refresh").disabled=false;
  }
}

function connectLive() {
  if(state.socket) state.socket.close();
  const symbols=[...state.markets.values()].map(m=>m.symbol.toLowerCase());
  if(!symbols.length) return;
  const streams=symbols.flatMap(s=>[`${s}@kline_5m`,`${s}@bookTicker`]);
  const chunks=[];
  for(let i=0;i<streams.length;i+=80) chunks.push(streams.slice(i,i+80));
  // A single combined stream URL is used for this 100-market watchlist.
  const url=`wss://stream.binance.com:9443/stream?streams=${streams.join("/")}`;
  state.socket=new WebSocket(url);

  state.socket.onopen=()=>status(`Live · ${state.markets.size} markets`,true);
  state.socket.onmessage=event=>{
    try{
      const packet=JSON.parse(event.data);
      const data=packet.data||{};
      const symbol=(data.s||data.k?.s||"").replace("USDT","");
      const market=state.markets.get(symbol);
      if(!market) return;

      if(packet.stream?.endsWith("@bookTicker") || data.e==="bookTicker"){
        market.bid=n(data.b); market.ask=n(data.a);
        market.bidQty=n(data.B); market.askQty=n(data.A);
        market.spread=market.bid>0&&market.ask>0?(market.ask/market.bid-1)*100:0;
      } else if(data.e==="kline" && data.k){
        const k=data.k;
        market.lastPrice=n(k.c);
        if(k.x){
          const candle={time:n(k.t),open:n(k.o),high:n(k.h),low:n(k.l),close:n(k.c),volume:n(k.v),closeTime:n(k.T),quoteVolume:n(k.q)};
          const last=market.candles.at(-1);
          if(!last || last.time!==candle.time) market.candles.push(candle);
          else market.candles[market.candles.length-1]=candle;
          if(market.candles.length>9000) market.candles.shift();
          market.analysis=analyseHistory(market.candles,state.feeSidePct,state.slippageSidePct);
        }
      }
      render();
      updateSummary();
    }catch(err){console.warn("Live update parse issue",err);}
  };
  state.socket.onerror=()=>status("Live feed issue — reconnecting may help");
  state.socket.onclose=()=>{if(!state.busy)status("Live feed disconnected");};
}

function escapeHTML(value) {
  return String(value).replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
}

function fmt(value,digits=2) {
  return Number.isFinite(value)?value.toFixed(digits):"—";
}

function render() {
  const query=$("search").value.trim().toUpperCase();
  const filter=$("filter").value;
  const markets=[...state.markets.values()].filter(m=>{
    const a=m.analysis||{};
    if(query && !m.symbol.includes(query.replace("/USDT","").replace("USDT",""))) return false;
    if(filter==="signal" && a.signal!=="POTENTIAL BUY SETUP") return false;
    if(filter==="strong" && !(a.signal==="POTENTIAL BUY SETUP"&&a.confidence==="HIGH")) return false;
    return true;
  }).sort((a,b)=>(b.analysis?.avgNet||-999)-(a.analysis?.avgNet||-999));

  $("rows").innerHTML=markets.map(m=>{
    const a=m.analysis||{};
    const prev=m.candles.length>1?m.candles.at(-2).close:0;
    const move=prev?pct(m.lastPrice,prev):0;
    let signal=a.signal||"LOADING";
    if(signal==="POTENTIAL BUY SETUP" && (!m.spread || m.spread>CFG.maxSpreadPct)) signal="WATCH · SPREAD";
    const cls=signal==="POTENTIAL BUY SETUP"?"buy":signal.startsWith("WATCH")?"watch":"";
    const net=a.avgNet;
    return `<tr>
      <td>${escapeHTML(m.symbol.replace("USDT",""))}/USDT</td>
      <td>${m.lastPrice?fmt(m.lastPrice, m.lastPrice<1?6:3):"—"}</td>
      <td class="${move>=0?"good":"bad"}">${fmt(move,3)}%</td>
      <td>${a.volumeRatio?fmt(a.volumeRatio,2)+"x":"—"}</td>
      <td>${a.samples??"—"}</td>
      <td>${a.winRate?fmt(a.winRate,1)+"%":"—"}</td>
      <td class="${net>0?"good":net<0?"bad":"muted"}">${Number.isFinite(net)?fmt(net,3)+"%":"—"}</td>
      <td>${m.spread?fmt(m.spread,3)+"%":"—"}</td>
      <td><span class="signal ${cls}">${escapeHTML(signal)}</span></td>
    </tr>`;
  }).join("") || `<tr><td colspan="9" class="empty">No markets match this filter.</td></tr>`;
}

function updateSummary() {
  const markets=[...state.markets.values()];
  const signals=markets.filter(m=>m.analysis?.signal==="POTENTIAL BUY SETUP");
  const sampleCount=markets.reduce((s,m)=>s+(m.analysis?.samples||0),0);
  $("marketCount").textContent=`${markets.length} / 100`;
  $("signalCount").textContent=String(signals.length);
  $("sampleCount").textContent=sampleCount?sampleCount.toLocaleString():"—";
  $("updated").textContent=state.lastRefresh?new Date(state.lastRefresh).toLocaleTimeString():"—";
}

function applyCosts() {
  state.feeSidePct=Math.max(0,n($("fee").value));
  state.slippageSidePct=Math.max(0,n($("slippage").value));
  for(const market of state.markets.values()){
    market.analysis=analyseHistory(market.candles,state.feeSidePct,state.slippageSidePct);
  }
  render(); updateSummary();
}

$("refresh").addEventListener("click",loadAllHistory);
$("search").addEventListener("input",render);
$("filter").addEventListener("change",render);
$("applyCosts").addEventListener("click",applyCosts);

loadAllHistory();
})();