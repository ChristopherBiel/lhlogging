// /book — Catch a Tail: rank the flights of your dates by the chance your
// airframe operates them (Plan), see where one tail goes and has been (By
// tail), or where the group flies, and with which tail (Network: network.js).
// The query stands in the lead, what it finds are sections; a flight opens the
// flight dialog (flight.js).
(() => {
'use strict';

const {$, esc, plural, state} = window.Page, Flight = window.Flight, Network = window.Network;
let mode = 'plan';
let resultsAt = '';                     // the address of what the results show; the Network tab has its own
// The page's only prose: what stands where the flights will be until something
// has been asked, one sentence per mode.
const PROMPTS = {
  plan: 'Enter the tail you want to fly, e.g. D-ABYN, and optionally a route and dates: every flight is ranked by the chance that your tail operates it.',
  tail: 'Enter a registration to see every upcoming leg that airframe is published on, and where it has been.',
};
// what the marks on a flight mean; it comes with the flights
const KEY = '<div class="key"><div><span><span class="star">&#9733;</span>your tails</span>'
  + '<span><span class="abadge">ALLEGRIS</span>the new cabin</span>'
  + '<span><span class="cbadge cf">F8</span><span class="cbadge">C80</span>First and Business seats</span></div></div>';
function setMode(m){
  if(mode==='net' && m!=='net') history.replaceState(null, '', resultsAt || location.pathname);
  mode = m;
  const prompt = $('results').querySelector(':scope > .empty[data-prompt]');
  if(prompt && PROMPTS[m]) prompt.textContent = PROMPTS[m];
  ['plan','tail','net'].forEach(k => { $('m-'+k).classList.toggle('is-on', m===k); $('m-'+k).setAttribute('aria-pressed', String(m===k)); });
  $('plan-in').style.display = m==='plan' ? '' : 'none';
  $('date-box').style.display = m==='plan' ? '' : 'none';
  $('tail-in').style.display = m==='tail' ? '' : 'none';
  ['dep-box','arr-box'].forEach(k => { $(k).style.display = m==='plan' ? '' : 'none'; });
  // the network follows its cities at once, so it has no search button
  ['from-box','to-box'].forEach(k => { $(k).style.display = m==='net' ? '' : 'none'; });
  $('search-btn').style.display = m==='net' ? 'none' : '';
  // the filters act on the cabin of each leg; a plan says that on its flights
  $('filterbar').hidden = m!=='tail';
  // the network is a section of its own; where a tail has been follows its flights
  $('net-sec').hidden = m!=='net';
  $('results-sec').hidden = m==='net';
  $('flown-sec').hidden = m!=='tail' || !FLOWN;
  if(m==='net'){ showNetwork(); if(matchMedia('(pointer:fine)').matches) $('to-in').focus(); }   // no keyboard over it on a phone
  else $(m+'-in').focus();
}

/* ── Your targets: kept in this browser only (no accounts), star your tails
   everywhere and prefill the Plan input. Storage can be blocked or throw
   (private windows) — then there are simply no stars. */
const TKEY = 'lh.targets';
function loadTargets(){
  try { const v = JSON.parse(localStorage.getItem(TKEY) || '[]'); return Array.isArray(v) ? v.filter(x => typeof x === 'string') : []; }
  catch(e){ return []; }
}
let WATCH = new Set(loadTargets());
function fillTargets(){
  WATCH = new Set(loadTargets());
  $('targets').innerHTML = [...WATCH].map(r => '<option value="'+esc(r)+'">').join('');
}
function saveTarget(reg){
  try { const t = loadTargets().filter(x => x !== reg); t.unshift(reg); localStorage.setItem(TKEY, JSON.stringify(t.slice(0, 8))); }
  catch(e){}
  fillTargets();
}
fillTargets();
function isoDay(d){ return d.toISOString().slice(0, 10); }
$('plan-from').value = isoDay(new Date());
$('plan-to').value = isoDay(new Date(Date.now() + 14 * 864e5));

/* ── Token inputs with suggestions: several airports, or several cities ──
   What a box holds is its `kind`: find(text, held) suggests [{key, code, name}],
   take(text) makes a key of what was typed (null: nothing). Filtering is local.
   Airports are the collected FIS network (code + city name), so everything
   offered is actually searchable. */
let AIRPORTS = [];
fetch('/api/book/airports').then(r=>r.json()).then(d=>{ AIRPORTS = d.airports||[]; }).catch(()=>{});
const isCode = v => /^[A-Z0-9]{3}$/.test(v);
const AIRPORT = {
  find(text, held){
    const q = text.trim().toUpperCase(), ql = q.toLowerCase();
    if(!q) return [];
    return AIRPORTS
      .filter(a => !held.includes(a.code) && (a.code.startsWith(q) || (a.name||'').toLowerCase().includes(ql)))
      .sort((a,b) => (b.code.startsWith(q) - a.code.startsWith(q)) || (b.n - a.n))
      .slice(0,8).map(a => ({key:a.code, code:a.code, name:a.name||''}));
  },
  take(text){
    const v = text.trim().toUpperCase();
    return isCode(v) ? v : (AIRPORT.find(v, [])[0]||{}).key || null;
  },
};
// a city the group does not fly to is a question too: it stays as typed, and the view says so
const CITY = {
  find: (text, held) => Network.find(text).filter(c => !held.includes(c.key)),
  take: text => (Network.find(text)[0]||{}).key || text.trim() || null,
};

function makeTok(boxId, kind, changed = () => {}){
  const box = $(boxId), input = box.querySelector('input'), sugg = box.querySelector('.sugg');
  const codes = [];
  let items = [], act = -1;
  function renderChips(){
    box.querySelectorAll('.tok').forEach(t=>t.remove());
    codes.forEach(c=>{
      const el = document.createElement('span');
      el.className = 'tok';
      el.innerHTML = esc(c) + '<button type="button" aria-label="remove '+esc(c)+'">&times;</button>';
      el.querySelector('button').addEventListener('click', ev=>{
        ev.stopPropagation(); codes.splice(codes.indexOf(c),1); renderChips(); changed(); });
      box.insertBefore(el, input);
    });
  }
  function add(c){
    input.value = ''; hide();
    if(c && !codes.includes(c)){ codes.push(c); renderChips(); changed(); }
  }
  function show(){
    items = kind.find(input.value, codes); act = -1;
    if(!items.length){ hide(); return; }
    sugg.innerHTML = items.map((a,i)=>'<div class="sitem" data-i="'+i+'"><span class="code">'+esc(a.code)+'</span><span class="nm">'+esc(a.name)+'</span></div>').join('');
    sugg.classList.add('show');
    sugg.querySelectorAll('.sitem').forEach(el=>{
      el.addEventListener('mousedown', ev=>{ ev.preventDefault(); add(items[+el.dataset.i].key); });
    });
  }
  function hide(){ sugg.classList.remove('show'); items = []; act = -1; }
  function mark(){ sugg.querySelectorAll('.sitem').forEach((el,i)=>el.classList.toggle('active', i===act)); }
  function commit(){   // turn whatever is typed into chips (best match wins)
    input.value.split(',').map(kind.take).forEach(add);
    input.value = '';
  }
  input.addEventListener('input', show);
  input.addEventListener('keydown', e=>{
    if(e.key==='ArrowDown' && items.length){ act = (act+1)%items.length; mark(); e.preventDefault(); }
    else if(e.key==='ArrowUp' && items.length){ act = (act-1+items.length)%items.length; mark(); e.preventDefault(); }
    else if(e.key===','){ e.preventDefault(); commit(); }
    else if(e.key==='Enter'){
      e.preventDefault();
      if(act>=0) add(items[act].key);
      else if(input.value.trim()) commit();
      else search();
    }
    else if(e.key==='Escape' && items.length){ hide(); e.stopPropagation(); }
    else if(e.key==='Backspace' && !input.value && codes.length){ codes.pop(); renderChips(); changed(); }
  });
  input.addEventListener('blur', ()=>{ commit(); hide(); });
  box.addEventListener('click', e=>{ if(e.target===box) input.focus(); });
  return {
    codes: ()=>codes.slice(),
    set(list){ codes.length = 0; input.value=''; (list||[]).map(kind.take).forEach(c=>{
      if(c && !codes.includes(c)) codes.push(c); }); renderChips(); },
  };
}
const tokDep = makeTok('dep-box', AIRPORT), tokArr = makeTok('arr-box', AIRPORT);

/* ── The network follows its two boxes, and what is picked in it fills them;
   the address keeps the question ── */
const tokFrom = makeTok('from-box', CITY, () => showNetwork()), tokTo = makeTok('to-box', CITY, () => showNetwork());
let asMap = false;
function showNetwork(q = {from:tokFrom.codes(), to:tokTo.codes(), map:asMap}){
  history.replaceState(null, '', Network.link(q));
  // once the cities are in, a link's airport codes turn into their names
  Network.show(q).then(named => { if(named) fillNetwork(named); });
}
function fillNetwork(q){
  asMap = q.map;
  [[tokFrom, q.from], [tokTo, q.to]].forEach(([tok, cities]) => { if(String(tok.codes()) !== String(cities)) tok.set(cities); });
  history.replaceState(null, '', Network.link(q));
}
Network.connect({flightTable, pick(change){
  fillNetwork({from:tokFrom.codes(), to:tokTo.codes(), map:asMap, ...change});
  showNetwork();
  if(!asMap && !('map' in change)) window.scrollTo(0, 0);      // a city out of a long table; the map stays where it is
}});

function fmtDay(iso){ if(!iso) return '?'; return new Date(iso).toLocaleDateString('en-GB',{weekday:'short',day:'2-digit',month:'short',timeZone:'UTC'}); }
function fmtClock(iso){ if(!iso) return ''; return new Date(iso).toLocaleTimeString('en-GB',{hour:'2-digit',minute:'2-digit',hour12:false,timeZone:'UTC'}); }
function tcls(t){ return ({'748':'t748','388':'t388','788':'t789','789':'t789','78X':'t789','359':'t359','35K':'t359'})[t] || 'tother'; }

function miniChip(hold){
  if(!hold) return '<div class="miniconf"><span class="p none">&mdash;</span><span class="cn">no data</span></div>';
  const p = Math.round(hold.p*100);
  const cls = p>=85 ? 'cg' : (p>=60 ? 'ca' : 'cr');
  return '<div class="miniconf '+cls+'" title="chance the published tail still holds by departure ('+hold.lead+'d out, '+hold.basis+', n='+hold.n+')">'
    +'<span class="p">'+p+'%</span><span class="cn">holds</span></div>';
}

/* cabin config {F,C,E,M} — F/C badges on the card, full breakdown as tooltip */
function cabinText(c){
  const t = [];
  if(c.F) t.push('First '+c.F); if(c.C) t.push('Business '+c.C);
  if(c.E) t.push('Prem Eco '+c.E); if(c.M) t.push('Economy '+c.M);
  return t.join(' \u00b7 ');
}
function cabinBadges(c){
  if(!c) return '';
  const full = 'Cabin: '+cabinText(c);
  return (c.F ? '<span class="cbadge cf" title="'+full+'">F'+c.F+'</span>' : '')
       + (c.C ? '<span class="cbadge" title="'+full+'">C'+c.C+'</span>' : '');
}

/* ── By tail: the cabin filters, client-side over the last fetch ── */
const FILT = { alleg:'any', first:'any' };
let LAST = null;
function passes(f){
  if(FILT.alleg!=='any' && !!f.allegris !== (FILT.alleg==='yes')) return false;
  if(FILT.first!=='any' && !!(f.cabin && f.cabin.F) !== (FILT.first==='yes')) return false;
  return true;
}
function segWire(id, key){
  $(id).querySelectorAll('button').forEach(b => b.addEventListener('click', ()=>{
    FILT[key] = b.dataset.v;
    $(id).querySelectorAll('button').forEach(x=>x.classList.toggle('is-on', x===b));
    if(LAST) drawResults();
  }));
}
segWire('f-alleg','alleg'); segWire('f-first','first');

function renderResults(d){ LAST = d; drawResults(); }
function drawResults(){
  const R = $('results'), d = LAST;
  if(d.error){ R.replaceChildren(state('bad', d.error)); return; }
  const all = d.flights || [];
  if(!all.length){ R.innerHTML = '<p class="empty">No upcoming flights found. Tails are known for the 747-8 and the A380 only, up to nine days ahead.</p>'; return; }
  const fs = all.filter(passes);
  if(!fs.length){ R.innerHTML = '<p class="empty">None of the '+all.length+' flights is left with this filter.</p>'; return; }
  let h = KEY;
  fs.forEach(f => {
    const lead = f.lead===0 ? 'today' : (f.lead===1 ? 'tomorrow' : 'in '+f.lead+' days');
    const reassigned = f.reassigned ? ' &middot; <span class="warn">reassigned before</span>' : '';
    h += '<div class="fcard" data-num="'+f.number+'" data-fdate="'+f.flight_date+'">'
      + '<div class="when"><b>'+fmtDay(f.dep_sched)+'</b>'+lead+'</div>'
      + '<div class="route"><div class="pair">'+f.dep+' &rarr; '+f.arr+viaTxt(f.via)+'</div>'
      + '<div class="sub">'+f.flight+' &middot; dep '+fmtClock(f.dep_sched)+(f.arr_sched?' &middot; arr '+fmtClock(f.arr_sched):'')
      + (f.pencilled ? ' &middot; <span class="src src-pencilled">pencilled</span>' : '')+reassigned+'</div></div>'
      + '<div class="tail">'+(WATCH.has(f.reg)?'<span class="star">&#9733;</span>':'')+tlink(f.reg)
      + '<span class="tbadge '+tcls(f.type)+'">'+(f.type||'?')+'</span>'
      + (f.allegris?'<span class="abadge" title="Allegris cabin">ALLEGRIS</span>':'')
      + cabinBadges(f.cabin)+'</div>'
      + miniChip(f.hold) + '</div>';
  });
  if(fs.length < all.length) h += '<div class="fnote">'+fs.length+' of '+all.length+' flights shown, '+(all.length-fs.length)+' hidden by the filter</div>';
  R.innerHTML = h;
}

/* ── The flights of one route, one way, as the network shows them ── */
function flightTable(fs){
  const several = new Set(fs.map(f => f.flight)).size > 1, cols = several ? 6 : 5;
  const row = f => '<tr data-num="'+f.number+'" data-fdate="'+f.flight_date+'" tabindex="0"><td class="mono">'+fmtDay(f.dep_sched)+'</td><td class="mono">'+fmtClock(f.dep_sched)+'</td>'
    + (several ? '<td class="mono">'+f.flight+'</td>' : '')
    + '<td>'+tlink(f.reg)+(WATCH.has(f.reg) ? ' <span class="star">&#9733;</span>' : '')+(f.reassigned ? ' <span class="warn" title="another tail was published before">changed</span>' : '')+'</td>'
    + '<td>'+cabinBadges(f.cabin)+'</td><td class="num">'+(f.hold ? Math.round(f.hold.p*100)+'%' : '&mdash;')+'</td></tr>';
  const sorted = fs.slice().sort((a, b) => (a.dep_sched || '').localeCompare(b.dep_sched || ''));
  const firm = sorted.filter(f => !f.pencilled), early = sorted.filter(f => f.pencilled);
  return '<table class="table"><thead><tr><th>Day</th><th>Dep</th>'+(several ? '<th>Flight</th>' : '')+'<th>Tail</th><th>Seats</th><th class="num">Holds</th></tr></thead><tbody>'
    + firm.map(row).join('') + (early.length ? '<tr class="early"><td colspan="'+cols+'">Pencilled</td></tr>' + early.map(row).join('') : '') + '</tbody></table>';
}

/* ── Plan mode: every candidate flight for one target tail, ranked by P ── */
let PLAN = null, PSORT = 'p';
// the aeroLOPA seat map for a tail's sub-fleet code (opens their site)
function seatMapLink(sm){
  if(!sm || !sm.url) return '';
  return '<a class="tail-link" href="'+esc(sm.url)+'" target="_blank" rel="noopener">'
    + (sm.exact ? esc(sm.code)+' seat map' : 'seat maps')+' &rarr;</a>';
}
// a tail anywhere on the page opens its airframe profile (cabin, where it flies)
function tlink(reg){ return reg ? '<a class="tail-link" href="/airframe/'+encodeURIComponent(reg)+'">'+esc(reg)+'</a>' : '?'; }
function pctText(p){ const v = p * 100; return v >= 10 ? Math.round(v)+'%' : (v >= 1 ? v.toFixed(1)+'%' : (v > 0 ? '&lt;1%' : '0%')); }
// pencilled: published, but further out than every fleet is read to — an early plan
function srcLabel(s){ return ({published:'published', pencilled:'pencilled', scheduled:'FIS schedule', projected:'projected'})[s] || s; }
function leadTxt(fdate){
  const n = Math.round((new Date(fdate+'T00:00:00Z') - new Date(isoDay(new Date())+'T00:00:00Z')) / 864e5);
  return n === 0 ? 'today' : (n === 1 ? 'tomorrow' : 'in '+n+' days');
}
function renderPlan(d){ PLAN = d; drawPlan(); }
function drawPlan(){
  const R = $('results'), d = PLAN;
  if(d.error){ R.replaceChildren(state('bad', d.error)); return; }
  const t = d.target;
  let h = '<div class="tsum"><div class="tsum-head"><span class="treg">'+tlink(t.reg)+'</span>'
    + '<span class="tbadge '+tcls(t.type)+'">'+esc(t.type)+'</span>'
    + (t.allegris ? '<span class="abadge">ALLEGRIS</span>' : '') + cabinBadges(t.cabin)
    + (t.cabin ? '<span class="tcab">'+cabinText(t.cabin)+'</span>' : '')
    + (t.seat_map ? '<span class="tcab">'+seatMapLink(t.seat_map)+'</span>' : '') + '</div>';
  const idle = t.idle_days;
  h += '<div class="tsum-line">' + (idle == null ? 'No operated flight in the last weeks.'
    : (idle > 3 ? '&#9888; Has not flown for '+Math.floor(idle)+' days &mdash; possibly in maintenance.'
    : 'In service &middot; last flew '+(idle < 1 ? 'within the last day' : Math.round(idle)+' day'+(Math.round(idle) === 1 ? '' : 's')+' ago')+'.')) + '</div>';
  if(t.published_legs && t.published_legs.length){
    h += '<div class="tsum-line">Published next: ' + t.published_legs.map(l =>
      '<span class="pleg">'+esc(l.flight)+' '+fmtDay(l.dep_sched)+' '+esc(l.dep)+'&rarr;'+esc(l.arr)+'</span>').join('') + '</div>';
  }
  // past the day every fleet is read to, a published tail is an early plan
  const pencil = d.firm && d.horizon > d.firm
    ? ' Those after '+fmtD(d.firm)+' are pencilled: an early plan, each card says how often such a tail held.' : '';
  h += '<div class="tsum-note">' + (t.fit && t.fit.m >= 1e5
    ? 'On the '+esc(t.type)+' fleet, which tail flies a given flight can&rsquo;t be told from its history: every flight without a published tail shows the same even share. Tails are published up to '+fmtD(d.horizon)+', and that is where the odds move.'+pencil
    : 'Tails are published up to '+fmtD(d.horizon)+'; after that the list is the timetable of recent weeks, ranked by how often '+esc(t.reg)+' flew each flight.'+pencil) + '</div></div>';
  const fs = (d.flights || []).slice();
  if(!fs.length){
    R.innerHTML = h + '<p class="empty">No candidate flights for '+esc(t.reg)+' in these dates'+((d.query.dep || d.query.arr) ? ' on this route' : '')+'.</p>';
    return;
  }
  if(PSORT === 'date') fs.sort((a, b) => (a.dep_sched || '').localeCompare(b.dep_sched || ''));
  h += '<div class="plan-head"><span class="t">'+fs.length+' candidate flight'+(fs.length === 1 ? '' : 's')+'</span>'
    + '<div class="fp-seg" id="psort"><button type="button" data-v="p" class="'+(PSORT === 'p' ? 'is-on' : '')+'">Best chance</button>'
    + '<button type="button" data-v="date" class="'+(PSORT === 'date' ? 'is-on' : '')+'">By date</button></div></div>' + KEY;
  fs.slice(0, 150).forEach(f => {
    h += '<div class="fcard" data-num="'+f.number+'" data-fdate="'+f.flight_date+'" data-src="'+f.source+'">'
      + '<div class="when"><b>'+fmtDay(f.dep_sched)+'</b>'+leadTxt(f.flight_date)+'</div>'
      + '<div class="route"><div class="pair">'+esc(f.dep)+' &rarr; '+esc(f.arr)+viaTxt(f.via)+'</div>'
      + '<div class="sub">'+esc(f.flight)+' &middot; dep '+fmtClock(f.dep_sched)+' &middot; <span class="src src-'+f.source+'">'+srcLabel(f.source)+'</span>'
      + (f.timetable_change ? ' &middot; <span class="warn">from the timetable before '+fmtD(f.timetable_change)+'</span>' : '')+'</div>'
      + '<div class="why">'+esc(f.why)+'</div>'
      + ((t.cabin && t.cabin.F && f.cabin && !f.cabin.F)
          ? '<div class="why nof">&#9888; No First on this flight &mdash; Lufthansa publishes it without a First cabin (a route without First).</div>' : '')
      + '</div>'
      + '<div class="tail">' + (f.published
          ? (WATCH.has(f.published) ? '<span class="star">&#9733;</span>' : '')+tlink(f.published)
            + '<span class="tbadge '+tcls(f.type)+'">'+esc(f.type)+'</span>'
            + (f.published_allegris ? '<span class="abadge" title="Allegris cabin">ALLEGRIS</span>' : '')
          : '<span class="nopub">not published yet</span>')
      + cabinBadges(f.cabin || f.published_cabin) + '</div>'
      + '<div class="miniconf pchip" title="chance '+esc(t.reg)+' operates this flight"><span class="p">'+pctText(f.p)+'</span><span class="cn">'+esc(t.reg)+'</span></div></div>';
  });
  if(fs.length > 150) h += '<div class="fnote">150 of '+fs.length+' flights shown</div>';
  R.innerHTML = h;
  R.querySelectorAll('#psort button').forEach(b => b.addEventListener('click', () => { PSORT = b.dataset.v; drawPlan(); }));
}
function planQuery(){
  const q = new URLSearchParams({target: $('plan-in').value.trim().toUpperCase()});
  const dp = tokDep.codes().join(','), ar = tokArr.codes().join(',');
  if(dp) q.set('dep', dp);
  if(ar) q.set('arr', ar);
  if($('plan-from').value) q.set('from', $('plan-from').value);
  if($('plan-to').value) q.set('to', $('plan-to').value);
  return q;
}

function search(){
  if(mode==='net') return;                 // it has no button: every city shows as it is picked
  if(mode==='plan'){
    const q = planQuery();
    if(!q.get('target')) return;
    saveTarget(q.get('target'));
    history.replaceState(null, '', resultsAt = '?' + q.toString());   // the plan is its own link
    $('results').replaceChildren(state('wait', 'Ranking flights'));
    fetch('/api/book/plan?' + q.toString()).then(r => r.json()).then(renderPlan)
      .catch(() => { $('results').replaceChildren(state('bad', 'The plan could not be loaded')); });
    return;
  }
  const reg = $('tail-in').value.trim().toUpperCase();
  if(!reg) return;
  history.replaceState(null, '', resultsAt = '?reg=' + encodeURIComponent(reg));
  $('results').replaceChildren(state('wait', 'Searching'));
  fetch('/api/book?reg=' + encodeURIComponent(reg)).then(r=>r.json()).then(renderResults)
    .catch(()=>{ $('results').replaceChildren(state('bad', 'The flights could not be loaded')); });
  showFlown(reg);
}

/* ── By tail: where it has been, every route of the last weeks on a map. From
   the tail that actually flew each leg, not from the published plan. ── */
let FLOWN = null, flownMap = null, flownNet = null;      // FLOWN: the tail the map shows
function showFlown(reg){
  FLOWN = null; $('flown-sec').hidden = true;
  flownNet = flownNet || fetch('/api/book/network').then(r=>r.json()).then(d => { if(d.error) throw new Error(d.error); return d; });
  flownNet.then(d => {
    const routes = d.routes.filter(r => r.tails[reg] && d.airports[r.a] && d.airports[r.b]).sort((x, y) => x.tails[reg] - y.tails[reg]);   // busiest last, on top
    if(!routes.length || $('tail-in').value.trim().toUpperCase() !== reg) return;       // asked for another one meanwhile
    FLOWN = reg; $('flown-sec').hidden = mode!=='tail';
    const at = c => [d.airports[c].lat, d.airports[c].lon], n = r => r.tails[reg], most = n(routes[routes.length-1]), legs = {};
    routes.forEach(r => [r.a, r.b].forEach(c => { legs[c] = (legs[c]||0) + n(r); }));
    const busiest = Object.keys(legs).sort((x, y) => legs[y] - legs[x]), total = routes.reduce((sum, r) => sum + n(r), 0);
    $('flown-head').innerHTML = '<span>Line width = flights; pick a line to plan that route</span><span class="netright">'+plural(total, 'flight')+' on '+plural(routes.length, 'route')+' in '+d.weeks+' weeks</span>';
    flownMap = flownMap || window.RouteMap($('flown-map'), 'Where the tail has been');
    flownMap.draw({
      lines: routes.map(r => ({a:at(r.a), b:at(r.b), width:(1 + 5*Math.sqrt(n(r)/most)).toFixed(2), cls:tcls((d.tails[reg]||{}).type), key:r.a+' to '+r.b+', '+plural(n(r), 'flight'),
        tip:'<b>'+esc(d.airports[r.a].name)+' &ndash; '+esc(d.airports[r.b].name)+'</b><br>'+plural(n(r), 'flight')+', '+Math.round(100*n(r)/r.n)+'% of all '+r.n+' there<br><span class="d">click to plan '+esc(reg)+' on this route</span>',
        go(){ tokDep.set([r.a]); tokArr.set([r.b]); $('plan-in').value = reg; setMode('plan'); search(); }})),
      marks: busiest.map(c => ({at:at(c), name:d.airports[c].name, r:3.4 + 3.8*Math.sqrt(legs[c]/legs[busiest[0]]), big:true, tip:'<b>'+esc(d.airports[c].name)+'</b><br>'+plural(legs[c], 'flight')+' to or from '+c})),
    });
    flownMap.fit();
  }).catch(() => { flownNet = null; });                  // the flights above stand without it
}

document.querySelectorAll('#modes button').forEach(b => b.addEventListener('click', () => setMode(b.dataset.mode)));
$('search-btn').addEventListener('click', search);
// the boxes handle Enter themselves (suggestion pick vs. search)
$('tail-in').addEventListener('keydown', e => { if(e.key==='Enter') search(); });
$('plan-in').addEventListener('keydown', e => { if(e.key==='Enter') search(); });

// stops of a flight of several legs (LH568 FRA -> SSG via LOS)
function viaTxt(v){ return (v && v.length) ? ' via '+v.map(esc).join(', ') : ''; }
function fmtD(iso){ if(!iso) return ''; return new Date(iso+'T00:00:00Z').toLocaleDateString('en-GB',{weekday:'short',day:'numeric',month:'short',timeZone:'UTC'}); }
// a result opens the flight dialog (flight.js)
$('results').addEventListener('click', e => {
  if(e.target.closest('a')) return;              // a tail link navigates instead
  const c = e.target.closest('.fcard');
  if(c && c.dataset.src !== 'projected') Flight.open(c.dataset.num, c.dataset.fdate);  // a projection has no FIS record yet
});

/* Prefill + auto-search from the address, so that links land on results:
   ?target=[&dep=&arr=&from=&to=], ?reg= or ?network=[cities][&dep=cities][&view=map].
   Links from before the Network tab still lead there: ?dep=&arr= (by route),
   ?loc= and ?map= (by location; with a &tail=, that tail's map). */
(function(){
  const p = new URLSearchParams(location.search), list = k => (p.get(k)||'').split(',').map(x => x.trim()).filter(Boolean);
  const reg = p.get('reg') || (p.get('map') && p.get('tail'));
  if(p.get('target')){ setMode('plan'); $('plan-in').value = p.get('target');
    tokDep.set(list('dep')); tokArr.set(list('arr'));
    if(p.get('from')) $('plan-from').value = p.get('from');
    if(p.get('to')) $('plan-to').value = p.get('to');
    search(); }
  else if(reg){ setMode('tail'); $('tail-in').value = reg; search(); }
  else if(['network','dep','arr','loc','map'].some(k => p.has(k))){
    fillNetwork({from:[...list('dep'), ...list('loc')], to:[...list('network'), ...list('arr')], map:p.get('view')==='map' || p.has('map')});
    setMode('net'); }
})();
})();
