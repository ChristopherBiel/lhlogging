// The Network tab of /book (window.Network): where the Lufthansa Group flies,
// and which tail comes next where tails are known. The routes are the group's
// timetable (/api/book/group); the flights with their tails are what Lufthansa
// publishes for its 747-8 and A380 (/api/book), hung on the routes they fly.
//
// Without a city it is one matrix, cities against airlines, or the same as a
// map; with cities, their routes, the seasons side by side, and under a route
// its next flights. book.js owns the query (From, To, map or not) and how a
// flight is written. All of it is in the browser after the first look; only the
// tails are asked for again, as they change through the day.
window.Network = (() => {
'use strict';

const {$, el, esc, plural, seg, state} = window.Page, Flight = window.Flight, RouteMap = window.RouteMap;
// Beyond Europe first: that is where the airlines differ
const ORDER = ['Asia-Pacific', 'Middle East', 'Africa', 'North America', 'Latin America', 'Europe', 'Elsewhere'];
// The fleets whose tails are read, as the timetable calls them, and everything else
const KINDS = {t748: '747-8', t388: 'A380', other: 'other aircraft'};
let data = null, loading = null;
let tails = 'wait', tailsAt = 0;             // the flights with tails: 'wait', 'ok' or 'bad', and when they were asked for
const TAILS_MS = 10 * 60e3;                  // then a question asks for them again
let ask = {from: [], to: [], map: false};    // the question: names of cities
let latest = null;                           // the last one asked, maybe still loading
let season = 0;                              // of the matrix and the map, an index into data.seasons
let map = null;
const open = new Set([ORDER[0]]);            // the regions unfolded
const off = new Set();                       // the KINDS left out of the matrix and the map
const flipped = new Set();                   // the routes whose flights were opened or closed by hand
let pick = () => {}, flightTable = () => '';         // from book.js: ask this instead; flights as a table

const sum = a => a.reduce((x, y) => x + y, 0);
const nf = n => n.toLocaleString('en-GB');
const day = iso => new Date(iso + 'T00:00:00Z').toLocaleDateString('en-GB', {day: 'numeric', month: 'long', year: 'numeric', timeZone: 'UTC'});
const list = (a, last = 'and') => a.length < 2 ? a.join('') : a.slice(0, -1).join(', ') + ' ' + last + ' ' + a[a.length - 1];
const fold = s => s.normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/ł/g, 'l').replace(/ø/g, 'o').replace(/ı/g, 'i');
// 'GB' -> 'UK' in a table, and 'United Kingdom' as well when searching
const names = style => { const n = new Intl.DisplayNames(['en'], {type: 'region', style}); return c => c ? n.of(c) : ''; };
const country = names('short'), countryLong = names('long');
const where = c => country(c.country) === c.name ? '' : country(c.country);
const key = r => r.airline + r.hub + r.dest;

// ── loading ────────────────────────────────────────────────────────────
const get = url => fetch(url).then(r => r.json()).then(d => { if (d.error) throw new Error(d.error); return d; });

function load() {
  loading = loading || get('/api/book/group').then(d => {
    d.airlines = Object.fromEntries(d.airlines.map(([code, ...names]) => [code, names]));   // in the order of the columns
    d.hubs = Object.fromEntries(d.hubs);
    d.cities.forEach(c => {
      c.routes.forEach(r => {
        r.out = []; r.back = [];                           // its flights, filled in by loadTails
        // Flights a week by kind. One of a kind in the week was a stand-in, and no reason to look for that fleet there;
        // where the timetable names no aircraft it is one of the others.
        r.seasons.filter(Boolean).forEach(s => {
          s.by = {};
          [...s.aircraft, ['', s.flights - sum(s.aircraft.map(([, n]) => n))]].filter(([, n]) => n > 0)
            .forEach(([type, n]) => { const k = n > 1 && Object.keys(KINDS).find(x => KINDS[x] === type) || 'other'; s.by[k] = (s.by[k] || 0) + n; });
        });
      });
      c.total = Math.max(0, ...d.seasons.map((_, i) => flown(c.routes, i)));
      c.find = [c.name, ...Object.values(c.airports), country(c.country), countryLong(c.country)].map(fold);
    });
    data = d;
    loadTails();
  }).catch(e => { loading = null; throw e; });       // the next visit to the tab tries again
  return loading;
}

// The next flights with their tails, both ways, each on the route it flies
function loadTails() {
  const hubs = Object.keys(data.hubs).join(','), route = Object.fromEntries(data.cities.flatMap(c => c.routes.map(r => [key(r), r])));
  tailsAt = Date.now();
  return Promise.all([get('/api/book?dep=' + hubs), get('/api/book?arr=' + hubs)]).then(both => {
    Object.values(route).forEach(r => { r.out = []; r.back = []; });
    const flights = new Map(both.flatMap(d => d.flights).map(f => [f.flight + f.flight_date + f.dep, f]));    // between two hubs: in both
    flights.forEach(f => {
      const stops = [f.dep, ...f.via, f.arr], airline = f.flight.slice(0, 2);
      stops.forEach((a, i) => stops.slice(i + 1).forEach(b => {
        const out = route[airline + a + b], back = route[airline + b + a];
        if (out) out.out.push(f);
        if (back) back.back.push(f);
      }));
    });
    tails = 'ok';
  }).catch(() => { if (tails !== 'ok') tails = 'bad'; }).then(draw);       // those from before are better than none
}

// ── places and routes ──────────────────────────────────────────────────
// flights a week on these routes in season i, by one airline or by all
const flown = (routes, i, airline) => sum(routes.filter(r => r.seasons[i] && (!airline || r.airline === airline)).map(r => r.seasons[i].flights));
const airlines = (routes, i) => Object.keys(data.airlines).filter(a => flown(routes, i, a));
const fleets = (routes, i) => ['t748', 't388'].filter(k => routes.some(r => r.seasons[i] && r.seasons[i].by[k]));
const isHub = name => Object.values(data.hubs).includes(name);
// a city by its name, or by an airport's code in a link
const named = name => data.cities.find(c => fold(c.name) === fold(name) || c.airports[name.toUpperCase()] !== undefined);

// The cities a typed text may mean, best first: an airport's code or the whole
// name, then the start of the city's name, of its airports' and of its country's.
function find(text) {
  const q = fold(text.trim());
  if (!q || !data) return [];
  const score = c => c.find[0] === q || c.airports[q.toUpperCase()] !== undefined ? 5
    : c.find[0].startsWith(q) ? 4
    : c.find.slice(1).some(n => n.startsWith(q)) ? 3
    : c.find.some(n => n.includes(' ' + q)) ? 2
    : q.length > 2 && c.find[0].includes(q) ? 1 : 0;
  return data.cities.map(c => [score(c), c]).filter(x => x[0])
    .sort((a, b) => b[0] - a[0] || b[1].total - a[1].total).slice(0, 8)
    .map(([, c]) => ({key: c.name, code: Object.keys(c.airports).join(' '), name: c.name + (where(c) && ', ' + where(c))}));
}

// What From and To ask for as pages, a city to each: [{name, city, routes,
// only, back}]. Every route has a hub at one end, so the hubs of the other box
// narrow the routes (`only`); `back` is asked from the city. A hub alone in From
// is no page: it narrows the matrix and the map. Without a timetable those have
// nothing to show, and every city with tails is a page.
function pages() {
  const outer = ask.from.filter(n => !isHub(n));
  const page = (name, only, back) => {
    const city = named(name);
    return {name, city, only, back, routes: city ? city.routes.filter(r => !only || only.includes(data.hubs[r.hub])) : []};
  };
  if (!ask.to.length && !outer.length && !data.seasons.length) return data.cities.map(c => page(c.name, ask.from.length ? ask.from : null)).filter(p => p.routes.length);
  if (!ask.to.length) return outer.length ? ask.from.map(name => page(name, null, true)) : [];
  return ask.to.flatMap(name => {
    const back = isHub(name) ? outer.map(from => page(from, [name], true)) : [], from = back.length ? ask.from.filter(isHub) : ask.from;
    return back.length && !from.length ? back : [...back, page(name, from.length ? from : null)];
  });
}

// The network as the controls narrow it: from the hubs in From, by the kinds of aircraft left on
function view() {
  const hubs = Object.keys(data.hubs).filter(h => ask.from.includes(data.hubs[h]));
  const left = s => off.size ? Math.min(s.flights, sum(Object.keys(s.by).filter(k => !off.has(k)).map(k => s.by[k]))) : s.flights;
  return data.cities.map(c => ({...c, routes: c.routes.filter(r => !hubs.length || hubs.includes(r.hub))
      .map(r => ({...r, seasons: r.seasons.map(s => s && {...s, flights: left(s)})})).filter(r => r.seasons[season] && r.seasons[season].flights)}))
    .filter(c => c.routes.length);
}

// ── the overview: a matrix ─────────────────────────────────────────────
// How dark a cell is: under 4 flights a week, under 7, daily, twice, more
const level = n => 1 + [4, 7, 14, 28].filter(x => n >= x).length;
const square = k => '<i class="sw ' + k + '" role="img" aria-label="' + KINDS[k] + '" title="' + KINDS[k] + '"></i>';

function matrix(all) {
  const cols = Object.keys(data.airlines).filter(a => all.some(c => flown(c.routes, season, a))), sums = cols.length > 1;       // one airline is its own sum
  const cell = (n, shade) => n ? '<td class="num' + (shade ? ' lv' + level(n) : '') + '">' + nf(n) + '</td>' : '<td class="num dim">&middot;</td>';
  let h = '<table class="table table--page netgrid"><thead><tr><th>' + (ask.from.length ? 'From ' + esc(list(ask.from)) + ' to' : 'To') + '</th>'
    + cols.map(a => '<th class="num" title="' + esc(data.airlines[a][0]) + '"><span class="wide">' + esc(data.airlines[a][1]) + '</span><span class="tight">' + a + '</span></th>').join('')
    + (sums ? '<th class="num">All</th>' : '') + '</tr></thead>';
  ORDER.filter(r => all.some(c => c.region === r)).forEach(r => {
    const here = all.filter(c => c.region === r).sort((a, b) => flown(b.routes, season) - flown(a.routes, season) || a.name.localeCompare(b.name));
    h += '<tbody><tr class="region"><th scope="rowgroup"><button type="button" class="fold__sum" data-region="' + esc(r) + '" aria-expanded="' + open.has(r) + '">'
      + esc(r) + '</button> <span class="netsub">' + cityCount(here.length) + '</span></th>'
      + cols.map(a => cell(sum(here.map(c => flown(c.routes, season, a))))).join('') + (sums ? cell(sum(here.map(c => flown(c.routes, season)))) : '') + '</tr>';
    if (open.has(r)) h += here.map(c => '<tr data-href="' + link({...ask, to: [c.name]}) + '" data-city="' + esc(c.name) + '"><td><a href="' + link({...ask, to: [c.name]}) + '">' + esc(c.name) + '</a> '
      + fleets(c.routes, season).filter(k => !off.has(k)).map(square).join(' ') + ' <span class="netsub">' + esc(where(c)) + '</span></td>'
      + cols.map(a => cell(flown(c.routes, season, a), true)).join('') + (sums ? cell(flown(c.routes, season)) : '') + '</tr>').join('');
    h += '</tbody>';
  });
  return h + '</table>';
}
const cityCount = n => n + (n === 1 ? ' city' : ' cities');

// ── the overview: a map ────────────────────────────────────────────────
// A line from a hub to a city is as wide as it is flown, in the colour of the
// fleet whose tails are read if one of them flies it. With pages open, their
// routes stand out.
function drawMap(all, shown) {
  const on = new Set(shown.flatMap(p => p.routes.map(r => r.hub + '>' + p.city.name)));
  const at = Object.fromEntries(Object.entries(data.hubs).map(([h, name]) => [h, named(name).at]));
  const lines = all.filter(c => c.at[0] != null).flatMap(c => Object.keys(data.hubs).map(h => ({c, h, routes: c.routes.filter(r => r.hub === h)}))).filter(l => l.routes.length)
    .map(l => ({...l, n: flown(l.routes, season), kind: fleets(l.routes, season).filter(k => !off.has(k))[0] || 'other', on: on.has(l.h + '>' + l.c.name)}));
  const most = Math.max(1, ...lines.map(l => l.n)), busiest = Math.max(1, ...all.map(c => flown(c.routes, season)));
  const rank = l => (l.on ? 1e6 : 0) + (l.kind === 'other' ? 0 : 1e5) + l.n;
  const by = routes => airlines(routes, season).map(a => esc(data.airlines[a][1]) + ' ' + flown(routes, season, a)).join(', ');
  const tip = (head, n, rest, act) => '<b>' + head + '</b><br>' + plural(n, 'flight') + ' a week' + rest + '<br><span class="d">click ' + act + '</span>';
  const marks = all.filter(c => c.at[0] != null && !isHub(c.name)).map(c => {
    const n = flown(c.routes, season), kind = fleets(c.routes, season).filter(k => !off.has(k))[0] || 'other', sel = shown.some(p => p.city === named(c.name));
    return {at: c.at, name: c.name, n, big: sel || kind !== 'other', r: 1.5 + 3 * Math.sqrt(n / busiest) + (kind === 'other' ? 0 : 1.5), cls: kind + (sel ? ' sel' : ''), rank: (sel ? 2e6 : 0) + (kind === 'other' ? 0 : 1e5) + n,
      tip: tip(esc(c.name) + (where(c) && ', ' + esc(where(c))), n, ': ' + by(c.routes), 'for its routes'), go: () => pick({to: [c.name]})};
  });
  const hubs = Object.entries(data.hubs).map(([h, name]) => {
    const mine = lines.filter(l => l.h === h), only = ask.from.length === 1 && ask.from[0] === name;
    return {at: at[h], name, big: mine.length > 0, r: mine.length ? 5.5 : 3.5, cls: 'hub' + (mine.length ? '' : ' dim'), rank: 1e6 + mine.length,
      tip: '<b>' + esc(name) + '</b><br>' + cityCount(mine.length) + ' from here<br><span class="d">click ' + (only ? 'for every hub' : 'to see only these') + '</span>', go: () => pick({from: only ? [] : [name], to: []})};
  });
  map = map || RouteMap($('net-map'), 'The cities the Lufthansa Group flies to; the table lists the same');
  map.draw({
    lines: lines.sort((a, b) => rank(a) - rank(b)).map(l => ({
      a: at[l.h], b: l.c.at, width: (0.75 + 3.75 * Math.sqrt(l.n / most)).toFixed(2), cls: l.kind + (on.size ? (l.on ? ' picked' : ' dim') : ''),
      tip: tip(esc(data.hubs[l.h]) + ' &ndash; ' + esc(l.c.name), l.n, ': ' + by(l.routes), 'for the route'), go: () => pick({from: [data.hubs[l.h]], to: [l.c.name]})})),
    marks: [...hubs, ...marks].sort((a, b) => b.rank - a.rank),
    missing: all.filter(c => c.at[0] == null).map(c => c.name),
  });
}

// ── a city ─────────────────────────────────────────────────────────────
// The answer in a sentence: who flies there, season by season
function answer(routes) {
  const who = a => list(a.map(x => data.airlines[x][0]));
  let before = null;
  return data.seasons.map((s, i) => {
    const now = airlines(routes, i), n = flown(routes, i);
    const more = before && now.filter(a => !before.includes(a)), less = before && before.filter(a => !now.includes(a));
    const text = !now.length ? 'none' : !before || !before.length || now.length === 1 || (more.length && less.length) ? who(now)
      : more.length ? 'also ' + who(more) : less.length ? 'without ' + who(less) : 'the same';
    before = now;
    return '<b>' + esc(s.name) + ':</b> ' + esc(text) + (n ? ', ' + plural(n, 'flight') + ' a week' : '');
  }).join('. ') + '.';
}

function flightNumbers(r) {
  const all = [...new Set([...r.seasons.flatMap(s => s ? s.numbers : []), ...r.out.map(f => f.flight.slice(2))].map(Number))].sort((a, b) => a - b).map(n => r.airline + n);
  return all.length < 4 ? esc(all.join(', ')) : '<span title="' + esc(all.join(', ')) + '">' + esc(all.slice(0, 2).join(', ')) + ' + ' + (all.length - 2) + '</span>';
}

const hasTails = r => r.out.length + r.back.length > 0;

function routeTable({city, routes, back}, isOpen) {
  const several = Object.keys(city.airports).length > 1;       // then each route says which airport it is
  const inSeason = (s, i) => s
    ? '<td class="num" data-season="' + esc(data.seasons[i].name) + '">' + s.flights + '</td><td>'
      + s.aircraft.map(([t, n]) => '<span>' + (s.aircraft.length > 1 ? n + ' &times; ' : '') + esc(t) + '</span>').join(', ') + '</td>'
    : '<td class="num dim" data-season="' + esc(data.seasons[i].name) + '">&mdash;</td><td></td>';
  const flights = r => {
    const ways = [[r.out, 'To ' + city.name], [r.back, 'From ' + city.name]].filter(([fs]) => fs.length);
    return !ways.length ? '' : '<tr class="nettails"><td colspan="' + (3 + 2 * data.seasons.length) + '"><button type="button" class="fold__sum" data-route="' + key(r) + '" aria-expanded="' + isOpen(r) + '">'
      + 'Next flights with their tails</button> <span class="netsub">' + esc(ways.map(([fs, way]) => fs.length + ' ' + way.toLowerCase().replace(city.name.toLowerCase(), city.name)).join(', ')) + '</span>'
      + (isOpen(r) ? '<div class="netways">' + (back ? ways.reverse() : ways).map(([fs, way]) => '<div><p class="fp-label">' + esc(way) + ', ' + [...new Set(fs.map(f => f.flight))].sort().join(', ') + '</p>' + flightTable(fs) + '</div>').join('') + '</div>' : '')
      + '</td></tr>';
  };
  return '<table class="table netroutes"><colgroup><col class="c-airline"><col class="c-route"><col class="c-flight">'
    + data.seasons.map(() => '<col class="c-week"><col>').join('') + '</colgroup><thead><tr><th rowspan="2">Airline</th><th rowspan="2">Route</th><th rowspan="2">Flight</th>'
    + data.seasons.map(s => '<th colspan="2" class="netseason">' + esc(s.name) + '</th>').join('') + '</tr><tr>'
    + data.seasons.map(() => '<th class="num">A week</th><th>Aircraft</th>').join('') + '</tr></thead><tbody>'
    + routes.map(r => '<tr class="netroute"><td><b>' + esc((data.airlines[r.airline] || [r.airline])[0]) + '</b></td>'
      + '<td><span class="mono">' + r.hub + ' &rarr; ' + r.dest + '</span> <span class="netsub">' + esc(data.hubs[r.hub]) + (several ? ' to ' + esc(city.airports[r.dest] || city.name) : '') + '</span></td>'
      + '<td class="mono">' + flightNumbers(r) + '</td>' + r.seasons.map(inSeason).join('') + '</tr>' + flights(r)).join('')
    + '</tbody></table>';
}

function details(shown) {
  const open = shown.flatMap(p => p.routes).filter(hasTails), alone = open.length === 1;       // the only ones are open from the start
  const isOpen = r => flipped.has(key(r)) !== alone;
  return shown.map(p => {
    const name = p.city ? p.city.name : p.name, title = !p.back ? name + (p.only ? ', from ' + list(p.only, 'or') : '') : p.only ? name + ' to ' + list(p.only, 'or') : 'From ' + name;
    return '<article class="netcity"><h3 class="fp-h3">' + esc(title) + '</h3>'
      + (p.routes.length ? (data.seasons.length ? '<p class="netanswer">' + answer(p.routes) + '</p>' : '') + routeTable(p, isOpen)
          + (p.back && data.seasons.length ? '<p class="aside">Counted from the hubs; the flights back run as often.</p>' : '')
        : '<p class="empty">' + (data.seasons.length ? 'No non-stop flight of the group in ' + esc(list(data.seasons.map(s => s.name.toLowerCase()), 'or')) + '.' : 'No flight with a known tail.') + (p.city ? '' : ' The city may go by another name here.') + '</p>')
      + (p.city && isHub(p.city.name) && !p.only ? '<p class="netmore"><a class="tail-link" href="' + link({...ask, from: [p.city.name], to: []}) + '" data-hub="' + esc(p.city.name) + '">Every city from ' + esc(p.city.name) + '</a></p>' : '')
      + '</article>';
  }).join('')
    + (tails === 'bad' ? '<p class="aside">The flights with their tails could not be loaded.</p>'
      : '<p class="aside">Tails are known for Lufthansa&rsquo;s 747-8 and A380 only, up to nine days ahead.'
        + (open.length ? ' Holds: the chance that the tail published now is still the one that flies. Pencilled: an early plan. F and C: seats in First and Business. &#9733; your tails.' : '') + '</p>');
}

// What was counted and who it comes from. The provider asks for its name and a
// link that says where a visitor came from, so no "noreferrer" here.
const source = seasons => '<p class="aside">Non-stop flights from the group&rsquo;s hubs: ' + esc(list(Object.values(data.hubs)))
  + '. Other bases, such as those of Eurowings, are not counted. '
  + seasons.map(s => esc(s.name) + ': the week of ' + day(s.week) + (s.basis === 'flown' ? ', as flown. ' : ', as planned on ' + day(s.loaded) + '. ')).join('')
  + 'Timetables from <a class="tail-link" href="https://aerodatabox.com" target="_blank" rel="noopener">AeroDataBox</a>.</p>';

// ── drawing ────────────────────────────────────────────────────────────
const link = q => '?network=' + q.to.map(encodeURIComponent).join(',') + (q.from.length ? '&dep=' + q.from.map(encodeURIComponent).join(',') : '') + (q.map ? '&view=map' : '');

// The controls for what is on the page: they change it in place, so they keep the focus
function drawTools(shown) {
  const tools = [];
  if (ask.from.length || ask.to.length) {
    const all = el('button', 'fp-btn', 'All cities');
    all.type = 'button';
    all.addEventListener('click', () => pick({from: [], to: []}));
    tools.push(all);
  }
  if (data.seasons.length && (ask.map || !shown.length)) {
    Object.entries(KINDS).forEach(([k, name]) => {
      const box = el('span', 'fchk' + (off.has(k) ? ' off' : ''));
      box.append(el('i', 'sw ' + k), name);
      box.setAttribute('role', 'checkbox'); box.setAttribute('aria-checked', String(!off.has(k))); box.tabIndex = 0;
      const flip = () => { if (!off.delete(k)) off.add(k); box.classList.toggle('off', off.has(k)); box.setAttribute('aria-checked', String(!off.has(k))); drawBody(); };
      box.addEventListener('click', flip);
      box.addEventListener('keydown', e => { if (e.key === ' ' || e.key === 'Enter') { e.preventDefault(); flip(); } });
      tools.push(box);
    });
    if (data.seasons.length > 1) tools.push(seg(data.seasons.map((s, i) => [i, s.name]), season, i => { season = i; drawBody(); }, 'Season'));
  }
  if (data.seasons.length) tools.push(seg([[true, 'Map'], [false, 'Table']], ask.map, v => pick({map: v}), 'Show as'));
  $('net-tools').replaceChildren(...tools);
}

function drawBody() {
  const shown = pages();
  const over = data.seasons.length && (ask.map || !shown.length), all = over ? view() : [];
  $('net-head').hidden = !over;
  if (over) {
    const one = shown.length === 1 && shown[0].city ? shown[0] : null, n = one && flown(one.routes, season);       // the answer next to the map, its page is below
    const say = one ? '<b class="pick">' + esc(one.city.name) + '</b> ' + (n ? esc(list(airlines(one.routes, season).map(a => data.airlines[a][0]))) + ', ' + plural(n, 'flight') + ' a week' : 'no flight in ' + esc(data.seasons[season].name.toLowerCase()))
      : ask.map ? 'Line width = flights a week, one way; pick a city, a hub or a line' : 'Flights a week, one way; pick a city for its routes';
    const shared = all.filter(c => airlines(c.routes, season).length > 1).length;
    $('net-head').innerHTML = '<span>' + say + '</span><span class="netright">' + cityCount(all.length) + (shared ? ', ' + shared + ' with more than one airline' : '') + '</span>';
  }
  $('net-map').hidden = !over || !ask.map;
  if (over && ask.map) drawMap(all, shown.filter(p => p.city));
  $('net').innerHTML = (!data.seasons.length ? '<p class="empty">The timetable of the group is not loaded yet' + (shown.length ? ': these are the routes whose tails are known.' : '.') + '</p>' : '')
    + (shown.length ? details(shown) : ask.map ? '' : all.length ? matrix(all) : '<p class="empty">No route is left with these aircraft.</p>')
    + (data.seasons.length ? source(shown.length ? data.seasons : [data.seasons[season]]) : '');
  return shown;
}
function draw() { if (data) drawTools(drawBody()); }

// Show this: {from, to, map}, cities by name or by an airport's code. Resolves
// to the same with every city by its name.
function show(question) {
  if (!data) $('net').replaceChildren(state('wait', 'Loading the network'));
  latest = question;
  return load().then(() => {
    if (question !== latest) return null;            // asked for something else while it loaded
    const byName = cities => [...new Set(cities.map(c => (named(c) || {name: c}).name))];
    const now = {...question, from: byName(question.from), to: byName(question.to)};
    if (String(now.from) !== String(ask.from) || String(now.to) !== String(ask.to)) flipped.clear();
    ask = now;
    draw();
    if (tails === 'bad' || Date.now() - tailsAt > TAILS_MS) loadTails();
    return now;
  }).catch(e => { console.error(e); $('net').replaceChildren(state('bad', 'The network could not be loaded')); return null; });
}

$('net').addEventListener('click', e => {
  const on = sel => e.target.closest(sel), plain = !(e.metaKey || e.ctrlKey || e.shiftKey);       // a new tab stays the link's own
  const region = on('tr.region'), route = on('button[data-route]'), city = on('tr[data-city]'), hub = on('a[data-hub]'), flight = on('tr[data-num]');
  const again = sel => { drawBody(); $('net').querySelector(sel).focus(); };
  if (region) {
    const r = region.querySelector('button').dataset.region;
    if (!open.delete(r)) open.add(r);
    again('button[data-region="' + r + '"]');
  } else if (route) {
    if (!flipped.delete(route.dataset.route)) flipped.add(route.dataset.route);
    again('button[data-route="' + route.dataset.route + '"]');
  } else if (flight && !on('a')) {
    Flight.open(flight.dataset.num, flight.dataset.fdate);
  } else if ((city || hub) && plain) {
    e.preventDefault();
    pick(city ? {to: [city.dataset.city]} : {from: [hub.dataset.hub], to: []});
  }
});
// a flight opens from the keyboard as well
$('net').addEventListener('keydown', e => { if (e.key === 'Enter' && e.target.matches('tr[data-num]')) Flight.open(e.target.dataset.num, e.target.dataset.fdate); });

return {find, show, link, connect: o => { pick = o.pick; flightTable = o.flightTable; }};
})();
