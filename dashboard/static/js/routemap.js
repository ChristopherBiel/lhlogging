// A world map of routes (window.RouteMap): lines between places and a mark on
// each, to pan, zoom and pick from. /book draws two: the group's network
// (network.js) and where one tail has been (book.js).
//
// Basemap and marks share one coordinate system — x = longitude, y = -latitude
// (equirectangular) — so pan and zoom are nothing but the viewBox, and a mark
// needs no projection maths. The outline comes from this app, so no tile
// server ever sees a visitor.
window.RouteMap = (() => {
'use strict';

const {el} = window.Page;
const SVGNS = 'http://www.w3.org/2000/svg';
// The outline is Natural Earth 1:110m: past a 12-degree window it degrades into
// abstract polygons. 12 degrees still puts ~50px between Haneda and Narita.
const MIN_W = 12;
let world = null;                       // the outline, asked for once

function shape(tag, attrs) {
  const e = document.createElementNS(SVGNS, tag);
  for (const k in attrs) if (attrs[k] != null) e.setAttribute(k, attrs[k]);
  return e;
}
const within = (v, lo, hi) => lo > hi ? (lo + hi) / 2 : Math.min(hi, Math.max(lo, v));   // no room: the middle

// A gentle arc to the north, so that parallel routes separate. Ends are [lat, lon].
function arc(a, b) {
  const x1 = a[1], y1 = -a[0], x2 = b[1], y2 = -b[0], dx = x2 - x1, dy = y2 - y1;
  const up = dx > 0 ? -1 : 1, k = 0.16;
  return 'M' + x1 + ',' + y1 + ' Q' + ((x1 + x2) / 2 - up * dy * k).toFixed(3) + ',' + ((y1 + y2) / 2 + up * dx * k).toFixed(3) + ' ' + x2 + ',' + y2;
}

// A map in `host`, called `name`. draw({lines, marks, missing}):
//   lines    [{a, b, width, cls, tip, go}], the last on top
//   marks    [{at, name, r, cls, big, tip, go}], the most important first: it
//            gets its label first, and the small ones stay on top to be hit
//   missing  names of places without a position, which the map says it lacks
// `tip` is the HTML of a tooltip, `go` what a click does, `key` that a keyboard
// reaches it. Widths and radii are in pixels at any zoom.
return (host, name) => {
  const wrap = host.appendChild(el('div', 'mapwrap fp-reg')), note = host.appendChild(el('p', 'mapnote'));
  const svg = wrap.appendChild(shape('svg', {class: 'mapsvg', role: 'group', 'aria-label': name}));
  const land = svg.appendChild(shape('path', {class: 'land'})), layer = svg.appendChild(shape('g'));
  const ctl = wrap.appendChild(el('div', 'mapctl')), tip = wrap.appendChild(el('div', 'maptip'));
  let V = null, lines = [], marks = [], moved = 0;                  // V: the window, {x, y, w} in degrees
  world = world || fetch('/book/world.json').then(r => r.json());
  world.then(w => land.setAttribute('d', w.path)).catch(() => { world = null; });      // the routes show without it

  /* Sets the window, then re-sizes what must stay constant on screen: inside a
     scaled viewBox a CSS px is a user unit, so radii and labels would otherwise
     grow with the zoom. */
  function place() {
    const box = svg.getBoundingClientRect();
    if (!box.width) return;                                         // hidden: the observer calls again
    if (!V) return fit();
    V.w = within(V.w, MIN_W, 360);
    const k = V.w / box.width, h = k * box.height;                  // k: degrees to a pixel
    V.x = within(V.x, -186, 186 - V.w);
    V.y = within(V.y, -88, 62 - h);
    svg.setAttribute('viewBox', V.x + ' ' + V.y + ' ' + V.w + ' ' + h);
    // A label stands right of its mark or, where another label, a big mark, the
    // buttons or the edge are in the way, left of it, above or below; with no room
    // at all it waits for a closer look.
    const spot = m => ({x: (m.at[1] - V.x) / k, y: (-m.at[0] - V.y) / k}), c = ctl.getBoundingClientRect();
    const taken = marks.filter(m => m.big).map(m => { const p = spot(m); return {m, x: p.x - m.r, x2: p.x + m.r, y: p.y - m.r, y2: p.y + m.r}; });
    taken.push({x: c.left - box.left, x2: c.right - box.left, y: c.top - box.top, y2: c.bottom - box.top});
    marks.forEach(m => {
      const p = spot(m), gap = m.r + 3.5, wide = m.name.length * 6.4;
      m.dot.setAttribute('r', (m.r * k).toFixed(4));
      const free = (m.big || V.w < 100) && [['start', gap, 0], ['end', -gap, 0], ['middle', 0, -gap - 5.5], ['middle', 0, gap + 5.5]].map(([side, dx, dy]) => {
          const x = p.x + dx - wide * {start: 0, middle: 0.5, end: 1}[side];
          return {m, side, dx, dy, x, x2: x + wide, y: p.y + dy - 5.5, y2: p.y + dy + 5.5};
        }).find(l => l.x > 0 && l.x2 < box.width && l.y > 0 && l.y2 < box.height
          && !taken.some(t => t.m !== m && l.x < t.x2 && l.x2 > t.x && l.y < t.y2 && l.y2 > t.y));
      m.text.style.display = free ? '' : 'none';
      if (!free) return;
      taken.push(free);
      m.text.setAttribute('text-anchor', free.side);
      m.text.setAttribute('x', (m.at[1] + free.dx * k).toFixed(4));
      m.text.setAttribute('y', (-m.at[0] + (free.dy + 3.7) * k).toFixed(4));
      m.text.setAttribute('font-size', (10.5 * k).toFixed(4));
      m.text.setAttribute('stroke-width', (3 * k).toFixed(4));
    });
  }

  // The window that holds every mark
  function fit() {
    const box = svg.getBoundingClientRect(), tall = box.height / box.width;
    const xs = marks.map(m => m.at[1]), ys = marks.map(m => -m.at[0]);
    if (!box.width) return;
    V = {x: -180, y: -75, w: 360};
    if (marks.length) {
      const x0 = Math.min(...xs), x1 = Math.max(...xs), y0 = Math.min(...ys), y1 = Math.max(...ys);
      // on a tall canvas, fitting every longitude buys mostly empty ocean: cap the
      // latitude shown at ~1.9x what the marks need, and leave the rest to panning
      const high = (y1 - y0) * 1.18 / tall, w = Math.max(Math.min(Math.max((x1 - x0) * 1.1, high), high * 1.9), 20);
      V = {x: (x0 + x1) / 2 - w / 2, y: (y0 + y1) / 2 - w * tall / 2, w};
    }
    place();
  }

  function zoom(f, cx, cy) {                                        // about a point of the page, else the middle
    if (!V) return;
    const box = svg.getBoundingClientRect(), fx = cx == null ? 0.5 : (cx - box.left) / box.width, fy = cy == null ? 0.5 : (cy - box.top) / box.height;
    const w = within(V.w * f, MIN_W, 360), tall = box.height / box.width;
    V = {x: V.x + (V.w - w) * fx, y: V.y + (V.w - w) * tall * fy, w};
    place();
  }
  [['+', 'Zoom in (or pinch, or Ctrl or Cmd and scroll)', () => zoom(1 / 1.5)], ['\u2212', 'Zoom out', () => zoom(1.5)], ['FIT', 'Reset view', fit]].forEach(([sign, title, act]) => {
    const b = ctl.appendChild(el('button', sign.length > 1 ? 'sm' : '', sign));
    b.type = 'button'; b.title = title;
    b.setAttribute('aria-label', title);
    b.addEventListener('click', act);
  });

  function draw(o) {
    light(null);
    lines = o.lines; marks = o.marks;
    const acts = (e, i, kind) => shape(kind, {['data-' + (kind === 'path' ? 'line' : 'mark')]: i, tabindex: e.go && e.key ? 0 : null,
      role: e.go && e.key ? 'button' : null, 'aria-label': e.key || null});
    layer.replaceChildren();
    lines.forEach((l, i) => {
      const d = arc(l.a, l.b), hit = acts(l, i, 'path');
      l.path = shape('path', {d, class: 'rt ' + (l.cls || ''), 'stroke-width': l.width});
      hit.setAttribute('d', d);
      hit.setAttribute('class', 'rthit');                           // a wide unseen twin takes the pointer
      layer.append(l.path, hit);
    });
    marks.forEach((m, i) => {
      m.dot = acts(m, i, 'circle');
      m.dot.setAttribute('cx', m.at[1]);
      m.dot.setAttribute('cy', -m.at[0]);
      m.dot.setAttribute('class', 'mk ' + (m.cls || '') + (m.go ? '' : ' mk--still'));
      m.text = shape('text', {class: 'mklbl'});
      m.text.textContent = m.name;
      layer.append(m.dot);
    });
    layer.append(...marks.map(m => m.text));
    const missing = o.missing || [];
    note.textContent = missing.length ? 'Not on the map, their position is unknown: ' + missing.join(', ') + '.' : '';
    place();
  }

  // ── pointer and keyboard ─────────────────────────────────────────────
  const at = e => { const t = e.target.closest('[data-line], [data-mark]'); return t && (t.dataset.line ? lines[t.dataset.line] : marks[t.dataset.mark]); };
  const fingers = new Map();
  let last = null, pinch = 0, lit = null;
  function light(o) {
    if (lit === o) return;
    if (lit && lit.path) lit.path.classList.remove('on');
    if (o && o.path) o.path.classList.add('on');
    tip.classList.toggle('show', !!o);
    if (o) tip.innerHTML = o.tip;
    lit = o;
  }
  function beside(e) {                                              // the tooltip next to the pointer, inside the map
    const box = wrap.getBoundingClientRect();
    tip.style.left = within(e.clientX - box.left + 14, 6, box.width - tip.offsetWidth - 8) + 'px';
    tip.style.top = within(e.clientY - box.top + 14, 6, box.height - tip.offsetHeight - 8) + 'px';
  }
  svg.addEventListener('pointerover', e => { light(moved > 4 && last ? null : at(e)); if (lit) beside(e); });
  svg.addEventListener('pointerleave', () => light(null));
  svg.addEventListener('click', e => { const t = at(e); if (t && t.go && moved < 5) t.go(); });
  svg.addEventListener('keydown', e => {
    const t = (e.key === 'Enter' || e.key === ' ') && at(e);
    if (t && t.go) { e.preventDefault(); t.go(); }
  });
  const spread = () => { const [a, b] = [...fingers.values()]; return {x: (a.x + b.x) / 2, y: (a.y + b.y) / 2, d: Math.hypot(a.x - b.x, a.y - b.y)}; };
  // Deliberately no setPointerCapture: capturing retargets the click to the
  // <svg>, so a mark's own click would never fire. Following the drag on the
  // window keeps clicks intact and also a pointer that leaves the map.
  svg.addEventListener('pointerdown', e => {
    fingers.set(e.pointerId, {x: e.clientX, y: e.clientY});
    moved = 0;
    last = fingers.size === 1 ? {x: e.clientX, y: e.clientY} : null;
    if (fingers.size === 2) pinch = spread().d;
    svg.classList.toggle('grabbing', fingers.size === 1);
  });
  window.addEventListener('pointermove', e => {
    if (lit) beside(e);
    if (!fingers.has(e.pointerId)) return;
    fingers.set(e.pointerId, {x: e.clientX, y: e.clientY});
    if (fingers.size === 2) {                                       // pinch: zoom about the middle
      const p = spread();
      if (pinch > 0 && p.d > 0) { zoom(pinch / p.d, p.x, p.y); moved += 10; }
      pinch = p.d;
    } else if (last) {
      const k = V.w / svg.getBoundingClientRect().width, dx = e.clientX - last.x, dy = e.clientY - last.y;
      moved += Math.abs(dx) + Math.abs(dy);                         // tells a drag from a click
      if (moved > 4) light(null);
      V.x -= dx * k; V.y -= dy * k;
      last = {x: e.clientX, y: e.clientY};
      place();
    }
  });
  const lift = e => { if (fingers.delete(e.pointerId)) { last = null; svg.classList.remove('grabbing'); } };
  window.addEventListener('pointerup', lift);
  window.addEventListener('pointercancel', lift);
  // The wheel alone scrolls the page, which goes on below the map. A pinch on a
  // trackpad arrives as a wheel with Ctrl.
  svg.addEventListener('wheel', e => {
    if (!e.ctrlKey && !e.metaKey) return;
    e.preventDefault();
    zoom(Math.exp(e.deltaY * (e.ctrlKey ? 0.01 : 0.0016)), e.clientX, e.clientY);
  }, {passive: false});
  new ResizeObserver(place).observe(svg);                           // also when its section is shown

  return {draw, fit};
};
})();
