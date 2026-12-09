/* UMPD Log front page: hand-built SVG charts + the client-side search log.
   No dependencies. Reads window.FP (front-page numbers, embedded at freeze
   time) and fetches data/log.json (every incident, dictionary-encoded). */
(function () {
	'use strict';
	const FP = window.FP;
	const NS = 'http://www.w3.org/2000/svg';
	const CATS = ['traffic', 'violent', 'medical', 'property', 'harassment', 'drugs', 'other']; // palette order
	const fmt = n => n.toLocaleString('en-US');
	const $ = (s, el = document) => el.querySelector(s);
	const $$ = (s, el = document) => Array.from(el.querySelectorAll(s));
	const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

	function el(tag, attrs, parent) {
		const n = document.createElementNS(NS, tag);
		for (const k in attrs || {}) n.setAttribute(k, attrs[k]);
		if (parent) parent.appendChild(n);
		return n;
	}
	function svgIn(container, h) {
		container.innerHTML = '';
		const w = Math.max(container.clientWidth, 120);
		const s = el('svg', { viewBox: `0 0 ${w} ${h}`, width: w, height: h }, container);
		return { s, w, h };
	}
	function text(parent, x, y, str, attrs) {
		const t = el('text', Object.assign({ x, y, 'font-size': 11.5 }, attrs || {}), parent);
		t.textContent = str;
		return t;
	}
	// Rounded-top bar anchored to a baseline
	function barPath(x, y, w, h, r) {
		r = Math.min(r, w / 2, h);
		if (h <= 0) return '';
		return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`;
	}

	// ── tooltip ───────────────────────────────────────────────
	const tip = $('#tip');
	function showTip(html, ev) {
		tip.innerHTML = html;
		tip.hidden = false;
		const pad = 14, r = tip.getBoundingClientRect();
		let x = ev.clientX + pad, y = ev.clientY - r.height - pad;
		if (x + r.width > innerWidth - 8) x = ev.clientX - r.width - pad;
		if (y < 8) y = ev.clientY + pad;
		tip.style.left = x + 'px';
		tip.style.top = y + 'px';
	}
	const hideTip = () => { tip.hidden = true; };
	function hover(node, html) {
		node.addEventListener('mousemove', e => showTip(typeof html === 'function' ? html() : html, e));
		node.addEventListener('mouseleave', hideTip);
	}

	// ── dates (all naive local time, handled in UTC to avoid DST shifts) ──
	const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
	const parseISO = s => { const [y, m, d] = s.slice(0, 10).split('-').map(Number); return Date.UTC(y, m - 1, d); };
	const dLabel = ms => { const d = new Date(ms); return `${MONTHS[d.getUTCMonth()]} ${d.getUTCDate()}, ${d.getUTCFullYear()}`; };
	function tLabel(ms) {
		const d = new Date(ms); let h = d.getUTCHours(); const m = String(d.getUTCMinutes()).padStart(2, '0');
		const ap = h < 12 ? 'a.m.' : 'p.m.'; h = h % 12 || 12;
		return `${h}:${m} ${ap}`;
	}
	const hourLabel = h => h === 0 ? 'midnight' : h === 12 ? 'noon' : (h % 12) + (h < 12 ? ' a.m.' : ' p.m.');
	const cap = s => s.charAt(0).toUpperCase() + s.slice(1);
	const END = parseISO(FP.coverage_end) + 86400000 - 1;

	// Relative times in "The latest" rail
	$$('time[data-dt]').forEach(t => {
		const ms = Date.UTC(...t.dataset.dt.split(/[- :]/).map((v, i) => i === 1 ? v - 1 : +v));
		t.textContent = `${MONTHS[new Date(ms).getUTCMonth()]} ${new Date(ms).getUTCDate()}, ${tLabel(ms)}`;
	});

	// ── chart: week bars in the rail ──────────────────────────
	function weekBars() {
		const c = $('#week-bars'); if (!c) return;
		const days = FP.week.days, { s, w, h } = svgIn(c, 56);
		const max = Math.max(...days.map(d => d.n), 1), gap = 6, bw = (w - gap * 6) / 7;
		days.forEach((d, i) => {
			const bh = (d.n / max) * (h - 18), x = i * (bw + gap);
			el('path', { d: barPath(x, h - 16 - bh, bw, Math.max(bh, d.n ? 2 : 0), 3), fill: 'var(--bar)' }, s);
			el('rect', { x, y: h - 16, width: bw, height: 1, fill: 'var(--rule-2)' }, s);
			text(s, x + bw / 2, h - 3, d.label[0] + d.label.slice(1, 2), { 'text-anchor': 'middle', 'font-size': 10.5 });
			hover(el('rect', { x, y: 0, width: bw, height: h, class: 'hit' }, s), `<b>${d.label}, ${dLabel(parseISO(d.date))}</b><br>${d.n} incident${d.n === 1 ? '' : 's'}`);
		});
	}

	// ── chart: yearly bars for findings ───────────────────────
	function yearBars(c, spec, big) {
		const data = spec.data, H = big ? 230 : 120;
		const { s, w, h } = svgIn(c, H);
		const top = 18, bottom = 20, max = Math.max(...data.map(d => d.n), 1);
		const gap = data.length > 10 ? 3 : 5, bw = (w - gap * (data.length - 1)) / data.length;
		const maxI = data.findIndex(d => d.n === max);
		data.forEach((d, i) => {
			const x = i * (bw + gap), bh = (d.n / max) * (h - top - bottom), y = h - bottom - bh;
			const hi = d.year === spec.highlight;
			el('path', { d: barPath(x, y, bw, bh, 3), fill: hi ? 'var(--accent)' : 'var(--bar-dim)' }, s);
			if (hi || i === 0 || (i === maxI && !hi)) {
				const va = i === 0 ? 'start' : i === data.length - 1 ? 'end' : 'middle';
				text(s, va === 'start' ? x : va === 'end' ? x + bw : x + bw / 2, y - 5, fmt(d.n), { 'text-anchor': va, class: hi ? 'lbl-accent' : 'lbl-strong', 'font-size': big ? 13 : 11.5 });
			}
			if (i === 0 || i === data.length - 1 || d.year === spec.marker) {
				const edge = i === 0 ? 'start' : i === data.length - 1 ? 'end' : 'middle';
				text(s, edge === 'start' ? x : edge === 'end' ? x + bw : x + bw / 2, h - 5, edge !== 'middle' ? d.year : "'" + String(d.year).slice(2), { 'text-anchor': edge, 'font-size': 11 });
			}
			hover(el('rect', { x: x - gap / 2, y: 0, width: bw + gap, height: h, class: 'hit' }, s), `<b>${d.year}</b><br>${fmt(d.n)}${spec.note ? '<br><span style="opacity:.75">' + esc(spec.note) + '</span>' : ''}`);
		});
		el('rect', { x: 0, y: h - bottom, width: w, height: 1, fill: 'var(--rule-2)' }, s);
		if (spec.marker) {
			const i = data.findIndex(d => d.year === spec.marker);
			const x = i * (bw + gap) + bw * 0.5; // mid-2023: legalization took effect July 1
			el('line', { x1: x, x2: x, y1: 2, y2: h - bottom, stroke: 'var(--ink)', 'stroke-width': 1 }, s);
			text(s, x + 4, 10, spec.marker_label, { class: 'lbl-strong', 'font-size': 11 });
		}
	}

	// ── chart: 100% split bar by category ─────────────────────
	function splitBar(c, spec) {
		const data = CATS.map(k => spec.data.find(d => d.cat === k)).filter(d => d && d.n > 0);
		const total = data.reduce((a, d) => a + d.n, 0);
		c.innerHTML = '';
		const wrap = document.createElement('div');
		const bar = document.createElement('div');
		bar.style.cssText = 'display:flex;gap:2px;height:22px;border-radius:5px;overflow:hidden;margin-bottom:10px';
		const legend = document.createElement('ul');
		legend.style.cssText = 'list-style:none;margin:0;padding:0;display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:3px 14px;font-size:12.5px;color:var(--ink-2)';
		data.forEach(d => {
			const seg = document.createElement('span');
			seg.className = 'cat-' + d.cat;
			seg.style.cssText = `flex:${d.n} 0 0;min-width:2px;opacity:${d.cat === 'medical' ? 1 : .55}`;
			const pct = Math.round(d.n / total * 100);
			hover(seg, `<b>${esc(d.label)}</b><br>${fmt(d.n)} incidents (${pct}%)`);
			bar.appendChild(seg);
			const li = document.createElement('li');
			li.innerHTML = `<span class="dot cat-${d.cat}"></span> ${esc(d.label)} <b style="color:var(--ink);float:right" class="num">${pct}%</b>`;
			if (d.cat === 'medical') li.style.fontWeight = 600;
			legend.appendChild(li);
		});
		wrap.append(bar, legend);
		c.appendChild(wrap);
	}

	// ── chart: ranked horizontal bars ─────────────────────────
	function rankBars(c, spec) {
		const data = spec.data, max = Math.max(...data.map(d => d.n), 1);
		const unit = spec.unit === '%' ? '%' : spec.unit ? ' ' + spec.unit : '';
		c.innerHTML = '<div style="display:grid;grid-template-columns:minmax(0,1fr);gap:7px;font-size:12.5px">' + data.map((d, i) => `
			<div>
				<div style="display:flex;justify-content:space-between;gap:10px;color:${i ? 'var(--ink-2)' : 'var(--ink)'};font-weight:${i ? 400 : 600}">
					<span style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;min-width:0" title="${esc(d.label)}">${esc(d.label)}</span><span class="num">${fmt(d.n)}${unit}</span>
				</div>
				<div style="height:5px;background:var(--rule);border-radius:3px;margin-top:3px"><div style="height:100%;width:${(d.n / max * 100).toFixed(1)}%;background:${i ? 'var(--bar-dim)' : 'var(--accent)'};border-radius:3px"></div></div>
			</div>`).join('') + '</div>' + (spec.note ? `<p class="fine" style="margin-top:8px">${esc(spec.note)}</p>` : '');
	}

	function findingCharts() {
		$$('[data-chart]').forEach(c => {
			const f = FP.findings[+c.dataset.chart], big = c.closest('.finding-lead') !== null;
			if (f.chart.kind === 'bars') yearBars(c, f.chart, big);
			else if (f.chart.kind === 'split') splitBar(c, f.chart);
			else if (f.chart.kind === 'rank') rankBars(c, f.chart);
		});
	}

	// ── chart: radial clock ───────────────────────────────────
	const CLOCK_NAMES = { all: 'incidents', dui: 'DUIs', theft: 'thefts', medical: 'medical calls', vandalism: 'vandalism cases' };
	let clockKey = 'all';
	function clock() {
		const c = $('#clock'); if (!c) return;
		c.innerHTML = '';
		const S = 400, cx = S / 2, cy = S / 2, r0 = 58, r1 = 160;
		const s = el('svg', { viewBox: `0 0 ${S} ${S}` }, c);
		const data = FP.clock.series[clockKey], total = data.reduce((a, b) => a + b, 0), max = Math.max(...data, 1);
		[0.5, 1].forEach(f => el('circle', { cx, cy, r: r0 + (r1 - r0) * f, fill: 'none', stroke: 'var(--rule)' }, s));
		el('circle', { cx, cy, r: r0, fill: 'none', stroke: 'var(--rule-2)' }, s);
		const peak = data.indexOf(max), low = data.indexOf(Math.min(...data));
		const pt = (a, r) => [cx + r * Math.sin(a), cy - r * Math.cos(a)];
		data.forEach((v, h) => {
			const a0 = (h / 24) * 2 * Math.PI + 0.012, a1 = ((h + 1) / 24) * 2 * Math.PI - 0.012;
			const r = r0 + (r1 - r0) * Math.sqrt(v / max); // sqrt: area-true wedges
			const [x0, y0] = pt(a0, r0), [x1, y1] = pt(a0, r), [x2, y2] = pt(a1, r), [x3, y3] = pt(a1, r0);
			const night = h >= 22 || h < 4;
			const p = el('path', {
				d: `M${x0},${y0}L${x1},${y1}A${r},${r} 0 0 1 ${x2},${y2}L${x3},${y3}A${r0},${r0} 0 0 0 ${x0},${y0}Z`,
				fill: h === peak ? 'var(--accent)' : clockKey === 'dui' && night ? 'var(--bar)' : 'var(--bar-dim)',
			}, s);
			p.style.transition = 'opacity .2s';
			const [hx, hy] = pt((a0 + a1) / 2, r1 + 4);
			const hitPath = `M${cx},${cy}L${pt(a0 - .012, r1 + 14).join(',')}L${pt(a1 + .012, r1 + 14).join(',')}Z`;
			hover(el('path', { d: hitPath, class: 'hit' }, s), `<b>${cap(hourLabel(h))}–${hourLabel((h + 1) % 24)}</b><br>${fmt(v)} ${CLOCK_NAMES[clockKey]} (${(v / total * 100).toFixed(1)}%)`);
		});
		[[0, 'Midnight'], [6, '6 a.m.'], [12, 'Noon'], [18, '6 p.m.']].forEach(([h, l]) => {
			const [x, y] = pt((h / 24) * 2 * Math.PI, r1 + 16);
			text(s, x, y + 4, l, { 'text-anchor': h === 6 ? 'start' : h === 18 ? 'end' : 'middle', 'font-size': 12, class: 'lbl-strong' });
		});
		text(s, cx, cy - 4, fmt(total), { 'text-anchor': 'middle', 'font-size': 22, class: 'lbl-strong', style: 'font-family:var(--serif)' });
		text(s, cx, cy + 14, CLOCK_NAMES[clockKey], { 'text-anchor': 'middle', 'font-size': 11.5 });
		const share = (data[peak] / total * 100).toFixed(0);
		$('#clock-readout').innerHTML = `Peak hour for ${CLOCK_NAMES[clockKey]}: <strong>${hourLabel(peak)}–${hourLabel((peak + 1) % 24)}</strong> (${share}% of the day's total). Quietest: ${hourLabel(low)}–${hourLabel((low + 1) % 24)}`.replace(/\.?$/, '.');
	}
	$$('#clock-tabs button').forEach(b => b.addEventListener('click', () => {
		$$('#clock-tabs button').forEach(x => x.setAttribute('aria-selected', x === b));
		clockKey = b.dataset.k; clock();
	}));

	// ── chart: weekday × hour heatmap ─────────────────────────
	function heatGrid() {
		const c = $('#grid'); if (!c) return;
		const g = FP.grid, days = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];
		const lw = 30, cell = Math.min(15, (c.clientWidth - lw) / 24), gap = 2;
		const W = lw + cell * 24, H = cell * 7 + 18;
		c.innerHTML = '';
		const s = el('svg', { viewBox: `0 0 ${W} ${H}`, width: '100%' }, c);
		const flat = g.flat().sort((a, b) => a - b), q = p => flat[Math.floor(p * (flat.length - 1))];
		const breaks = [q(.2), q(.4), q(.6), q(.8), q(.95)];
		const step = v => breaks.findIndex(b => v <= b) === -1 ? 5 : breaks.findIndex(b => v <= b);
		g.forEach((row, d) => {
			text(s, 0, d * cell + cell * .72, days[d], { 'font-size': 10 });
			row.forEach((v, h) => {
				const r = el('rect', { x: lw + h * cell, y: d * cell, width: cell - gap, height: cell - gap, rx: 2, fill: `var(--seq-${step(v)})` }, s);
				hover(r, `<b>${days[d]}, ${hourLabel(h)} hour</b><br>${fmt(v)} incidents since ${FP.first_year}`);
			});
		});
		[0, 6, 12, 18].forEach(h => text(s, lw + h * cell, H - 3, ['12a', '6a', '12p', '6p'][h / 6], { 'font-size': 10 }));
		const p = document.createElement('p');
		p.className = 'fine';
		p.textContent = 'Darker = more incidents. Friday and Saturday nights glow; weekday mornings are the quietest hours on campus.';
		c.appendChild(p);
	}

	// ── chart: sparklines in the movers table ─────────────────
	function sparks() {
		$$('[data-spark]').forEach(c => {
			const d = JSON.parse(c.dataset.spark), W = 110, H = 28, max = Math.max(...d, 1);
			const s = el('svg', { viewBox: `0 0 ${W} ${H}`, width: W, height: H }, null);
			const bw = W / d.length;
			d.forEach((v, i) => {
				const bh = (v / max) * (H - 2);
				el('rect', { x: i * bw + .5, y: H - bh, width: bw - 1.5, height: bh, rx: 1, fill: i === d.length - 1 ? 'var(--accent)' : 'var(--bar-dim)' }, s);
			});
			c.innerHTML = ''; c.appendChild(s);
			hover(s, `<b>Jan 1–${dLabel(END).replace(/, \d+$/, '')}</b>, each year<br>` + d.map((v, i) => `${FP.first_year + i}: ${v}`).join(' · '));
		});
	}

	// ── chart: long view ──────────────────────────────────────
	function longview() {
		const c = $('#longview'); if (!c) return;
		const L = FP.longview, wk = L.weekly, start = parseISO(L.start), WEEK = 7 * 86400000;
		const { s, w, h } = svgIn(c, c.clientHeight || 300);
		const left = 34, right = 8, top = 34, bottom = 22, iw = w - left - right, ih = h - top - bottom;
		const max = Math.max(...wk) * 1.05;
		const x = i => left + (i / (wk.length - 1)) * iw, y = v => top + ih - (v / max) * ih;
		[0, 25, 50, 75].filter(v => v < max).forEach(v => {
			el('line', { x1: left, x2: w - right, y1: y(v), y2: y(v), class: 'grid-line' }, s);
			text(s, left - 6, y(v) + 4, v, { 'text-anchor': 'end', 'font-size': 10.5 });
		});
		let area = `M${x(0)},${y(0)}`;
		wk.forEach((v, i) => { area += `L${x(i)},${y(v)}`; });
		el('path', { d: area + `L${x(wk.length - 1)},${y(0)}Z`, fill: 'var(--bar-dim)', opacity: .7 }, s);
		// 13-week rolling mean
		let line = '';
		wk.forEach((_, i) => {
			if (i < 12) return;
			let sum = 0; for (let k = i - 12; k <= i; k++) sum += wk[k];
			line += (line ? 'L' : 'M') + x(i) + ',' + y(sum / 13);
		});
		el('path', { d: line, fill: 'none', stroke: 'var(--ink)', 'stroke-width': 2, 'stroke-linejoin': 'round' }, s);
		// years
		const y0 = new Date(start).getUTCFullYear();
		for (let yr = y0 + 1; yr <= FP.current_year; yr++) {
			const i = (Date.UTC(yr, 0, 1) - start) / WEEK;
			if (i > wk.length) break;
			el('line', { x1: x(i), x2: x(i), y1: top + ih, y2: top + ih + 4, stroke: 'var(--rule-2)' }, s);
			if (w > 600 || yr % 2 === 0) text(s, x(i) + 3, h - 6, yr, { 'font-size': 10.5 });
		}
		// annotations
		L.annotations.forEach((a, k) => {
			const i = (parseISO(a.date) - start) / WEEK;
			el('line', { x1: x(i), x2: x(i), y1: top - 20 + k * 0, y2: top + ih, stroke: 'var(--ink)', 'stroke-width': 1 }, s);
			text(s, x(i) + 5, top - 10, a.label, { class: 'lbl-strong', 'font-size': 11.5 });
		});
		// busiest week
		const b = L.busiest[0], bi = (parseISO(b.start) - start) / WEEK;
		el('circle', { cx: x(bi), cy: y(b.n), r: 4.5, fill: 'var(--accent)', stroke: 'var(--paper)', 'stroke-width': 2 }, s);
		text(s, x(bi) - 8, y(b.n) + 4, `Busiest week: ${dLabel(parseISO(b.start))} (${b.n})`, { 'text-anchor': 'end', class: 'lbl-accent', 'font-size': 11.5 });
		// legend
		el('rect', { x: w - right - 250, y: 4, width: 14, height: 8, fill: 'var(--bar-dim)' }, s);
		text(s, w - right - 231, 12, 'Each week', { 'font-size': 11 });
		el('line', { x1: w - right - 160, x2: w - right - 146, y1: 8, y2: 8, stroke: 'var(--ink)', 'stroke-width': 2 }, s);
		text(s, w - right - 141, 12, '13-week average', { 'font-size': 11 });
		// crosshair
		const cross = el('line', { y1: top, y2: top + ih, stroke: 'var(--ink)', 'stroke-width': 1, opacity: 0 }, s);
		const dot = el('circle', { r: 3.5, fill: 'var(--ink)', opacity: 0 }, s);
		const hit = el('rect', { x: left, y: top, width: iw, height: ih, class: 'hit' }, s);
		hit.addEventListener('mousemove', e => {
			const r = s.getBoundingClientRect(), px = (e.clientX - r.left) * (w / r.width);
			const i = Math.max(0, Math.min(wk.length - 1, Math.round((px - left) / iw * (wk.length - 1))));
			cross.setAttribute('x1', x(i)); cross.setAttribute('x2', x(i)); cross.setAttribute('opacity', .4);
			dot.setAttribute('cx', x(i)); dot.setAttribute('cy', y(wk[i])); dot.setAttribute('opacity', 1);
			showTip(`<b>Week of ${dLabel(start + i * WEEK)}</b><br>${wk[i]} incidents`, e);
		});
		hit.addEventListener('mouseleave', () => { hideTip(); cross.setAttribute('opacity', 0); dot.setAttribute('opacity', 0); });
	}

	// ══════════════════════════════════════════════════════════
	// Search log
	// ══════════════════════════════════════════════════════════
	let LOG = null, PLACE = [], HAY = null, ARR = null;
	const EPOCH = Date.UTC(2015, 0, 1);
	const DEFAULT = { q: '', type: '', cat: [], disp: '', range: 'all', from: '', to: '', hour: '', loc: '', sort: 'new' };
	let state = Object.assign({}, DEFAULT, { cat: [] });
	let shown = 50, matches = [];

	function placeName(loc) {
		loc = loc.replace(/\s+/g, ' ').trim();
		const i = loc.indexOf(' at ');
		if (i > -1) {
			const aliases = loc.slice(0, i).split(',').map(a => a.trim()).filter(a => a && !/^\d+$/.test(a));
			if (aliases.length) return aliases.reduceRight((best, a) => a.length > best.length ? a : best, '');
		}
		return loc;
	}
	const OPEN = new Set(['active/pending', 'investigation pending', 'pending']);
	function dispKind(d) {
		d = d.toLowerCase();
		if (d.includes('arrest')) return 'arrest';
		if (OPEN.has(d)) return 'open';
		if (d === 'cbe') return 'cbe';
		if (d === 'unfounded') return 'unfounded';
		if (d === 'suspended') return 'suspended';
		return 'other';
	}
	const DISP_LABEL = { arrest: 'Arrest', open: 'Still open', cbe: 'Cleared by exception', unfounded: 'Unfounded', suspended: 'Suspended' };

	async function loadLog() {
		try {
			const res = await fetch('data/log.json');
			LOG = await res.json();
		} catch (e) {
			$('#summary').textContent = 'The search data could not be loaded. Try reloading the page.';
			return;
		}
		PLACE = LOG.locs.map(placeName);
		const dk = LOG.disps.map(dispKind);
		ARR = LOG.arrests;
		// Precompute a lowercase haystack per row: type, location, case, disposition, arrest charges
		HAY = LOG.rows.map(r => {
			const a = ARR[r[0]];
			return (LOG.types[r[3]] + ' | ' + LOG.locs[r[6]] + ' | ' + r[0] + ' | ' + LOG.disps[r[5]] + (a ? ' | ' + a.map(x => x[1]).join(' ') : '')).toLowerCase();
		});
		LOG.dk = dk;
		buildChips();
		readHash();
		syncControls();
		run();
	}

	function buildChips() {
		const wrap = $('#cat-chips');
		wrap.innerHTML = CATS.map(c => `<button type="button" class="chip" data-cat="${c}" aria-pressed="false"><span class="dot cat-${c}"></span>${esc(LOG.cat_labels[c])} <span class="n"></span></button>`).join('');
		$$('.chip', wrap).forEach(b => b.addEventListener('click', () => {
			const c = b.dataset.cat, i = state.cat.indexOf(c);
			if (i > -1) state.cat.splice(i, 1); else state.cat.push(c);
			shown = 50; run(true);
		}));
	}

	function rangeBounds() {
		const DAY = 86400000;
		switch (state.range) {
			case '7': return [END - 7 * DAY + 1, END];
			case '30': return [END - 30 * DAY + 1, END];
			case '90': return [END - 90 * DAY + 1, END];
			case '365': return [END - 365 * DAY + 1, END];
			case 'ytd': return [Date.UTC(FP.current_year, 0, 1), END];
			case 'custom': return [state.from ? parseISO(state.from) : -Infinity, state.to ? parseISO(state.to) + DAY - 1 : Infinity];
			default: return [-Infinity, Infinity];
		}
	}

	function run(push) {
		if (!LOG) return;
		const rows = LOG.rows, cats = LOG.cats;
		const tokens = state.q.toLowerCase().split(/\s+/).filter(Boolean);
		const [lo, hi] = rangeBounds();
		const typeIdx = state.type ? LOG.types.indexOf(state.type) : -1;
		const catSet = new Set(state.cat);
		const catCounts = {};
		matches = [];
		for (let i = 0; i < rows.length; i++) {
			const r = rows[i], ms = EPOCH + r[1] * 60000;
			if (ms < lo || ms > hi) continue;
			if (state.type && r[3] !== typeIdx) continue;
			if (state.disp && LOG.dk[r[5]] !== state.disp) continue;
			if (state.loc && PLACE[r[6]] !== state.loc) continue;
			if (state.hour) {
				const h = new Date(ms).getUTCHours();
				if (state.hour === 'night' && !(h >= 22 || h < 4)) continue;
				if (state.hour === 'day' && !(h >= 8 && h < 18)) continue;
			}
			if (tokens.length) {
				const hay = HAY[i]; let ok = true;
				for (const t of tokens) if (!hay.includes(t)) { ok = false; break; }
				if (!ok) continue;
			}
			const c = cats[r[4]];
			catCounts[c] = (catCounts[c] || 0) + 1;
			if (catSet.size && !catSet.has(c)) continue;
			matches.push(i);
		}
		if (state.sort === 'old') matches.reverse();
		else if (state.sort === 'lag') matches.sort((a, b) => rows[b][2] - rows[a][2]);

		$$('#cat-chips .chip').forEach(b => {
			b.setAttribute('aria-pressed', catSet.has(b.dataset.cat));
			$('.n', b).textContent = fmt(catCounts[b.dataset.cat] || 0);
		});
		renderSummary(lo, hi);
		renderRows();
		renderActive();
		writeHash(push);
	}

	function renderSummary(lo, hi) {
		const rows = LOG.rows, n = matches.length;
		let arrests = 0; const types = {}, places = {};
		for (const i of matches) {
			const r = rows[i];
			if (LOG.dk[r[5]] === 'arrest') arrests++;
			types[r[3]] = (types[r[3]] || 0) + 1;
			const p = PLACE[r[6]]; places[p] = (places[p] || 0) + 1;
		}
		const top = o => Object.entries(o).sort((a, b) => b[1] - a[1])[0];
		const tt = top(types), tp = top(places);
		const isFiltered = JSON.stringify(state) !== JSON.stringify(Object.assign({}, DEFAULT, { cat: [] }));
		let html = `<strong>${fmt(n)}</strong> ${n === 1 ? 'incident' : 'incidents'}${isFiltered ? ' match' : ' in the log'}`;
		if (n) {
			html += ` · ${fmt(arrests)} ended in arrest (${Math.round(arrests / n * 100)}%)`;
			if (!state.type && tt && Object.keys(types).length > 1) html += `<br>Most common: <a href="#log" data-type="${esc(LOG.types[tt[0]])}">${esc(LOG.types[tt[0]])}</a> (${fmt(tt[1])})`;
			if (!state.loc && tp && n > 2) html += `${!state.type && Object.keys(types).length > 1 ? ' · ' : '<br>'}Top place: <a href="#log" data-loc="${esc(tp[0])}">${esc(tp[0])}</a> (${fmt(tp[1])})`;
		}
		$('#summary').innerHTML = html;
		$$('#summary [data-type]').forEach(a => a.addEventListener('click', e => { e.preventDefault(); setState({ type: a.dataset.type }); }));
		$$('#summary [data-loc]').forEach(a => a.addEventListener('click', e => { e.preventDefault(); setState({ loc: a.dataset.loc }); }));
		renderHist(lo, hi);
	}

	function renderHist(lo, hi) {
		const c = $('#hist');
		if (!matches.length) { c.innerHTML = ''; return; }
		const rows = LOG.rows, DAY = 86400000;
		let t0 = Infinity, t1 = -Infinity;
		for (const i of matches) { const ms = EPOCH + rows[i][1] * 60000; if (ms < t0) t0 = ms; if (ms > t1) t1 = ms; }
		if (isFinite(lo)) t0 = lo; if (isFinite(hi)) t1 = Math.min(hi, END);
		const span = (t1 - t0) / DAY;
		const unit = span > 400 ? 'month' : span > 45 ? 'week' : 'day';
		const keyOf = ms => {
			const d = new Date(ms);
			if (unit === 'month') return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1);
			const day = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
			return unit === 'week' ? day - ((d.getUTCDay() + 6) % 7) * DAY : day;
		};
		const bins = new Map();
		for (let k = keyOf(t0); k <= t1;) {
			bins.set(k, 0);
			if (unit === 'month') { const d = new Date(k); k = Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1); }
			else k += (unit === 'week' ? 7 : 1) * DAY;
		}
		for (const i of matches) { const k = keyOf(EPOCH + rows[i][1] * 60000); if (bins.has(k)) bins.set(k, bins.get(k) + 1); }
		const entries = [...bins.entries()];
		const { s, w, h } = svgIn(c, 64);
		const max = Math.max(...entries.map(e => e[1]), 1), bw = w / entries.length, bottom = 14;
		entries.forEach(([k, v], i) => {
			const bh = (v / max) * (h - bottom - 4);
			if (v) el('path', { d: barPath(i * bw + (bw > 4 ? .75 : 0), h - bottom - bh, Math.max(bw - (bw > 4 ? 1.5 : 0), .8), bh, bw > 6 ? 2 : 0), fill: 'var(--bar)' }, s);
			const lbl = unit === 'month' ? `${MONTHS[new Date(k).getUTCMonth()]} ${new Date(k).getUTCFullYear()}` : (unit === 'week' ? 'Week of ' : '') + dLabel(k);
			hover(el('rect', { x: i * bw, y: 0, width: bw, height: h, class: 'hit' }, s), `<b>${lbl}</b><br>${fmt(v)} incident${v === 1 ? '' : 's'}`);
		});
		el('rect', { x: 0, y: h - bottom, width: w, height: 1, fill: 'var(--rule-2)' }, s);
		text(s, 0, h - 2, dLabel(entries[0][0]), { 'font-size': 10.5 });
		text(s, w, h - 2, dLabel(entries[entries.length - 1][0]), { 'font-size': 10.5, 'text-anchor': 'end' });
		text(s, w / 2, h - 2, `per ${unit}`, { 'font-size': 10.5, 'text-anchor': 'middle' });
	}

	function hl(str) {
		let out = esc(str);
		const tokens = state.q.trim().split(/\s+/).filter(t => t.length > 1);
		for (const t of tokens) {
			const re = new RegExp('(' + esc(t).replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + ')', 'ig');
			out = out.replace(re, '<mark>$1</mark>');
		}
		return out;
	}
	function lagText(min) {
		if (min < 60) return 'reported at the time';
		if (min < 1440) return `reported ${Math.round(min / 60)} hr later`;
		const d = Math.round(min / 1440);
		if (d < 60) return `reported ${d} day${d === 1 ? '' : 's'} later`;
		if (d < 730) return `reported ${Math.round(d / 30)} months later`;
		return `reported ${(d / 365).toFixed(1)} years later`;
	}

	function renderRows() {
		const ol = $('#rows'), rows = LOG.rows;
		if (!matches.length) {
			ol.innerHTML = `<li class="empty"><strong>Nothing matches.</strong>Try fewer words, a wider date range, or <a href="#log" id="reset-link">clear all filters</a>.</li>`;
			$('#reset-link').addEventListener('click', e => { e.preventDefault(); reset(); });
			$('#more').hidden = true;
			return;
		}
		ol.innerHTML = matches.slice(0, shown).map(i => {
			const r = rows[i], ms = EPOCH + r[1] * 60000, kind = LOG.dk[r[5]];
			const disp = LOG.disps[r[5]];
			const lagged = r[2] >= 1440 * 7;
			return `<li data-i="${i}">
				<button class="row-main" type="button" aria-expanded="false">
					<span class="r-when">${dLabel(ms)}<small>${tLabel(ms)}${lagged ? ' · <span title="Reported a week or more later">late report</span>' : ''}</small></span>
					<span class="r-what"><span class="dot cat-${LOG.cats[r[4]]}" aria-hidden="true"></span><span>${hl(LOG.types[r[3]])}</span></span>
					<span class="r-where">${hl(PLACE[r[6]])}</span>
					<span class="r-out"><span class="badge b-${kind}">${esc(DISP_LABEL[kind] || disp)}</span></span>
				</button>
			</li>`;
		}).join('');
		const rest = matches.length - shown;
		$('#more').hidden = rest <= 0;
		$('#more').textContent = `Show ${fmt(Math.min(rest, 100))} more of ${fmt(rest)}`;
		$$('.row-main', ol).forEach(b => b.addEventListener('click', () => toggleRow(b.parentElement)));
		if (matches.length === 1) toggleRow(ol.firstElementChild);
	}

	function toggleRow(li) {
		const open = li.classList.toggle('open');
		li.querySelector('.row-main').setAttribute('aria-expanded', open);
		const old = li.querySelector('.row-detail');
		if (!open) { old && old.remove(); return; }
		const r = LOG.rows[+li.dataset.i], ms = EPOCH + r[1] * 60000, arrests = ARR[r[0]] || [];
		const d = document.createElement('div');
		d.className = 'row-detail';
		d.innerHTML = `
			<dl><dt>Case number</dt><dd class="num" style="font-family:var(--mono)">${esc(r[0])}</dd>
				<dt>Occurred</dt><dd>${dLabel(ms)}, ${tLabel(ms)}</dd></dl>
			<dl><dt>Reported</dt><dd>${dLabel(ms + r[2] * 60000)}, ${tLabel(ms + r[2] * 60000)}<br><span class="muted">${lagText(r[2])}</span></dd>
				<dt>UMPD disposition</dt><dd>${esc(LOG.disps[r[5]])}</dd></dl>
			<dl><dt>Location as logged</dt><dd>${esc(LOG.locs[r[6]].replace(/\s+/g, ' '))}</dd>
				<dt>Category</dt><dd><span class="dot cat-${LOG.cats[r[4]]}"></span> ${esc(LOG.cat_labels[LOG.cats[r[4]]])}</dd></dl>
			${arrests.map(a => `<div class="arrest-card"><h4>Linked arrest</h4>
				<div>${esc(a[0])}${a[2] ? ' · Age ' + esc(a[2]) : ''}${a[3] ? ' · ' + esc(a[3]) : ''}${a[4] ? ' · ' + esc(a[4]) : ''}</div>
				<ul>${a[1].split(';').map(c => `<li>${hl(c.trim())}</li>`).join('')}</ul></div>`).join('')}
			${kind(r) === 'arrest' && !arrests.length ? '<div class="arrest-card"><h4>Arrest</h4>No matching record in UMPD\'s arrest log yet.</div>' : ''}
			<div class="row-actions">
				<button type="button" data-act="type">All “${esc(LOG.types[r[3]])}” incidents</button>
				<button type="button" data-act="loc">Everything at ${esc(PLACE[r[6]])}</button>
				<button type="button" data-act="link">Copy link to this case</button>
			</div>`;
		li.appendChild(d);
		d.querySelector('[data-act=type]').addEventListener('click', () => setState({ type: LOG.types[r[3]], q: '', cat: [] }));
		d.querySelector('[data-act=loc]').addEventListener('click', () => setState({ loc: PLACE[r[6]], q: '', type: '', cat: [] }));
		d.querySelector('[data-act=link]').addEventListener('click', e => copy(location.href.split('#')[0] + '#log?q=' + encodeURIComponent(r[0]), e.target));
	}
	const kind = r => LOG.dk[r[5]];

	function renderActive() {
		const box = $('#active-filters'), pills = [];
		if (state.type) pills.push(['type', 'Type: ' + state.type]);
		if (state.loc) pills.push(['loc', 'Place: ' + state.loc]);
		box.hidden = !pills.length;
		box.innerHTML = pills.map(([k, l]) => `<span class="pill">${esc(l)}<button type="button" data-k="${k}" aria-label="Remove filter">×</button></span>`).join(' ')
			+ (pills.length ? ' <button type="button" class="clear">Clear all filters</button>' : '');
		$$('.pill button', box).forEach(b => b.addEventListener('click', () => setState({ [b.dataset.k]: '' })));
		const clr = $('.clear', box); if (clr) clr.addEventListener('click', reset);
	}

	// ── state <-> controls <-> URL hash ───────────────────────
	function syncControls() {
		$('#q').value = state.q; $('#range').value = state.range; $('#disp').value = state.disp;
		$('#hour').value = state.hour; $('#from').value = state.from; $('#to').value = state.to;
		$('#custom-range').hidden = state.range !== 'custom';
	}
	function setState(patch, scroll = true) {
		Object.assign(state, patch);
		if (patch.cat && !Array.isArray(patch.cat)) state.cat = [patch.cat];
		shown = 50; syncControls(); run(true);
		if (scroll) $('#log').scrollIntoView({ behavior: 'smooth' });
	}
	function reset() { state = Object.assign({}, DEFAULT, { cat: [] }); shown = 50; syncControls(); run(true); }
	function writeHash(push) {
		const p = new URLSearchParams();
		for (const k in DEFAULT) {
			const v = k === 'cat' ? state.cat.join(',') : state[k];
			if (v && v !== DEFAULT[k]) p.set(k, v);
		}
		const qs = p.toString(), want = qs ? '#log?' + qs : (location.hash.startsWith('#log') ? '#log' : location.hash);
		if (location.hash !== want) history[push ? 'pushState' : 'replaceState'](null, '', want || location.pathname);
	}
	function readHash() {
		const h = location.hash, i = h.indexOf('?');
		state = Object.assign({}, DEFAULT, { cat: [] });
		if (!h.startsWith('#log') || i < 0) return;
		const p = new URLSearchParams(h.slice(i + 1));
		for (const k in DEFAULT) if (p.has(k)) state[k] = k === 'cat' ? p.get(k).split(',').filter(Boolean) : p.get(k);
	}
	addEventListener('popstate', () => { readHash(); syncControls(); run(false); });

	let qTimer;
	$('#q').addEventListener('input', e => { clearTimeout(qTimer); qTimer = setTimeout(() => { state.q = e.target.value; shown = 50; run(false); }, 160); });
	$('#range').addEventListener('change', e => { state.range = e.target.value; $('#custom-range').hidden = state.range !== 'custom'; shown = 50; run(true); });
	['from', 'to'].forEach(k => $('#' + k).addEventListener('change', e => { state[k] = e.target.value; run(true); }));
	$('#disp').addEventListener('change', e => { state.disp = e.target.value; shown = 50; run(true); });
	$('#hour').addEventListener('change', e => { state.hour = e.target.value; shown = 50; run(true); });
	$('#more').addEventListener('click', () => { shown += 100; renderRows(); });

	function copy(str, btn) {
		navigator.clipboard?.writeText(str).then(() => {
			const t = btn.textContent; btn.textContent = 'Copied!'; setTimeout(() => { btn.textContent = t; }, 1400);
		});
	}
	$('#copy-link').addEventListener('click', e => copy(location.href, e.target));
	$('#export').addEventListener('click', () => {
		if (!LOG) return;
		const q = v => '"' + String(v ?? '').replace(/"/g, '""') + '"';
		const iso = ms => new Date(ms).toISOString().slice(0, 16).replace('T', ' ');
		const lines = [['case_number', 'occurred', 'reported', 'type', 'category', 'disposition', 'location', 'arrest_charges'].join(',')];
		for (const i of matches) {
			const r = LOG.rows[i], ms = EPOCH + r[1] * 60000, a = ARR[r[0]];
			lines.push([r[0], iso(ms), iso(ms + r[2] * 60000), LOG.types[r[3]], LOG.cats[r[4]], LOG.disps[r[5]], LOG.locs[r[6]].replace(/\s+/g, ' '), a ? a.map(x => x[1]).join(' | ') : ''].map(q).join(','));
		}
		const blob = new Blob([lines.join('\n')], { type: 'text/csv;charset=utf-8' });
		const link = Object.assign(document.createElement('a'), { href: URL.createObjectURL(blob), download: `umpd-log-${FP.coverage_end}.csv` });
		document.body.appendChild(link); link.click(); link.remove();
	});

	// Links anywhere on the page that open the log with a preset search
	document.addEventListener('click', e => {
		const a = e.target.closest('[data-search]');
		if (!a) return;
		e.preventDefault();
		const patch = Object.assign({}, DEFAULT, { cat: [] }, JSON.parse(a.dataset.search));
		setState(patch);
	});
	document.addEventListener('keydown', e => {
		if (e.key === 'Enter' && e.target.matches('tr[data-search]')) e.target.click();
	});
	window.heroSearch = e => {
		e.preventDefault();
		setState(Object.assign({}, DEFAULT, { cat: [], q: $('#hero-q').value.trim() }));
		return false;
	};

	// ── boot ──────────────────────────────────────────────────
	function drawAll() { weekBars(); findingCharts(); clock(); heatGrid(); sparks(); longview(); if (LOG) renderHist(...rangeBounds()); }
	drawAll();
	let rt; addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(drawAll, 150); });
	loadLog();
})();
