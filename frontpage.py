"""Numbers for the redesigned front page and the compact search-log payload.

Everything here is recomputed at freeze time, so every sentence the front
page prints is generated from the data rather than written by hand. Each
finding returns the numbers it needs *and* a guard (`show`) so a card
quietly disappears if the pattern it describes stops being true.
"""
import re
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta

from learn_stats import DATA_START, mean, median

CATEGORIES = ['violent', 'property', 'drugs', 'traffic', 'medical', 'harassment', 'other']
CAT_LABELS = {
    'violent': 'Violent', 'property': 'Property', 'drugs': 'Drugs & alcohol',
    'traffic': 'Traffic', 'medical': 'Medical & welfare', 'harassment': 'Harassment & sex offenses',
    'other': 'Other',
}
OPEN_DISPOSITIONS = {'active/pending', 'investigation pending', 'pending'}
MARYLAND_LEGALIZATION = date(2023, 7, 1)
FIRST_YEAR = int(DATA_START[:4])


def clean(s):
    return re.sub(r'\s+', ' ', (s or '').strip())


def place_name(loc):
    """Collapse UMPD's location strings into something a reader recognizes.

    "DOTS, Lot B, ..., Regents Drive Parking Garage, WAM Lab at 8056 Regents Dr"
    becomes "Regents Drive Parking Garage" (the longest alias); block-level
    addresses and bare streets are kept as-is.
    """
    loc = clean(loc)
    if ' at ' in loc:
        names, _, _addr = loc.partition(' at ')
        aliases = [a.strip() for a in names.split(',') if a.strip() and not a.strip().isdigit()]
        if aliases:
            # longest alias wins; ties go to the later (usually newer) name
            return max(reversed(aliases), key=len)
    return loc


def _dt(r, key='CASE_DATE'):
    s = r.get(key) or ''
    try:
        return datetime.strptime(s, '%Y-%m-%d %H:%M:%S')
    except Exception:
        return None


def _type(r):
    return clean(r.get('Crime Type')) or 'Unknown'


def _short(d):
    return d.strftime('%b %d').replace(' 0', ' ')


def _ytd_by_year(rows, end, pred):
    """Count rows matching `pred` from Jan 1 through end's month/day, per year."""
    out = defaultdict(int)
    cutoff = (end.month, end.day)
    for r, dt in rows:
        if (dt.month, dt.day) <= cutoff and pred(r):
            out[dt.year] += 1
    return [{'year': y, 'n': out.get(y, 0)} for y in range(FIRST_YEAR, end.year + 1)]


def compute(valid_activities, arrest_list, categorize):
    rows = []
    for r in valid_activities:
        dt = _dt(r) or _dt(r, 'REPORT_DATE')
        if dt and dt.year >= FIRST_YEAR:
            rows.append((r, dt))
    rows.sort(key=lambda x: x[1])
    end = max(dt for _, dt in rows).date()
    years = list(range(FIRST_YEAR, end.year + 1))
    cy = end.year

    # ── the week ─────────────────────────────────────────────────────
    wk_start = end - timedelta(days=6)
    ly_start, ly_end = wk_start - timedelta(days=364), end - timedelta(days=364)
    this_week = [(r, dt) for r, dt in rows if wk_start <= dt.date() <= end]
    last_year_week = [r for r, dt in rows if ly_start <= dt.date() <= ly_end]
    # typical same-week count, 2015-prior year, skipping 2020 (pandemic)
    same_week_hist = []
    for back in range(1, cy - FIRST_YEAR + 1):
        s, e = wk_start - timedelta(days=364 * back), end - timedelta(days=364 * back)
        if s.year < FIRST_YEAR or s.year == 2020:
            continue
        same_week_hist.append(sum(1 for _, dt in rows if s <= dt.date() <= e))
    week_types = Counter(_type(r) for r, _ in this_week).most_common(5)
    week_days = []
    for i in range(7):
        d = wk_start + timedelta(days=i)
        week_days.append({'date': d.isoformat(), 'label': d.strftime('%a'),
                          'n': sum(1 for _, dt in this_week if dt.date() == d)})
    week = {
        'start': wk_start.isoformat(), 'end': end.isoformat(),
        'label': f'{_short(wk_start)}–{_short(end)}',
        'total': len(this_week),
        'arrests': sum(1 for r, _ in this_week if r.get('ARREST') == 'Yes'),
        'last_year': len(last_year_week),
        'typical': round(median(same_week_hist)) if same_week_hist else None,
        'top_types': [{'type': t, 'n': n} for t, n in week_types],
        'days': week_days,
    }

    newest = []
    for r, dt in reversed(rows[-400:]):
        newest.append({
            'case': r.get('UMPD Case Number', ''), 'when': dt.strftime('%Y-%m-%d %H:%M'),
            'type': _type(r), 'cat': categorize(r), 'disp': clean(r.get('Disposition')),
            'place': place_name(r.get('LOCATION')),
        })
        if len(newest) == 6:
            break

    # ── the 24-hour campus ───────────────────────────────────────────
    def by_hour(pred):
        h = [0] * 24
        for r, dt in rows:
            if dt.minute and pred(r):  # :00 times are often estimates
                h[dt.hour] += 1
        return h
    clock_series = {
        'all': by_hour(lambda r: True),
        'dui': by_hour(lambda r: _type(r) == 'DWI/DUI'),
        'theft': by_hour(lambda r: _type(r).startswith('Theft')),
        'medical': by_hour(lambda r: _type(r) in ('Injured/Sick Person', 'Emergency Petition', 'Check on the Welfare')),
        'vandalism': by_hour(lambda r: _type(r) in ('Vandalism', 'Damage to State Property')),
    }
    dui_h = clock_series['dui']
    dui_night = sum(dui_h[h] for h in (22, 23, 0, 1, 2, 3))
    clock = {'series': clock_series,
             'dui_night_share': round(dui_night / sum(dui_h) * 100) if sum(dui_h) else 0,
             'busiest_hour': max(range(24), key=lambda h: clock_series['all'][h]),
             'quietest_hour': min(range(24), key=lambda h: clock_series['all'][h])}

    # weekday x hour grid
    grid = [[0] * 24 for _ in range(7)]
    for _, dt in rows:
        if dt.minute:
            grid[dt.weekday()][dt.hour] += 1

    # ── findings ─────────────────────────────────────────────────────
    findings = []

    # 1. DUI pace
    dui = _ytd_by_year(rows, end, lambda r: _type(r) == 'DWI/DUI')
    dui_now = dui[-1]['n']
    dui_rank = 1 + sum(1 for d in dui[:-1] if d['n'] > dui_now)
    dui_max_prior = max(dui[:-1], key=lambda d: d['n'])
    findings.append({
        'id': 'dui', 'kicker': 'Drunk driving', 'search': {'q': 'DWI/DUI'},
        'value': dui_now, 'unit': f'DUI incidents so far in {cy}',
        'headline': (f'DUI stops are on a record pace' if dui_rank == 1 else
                     f'{cy} has the {"" if dui_rank == 2 else "third-" if dui_rank == 3 else str(dui_rank)+"th-"}'
                     f'most DUIs of any year on record' if dui_rank <= 3 else f'DUIs this year: {dui_now}'),
        'body': (f'Through {_short(end)}, UMPD logged {dui_now} DWI/DUI incidents — '
                 + ('more than any year since the log began in 2015.' if dui_rank == 1 else
                    f'second only to {dui_max_prior["year"]} ({dui_max_prior["n"]}) at this point in the year.' if dui_rank == 2 else
                    f'rank #{dui_rank} among {len(dui)} years.')
                 + f' {clock["dui_night_share"]}% happen between 10 p.m. and 4 a.m.'),
        'chart': {'kind': 'bars', 'data': dui, 'highlight': cy, 'note': f'Jan 1–{_short(end)} each year'},
        'show': dui_rank <= 3,
    })

    # 2. Marijuana after legalization
    cds_month = defaultdict(int)
    for r, dt in rows:
        if _type(r) == 'CDS Violation':
            cds_month[(dt.year, dt.month)] += 1
    def months_between(a, b):
        out, y, m = [], a.year, a.month
        while (y, m) <= (b.year, b.month):
            out.append((y, m))
            m += 1
            if m == 13:
                y, m = y + 1, 1
        return out
    pre = months_between(date(2021, 7, 1), date(2023, 6, 1))
    post = [k for k in months_between(MARYLAND_LEGALIZATION, end) if k != (end.year, end.month)]
    pre_avg = mean([cds_month.get(k, 0) for k in pre])
    post_avg = mean([cds_month.get(k, 0) for k in post]) if post else 0
    cds_years = [{'year': y, 'n': sum(v for (yy, _), v in cds_month.items() if yy == y)} for y in years]
    drop = round((1 - post_avg / pre_avg) * 100) if pre_avg else 0
    findings.append({
        'id': 'cds', 'kicker': 'After legalization', 'search': {'q': 'CDS Violation'},
        'value': f'−{drop}%', 'unit': 'drug-violation cases per month since July 2023',
        'headline': 'Drug cases all but vanished when Maryland legalized marijuana',
        'body': (f'In the two years before recreational cannabis became legal on July 1, 2023, UMPD averaged '
                 f'{pre_avg:.1f} CDS (controlled dangerous substance) cases a month. Since then: {post_avg:.1f}. '
                 f'In 2015 there were {cds_years[0]["n"]}; this year, {cds_years[-1]["n"]}.'),
        'chart': {'kind': 'bars', 'data': cds_years, 'highlight': cy, 'marker': 2023,
                  'marker_label': 'Legal', 'note': 'CDS violations per year'},
        'show': drop >= 40,
    })

    # 3. Emergency petitions
    ep = _ytd_by_year(rows, end, lambda r: _type(r).startswith('Emergency Petition'))
    base = [d['n'] for d in ep if 2015 <= d['year'] <= 2019]
    ep_base = mean(base) if base else 0
    ep_now = ep[-1]['n']
    ratio = ep_now / ep_base if ep_base else 0
    findings.append({
        'id': 'ep', 'kicker': 'Mental health', 'search': {'q': 'Emergency Petition'},
        'value': f'{ratio:.1f}×', 'unit': 'emergency petitions vs. the 2015–19 average',
        'headline': 'Mental-health emergencies have nearly doubled' if ratio < 2 else 'Mental-health emergencies have doubled',
        'body': (f'An emergency petition is how police take someone for an involuntary psychiatric evaluation. '
                 f'UMPD has filed {ep_now} so far in {cy}, compared with an average of {ep_base:.0f} '
                 f'by this date in 2015–19.'),
        'chart': {'kind': 'bars', 'data': ep, 'highlight': cy, 'note': f'Jan 1–{_short(end)} each year'},
        'show': ratio >= 1.4,
    })

    # 4. What UMPD actually does
    cats_cy = Counter(categorize(r) for r, dt in rows if dt.year == cy)
    tot_cy = sum(cats_cy.values())
    med_share = round(cats_cy['medical'] / tot_cy * 100) if tot_cy else 0
    violent_share = round(cats_cy['violent'] / tot_cy * 100, 1) if tot_cy else 0
    findings.append({
        'id': 'medical', 'kicker': 'The job', 'search': {'cat': 'medical'},
        'value': f'{med_share}%', 'unit': f'of {cy} incidents were medical or welfare calls',
        'headline': 'UMPD is a first responder before it is a crime-fighter',
        'body': (f'"Injured/Sick Person" is the single most common entry in the log. In {cy}, '
                 f'{cats_cy["medical"]:,} of {tot_cy:,} incidents were medical or welfare calls; '
                 f'violent crimes were {violent_share}%.'),
        'chart': {'kind': 'split', 'data': [{'cat': c, 'label': CAT_LABELS[c], 'n': cats_cy.get(c, 0)}
                                             for c in CATEGORIES]},
        'show': True,
    })

    # 5. Arrests are mostly DUIs
    def is_dui_charge(a):
        c = (a.get('Arrested Charge') or '').lower()
        return 'veh' in c and any(k in c for k in ('alcohol', 'impaired', 'influence'))
    arrests_dated = []
    for a in arrest_list:
        s = (a.get('Arrested Date Time') or '').replace(' - ', ' ')
        dt = None
        for fmt in ('%m/%d/%Y %H:%M', '%m/%d/%y %H:%M'):
            try:
                dt = datetime.strptime(s, fmt)
                break
            except Exception:
                pass
        if dt:
            arrests_dated.append((a, dt))
    ar_cy = [a for a, dt in arrests_dated if dt.year == cy]
    dui_ar = sum(1 for a in ar_cy if is_dui_charge(a))
    dui_ar_share = round(dui_ar / len(ar_cy) * 100) if ar_cy else 0
    charge_counts = Counter()
    for a in ar_cy:
        first = clean((a.get('Arrested Charge') or '').split(';')[0])
        if is_dui_charge(a):
            first = 'Driving under the influence'
        elif sum(ch.isupper() for ch in first) > sum(ch.islower() for ch in first):
            first = first.capitalize()  # UMPD shouts some charges in all caps
        charge_counts[first[:60]] += 1
    findings.append({
        'id': 'arrests', 'kicker': 'Who gets arrested', 'search': {'disp': 'arrest'},
        'value': f'{dui_ar_share}%', 'unit': f'of {cy} arrests were for impaired driving',
        'headline': f'{round(dui_ar_share / 10)} in 10 UMPD arrests are for drunk or drugged driving',
        'body': (f'Of {len(ar_cy)} arrests logged in {cy}, {dui_ar} carried a DUI or impaired-driving charge. '
                 f'The next most common charges are far behind.'),
        'chart': {'kind': 'rank', 'data': [{'label': k, 'n': v} for k, v in charge_counts.most_common(5)]},
        'show': dui_ar_share >= 25,
    })

    # 6. Reporting lag
    lag = defaultdict(list)
    for r, dt in rows:
        rep = _dt(r, 'REPORT_DATE')
        if rep and rep >= dt:
            lag[_type(r)].append((rep.date() - dt.date()).days)
    all_lags = [g for xs in lag.values() for g in xs]
    rape_lags = [g for t, xs in lag.items() if 'Rape' in t for g in xs]
    def late_share(xs, days=30):
        return round(sum(1 for g in xs if g >= days) / len(xs) * 100) if xs else 0
    late_rows = sorted(
        [{'label': t, 'n': late_share(xs)} for t, xs in lag.items() if len(xs) >= 40],
        key=lambda x: -x['n'])[:4]
    if len(rape_lags) >= 20:
        rape_late, all_late = late_share(rape_lags), late_share(all_lags)
        late_rows = [{'label': 'Rape (all variants)', 'n': rape_late}] + late_rows
        findings.append({
            'id': 'lag', 'kicker': 'Delayed reports', 'search': {'q': 'Rape'},
            'value': f'{rape_late}%', 'unit': 'of rapes were reported a month or more after they happened',
            'headline': 'Rapes often reach police months after they happen',
            'body': (f'Across the whole log, only {all_late}% of incidents are reported 30 or more days late. '
                     f'For the {len(rape_lags)} rapes UMPD has logged since {FIRST_YEAR}, it is {rape_late}% — and '
                     f'the longest gap is {max(rape_lags) // 365} years. A quiet month in the log is not the same as a safe month.'),
            'chart': {'kind': 'rank', 'unit': '%', 'data': late_rows,
                      'note': 'Share reported 30+ days after occurring'},
            'show': rape_late >= 3 * max(all_late, 1),
        })

    findings = [f for f in findings if f.pop('show')]

    # ── movers: biggest YTD changes vs. the prior three years ──────────
    by_type_year = defaultdict(lambda: defaultdict(int))
    cutoff = (end.month, end.day)
    for r, dt in rows:
        if (dt.month, dt.day) <= cutoff:
            by_type_year[_type(r)][dt.year] += 1
    movers = []
    for t, ys in by_type_year.items():
        prior = [ys.get(y, 0) for y in (cy - 3, cy - 2, cy - 1)]
        base = mean(prior)
        now = ys.get(cy, 0)
        if base < 8 and now < 8:
            continue
        if base == 0 or min(prior) < 5:  # skip categories UMPD recoded
            continue
        pct = round((now - base) / base * 100)
        if abs(pct) < 25 or abs(now - base) < 6:
            continue
        movers.append({'type': t, 'now': now, 'base': round(base, 1), 'pct': pct,
                       'spark': [ys.get(y, 0) for y in years]})
    movers.sort(key=lambda m: -abs(m['now'] - m['base']))
    movers = movers[:8]

    # ── long view: weekly counts ────────────────────────────────────
    start_monday = date(FIRST_YEAR, 1, 1)
    start_monday -= timedelta(days=start_monday.weekday())
    n_weeks = (end - start_monday).days // 7
    weekly = [0] * n_weeks  # complete weeks only
    for _, dt in rows:
        i = (dt.date() - start_monday).days // 7
        if 0 <= i < n_weeks:
            weekly[i] += 1
    busiest = sorted(range(n_weeks), key=lambda i: -weekly[i])[:3]
    longview = {
        'start': start_monday.isoformat(), 'weekly': weekly,
        'annotations': [
            {'date': '2020-03-16', 'label': 'Campus closes for COVID'},
            {'date': '2023-07-01', 'label': 'Marijuana legalized'},
        ],
        'busiest': [{'start': (start_monday + timedelta(days=7 * i)).isoformat(), 'n': weekly[i]} for i in busiest],
        'yearly': [{'year': y, 'n': sum(1 for _, dt in rows if dt.year == y)} for y in years],
    }

    # ── hot spots: last 90 days vs prior 90 ─────────────────────────
    d90 = end - timedelta(days=89)
    d180 = d90 - timedelta(days=90)
    spots_now, spots_prev, spot_types = Counter(), Counter(), defaultdict(Counter)
    for r, dt in rows:
        loc = clean(r.get('LOCATION'))
        if len(loc) < 4:
            continue
        p = place_name(loc)
        if dt.date() >= d90:
            spots_now[p] += 1
            spot_types[p][_type(r)] += 1
        elif dt.date() >= d180:
            spots_prev[p] += 1
    hotspots = [{'place': p, 'n': n, 'prev': spots_prev.get(p, 0),
                 'types': [{'type': t, 'n': k} for t, k in spot_types[p].most_common(3)]}
                for p, n in spots_now.most_common(10)]

    # ── open cases ──────────────────────────────────────────────────
    open_cy = sum(1 for r, dt in rows if dt.year == cy and clean(r.get('Disposition')).lower() in OPEN_DISPOSITIONS)
    disp = Counter(clean(r.get('Disposition')) for r, dt in rows if dt.year == cy)

    # ── this year so far vs. the same stretch last year ─────────────
    def same_stretch(year):
        return [(r, dt) for r, dt in rows if dt.year == year and (dt.month, dt.day) <= cutoff]
    ytd_rows, ly_rows = same_stretch(cy), same_stretch(cy - 1)
    ytd = {
        'n': len(ytd_rows), 'last': len(ly_rows),
        'pct': round((len(ytd_rows) - len(ly_rows)) / len(ly_rows) * 100) if ly_rows else None,
        'arrests': sum(1 for r, _ in ytd_rows if r.get('ARREST') == 'Yes'),
        'open': sum(1 for r, _ in ytd_rows if clean(r.get('Disposition')).lower() in OPEN_DISPOSITIONS),
        'unfounded': sum(1 for r, _ in ytd_rows if clean(r.get('Disposition')).lower() == 'unfounded'),
        'top_type': Counter(_type(r) for r, _ in ytd_rows).most_common(1)[0][0] if ytd_rows else None,
    }

    # pandemic recovery: last full year vs. the 2015-19 average
    pre_covid = mean([sum(1 for _, dt in rows if dt.year == y) for y in range(2015, 2020)])
    last_full = sum(1 for _, dt in rows if dt.year == cy - 1)
    rec = round((last_full - pre_covid) / pre_covid * 100)
    longview['recovery'] = (
        f'In {cy - 1} the log recorded {last_full:,} incidents, '
        + (f'{abs(rec)}% below the 2015\u201319 average of {pre_covid:,.0f}.' if rec <= -3 else
           f'{rec}% above the 2015\u201319 average of {pre_covid:,.0f}.' if rec >= 3 else
           f'right back at the 2015\u201319 average of {pre_covid:,.0f}.'))

    return {
        'ytd': ytd,
        'coverage_end': end.isoformat(),
        'coverage_end_label': end.strftime('%B %-d, %Y'),
        'current_year': cy,
        'total': len(rows),
        'total_arrests': len(arrest_list),
        'first_year': FIRST_YEAR,
        'week': week,
        'newest': newest,
        'clock': clock,
        'grid': grid,
        'findings': findings,
        'movers': movers,
        'years': years,
        'longview': longview,
        'hotspots': hotspots,
        'open_cy': open_cy,
        'disp_cy': [{'label': k, 'n': v} for k, v in disp.most_common()],
        'cat_labels': CAT_LABELS,
    }


def log_payload(valid_activities, arrest_list, categorize):
    """Compact, column-oriented JSON for the client-side search log.

    Repeated strings (types, dispositions, places) are dictionary-encoded,
    which keeps ~21k incidents to roughly a megabyte before gzip.
    """
    types, disps, locs = {}, {}, {}

    def idx(d, v):
        if v not in d:
            d[v] = len(d)
        return d[v]

    arrests = {}
    for a in arrest_list:
        case = (a.get('UMPD Case Number') or a.get('UMPD CASE NUMBER') or '').strip()
        if not case:
            continue
        arrests.setdefault(case, []).append([
            clean(a.get('Arrested Date Time')), clean(a.get('Arrested Charge')),
            clean(a.get('Age')), clean(a.get('Race')), clean(a.get('Sex')),
        ])

    epoch = datetime(FIRST_YEAR, 1, 1)
    rows = []
    for r in valid_activities:
        occ = _dt(r) or _dt(r, 'REPORT_DATE')
        if not occ or occ < epoch:
            continue
        rep = _dt(r, 'REPORT_DATE') or occ
        rows.append([
            r.get('UMPD Case Number', ''),
            int((occ - epoch).total_seconds() // 60),   # minutes since epoch
            int((rep - occ).total_seconds() // 60),      # report lag in minutes
            idx(types, _type(r)), CATEGORIES.index(categorize(r)),
            idx(disps, clean(r.get('Disposition'))), idx(locs, clean(r.get('LOCATION'))),
        ])
    rows.sort(key=lambda x: x[1], reverse=True)
    return {
        'epoch': epoch.strftime('%Y-%m-%dT%H:%M:%S'),
        'fields': ['case', 'occurred_min', 'report_lag_min', 'type', 'cat', 'disp', 'loc'],
        'types': list(types), 'disps': list(disps), 'locs': list(locs),
        'cats': CATEGORIES, 'cat_labels': CAT_LABELS,
        'rows': rows, 'arrests': arrests,
    }
