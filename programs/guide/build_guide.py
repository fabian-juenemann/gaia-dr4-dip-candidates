"""Guide for the stars not examined one by one. Applies GUIDE_RULE.md, version 1, and nothing else.

python guide/build_guide.py --in DIR --count N --reports DIR --rule guide/GUIDE_RULE.md --out guide.csv [--examined-out FILE]
python guide/build_guide.py --selftest
--in holds star_numbers.csv, payoff_v7.csv, stars46337_v2.csv, others/reported_elsewhere_v6_final.csv, others/reported_five_papers_v1.csv.
INPUT.md describes them. --count is the number of stars. A star with a finished report NNNNN.md in --reports is examined and gets no row in --out. With --examined-out the same rule is
applied to the examined stars and written to a second file, only for the test of usefulness.
Only the Python standard library is needed. Star numbers only, no Gaia numbers and no positions in the output."""
import argparse, csv, hashlib, os, re, sys, time

START, ODD, CONFIRM, LITTLE = ('start here', 'known, but something does not fit', 'known, our data only confirm it', 'too little data')
RULE_SHA = '5cc5d8d7ffaaf4df8f79e6c97e9f2c460d80c9ce75050865c09217d9cc7309e5'
SURVEY = {'asassn': 'ASAS-SN', 'ztf': 'ZTF', 'tess': 'TESS'}
FIELDS = ['star', 'group', 'rank_in_group', 'reason', 'what_to_do_first', 'basis']
# risk words of the score that carry 2 or 3 points, with the sentence for the reader. The order is the order of section 7.
MARKS = [('time cluster', 'many stars changed in Gaia at the same moment, which points to the instrument'),
         ('moving object', 'a moving object may have crossed the measurement'),
         ('other instrument shows the opposite', 'another telescope saw the opposite at the same time'),
         ('neighbour test failed', 'the light of a neighbour star could make the signal'),
         ('bright neighbour within 2 arcsec', 'the light of a very close neighbour star could make the signal'),
         ('scan direction', 'the signal goes with the direction in which Gaia scanned, which points to the measurement')]
MARK_ORDER = {'OUT': 0, 'MARK': 1, 'ASK': 2, 'STAY': 3, 'NONE': 4}


def names(text):
    """'asassn ztf' as readable names"""
    n = [SURVEY[x] for x in ('asassn', 'ztf', 'tess') if x in text.split()]
    return ' and '.join([', '.join(n[:-1]), n[-1]]) if len(n) > 1 else ''.join(n)


def verb(text, one, many):
    return one if len(text.split()) == 1 else many


def percent(x):
    p = 100 * float(x)
    return ('%.0f percent' if p >= 9.95 else '%.1f percent') % p


def listed_as(r):
    """how the lists name the star, a checked list first"""
    e = [(a, *b.partition(':')[::2]) for a, _, b in (x.partition('=') for x in r['listed_classes'].split(' | ')) if b]
    e = [x for x in e if x[1] == r['match_class']] or e
    e.sort(key=lambda x: x[0].startswith('Gaia') or 'from Gaia' in x[0])
    kind = 'an eclipsing star' if r['match_class'] == 'E' else 'a variable star'
    if not e:
        return kind
    return '%s (%s%s)' % (kind, e[0][0], ': ' + e[0][2].rstrip(':').replace('_', ' ') if e[0][2].rstrip(':') else '')


def close_by(r, word):
    """nearest entry of a listed star close by, 'neighbour' or 'open'"""
    e = [x.strip() for x in r['near'].split(';') if '(%s)' % word in x]
    e.sort(key=lambda x: int(re.search(r'at (\d+) arcsec', x)[1]) if re.search(r'at (\d+) arcsec', x) else 999)
    if e:
        return e[0].replace(' (%s)' % word, '')
    return next((x.split('=')[0] for x in r['near_or_open_lists'].split(' | ') if x.endswith(':' + word)), '')


class Facts:
    """the words of section 3 of the rule, for one star that has a row in the score"""
    def __init__(f, r, p, team):
        f.r, f.p, f.team = r, p, team
        f.dip = p['side'] == 'dip'
        f.event = 'dip' if f.dip else 'brightening'
        f.size = percent(p['size'])
        f.n_valid = int(p['n_valid'])
        risk = p['risk_reason'].split('; ')
        f.marks = [t for w, t in MARKS if w in risk]
        f.clean = not f.marks
        f.accepted = f.clean and f.n_valid >= 1 and int(p['evidence_gaia']) >= 1
        strong = set(p['repeats_strong'].split())
        f.G = f.clean and f.n_valid >= 2
        f.S = f.clean and bool(p['simultaneous'])
        f.R = ('ztf' in strong or len(strong) >= 2) and p['source'] == 'secured'
        f.clear = f.G or f.S or f.R
        f.support = set(p['repeats'].split()) | ({x for x in p['cross_sources'].split() if x in SURVEY} - set(p['simultaneous'].split()))
        f.lens = is_lens(r)
        f.signs, f.hints = f.find_signs()

    def find_signs(f):
        p, r, s = f.p, f.r, set(f.p['signs'])
        sec = p['c_secured'].split()
        ok = {'a': f.accepted, 'b': p['period_source'] == 'secured', 'd': p['source'] == 'secured', 'e': f.accepted,
              'f': 'depth' in sec, 'g': 'timing' in sec, 'h': True}
        signs = [x for x in 'abdefgh' if x in s and ok[x]]
        hints = [x for x in 'abdefg' if x in s and not ok[x]]
        if r['ph_period_check'] == 'different':
            signs.append('p')
        if 'E' in p['routes'] and r['match_class'] == 'E' and 'E repeats' not in p['notes'].split('; ') and f.clean:
            signs.append('l')
        if f.lens and f.dip and f.clear:
            signs.append('m')
        if p['phase'].startswith('outside') and 'a' not in s:
            hints.insert(0, 'weak a')
        return signs, hints

    def signal(f):
        """what speaks for a clear signal, in words"""
        o = []
        if f.G:
            o.append('%d accepted Gaia visits show a %s of up to %s' % (f.n_valid, f.event, f.size))
        else:
            o.append('Gaia saw a %s of %s' % (f.event, f.size) + ('' if f.accepted else ' in a visit that did not pass all our checks'))
        if f.S:
            o.append('%s saw the same event within 3 hours' % names(f.p['simultaneous']))
        if f.R:
            q = f.p['repeats']
            o.append('%s %s %s further %ss of about this size' % (names(q), verb(q, 'shows', 'show'), f.p['n_further'], f.event))
        return ', '.join(o)


SIGN_TEXT = {
    'a': 'Gaia saw a dip of {size} outside the listed eclipse', 'b': 'in our data it repeats every {own} days and not with the listed period',
    'd': '{sharp} short repeated dips that this kind of star does not make', 'e': 'the dip of {size} is much deeper than the published model',
    'f': 'the depth of its repeating dips changes from season to season', 'g': 'the times of its repeating dips drift',
    'h': 'the listed eclipse period and the listed orbit period do not belong together',
    'p': 'Gaia gives a period of {gaia} days and another list a different one', 'l': 'it stayed dim for 20 days or more, long for an eclipse',
    'm': 'the lists name a brightening by a lens and we see a dip of {size}'}
HINT_TEXT = {'weak a': 'the dip lies outside the only published eclipse and may simply be the second eclipse, which nobody has published',
             'a': 'the dip may lie outside the listed eclipse, but the Gaia visit did not pass all our checks',
             'b': 'our data hint at another period, but a neighbour star could make that signal',
             'd': 'there are short repeated dips, but a neighbour star could make them',
             'e': 'the dip looks deeper than the published model, but the Gaia visit did not pass all our checks',
             'f': 'the depth of the repeating dips seems to change, but a neighbour star could make that signal',
             'g': 'the times of the repeating dips seem to drift, but a neighbour star could make that signal'}
SIGN_STEP = {'b': 'Fold the stored series with both periods, the listed one and ours, and see which one fits.',
             'a': 'Fold all stored series with the listed period, also with half and double of it, and see where the dip falls.',
             'd': 'Measure when the short dips come and whether they keep a period.',
             'e': 'Measure the full depth in the stored series and compare it with the listed depth.',
             'f': 'Measure the depth of the dips year by year inside one survey.',
             'g': 'Measure the time of each dip and compare it with a steady clock.',
             'h': 'Test both listed periods in the stored series. A third star is possible.',
             'p': 'Fold the stored series with both listed periods and see which one fits.',
             'l': 'Follow the long dimming through all surveys and look for an earlier one.',
             'm': 'Look in the stored series whether the dip comes back.'}
WAIT = 'Leave it until new measurements arrive.'


def is_lens(r):
    return r['pub_official_microlensing'] == '1' or r['pub_best'][:1] == '2' or 'microlens' in r['listed_classes'].lower()


def named(r, t):
    """section 3, 'named only': the kind and the words for the sentence, or None. t is the row of the check of other teams"""
    if t and t['mark'] == 'OUT':
        return 'explained', 'Another team has already explained it (%s: %s)' % (t['source'], t['what'])
    if is_lens(r):
        return 'lens', 'Another team lists a brightening by a lens for this star'
    if r['match_class'] == 'C':
        u = [x.split('=')[0] for x in r['unvetted_lists'].split(' | ') if x]
        return 'unchecked', 'No checked list names it as variable, only an unchecked candidate list does (%s)' % ', '.join(u)
    b, where = r['pub_best'][:1], ' (%s)' % r['pub_from'] if r.get('pub_from') else ''
    if b == '1':
        return 'unchecked', 'Another team has it in a list of dimming stars'
    if b == '3':
        return 'unchecked', 'Another team lists it with a class, a period or an orbit, which we did not check'
    if b == '4':
        return 'unchecked', 'Another team has it on a raw, unchecked list of a search for dimming stars' + where
    if 'science_alerts' in r['gaia_dr4_tables']:
        return 'unchecked', 'Gaia itself has published an alert for this star'
    if r['gaia_multiple_star_entry'] == '1':
        return 'double star', 'Gaia lists it only as a double star and names no eclipse'
    if b == '6':
        return 'other work', 'Another team names this star in a work on another subject' + where
    if t and t['mark'] in ('MARK', 'ASK'):
        return 'other work', 'Another team reports on it (%s: %s), which does not settle our event' % (t['source'], t['what'])
    if r['match_class'] == 'N':
        return ('open', 'open') if ':open' in r['near_or_open_lists'] else ('near', 'near')
    return None


def look(f, what):
    """first step for an event that needs a second one"""
    if f.p['sees']:
        return 'Look in the stored %s series for a second %s of this size.' % (names(f.p['sees']), what)
    if f.p['surveys']:
        return 'The stored outside series are not deep enough for a %s of this size, so it needs new measurements.' % what
    return 'There is no usable outside series for this star, so it needs new measurements.'


def little(f, lead, kind):
    """group 'too little data': the first reason of section 7 that applies"""
    p, r = f.p, f.r
    if f.marks:
        near = 'neighbour' in f.marks[0]
        return lead + f.marks[0], 'Find out in sharp images which of the stars changes.' if near else WAIT
    if kind == 'near':
        return lead + 'another star close by is listed as variable (%s), and our data cannot tell which of the two changed' % close_by(r, 'neighbour'), 'Find out in sharp images which of the two stars changes.'
    if kind == 'open':
        return lead + 'an entry close by (%s) may be this very star, which is not settled' % close_by(r, 'open'), 'Compare the position in that list with this star.'
    if kind == 'hint':
        h = f.hints[0]
        step = 'Fold the stored series with the listed period and look for a second eclipse.' if h == 'weak a' else look(f, f.event) if h in 'ae' else 'Find out first which star the signal in the outside series comes from.'
        return lead + HINT_TEXT[h], step
    q = p['repeats']
    rep = '; the repeats in %s are too weak or too uncertain to count' % names(q) if q else ''
    if f.n_valid == 0:
        return lead + 'the marked Gaia visit with a %s of %s did not pass our quality checks' % (f.event, f.size) + rep, look(f, f.event)
    if f.n_valid == 1 and p['colour'] != 'True':
        return lead + 'only one Gaia visit shows the %s of %s, and its colours do not agree or are missing' % (f.event, f.size) + rep, look(f, f.event)
    if f.n_valid == 1 and not f.S:
        return lead + 'only one accepted Gaia visit shows the %s of %s' % (f.event, f.size) + (rep or ', and no other telescope confirms it'), look(f, f.event)
    return lead + 'the %s of %s looks real, but our data do not decide whether it belongs to the listed variation' % (f.event, f.size), 'Compare size and length of the event with the listed variation.'


def judge(r, p, team):
    """group, kind of entry, reason and first step of one star. The order is section 4 of the rule."""
    is_listed = r['layer'] in ('VET', 'GAIA')
    kind, words = ('listed', '') if is_listed else named(r, team) or ('none', '')
    lead = {'listed': 'Listed as %s; ' % listed_as(r), 'none': 'In none of our lists; ', 'near': 'Not listed itself; ', 'open': 'Not certain whether listed; '}.get(kind, words + '; ')
    if p is None:
        return LITTLE, kind, lead + 'no Gaia visit of this star reached our limit for a strong change', 'Nothing strong to follow in our data. ' + WAIT, None
    f = Facts(r, p, team)
    if is_listed:
        if team and team['mark'] == 'OUT':
            return CONFIRM, 'listed', lead + 'another team has already explained the odd point (%s: %s)' % (team['source'], team['what']), 'Read the work of the other team first.', f
        if f.signs:
            gaia = '%.6g' % float(r['eb_period_d']) if r['eb_period_d'] else '?'
            sharp = '%s %s' % (names(p['sharp']), verb(p['sharp'], 'shows', 'show'))
            t = [SIGN_TEXT[x].format(size=f.size, own=p['own_period'], sharp=sharp, gaia=gaia) for x in f.signs]
            return ODD, 'listed', lead.rstrip('; ') + ', but ' + ', and '.join(t), SIGN_STEP[next(x for x in 'bademfglhp' if x in f.signs)], f
        plain = 'Nothing urgent. A new look only gives better numbers, for example for period and depth.'
        if f.lens and not f.dip and (f.accepted or f.support):
            return CONFIRM, 'listed', lead + 'the brightening of %s fits the lens event that a list names' % f.size, plain, f
        if f.hints:
            return (LITTLE, 'listed', *little(f, lead, 'hint'), f)
        s = ' '.join(f.support)
        if r['match_class'] == 'E':
            if p['phase'].startswith('inside'):
                own = 'own test' in p['phase']
                return CONFIRM, 'listed', lead + 'the dip of %s lies inside the eclipse%s' % (f.size, ' that we measured with the listed period' if own else ' that Gaia published, partly from the same measurements'), plain, f
            if p['phase'].startswith('fits half'):
                return CONFIRM, 'listed', lead + 'the dip of %s fits the eclipses if the true period is half the listed one' % f.size, 'Test whether half the listed period is the right one.', f
        if f.support:
            if p['repeats']:
                q = p['repeats']
                t = '%s %s %s further %ss of about the same size as in Gaia (%s)' % (names(q), verb(q, 'shows', 'show'), p['n_further'], f.event, f.size)
            else:
                t = 'the period is found in %s too' % names(s)
            return CONFIRM, 'listed', lead + t + ', as expected', plain, f
        if r['match_class'] == 'E' and f.dip and f.accepted:
            return CONFIRM, 'listed', lead + 'a dip of %s is what one expects, only its place in the orbit could not be tested' % f.size, plain, f
        return (LITTLE, 'listed', *little(f, lead, ''), f)
    if not f.clear:
        return (LITTLE, kind, *little(f, lead, kind), f)
    if kind == 'open' or kind == 'near' and not f.G:
        return (LITTLE, kind, *little(f, lead, kind), f)
    also = ', and an entry close by (%s) may be this star too' % close_by(r, 'open') if r['match_class'] == 'N' and ':open' in r['near_or_open_lists'] else ''
    if kind in ('explained', 'unchecked') or kind == 'lens' and not f.dip:
        step = {'explained': 'Read the work of the other team first.', 'lens': 'Read the work of the other team first.',
                'unchecked': 'We did not check this entry: fold the stored series and settle whether it is right.'}[kind]
        return CONFIRM, kind, lead + 'our data show it too: ' + f.signal() + also, step, f
    if kind in ('double star', 'other work', 'lens'):
        step = ('Work out from the listed orbit when one star passes in front of the other and compare with the time of the dip.' if kind == 'double star' and f.dip and r['orbit_period_d']
                else 'Read that work first, then look for a second event in the stored series.' if kind != 'double star' else look(f, f.event))
        return ODD, kind, lead + 'our data show more: ' + f.signal() + also, step, f
    if p['any_own'] == 'True':
        step = 'Our search already found a repeating period in the outside series: fold them again and test half and double of it.'
    elif f.R:
        step = 'Search the stored %s series for the period of the repeats.' % names(p['repeats_strong'])
    elif f.S:
        step = 'Put the measurements of Gaia and %s from that night side by side, then look for a second event.' % names(p['simultaneous'])
    else:
        step = look(f, f.event)
    more = ''
    if kind == 'near':
        more = ', and another star close by is listed as variable (%s)' % close_by(r, 'neighbour')
        step = 'Make sure first which of the two stars changes. ' + step
    elif r['near_or_open_lists']:
        more = ', and an unchecked candidate list has an entry close by (%s)' % ', '.join(sorted({x.split('=')[0] for x in r['near_or_open_lists'].split(' | ')}))
    if r['pub_best'][:1] == '5':
        more += ', and a list of star clusters names the star'
    return START, kind, lead + f.signal() + more, step, f


def basis(r, p, team, kind, f):
    """every value the rule used, as name=value"""
    b = [('score_row', 'yes' if p else 'no'), ('layer', r['layer']), ('match_class', r['match_class']), ('entry', kind), ('listed_classes', r['listed_classes']),
         ('near_or_open', r['near_or_open_lists']), ('unvetted', r['unvetted_lists']), ('gaia_double_star', r['gaia_multiple_star_entry']), ('gaia_alert', '1' if 'science_alerts' in r['gaia_dr4_tables'] else '0'),
         ('pub_best', r['pub_best']), ('lens_catalogue', r['pub_official_microlensing']), ('other_teams', team['mark'] if team else 'not checked'), ('period_check', r['ph_period_check'])]
    if p:
        b += [('clear', ''.join(x for x in 'GSR' if getattr(f, x))), ('signs_counted', ' '.join(f.signs)), ('hints', ' '.join(f.hints).replace('weak a', 'weak_a'))]
        b += [(k, p[k]) for k in ('side', 'size', 'n_valid', 'evidence_gaia', 'colour', 'risk_reason', 'simultaneous', 'repeats', 'repeats_strong', 'n_further', 'source', 'phase', 'signs', 'period_source',
                                  'own_period', 'c_secured', 'routes', 'cross_sources', 'sees', 'surveys', 'any_own', 'payoff', 'size_step', 'nights')]
    b.append(('in_release_1_0', r['in_1914']))
    return '; '.join('%s=%s' % (k, v.replace('; ', ' + ')) for k, v in b if v != '')


def build(stars, scores, teams, numbers):
    """rows in the order of FIELDS, ranked inside each group by section 6"""
    out = []
    for key, n in numbers.items():
        r, p, t = stars[key], scores.get(key), teams.get(n)
        g, kind, reason, step, f = judge(r, p, t)
        order = (not (g == CONFIRM and kind == 'unchecked'), p is None, -float(p['payoff']) if p else 0, -int(p['size_step']) if p else 0, -float(p['nights']) if p else 0, n)
        out.append((g, order, dict(star=n, group=g, reason=reason[0].upper() + reason[1:] + '.', what_to_do_first=step, basis=basis(r, p, t, kind, f))))
    rows = []
    for g in (START, ODD, CONFIRM, LITTLE):
        for i, (_, _, d) in enumerate(sorted((x for x in out if x[0] == g), key=lambda x: x[1]), 1):
            rows.append(dict(d, rank_in_group=i))
    return rows


def read(path, sep=','):
    with open(path, encoding='utf-8-sig', newline='') as h:
        return list(csv.DictReader(h, delimiter=sep))


def write(path, rows):
    with open(path + '.new', 'w', encoding='utf-8', newline='') as h:
        w = csv.DictWriter(h, FIELDS, lineterminator='\n')
        w.writeheader()
        w.writerows(rows)
    os.replace(path + '.new', path)
    s = hashlib.sha256(open(path, 'rb').read()).hexdigest()
    open(path + '.sha256', 'w').write('%s  %s\n' % (s, os.path.basename(path)))
    print(path, len(rows), 'rows, sha256', s, {g: sum(r['group'] == g for r in rows) for g in (START, ODD, CONFIRM, LITTLE)})


def main():
    a = argparse.ArgumentParser()
    a.add_argument('--in', dest='src', required=True)
    for x in ('reports', 'rule', 'out'):
        a.add_argument('--' + x, required=True)
    a.add_argument('--count', type=int, required=True)
    a.add_argument('--examined-out')
    a = a.parse_args()
    if hashlib.sha256(open(a.rule, 'rb').read()).hexdigest() != RULE_SHA:
        sys.exit('the rule file is not the frozen version 1')
    j = lambda n: os.path.join(a.src, n)
    numbers = {r['key']: int(r['number']) for r in read(j('star_numbers.csv'), ';')}
    stars = {r['tkey']: r for r in read(j('stars46337_v2.csv')) if r['tkey'] in numbers}
    scores = {r['tkey']: r for r in read(j('payoff_v7.csv'))}
    teams = {}
    for r in read(j('others/reported_elsewhere_v6_final.csv')) + [dict(r, source=r['paper']) for r in read(j('others/reported_five_papers_v1.csv'))]:
        t = dict(mark=r['mark'], source=r['source'], what=r['what_it_says'].rstrip('.'))
        old = teams.get(int(r['number']))
        if old is None or MARK_ORDER[t['mark']] < MARK_ORDER[old['mark']]:
            teams[int(r['number'])] = t
    late = j('newworks_guide_20261223.csv')      # later works that name a star, read after the rule was frozen, see GUIDE_CHECK.md
    for r in read(late) if os.path.exists(late) else []:
        if r['mark']:
            teams[int(r['number'])] = dict(mark=r['mark'], source=r['source'], what=r['what_it_says'].rstrip('.'))
        for x in stars.values() if r['pub_best'] else ():
            if numbers[x['tkey']] == int(r['number']) and x['pub_best'][:1] in ('', '5'):      # 5 is a list of star clusters
                x['pub_best'], x['pub_from'] = r['pub_best'], r['source']
    done = {int(x[:-3]) for x in os.listdir(a.reports) if re.fullmatch(r'\d{5}\.md', x)}
    if set(stars) != set(numbers) or len(numbers) != a.count or not done <= set(numbers.values()) or not set(scores) <= set(numbers):
        sys.exit('the inputs do not fit together')
    print(time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()), 'stars', len(numbers), 'examined', len(done), 'with score', len(scores), 'checked for other teams', len(teams))
    write(a.out, build(stars, scores, teams, {k: n for k, n in numbers.items() if n not in done}))
    if a.examined_out:
        write(a.examined_out, build(stars, scores, teams, {k: n for k, n in numbers.items() if n in done}))


def selftest():
    """made-up stars, one per branch of the rule"""
    R = dict.fromkeys('listed_classes near near_or_open_lists unvetted_lists gaia_dr4_tables pub_best pub_official_microlensing ph_period_check eb_period_d orbit_period_d'.split(), '')
    R.update(layer='NONE', match_class='0', gaia_multiple_star_entry='0', pub_exact_number='0', in_1914='0')
    P = dict.fromkeys('risk_reason simultaneous repeats repeats_strong phase signs period_source own_period c_secured routes cross_sources sees surveys notes sharp'.split(), '')
    P.update(side='dip', size='0.2', n_valid='1', evidence_gaia='1', colour='True', n_further='0', source='no outside signal', any_own='False', payoff='5', size_step='2', nights='100')
    E = dict(layer='VET', match_class='E', listed_classes='Gaia DR4 class=E:ECL | VSX=E:EA')
    V = dict(layer='GAIA', match_class='V', listed_classes='Gaia DR4 class=V:RS')
    two, rep = dict(n_valid='2', evidence_gaia='2'), dict(repeats='asassn ztf', repeats_strong='ztf', source='secured', cross_sources='asassn ztf', n_further='7')
    C = [('two visits, no list', {}, two, START), ('one visit, no list', {}, {}, LITTLE), ('match in 3 hours', {}, dict(simultaneous='ztf'), START), ('strong repeats in ZTF', {}, rep, START),
         ('strong repeats, source open', {}, dict(rep, source='not secured'), LITTLE), ('ASAS-SN alone', {}, dict(rep, repeats='asassn', repeats_strong='asassn'), LITTLE),
         ('two visits, neighbour', {}, dict(two, risk_reason='neighbour test failed; blend or double peak flag'), LITTLE), ('two visits, light mark', {}, dict(two, risk_reason='blend or double peak flag'), START),
         ('no score', E, None, LITTLE), ('double star', dict(gaia_multiple_star_entry='1'), two, ODD), ('double star, weak', dict(gaia_multiple_star_entry='1'), {}, LITTLE),
         ('unchecked', dict(layer='WEAK', match_class='C', unvetted_lists='ZTF suspected=C:'), two, CONFIRM), ('cluster', dict(pub_best='5 cluster list only', pub_exact_number='1'), two, START),
         ('raw list', dict(pub_best='4 raw', pub_exact_number='1'), two, CONFIRM), ('other subject', dict(pub_best='6 other', pub_exact_number='1'), two, ODD), ('alert', dict(gaia_dr4_tables='science_alerts'), two, CONFIRM),
         ('near, two visits', dict(layer='WEAK', match_class='N', near='VSX EW at 16 arcsec (neighbour); ZTF EA at 9 arcsec (neighbour)', near_or_open_lists='VSX=E:EW:neighbour'), two, START),
         ('near, only repeats', dict(layer='WEAK', match_class='N', near='VSX EW at 16 arcsec (neighbour)', near_or_open_lists='VSX=E:EW:neighbour'), rep, LITTLE),
         ('open', dict(layer='WEAK', match_class='N', near='VSX EW at 3 arcsec (open)', near_or_open_lists='VSX=E:EW:open'), two, LITTLE),
         ('eclipse inside', E, dict(phase='inside (partly circular)', n_valid='0', evidence_gaia='0'), CONFIRM), ('eclipse outside', E, dict(two, phase='outside', signs='a'), ODD),
         ('outside, no second eclipse', E, dict(two, phase='outside'), LITTLE), ('outside, visit not accepted', E, dict(phase='outside', signs='a', n_valid='0', evidence_gaia='0'), LITTLE),
         ('half period', E, dict(phase='fits half the published period only'), CONFIRM), ('only sign c', E, dict(signs='c', phase='inside (partly circular)'), CONFIRM),
         ('own period', E, dict(signs='b', period_source='secured', own_period='3.5'), ODD), ('own period, source open', E, dict(signs='b', period_source='not secured', own_period='3.5'), LITTLE),
         ('two lists differ', dict(E, ph_period_check='different', eb_period_d='3.14159265'), {}, ODD), ('eclipsing, one dip', E, dict(phase='cannot be decided'), CONFIRM),
         ('eclipsing, brightening', E, dict(side='bright', phase=''), LITTLE), ('variable, one event', V, two, LITTLE), ('variable, repeats', V, rep, CONFIRM),
         ('variable, only the same night', V, dict(simultaneous='ztf', cross_sources='ztf'), LITTLE), ('long dimming', E, dict(routes='AE'), ODD), ('long dimming repeats', E, dict(routes='AE', notes='E repeats'), CONFIRM),
         ('lens, brightening', dict(V, listed_classes='Gaia DR3 microlensing=V:microlensing'), dict(side='bright'), CONFIRM), ('lens, dip', dict(pub_official_microlensing='1', pub_best='2 microlensing list'), two, ODD)]
    stars = {str(i): dict(R, **c[1]) for i, c in enumerate(C)}
    scores = {str(i): dict(P, **c[2]) for i, c in enumerate(C) if c[2] is not None}
    rows = {r['star']: r for r in build(stars, scores, {}, {str(i): i for i in range(len(C))})}
    bad = [(C[i][0], rows[i]['group'], C[i][3]) for i in rows if rows[i]['group'] != C[i][3]]
    m = rows[0]['star'], judge(dict(R), dict(P, **two), dict(mark='OUT', source='X', what='y'))[0], judge(dict(R, **E), dict(P, **two, signs='a'), dict(mark='OUT', source='X', what='y'))[0], judge(dict(R), dict(P, **two), dict(mark='MARK', source='X', what='y'))[0]
    if m[1:] != (CONFIRM, CONFIRM, ODD):
        bad.append(('other teams', m))
    for i in sorted(rows):
        r = rows[i]
        print('%-28s %-34s %s %s' % (C[i][0], r['group'], r['reason'], r['what_to_do_first']))
        if not r['basis'] or r['reason'].count(';') > 3 or '{' in r['reason'] or '  ' in r['reason'] or not r['what_to_do_first']:
            bad.append(('text', r))
    for g in {r['group'] for r in rows.values()}:
        k = sorted(r['rank_in_group'] for r in rows.values() if r['group'] == g)
        if k != list(range(1, len(k) + 1)):
            bad.append(('rank', g))
    print('SELFTEST', 'FAILED %s' % bad if bad else 'passed, %d made-up stars and 3 marks of other teams' % len(C))
    sys.exit(bool(bad))


if __name__ == '__main__':
    selftest() if sys.argv[1:] == ['--selftest'] else main()
