"""Second, separately written check of guide.csv. It shares no code with build_guide.py, works on whole columns with pandas and
reads the raw tables again.

python guide/check_guide.py --in DIR --count N --reports DIR --guide guide.csv [--sample N]
python guide/check_guide.py --forms DIR --guide examined.csv     (test of usefulness, section 8 of the rule)
python guide/check_guide.py --selftest
Checks: every one of the N stars is either examined or in exactly one group; the group follows from the raw values by the order
of GUIDE_RULE.md; every sentence agrees with the raw values; ranks run from 1 without a gap and follow the score. --sample prints N
random stars (seed 20261223) with their raw values for a check by hand."""
import argparse, glob, json, os, re, sys
import numpy as np, pandas as pd

A, B, C, D = 'start here', 'known, but something does not fit', 'known, our data only confirm it', 'too little data'
BAD = 'time cluster|moving object|other instrument shows the opposite|neighbour test failed|bright neighbour within 2 arcsec|scan direction'


def groups(t):
    """group of every star, later lines overwrite earlier ones, so the tests stand in reverse order"""
    has = t.payoff.ne('')
    num = lambda c: pd.to_numeric(t[c], errors='coerce').fillna(-1)
    clean = ~t.risk_reason.str.contains(BAD)
    acc = clean & (num('n_valid') >= 1) & (num('evidence_gaia') >= 1)
    two = clean & (num('n_valid') >= 2)
    strong = t.repeats_strong.str.split().str.len()
    clear = two | clean & t.simultaneous.ne('') | (t.repeats_strong.str.contains('ztf') | (strong >= 2)) & t.source.eq('secured')
    dip = t.side.eq('dip')
    lens = t.pub_official_microlensing.eq('1') | t.pub_best.str.startswith('2') | t.listed_classes.str.lower().str.contains('microlens')
    other = pd.Series(False, t.index)
    for s in ('asassn', 'ztf', 'tess'):
        other |= t.repeats.str.contains(s) | t.cross_sources.str.contains(s) & ~t.simultaneous.str.contains(s)
    ecl, listed = t.match_class.eq('E'), t.layer.isin(['VET', 'GAIA'])
    S = lambda x: t.signs.str.contains(x)
    cond = {'a': acc, 'b': t.period_source.eq('secured'), 'd': t.source.eq('secured'), 'e': acc, 'f': t.c_secured.str.contains('depth'), 'g': t.c_secured.str.contains('timing')}
    sign = S('h') | t.ph_period_check.eq('different') | t.routes.str.contains('E') & ecl & ~t.notes.str.contains('E repeats') & clean | lens & dip & clear
    hint = t.phase.str.startswith('outside') & ~S('a')
    for k, v in cond.items():
        sign |= S(k) & v
        hint |= S(k) & ~v
    g = pd.Series(D, t.index)
    # listed stars
    g[listed & t.match_class.eq('V') & other] = C
    g[listed & ecl & (other | dip & acc | t.phase.str.startswith('inside') | t.phase.str.startswith('fits half'))] = C
    g[listed & hint] = D
    g[listed & lens & ~dip & (acc | other)] = C
    g[listed & sign] = B
    g[listed & t.mark.eq('OUT')] = C
    # stars that are not listed
    n = ~listed
    b = t.pub_best.str[:1]
    unchecked = t.match_class.eq('C') | b.isin(['1', '3', '4']) | t.gaia_dr4_tables.str.contains('science_alerts')
    openly = t.match_class.eq('N') & t.near_or_open_lists.str.contains(':open')
    near = t.match_class.eq('N') & ~openly
    kind = np.select([t.mark.eq('OUT'), lens, unchecked, t.gaia_multiple_star_entry.eq('1'), b.eq('6') | t.mark.isin(['MARK', 'ASK']), openly, near],
                     ['explained', 'lens', 'unchecked', 'double star', 'other work', 'open', 'near'], 'none')
    kind = pd.Series(kind, t.index)
    g[n & clear & kind.isin(['none'])] = A
    g[n & two & kind.eq('near')] = A
    g[n & clear & kind.isin(['double star', 'other work'])] = B
    g[n & clear & kind.eq('lens')] = np.where(dip, B, C)[n & clear & kind.eq('lens')]
    g[n & clear & kind.isin(['explained', 'unchecked'])] = C
    g[~has] = D
    return g, kind.where(n, 'listed'), clear & has, two & has


def sentences(t):
    """[name, stars whose sentence says it, stars for which it is not true]"""
    r, num = t.reason, lambda c: pd.to_numeric(t[c], errors='coerce')
    say = lambda x: r.str.contains(x, regex=True)
    out = []
    def test(name, said, true):
        out.append((name, int(said.sum()), t.star[said & ~true].tolist()[:5], int((said & ~true).sum())))
    pct = r.str.extract(r'(?:dip|brightening)[a-z ]*? (?:of|of up to) ([\d.]+) percent')[0].astype(float)
    test('percent', pct.notna(), (pct - 100 * num('size')).abs() <= np.where(pct >= 10, .5001, .05001))
    v = r.str.extract(r'(\d+) accepted Gaia visits')[0].astype(float)
    test('number of Gaia visits', v.notna(), v.eq(num('n_valid')) & v.ge(2))
    f = r.str.extract(r'(\d+) further')[0].astype(float)
    test('further events', f.notna(), f.eq(num('n_further')) & t.repeats.ne(''))
    test('dip', say(r'\bdips?\b') & ~say('short repeated dips'), t.side.eq('dip'))
    test('brightening', say('brightening') & ~say('by a lens'), t.side.eq('bright'))
    for n, k in (('ASAS-SN', 'asassn'), ('ZTF', 'ztf'), ('TESS', 'tess')):
        s = r.str.extract(r'((?:ASAS-SN|ZTF|TESS)(?:(?:, | and )(?:ASAS-SN|ZTF|TESS))*) shows? \d+ further')[0].fillna('')
        test('repeats in ' + n, s.str.contains(n), t.repeats.str.contains(k))
        test('no repeats named although ' + n, s.ne('') & ~s.str.contains(n), ~t.repeats.str.contains(k))
        s = r.str.extract(r'((?:ASAS-SN|ZTF|TESS)(?:(?:, | and )(?:ASAS-SN|ZTF|TESS))*) saw the same event')[0].fillna('')
        test('same night in ' + n, s.str.contains(n), t.simultaneous.str.contains(k))
    test('in none of our lists', say('^In none of our lists'), t.layer.eq('NONE') & t.gaia_multiple_star_entry.eq('0') & (t.pub_exact_number.eq('0') | t.pub_best.str.startswith('5')) & ~t.gaia_dr4_tables.str.contains('alert'))
    test('start here and yet in a list', t.group.eq(A), t.layer.eq('NONE') | t.match_class.eq('N'))
    test('listed as', say('^Listed as'), t.layer.isin(['VET', 'GAIA']))
    test('eclipsing star', say('^Listed as an eclipsing star'), t.match_class.eq('E'))
    name = r.str.extract(r'^Listed as an? [a-z]+ star \(([^:)]+)')[0].fillna('')
    test('name of the list', name.ne(''), pd.Series([a in b for a, b in zip(name, t.listed_classes)], t.index))
    test('outside the listed eclipse', say('outside the listed eclipse'), t.phase.str.startswith('outside'))
    test('inside', say('lies inside the eclipse'), t.phase.str.startswith('inside'))
    test('half', say('half the listed one'), t.phase.str.startswith('fits half'))
    p = r.str.extract(r'repeats every ([\d.]+) days')[0].astype(float)
    test('own period', p.notna(), (p - num('own_period')).abs() < 1e-4)
    test('times drift', say('repeating dips drift'), t.c_secured.str.contains('timing'))
    test('depth changes', say('changes from season to season'), t.c_secured.str.contains('depth'))
    test('two lists', say('another list a different one'), t.ph_period_check.eq('different'))
    test('no strong visit', say('reached our limit'), t.payoff.eq(''))
    test('time cluster', say('at the same moment'), t.risk_reason.str.contains('time cluster'))
    test('neighbour light', say('neighbour star could make the signal'), t.risk_reason.str.contains('neighbour test failed|bright neighbour'))
    test('scan direction', say('in which Gaia scanned'), t.risk_reason.str.contains('scan direction'))
    test('one accepted visit', say('only one accepted Gaia visit'), t.n_valid.eq('1') & t.colour.eq('True'))
    test('one visit, colours', say('colours do not agree'), t.n_valid.eq('1') & t.colour.eq('False'))
    test('visit not accepted', say('did not pass our quality checks'), t.n_valid.eq('0'))
    return out


def load(a):
    q = lambda n, **k: pd.read_csv(os.path.join(a.src, n), dtype=str, keep_default_na=False, encoding='utf-8-sig', **k)
    t = q('star_numbers.csv', sep=';').rename(columns={'key': 'tkey', 'number': 'star'})[['tkey', 'star']]
    p = q('payoff_v7.csv').drop(columns=['layer', 'match_class', 'scope', 'rank', 'in_1914', 'in_575', 'in_274'], errors='ignore')
    t = t.merge(q('stars46337_v2.csv'), how='left', on='tkey', validate='1:1').merge(p, how='left', on='tkey', validate='1:1')
    m = pd.concat([q('others/reported_elsewhere_v6_final.csv')[['number', 'mark']], q('others/reported_five_papers_v1.csv')[['number', 'mark']]])
    if os.path.exists(os.path.join(a.src, 'newworks_guide_20261223.csv')):      # later works, see build_guide.py
        late = q('newworks_guide_20261223.csv')
        m = pd.concat([m, late.loc[late.mark.ne(''), ['number', 'mark']]])
        best = t.star.map(late.loc[late.pub_best.ne('')].set_index('number').pub_best)
        t['pub_best'] = best.where(best.notna() & (t.pub_best.eq('') | t.pub_best.str.startswith('5')), t.pub_best)
    m = m.assign(o=m.mark.map({'OUT': 0, 'MARK': 1, 'ASK': 2, 'STAY': 3, 'NONE': 4})).sort_values('o').drop_duplicates('number')
    t = t.merge(m[['number', 'mark']], how='left', left_on='star', right_on='number').fillna('')
    t['star'] = t.star.astype(int)
    return t


def wilson(k, n):
    """share in percent with its 95 percent range"""
    if n == 0:
        return 'no star'
    z, p = 1.96, k / n
    m, h = (p + z * z / 2 / n) / (1 + z * z / n), z * np.sqrt(p * (1 - p) / n + z * z / 4 / n / n) / (1 + z * z / n)
    return '%d of %d = %.0f %% (%.0f to %.0f)' % (k, n, 100 * p, 100 * max(0, m - h), 100 * min(1, m + h))


def useful(forms, guide):
    """section 8 of the rule: groups against what the reports found, only stars with an accepted form"""
    f = [json.load(open(x, encoding='utf-8')) for x in sorted(glob.glob(os.path.join(forms, '*.json')))]
    level = lambda d, k: (d['fields'][k] or {}).get('level', '')
    f = pd.DataFrame([dict(star=int(d['star']), kind=d['fields']['kind'], period=level(d, 'period_status'), extras=len(d['fields']['extras']), sure=level(d, 'confidence'),
                           outside=len(set(d['fields']['surveys']) - {'Gaia', 'NEOWISE'})) for d in f if d['accepted']])
    g = pd.read_csv(guide, keep_default_na=False)
    t = g.merge(f, on='star')
    t['entry'] = t.basis.str.extract(r'; entry=([^;]*)')[0]
    print('forms', len(f), 'examined stars', len(g), 'both', len(t), 'numbers', t.star.min(), 'to', t.star.max())
    print(pd.crosstab(t.kind, t.group)[[x for x in (A, B, C, D) if x in set(t.group)]].to_string())
    for name, x in (('measurement or undecided', t.kind.isin(['measurement', 'undecided'])), ('eclipsing', t.kind.eq('eclipsing')), ('period confirmed', t.period.eq('confirmed')), ('at least one extra', t.extras.gt(0)),
                    ('seen in an outside survey', t.outside.gt(0)), ('seen in two or more', t.outside.gt(1)), ('cause high or very high', t.sure.isin(['high', 'very high']))):
        print('\n' + name)
        for q in (A, B, C, D):
            print('  %-34s %s' % (q, wilson(int((x & t.group.eq(q)).sum()), int(t.group.eq(q).sum()))))
        print('  %-34s %s' % ('all', wilson(int(x.sum()), len(t))))


def main():
    a = argparse.ArgumentParser()
    a.add_argument('--in', dest='src')
    a.add_argument('--reports')
    a.add_argument('--guide', required=True)
    a.add_argument('--forms')
    a.add_argument('--sample', type=int)
    a.add_argument('--count', type=int)
    a = a.parse_args()
    if a.forms:
        return useful(a.forms, a.guide)
    if not a.src or not a.reports or not a.count:
        sys.exit('--in, --reports and --count are needed')
    t = load(a)
    g = pd.read_csv(a.guide, keep_default_na=False)
    done = {int(x[:5]) for x in os.listdir(a.reports) if re.fullmatch(r'\d{5}\.md', x)}
    bad = 0
    def say(name, wrong, extra=''):
        nonlocal bad
        bad += bool(wrong)
        print('%-44s %s %s' % (name, 'WRONG %s' % wrong if wrong else 'ok', extra))
    say('all %d stars once in the number table' % a.count, int(len(t) != a.count or set(t.star) != set(range(1, a.count + 1))))
    say('a star twice in the guide', int(g.star.duplicated().sum()))
    say('examined star in the guide', len(done & set(g.star)))
    say('star neither examined nor in the guide', len(set(t.star) - done - set(g.star)), '%d examined + %d in the guide = %d' % (len(done), len(g), len(done) + len(g)))
    say('unknown group or empty sentence', int((~g.group.isin([A, B, C, D]) | g.reason.eq('') | g.what_to_do_first.eq('') | g.basis.eq('')).sum()))
    t['mine'], t['kind'], t['clear'], t['two'] = groups(t)
    t = t.merge(g, on='star', how='inner')
    d = t[t.mine != t.group]
    say('group differs from the own calculation', len(d), '%d compared %s' % (len(t), d[['star', 'group', 'mine']].head(8).values.tolist() if len(d) else ''))
    for n, k, ex, w in sentences(t):
        say('sentence: ' + n, w, 'said for %d %s' % (k, ex if w else ''))
    pay = pd.to_numeric(t.payoff, errors='coerce').fillna(-999)
    for x in (A, B, C, D):
        z = t.assign(pay=pay)[t.group.eq(x)].sort_values('rank_in_group')
        first = z[z.kind.eq('unchecked')] if x == C else z[:0]
        rest = z.drop(first.index)
        ok = z.rank_in_group.tolist() == list(range(1, len(z) + 1)) and all(y.pay.is_monotonic_decreasing for y in (first, rest)) and (not len(first) or first.rank_in_group.max() == len(first))
        say('order in "%s"' % x, int(not ok), '%d stars' % len(z))
    say('long dash or Gaia number in the file', int(g.astype(str).apply(lambda c: c.str.contains(r'[\u2013\u2014]|\d{16,}')).any().any()))
    print('\ngroup by kind of entry\n', pd.crosstab(t.kind, t.group).to_string())
    print('\nstart here:', t[t.group.eq(A)].assign(G=t.two, S=t.simultaneous.ne(''), R=t.clear & ~t.two & t.simultaneous.eq('')).groupby(['side', 'G', 'S', 'R']).size().to_string())
    print('\nRESULT', 'FAILED, %d checks' % bad if bad else 'all checks passed')
    if a.sample:
        for _, r in t.sample(a.sample, random_state=20261223).sort_values('star').iterrows():
            print('\n%d | %s | rank %d\n  %s\n  > %s' % (r.star, r.group, r.rank_in_group, r.reason, r.what_to_do_first))
            print('  raw:', ' '.join('%s=%s' % (c, r[c]) for c in 'layer match_class listed_classes near_or_open_lists unvetted_lists gaia_multiple_star_entry pub_best mark ph_period_check side size n_valid evidence_gaia colour risk_reason simultaneous repeats repeats_strong n_further source phase signs period_source own_period c_secured routes cross_sources sees surveys payoff'.split() if r[c] != ''))
    sys.exit(bool(bad))


def selftest():
    c = 'payoff n_valid evidence_gaia risk_reason simultaneous repeats repeats_strong source side pub_official_microlensing pub_best listed_classes cross_sources match_class layer signs period_source c_secured ph_period_check routes notes phase gaia_dr4_tables near_or_open_lists mark gaia_multiple_star_entry'.split()
    b = dict.fromkeys(c, '') | dict(payoff='3', n_valid='2', evidence_gaia='2', side='dip', layer='NONE', match_class='0', gaia_multiple_star_entry='0')
    E = dict(layer='VET', match_class='E')
    w = [({}, A), (dict(n_valid='1'), D), (dict(payoff=''), D), (dict(risk_reason='scan direction'), D), (dict(gaia_multiple_star_entry='1'), B), (dict(layer='WEAK', match_class='C'), C),
         (E, C), (dict(E, signs='a', phase='outside'), B), (dict(E, phase='outside'), D), (dict(E, signs='b'), D), (dict(E, signs='b', period_source='secured'), B), (dict(E, signs='c'), C),
         (dict(E, signs='a', mark='OUT'), C), (dict(layer='GAIA', match_class='V'), D), (dict(layer='GAIA', match_class='V', repeats='tess'), C), (dict(layer='GAIA', match_class='V', simultaneous='ztf', cross_sources='ztf'), D),
         (dict(layer='WEAK', match_class='N', near_or_open_lists='VSX=E:EW:open'), D), (dict(layer='WEAK', match_class='N', near_or_open_lists='VSX=E:EW:neighbour'), A)]
    got = groups(pd.DataFrame([dict(b, **x) for x, _ in w]))[0].tolist()
    bad = [(x, y, z) for (x, y), z in zip(w, got) if y != z]
    if wilson(5, 10) != '5 of 10 = 50 % (24 to 76)':
        bad.append(wilson(5, 10))
    print('SELFTEST', 'FAILED %s' % bad if bad else 'passed, %d made-up stars' % len(w))
    sys.exit(bool(bad))


if __name__ == '__main__':
    selftest() if sys.argv[1:] == ['--selftest'] else main()
