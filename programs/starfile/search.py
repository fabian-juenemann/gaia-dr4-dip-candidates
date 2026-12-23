"""Search every series for periods, test them on later data and on the other telescopes.
"""
from collections import defaultdict
import math
import numpy as np
from . import boxes
from . import events
from . import known_periods
from . import timing
from . import waves as fit
from .common import need


def rank_track(tr):
    # Observing design only. No ranking by the success of the later prediction.
    return (bool(tr.eligible),tr.cut,tr.span,-tr.group)


def compare(p,q,span):
    """Report alternatives instead of counting a harmonic as another clock."""
    if p is None or q is None or min(p,q)<=0:
        return None
    f,g=1/p,1/q
    for a,b,name in ((1,1,'same'),(2,1,'ratio_two'),(1,2,'ratio_two'),
                     (3,1,'ratio_three'),(1,3,'ratio_three'),(2,3,'ratio_three_two'),(3,2,'ratio_three_two')):
        if abs(a*f-b*g)*span<=1 and abs(a*f-b*g)<=.02*min(a*f,b*g):
            return name
    return None


def train_wave(q):
    return bool(q['coherent'] and q['window']<.6 and q['phase_gap']<=.4 and
                q['min_cycles']>=2 and q['max_cycles']>=2 and q['period_sigma_d'] is not None
                and q['period_sigma_d']<.1*q['period_d'] and not q.get('near_edge',False))


def train_box(q):
    return q['n_cycles']>=2 and q['dominance']<=.75 and q['hit_fraction']>=.5 and q['window']<.6 and q['depth_snr']>=5


def extract(tr,primary):
    # Preselect purely on the training prefix. Preserve failed searches as well.
    wave=fit.evaluate(tr,extra=primary,from_scratch=primary)
    p=wave['one']['period_d'] if wave['status']=='fit' else None
    short=boxes.search(tr,p)
    record=dict(ref=tr.tag,main=primary,smooth=wave,short=short,eligible_clocks=[],span_d=tr.span,
                selected_clocks=[])
    if wave['status']=='fit':
        a=wave['one']
        if a['power']>=.12 and train_wave(a):
            record['eligible_clocks'].append('wave')
        pair=wave['two']
        if pair:
            b,c=pair['components']
            if (pair['distinct'] and train_wave(b) and train_wave(c) and not a['near_edge'] and
                pair['power']-a['power']>=.08 and a['power']>=.12):
                record['eligible_clocks'].append('second')
    for s,k in short.items():
        if k['status']=='fit' and train_box(k['box']):
            record['eligible_clocks'].append(s)
    return record


def clock(item,label):
    if label=='second':
        pair=item['smooth']['two']
        return dict(pair['components'][1],mean=pair['mean'])
    if label=='wave':
        return item['smooth']['one']
    return item['short'][label]['box']


def unclear(item,label):
    q=clock(item,label)
    return bool(q['ambiguous'] or (label in ('dip','bright') and q['parity_warning'])
                or (label=='second' and item['smooth']['one']['ambiguous']))


def ranking(item,label):
    q=clock(item,label)
    if label=='second':
        rank=item['smooth']['two']['power']-item['smooth']['one']['power']
    elif label=='wave':
        rank=q['power']
    else:
        rank=q['n_cycles']*q['hit_fraction']*(1-q['dominance'])
    return (not unclear(item,label),rank)


def catalog(q,priors,tr,source,base_searches):
    data=[]
    for n in priors:
        data.append(dict(source=n['source'],role=n.get('role','prior'),period_d=n['period_d'],
                         match=compare(q['period_d'],n['period_d'],tr.span)))
    trained=[]
    if source!='base':
        for item in base_searches:
            for label in item['eligible_clocks']:
                per=clock(item,label)['period_d']
                span=min(tr.span,item['span_d'])
                trained.append(dict(label=label,period_d=per,match=compare(q['period_d'],per,span)))
    return dict(catalogued=data,days_available=bool(data),gaia_training=trained)


def judge(tr,item,label,priors,alarms,ref_tracks,by_mode,full,last):
    q=clock(item,label)
    p=q['period_d']
    origin=tr.mode
    gaia=ref_tracks.get('base')
    base=by_mode.get('base',[])
    info=catalog(q,priors,tr,origin,base)
    extra=(origin!='base' and not any(b['match'] for b in info['gaia_training'])) or (origin=='base' and label=='second')
    if any(b['match'] for b in info['catalogued']):
        extra=False
    s2=label=='second'
    other=None
    pair_good=True
    ambiguous=unclear(item,label)
    if s2:
        pair=item['smooth']['two']
        a=pair['components'][0]
        other=a['amplitude']*timing.shape(a,tr.t[tr.cut:])
        pair_good=all(y['gain'] is not None and y['gain']>=.10 and y['blocks']==2
                      for y in (pair['test'],pair['vs_median']))
    later=timing.detail(q,tr,tr.cut,origin,other,True)
    future=timing.next_min(q,last)
    close=timing.associations(q,alarms,origin,tr.t[tr.cut])
    if s2:
        # The second component alone does not predict the event on the original baseline.
        for point in close:
            point['consistent']=False
    compared={}
    for dest,r in ref_tracks.items():
        if origin==dest:
            continue
        d=timing.detail(q,r,r.cut,origin)
        peers=[]
        for match in by_mode.get(dest,[]):
            if match['ref']!=r.tag:
                continue
            for name in match['eligible_clocks']:
                b=clock(match,name)
                value=compare(p,b['period_d'],min(r.span,tr.span))
                if value:
                    peers.append(dict(label=name,relation=value,period_d=b['period_d'],ambiguous=unclear(match,name)))
        d['peers']=peers
        d['same_period']=any(v['relation']=='same' and not v['ambiguous'] for v in peers)
        compared[dest]=d
    yes=[k for k,d in compared.items() if d['support'] and d['same_period']]
    conflicts=[k for k,d in compared.items() if d['contradict']]
    status='tentative'
    fixed=later['fixed']
    wave=label in ('wave','second')
    predictive=later['support'] or (wave and fixed['gain'] is not None and fixed['gain']>=.1
                and fixed['blocks']==2 and later['clean_epochs']>=10 and later['sensitive_cycles']>=2
                and all(s is not None and fixed['gain']>s for s in later['shifts']))
    if ambiguous:
        status='alternative'
    elif later['contradict']:
        status='failed_forecast'
    elif pair_good and predictive:
        status='cross' if yes and not conflicts else 'time'
    rec=dict(ref=tr.tag,mode=origin,kind=label,period_d=p,period_sigma_d=q['period_sigma_d'],
             epoch_mjd=q['epoch_mjd'],epoch_sigma_d=q['epoch_sigma_d'],amplitude=q['amplitude'],
             sampled=q.get('n_cycles',q.get('min_cycles')),status=status,additional=bool(extra),
             ambiguous=bool(ambiguous),catalog=info,internal=later,external=compared,
             agrees=yes,contrary=conflicts,mark_tests=close,forecast=future,
             single_vs_double=pair_good if s2 else None)
    if origin!='base':
        rec.update(gaia_sensitivity=timing.injection(q,gaia,origin) if gaia else dict(coverage='no_track'),
                   outside_gaia=timing.same_day_absence(q,tr,np.asarray(full['time'])))
    else:
        rec['other_days']={k:timing.same_day_absence(q,s,np.asarray(full['time']))
                           for k,s in ref_tracks.items() if k!='base'}
    return rec


def groups(proposals,spans):
    """One representative for near-identical clocks and simple harmonics. No chaining."""
    order={'cross':0,'time':1,'tentative':2,'failed_forecast':3,'alternative':4}
    representatives=[]
    for i,c in sorted(enumerate(proposals),key=lambda x:(order[x[1]['status']],x[1]['additional'],x[0])):
        for j in representatives:
            q=proposals[j]
            same=compare(c['period_d'],q['period_d'],min(spans[c['ref']],spans[q['ref']]))
            if same:
                c.update(duplicates=j,relation=same)
                break
        else:
            c.update(duplicates=None,relation=None)
            representatives.append(i)
    for i in representatives:
        members=[q for j,q in enumerate(proposals) if i==j or q['duplicates']==i]
        proposals[i]['group_additional']=all(q['additional'] for q in members)
    return representatives


def process(star):
    """All searches and tests for one star."""
    ready,audit=events.prepare(star)
    alarm=events.alarms(star)
    full,priors=star['full'],star['known']
    last=float(max((r.t[-1] for r in ready),default=full['time'][-1]))
    types=defaultdict(list)
    for r in ready:
        types[r.mode].append(r)
    refs={s:max(g,key=rank_track) for s,g in types.items()}
    tags={tr.tag:tr for tr in ready}
    need(len(tags)==len(ready))
    searches=[]
    by_mode=defaultdict(list)
    bursts=[]
    for tr in ready:
        bursts.extend(events.bursts(tr))
        if tr.eligible:
            q=extract(tr,tr is refs[tr.mode])
            searches.append(q)
            by_mode[tr.mode].append(q)
    candidates=[]
    for mode,group in by_mode.items():
        for label in ('wave','second','dip','bright'):
            possible=[v for v in group if label in v['eligible_clocks']]
            if possible:
                top=max(possible,key=lambda v:ranking(v,label))
                top['selected_clocks'].append(label)
                candidates.append(judge(tags[top['ref']],top,label,priors,alarm,refs,by_mode,full,last))
    representatives=groups(candidates,{k:r.span for k,r in tags.items()})
    locked=known_periods.check(priors,refs,alarm,full)
    return dict(tracks=audit,full_events=bursts,alarms=alarm,searches=searches,
                fixed=locked,direct=known_periods.simultaneous(ready,alarm),scan=known_periods.scan(star),
                candidates=candidates,unique_clock_indices=representatives,
                reference_tracks={k:t.tag for k,t in refs.items()})


def compare_earlier(candidates,searches,earlier):
    """Which earlier periods of the same star, given with the input, agree with a new one."""
    spans={s['ref']:s['span_d'] for s in searches}
    for y in candidates:
        hits=[]
        for ref in sorted(earlier,key=lambda r:(r.split('.')[0],int(r.split('.')[1]))):
            match=compare(y['period_d'],earlier[ref].get('period_d'),spans[y['ref']])
            if match:
                hits.append(dict(mode=ref.split('.')[0],period_d=earlier[ref]['period_d'],relation=match))
        y.update(history_match=bool(hits),historical_comparison=hits)
