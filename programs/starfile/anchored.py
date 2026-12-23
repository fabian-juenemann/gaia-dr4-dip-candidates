"""Do dips return at a catalogue period when one marked dip sets the clock? This is not a blind discovery.
"""
import math
import numpy as np
from . import events
from . import search as study
from . import timing

PHASE=.025
OFFSETS=(.125,.25,.375,.5,.625,.75,.875)


def next_visit(epoch,period,after):
    k=math.floor((after-epoch)/period)+1
    if epoch+k*period<=after:
        k+=1
    return k,epoch+k*period


def forward(item,q,after):
    k,center=next_visit(q['epoch_mjd'],q['period_d'],after)
    h=timing.halfwidth(q)
    sigma=float(timing.drift(q,k))+(events.ZTF_D if item['mode']=='ztf' else 0.)
    return dict(center_mjd=center,period_number=k,halfwidth_d=h,error_d=sigma if math.isfinite(sigma) else None,
                timing_open=sigma>=h,expected_relative_flux=-q['amplitude'] if q.get('direction')!='bright' else q['amplitude'],
                desired_fraction_error=q['amplitude']/5)


def anchors(point,tr,prior,gaia_t):
    """Count a date once. For multiple samples in a cycle choose the closest by time only."""
    t=tr.t
    m=point['mjd']
    p=prior['period_d']
    s=-1 if point['sign']=='dip' else 1
    depth=s*point['signed_fraction']
    if depth<=0 or p<.25 or t[-1]-t[0]<2*p:
        return None
    h=p*PHASE
    dt=t-m
    phi=dt/p
    good=tr.clean & ~tr.mark
    # In a second instrument, outside the Gaia-covered day is stricter than a different exposure.
    isolated=~timing.near_any(t,gaia_t,.5+tr.clock) if tr.mode!='base' else np.zeros(len(t),bool)
    y=s*(tr.y-tr.dm)
    noise=tr.noise
    hit=(y>=3*noise)&(y>=.5*depth)&(y<=2*depth+2*tr.e)
    miss=(y<.5*depth)&(y+2*noise<depth)
    usable=good&(depth>=3*noise)
    if not usable.any():
        return dict(ref=tr.tag,status='low_sensitivity')
    def at(offset):
        k=np.rint(phi-offset).astype(np.int64)
        gap=np.abs(dt-(k+offset)*p)
        slack=np.abs(k+offset)*(prior['error_d'] or 0.)+tr.clock
        # Exclude the anchor's own cycle on every instrument. Controls use the same integer convention.
        chosen=np.flatnonzero(usable&(k!=0)&(gap+slack<=h))
        if not len(chosen):
            return dict(n=0,hits=0,misses=0),set(),set(),[],[]
        order=chosen[np.lexsort((chosen,gap[chosen],k[chosen]))]
        idx=order[np.r_[True,np.diff(k[order])!=0]]
        hits=idx[hit[idx]]
        misses=idx[miss[idx]]
        return (dict(n=len(idx),hits=len(hits),misses=len(misses)),
                set(k[idx].tolist()),set(k[hits].tolist()),hits.tolist(),misses.tolist())
    on,days,hits,ih,im=at(0.)
    off=[]
    for a in OFFSETS:
        v,keys,yes,_,_=at(a)
        pair=days&keys
        off.append(dict(v,offset=a,paired=len(pair),target_hits=len(hits&pair),control_hits=len(yes&pair)))
    # Ignore the possible second eclipse for the side-window test. Record it.
    eligible=[x for x in off if x['offset']!=.5 and x['n']>=3]
    side_n=sum(x['n'] for x in eligible)
    side_hits=sum(x['hits'] for x in eligible)
    pair=[x for x in eligible if x['paired']>=2 and x['target_hits']>=2 and x['target_hits']>x['control_hits']]
    anchor_ok=on['hits']>=3 and 3*on['hits']>=2*on['n'] and on['misses']<=1
    others_ok=(len(eligible)>=3 and side_hits*5<=side_n and
               all(2*x['hits']<x['n'] for x in eligible))
    repeated=anchor_ok and others_ok
    strict=repeated and bool(pair)
    absent=sum(bool(isolated[i]) for i in ih)
    validation=sum(i>=tr.cut for i in ih)
    windows=dict(ref=tr.tag,mode=tr.mode,status='tested',halfwidth_d=h,missing_period_error=prior['error_d'] is None,
       center=on,indices=ih,miss_indices=im,other_phases=off,off_n=side_n,off_hits=side_hits,
       paired_better=len(pair),passed=bool(repeated),paired=bool(strict),after_cut_hits=validation,
       hits_without_gaia=absent,held_without_gaia=sum(int(i>=tr.cut and isolated[i]) for i in ih),
       future_held_without_gaia=sum(int(i>=tr.cut and isolated[i] and dt[i]>0) for i in ih),
       contrary=bool(on['misses']>=3 and on['misses']>2*on['hits']))
    return windows


def evaluate(star,series):
    """One reference series per telescope, chosen by its coverage and not by the result."""
    full=star['full']
    priors=star['known']
    also=star['accepted_by_colour']   # visits with one rejected detector reading that BP and RP confirm
    gaia_t=np.asarray(full['time'])
    after=max([star['as_of'],float(gaia_t[-1])]+[a['last_mjd'] for a in series['tracks'] if a['selected']])
    search={x['ref']:x for x in series['searches']}
    for item in series['candidates']:
        item['next_check']=forward(item,study.clock(search[item['ref']],item['kind']),after)
    for item in series['fixed']:
        if item['status']=='fit':
            item['next_check']=forward(item,item['model'],after)
    valid=[(i,r) for i,r in enumerate(priors) if r['role'] in ('eclipse','eclipse_dr3','transit','orbit','orbit_dr3')]
    if not valid:
        return []
    ready,_=events.prepare(star)
    tracks=[t for t in ready if t.tag in series['reference_tracks'].values() and t.eligible]
    results=[]
    for point in series['alarms']['points']:
        if point['sign']!='dip' or not ((point['clean'] or point['row'] in also) and point['agrees']):
            continue
        for i,k in valid:
            runs=[]
            for tr in tracks:
                result=anchors(point,tr,k,gaia_t)
                if result:
                    runs.append(result)
            if not runs:
                continue
            period=k['period_d']
            results.append(dict(row=point['row'],prior=i,period_d=period,runs=runs))
    return results
