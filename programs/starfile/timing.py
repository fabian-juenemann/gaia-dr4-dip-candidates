"""Does a period predict the later measurements? Gaps, clock drift and weak data are counted apart.
"""
import math
import numpy as np
from .events import ZTF_D
from .waves import score,TAU

def halfwidth(q):
    return q['duration_d']/2 if 'duration_d' in q else q['period_d']/8


def drift(q,n):
    # Local propagated model timing uncertainty, plus a separate half grid-cell allowance.
    p=q['period_d']
    if q['period_sigma_d'] is None:
        return np.full_like(np.asarray(n,float),np.inf)
    h=np.asarray(n,float)
    var=q['epoch_sigma_d']**2+h*h*q['period_sigma_d']**2+2*h*q['cov_t_p_d2']
    return np.sqrt(np.maximum(var,0.))+.5*np.abs(h)*p*p*q.get('grid_step_per_day',0.)


def next_min(q,last):
    p=q['period_d']
    j=math.floor((last-q['epoch_mjd'])/p)+1
    d=float(drift(q,j))
    return dict(cycle=j,center_mjd=q['epoch_mjd']+j*p,uncertainty_d=d if math.isfinite(d) else None,
                halfwidth_d=halfwidth(q),drift_exceeds_window=d>=halfwidth(q))


def shape(q,t,shift=0.):
    p=q['period_d']
    a=(t-q['epoch_mjd'])/p-shift
    if 'duration_d' in q:
        m=np.abs(a-np.rint(a))*p<=halfwidth(q)
        return m.astype(float)*(1 if q['direction']=='bright' else -1)
    return -np.cos(TAU*a)


def near_any(t,ref,width):
    if not len(ref):
        return np.zeros(len(t),bool)
    i=np.searchsorted(ref,t)
    return np.minimum(np.abs(t-ref[np.maximum(i-1,0)]),np.abs(t-ref[np.minimum(i,len(ref)-1)]))<=width


def detail(q,tr,start,origin,others=None,same=False):
    """Test a fixed shape in a specified suffix. No optimized lag or target amplitude."""
    p=q['period_d']
    h=halfwidth(q)
    amp=q['amplitude']
    is_box='duration_d' in q
    a=1 if q.get('direction')=='bright' else -1
    t=tr.t[start:]
    y=tr.y[start:]-(q['reference'] if is_box and same else q.get('mean',tr.dm) if same else tr.dm)
    if others is not None:
        y=y-others
    e=tr.e[start:]
    clean=tr.clean[start:]
    clock=0. if same else tr.clock+(ZTF_D if origin=='ztf' else 0.)
    phase=(t-q['epoch_mjd'])/p
    k=np.rint(phase).astype(np.int64)
    r=np.abs(phase-k)*p
    sigma=drift(q,k)+clock
    distance=r+sigma
    good_time=sigma<=h
    nominal_inside=r<=h
    unresolved=(h+sigma>=p/2)
    window=(r<=h+sigma)&~unresolved
    interior=distance<=h
    inside=interior&clean
    pred=amp*shape(q,t)
    # A point just outside a nominal box can be inside if the clock drifts, and vice versa.
    covered=inside&(np.abs(pred)>=3*e)
    # Pair minima with the opposite (bright) extrema of a wave. Box controls are a quarter cycle away.
    offset=.25 if is_box else .5
    ck=np.rint(phase-offset).astype(np.int64)
    dc=np.abs(phase-offset-ck)*p
    cerr=drift(q,ck+offset)+clock
    control=(dc+cerr<=h)&clean&(amp>=3*e)
    # Use one common mask for all four fitted and shifted scores. Time-coherent tests only.
    valid=clean&good_time
    if is_box:
        for j in (0.,.25,.5,.75):
            z=np.abs(phase-j-np.rint(phase-j))*p
            valid &= (z+sigma<=h)|(z>h+sigma)
    residual=score(y[valid],0.,pred[valid],t[valid])
    shifts=[score(y[valid],0.,amp*shape(q,t[valid],s),t[valid])['gain'] for s in (.25,.5,.75)]
    def cycles(mask):
        return np.unique(k[mask])
    def size(mask):
        return len(cycles(mask))
    # A cycle with conflicting sensitive measurements is recorded separately.
    expected=np.abs(pred)
    yes=(a*y>=3*e)&(a*y>=.5*expected)&(a*y<=2*expected+3*e)
    no=(a*y<.5*expected)&(a*y+2*e<expected)
    off=(a*y>=3*e)&(a*y>=.5*amp)&(a*y<=2*amp+3*e)
    off_cycles=np.unique(ck[control&off])
    hits=cycles(covered&yes)
    misses=cycles(covered&no)
    mixed=np.intersect1d(hits,misses)
    hits=np.setdiff1d(hits,mixed)
    misses=np.setdiff1d(misses,mixed)
    paired=np.intersect1d(cycles(covered),np.unique(ck[control]))
    hit_pair=int(len(np.intersect1d(paired,hits)))
    off_pair=int(len(np.intersect1d(paired,off_cycles)))
    # Count complete nominal centers in range, treating edges separately.
    first,last=math.ceil(phase[0]),math.floor(phase[-1])
    nominal=max(0,last-first+1)
    touched=cycles(window)
    nominal_cycles=cycles(nominal_inside)
    nominal_gap=nominal-int(np.sum((nominal_cycles>=first)&(nominal_cycles<=last)))
    potential_gap=nominal-int(np.sum((touched>=first)&(touched<=last)))
    uncertain=bool(unresolved.any())
    gap=None if uncertain else potential_gap
    control_n=len(np.unique(ck[control]))
    hit_control=len(off_cycles)
    epochs=len(np.unique(t[valid]))
    win=(residual['gain'] is not None and residual['gain']>=.1 and residual['blocks']==2 and
         all(s is not None and s<residual['gain'] for s in shifts))
    tight=len(hits)>=3 and len(hits)>=2*(len(misses)+len(mixed)) and len(mixed)==0
    better=len(paired)>=2 and hit_pair>=2 and hit_pair>off_pair and hit_control*2<control_n
    support=tight and better and win and epochs>=5
    contradict=(len(misses)>=3 and len(misses)>2*len(hits) and
                residual['mae'] is not None and residual['mae']>residual['reference_mae'])
    return dict(ref=tr.tag,n=len(t),clean_epochs=epochs,centers=nominal,unsampled=gap,
        nominal_gap=nominal_gap,timing_unresolved=int(unresolved.sum()),
        boundary_centers=len(touched)-nominal+potential_gap,on_samples=int(window.sum()),bad_samples=int(np.sum(window&~clean)),
        nominal_samples=int(nominal_inside.sum()),drift_samples=int(np.sum(window&clean&~interior)),
        weak_samples=int(np.sum(inside&~covered)),
        sampled_cycles=len(touched),sensitive_cycles=size(covered),hits=len(hits),
        missed=len(misses),mixed=len(mixed),unresolved=size(covered)-len(hits)-len(misses)-len(mixed),
        control_cycles=control_n,control_hits=hit_control,paired=len(paired),
        paired_hits=hit_pair,paired_control_hits=off_pair,
        hit_indices=hits.tolist(),miss_indices=misses.tolist(),mixed_indices=mixed.tolist(),
        fixed=residual,shifts=shifts,support=bool(support),contradict=bool(contradict))


def injection(q,tr,origin):
    """Same fractional signal injected into copies of actual Gaia residuals at the actual times."""
    t=tr.t
    e=tr.e
    clean=tr.clean
    m=shape(q,t)
    p=q['period_d']
    k=np.rint((t-q['epoch_mjd'])/p)
    r=np.abs(t-q['epoch_mjd']-k*p)
    inside=r<=halfwidth(q)
    sigma=drift(q,k)+(ZTF_D if origin=='ztf' else 0.)
    possible=r<=halfwidth(q)+sigma
    tested=inside&clean
    strong=tested&(np.abs(q['amplitude']*m)>=3*e)
    estimated=strong&(r+sigma<=halfwidth(q))
    # Two-point versus control information for boxes. Full template vs constant for a wave.
    out=dict(epochs=len(np.unique(t[clean])),in_window=int(tested.sum()),
             sampled_cycles=len(np.unique(k[tested])),sensitive_cycles=len(np.unique(k[strong])),
             stable_cycles=len(np.unique(k[estimated])),trial_phases=0,recovered=0,preexisting=0,actual=None)
    if np.any(halfwidth(q)+sigma>=p/2) and out['stable_cycles']<2:
        out['coverage']='uncertain_phase'
    elif not np.any(possible):
        out['coverage']='no_sample'
    elif not np.any(inside):
        out['coverage']='uncertain_phase'
    elif not tested.any():
        out['coverage']='flags'
    elif not strong.any():
        out['coverage']='too_weak'
    elif out['stable_cycles']<2:
        out['coverage']='uncertain_phase' if out['sensitive_cycles']>=2 else 'one_cycle'
    else:
        out['coverage']='sampled'
    if out['epochs']<5:
        return out
    y=tr.y[clean]-tr.dm
    t=t[clean]
    # Scatter floor includes native variability. Use deterministic phase shifts as sensitivity checks.
    dy=np.maximum(e[clean],tr.floor)
    w=1/dy**2
    for j in range(8):
        s=shape(q,t,j/8.)
        s-=np.average(s,weights=w)
        info=float(w@(s*s))
        if info<=0 or np.ptp(s)<.1:
            continue
        raw=float((w*s)@y)/math.sqrt(info)
        artificial=y+q['amplitude']*s
        z=float((w*s)@artificial)/math.sqrt(info)
        out['trial_phases']+=1
        out['recovered']+=int(z>=5>raw)
        out['preexisting']+=int(raw>=5)
        if j==0:
            out['actual']=dict(input_z=raw,with_signal_z=z,increment=z-raw,
                               conditional_detection=bool(z>=5>raw))
    return out


def associations(q,alarms,source,train_until):
    """Tag possible explanations only for well-timed, amplitude-compatible individual marks."""
    result=[]
    box='duration_d' in q
    for point in alarms['points']:
        t=point['mjd']
        p=q['period_d']
        y=point['signed_fraction']
        e=point['fraction_error']
        if y is None:
            continue
        sign=1 if y>0 else -1
        target=.5 if not box and sign>0 else 0.
        k=round((t-q['epoch_mjd'])/p-target)+target
        dt=t-(q['epoch_mjd']+k*p)
        uncertainty=float(drift(q,k))+(ZTF_D if source=='ztf' else 0.)
        phi=float(shape(q,np.array([t]))[0])
        predicted=phi*q['amplitude']
        near=abs(dt)+uncertainty<=halfwidth(q)
        if box and (q['direction']=='bright')!=(sign>0):
            near=False
        fits=near and predicted*y>0 and .5*abs(predicted)-2*e<=abs(y)<=2*abs(predicted)+2*e
        if point['sign'] or near:
            result.append(dict(row=point['row'],time_offset_d=dt,expected_fraction=predicted,
               timing_error_d=uncertainty if math.isfinite(uncertainty) else None,
               reserved=bool(source!='base' or t>=train_until),near=bool(near),
               consistent=bool(fits and point['agrees'] and point['clean'])))
    return result


def same_day_absence(q,tr,gaia_t):
    # Descriptive only. A 24 h interval centered on the measured event, not UTC date boundaries.
    t=tr.t[tr.cut:]
    y=tr.y[tr.cut:]-tr.dm
    a=shape(q,t)
    sign=1 if q.get('direction')=='bright' else -1
    k=np.rint((t-q['epoch_mjd'])/q['period_d'])
    reliable=drift(q,k)+tr.clock+np.abs(t-q['epoch_mjd']-k*q['period_d'])<=halfwidth(q)
    e=tr.e[tr.cut:]
    size=q['amplitude']*np.abs(a)
    u=tr.clean[tr.cut:]&(sign*a>=.9)&(a*y>0)&(np.abs(y)>=3*e)&reliable
    u &= (size>=3*e)&(np.abs(y)>=.5*size)&(np.abs(y)<=2*size+3*e)
    selected=t[u]
    isolated=selected[~near_any(selected,gaia_t,.5)]
    return dict(samples=len(selected),samples_without_gaia=len(isolated),
                cycles_without_gaia=len(np.unique(np.rint((isolated-q['epoch_mjd'])/q['period_d']))))
