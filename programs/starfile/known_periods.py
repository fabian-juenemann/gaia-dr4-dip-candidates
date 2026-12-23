"""Tests at periods that a catalogue gives, kept apart from the blind search.
"""
import math
import numpy as np
from astropy.timeseries import BoxLeastSquares
from . import waves as fit
from . import boxes
from . import timing



def fold(tr,p):
    """Geometric light-curve period in days. Center and depth come only from the training prefix."""
    x=float(tr.t[0])
    c=tr.cut
    y=tr.y[:c]
    t=tr.t[:c]-x
    e=fit.weights(tr)
    with np.errstate(all='ignore'):
        v=BoxLeastSquares(t,y,dy=e).power([p],p*boxes.WIDTHS,
               oversample=boxes.OVERSAMPLE,method='fast',objective='likelihood')
    values=[float(q[0]) for q in (v.power,v.depth,v.depth_err,v.period,v.duration,v.transit_time)]
    if not all(math.isfinite(z) for z in values) or min(values[:5])<=0:
        return None
    b=boxes.witnesses(x,t,y,e,-1,*values)
    if not b:
        return None
    phase=(tr.t[:c]-b['epoch_mjd'])/p
    offset=(phase%1)-.5
    sec=np.abs(offset)*p<=b['duration_d']/2
    b['opposite_n']=int(sec.sum())
    b['opposite_contrast']=b['reference']-float(np.median(y[sec])) if sec.any() else None
    return b


def wave(tr,p):
    c=tr.cut
    y=tr.y[:c]
    e=fit.weights(tr)
    ref=float((tr.t[0]+tr.t[c-1])/2)
    x=tr.t[:c]-ref
    f=1/p
    chi=float(np.sum(((y-np.average(y,weights=1/e**2))/e)**2))
    if chi<=0:
        return None
    fit1=fit.solve(fit.design(x,[f]),y,e)
    if not fit1:
        return None
    err,b=fit1
    cov=fit.local_cov(x,y,e,[f],b)
    q=fit.component(x,y,e,[f],b,cov,0,ref)
    if q is None or q['period_sigma_d'] is None:
        return None
    q.update(power=1-err/chi,mean=float(b[0]),grid_step_per_day=0.)
    return q


def initial(tr,p,box):
    if not tr.eligible or p<=0 or p*2>tr.span or p<.25:
        return None
    with np.errstate(over='raise',invalid='raise',divide='raise',under='ignore'):
        v=fold(tr,p) if box else wave(tr,p)
    if not v:
        return None
    if box:
        v['usable']=bool(v['dominance']<=.75 and v['hit_fraction']>=.5 and v['depth_snr']>=5 and
                         v['median_contrast']>0 and v['window']<.6)
    else:
        v['usable']=bool(v['coherent'] and v['min_cycles']>=2 and v['max_cycles']>=2 and
                         v['phase_gap']<=.4 and v['power']>=.12 and v['window']<.6)
    return v


def check(priors,refs,alarm,full):
    out=[]
    for n,r in enumerate(priors):
        if r['role'] not in ('eclipse','eclipse_dr3','rotation','rotation_dr3','orbit','orbit_dr3'):
            continue
        p=r['period_d']
        box=r['role'].startswith(('eclipse','orbit'))
        for tr in refs.values():
            if not tr.eligible:
                continue
            key=dict(prior=n,ref=tr.tag,source=r['source'],mode=tr.mode,period_d=p,box=box)
            if p*2>tr.span or p<.25:
                out.append(dict(key,status='outside_range'))
                continue
            try:
                q=initial(tr,p,box)
                if q is None:
                    out.append(dict(key,status='no_repeat'))
                    continue
                alts=[]
                for multiple in (.5,2.):
                    alt=initial(tr,p*multiple,box)
                    if alt:
                        field='gain' if box else 'power'
                        alts.append(dict(period_d=p*multiple,usable=alt['usable'],score=alt[field],
                                         rivals=bool(alt['usable'] and alt[field]>=.9*q[field])))
            except (ArithmeticError,np.linalg.LinAlgError):
                out.append(dict(key,status='numerical_failure'))
                continue
            q['rivals']=alts
            q['ambiguous']=any(z['rivals'] for z in alts) or q.get('parity_warning',False)
            test=timing.detail(q,tr,tr.cut,tr.mode,same=True)
            a=timing.associations(q,alarm,tr.mode,tr.t[tr.cut])
            # Known Gaia catalogue information can overlap Gaia test observations.
            # Only a genuinely different instrument is labelled external here.
            off=timing.same_day_absence(q,tr,np.asarray(full['time'])) if tr.mode!='base' else None
            out.append(dict(key,status='fit',model=q,test=test,mark_tests=a,outside_gaia=off,
                      matches=bool(q['usable'] and test['support'] and not q['ambiguous'])))
    return out


def simultaneous(tracks,alarm):
    """Time neighbors of original marks at other instruments, independent of any proposed clock."""
    report=[]
    for tr in tracks:
        if tr.mode=='base':
            continue
        # The reference level is the prefix median. Direct event comparisons are descriptive.
        for point in alarm['points']:
            if not point['sign']:
                continue
            t=point['mjd']
            j=int(np.searchsorted(tr.t,t))
            k=min((max(j-1,0),min(j,tr.n-1)),key=lambda i:abs(tr.t[i]-t))
            dt=float(tr.t[k]-t)
            if abs(dt)>1.:
                continue
            a=1 if point['sign']=='bright' else -1
            near=abs(dt)+tr.clock<=.125
            observed=float(tr.y[k]-tr.dm)
            z=float(tr.z[k])
            frac=point['signed_fraction']
            signal=abs(frac) if frac is not None else None
            can_test=signal is not None and signal>=3*tr.noise[k]
            compatible=bool(can_test and .5*signal-2*tr.e[k]<=a*observed<=2*signal+2*tr.e[k])
            report.append(dict(row=point['row'],ref=tr.tag,mode=tr.mode,offset_d=dt,near=near,
               index=k,delta_flux=observed,effective_z=z,testable=bool(can_test),compatible=compatible,
               same=bool(near and compatible and a*frac>0 and point['clean'] and point['agrees'] and a*z>=3),
               opposite=bool(near and a*z<=-3),
               quiet=bool(near and can_test and abs(z)<1)))
    return report


def scan(star):
    """Two-fold scan-angle modulation as a diagnostic only."""
    s=star['full']
    if not s['scan'] or len(s['scan'])!=len(s['time']):
        return None
    sel=[k for k,x in enumerate(s['scan']) if x is not None and s['mask_failed'][k] is False]
    if len(sel)<25:
        return None
    angle=np.array([s['scan'][i] for i in sel],float)*math.pi/90.
    y=np.array([s['g_flux'][i] for i in sel],float)
    b=np.column_stack((np.ones(len(y)),np.cos(angle),np.sin(angle)))
    r=fit.solve(b,y,np.ones_like(y))
    den=float(np.sum((y-y.mean())**2))
    if not r or den<=0:
        return None
    return dict(n=len(y),power=1-r[0]/den,amplitude=math.hypot(*r[1][1:]))
