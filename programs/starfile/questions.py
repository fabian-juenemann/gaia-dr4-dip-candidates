"""Plain descriptions of whole series: coverage, medians, odd and even dips, a fixed wave. They judge nothing.
"""
import numpy as np
from . import waves as fit
from .common import need


def full_rows(t,y,e,rows,t0):
    # The index is local to the instrument, except that base uses Gaia visit numbers.
    need(len(t)==len(y)==len(e)==len(rows)>0 and np.all(e>0))
    need(np.all(np.diff(t)>=0) and all(np.isfinite(v).all() for v in (t,y,e)))
    # Subtract the origin before reporting. Preserve sub-day sampling and do not round the errors.
    return [[int(i),float(x),float(v),float(u)] for i,x,v,u in zip(rows,t-t0,y,e,strict=True)]


def median(x):
    return float(np.median(x)) if len(x) else None


def interval(t,y,lo,hi):
    """Report the full closed interval, retaining ties and naming the actually adjacent rows."""
    need(len(t)==len(y) and lo<=hi and np.all(np.diff(t)>=0))
    a=int(np.searchsorted(t,lo,'left'))
    b=int(np.searchsorted(t,hi,'right'))
    return dict(first=a if b>a else None,last=b-1 if b>a else None,n=b-a,epochs=int(np.unique(t[a:b]).size),
                median=median(y[a:b]),before=a-1 if a else None,after=b if b<len(t) else None,
                faintest=a+int(np.argmin(y[a:b])) if b>a else None,
                brightest=a+int(np.argmax(y[a:b])) if b>a else None)


def absolute_error(y,f):
    return float(np.mean(np.abs(y-f))) if len(y) else None


def alternate(t,y,keep,cut,p,epoch,halfwidth):
    """Hold phase and width fixed. One versus two in-window medians, by series and split."""
    need(len(t)==len(y)==len(keep) and 0<=cut<=len(t) and p>0 and 0<halfwidth<p/2)
    phase=(t-epoch)/p
    k=np.rint(phase).astype(np.int64)
    dt=(phase-k)*p
    inside=keep&(np.abs(dt)<=halfwidth)
    learn=np.arange(len(t))<cut
    train,later=inside&learn,inside&~learn
    odd=k%2==1
    def stats(sel):
        def side(mask):
            v=sel&mask
            return dict(n=int(v.sum()),cycles=int(np.unique(k[v]).size),median=median(y[v]),
                        before=median(y[v&(dt<0)]),from_center=median(y[v&(dt>=0)]),
                        phase_d=median(dt[v]))
        return dict(even=side(~odd),odd=side(odd))
    a,b=stats(train),stats(later)
    center=median(y[train])
    ev,od=a['even']['median'],a['odd']['median']
    err=absolute_error(y[later],center) if center is not None else None
    diff=absolute_error(y[later],np.where(odd[later],od,ev)) if None not in (ev,od) else None
    return dict(period_d=float(p),epoch_d=float(epoch),halfwidth_d=float(halfwidth),train=a,later=b,
                common=center,later_mae=dict(n=int(later.sum()),common=err,separate=diff))


def masked_wave(t,y,clean,marks,p):
    """Fixed-period least squares using unmarked clean times only. No new period selection."""
    need(len(t)==len(y)==len(clean)==len(marks) and p>0)
    train=clean&~np.isin(t,t[marks])
    test=np.flatnonzero(marks)
    rec=dict(period_d=float(p),fit_n=int(train.sum()),at_marks=None)
    if not len(test) or not np.any(train):
        return rec
    # A sine, cosine and offset require three independent columns. No pseudo-fit if singular.
    a=fit.design(t,[1./p])
    out=fit.solve(a[train],y[train],np.ones(int(train.sum())))
    if out is None:
        return rec
    pred=a[test]@out[1]
    ref=median(y[train])
    return dict(rec,at_marks=[[int(i),float(v)] for i,v in zip(test,pred,strict=True)],
                amp=float(np.hypot(*out[1][1:])),constant=ref,mae_constant=absolute_error(y[test],ref),
                mae_wave=absolute_error(y[test],pred))


def event_ranges(t,marks):
    """Use measured times, no assumed event length or hand-chosen window."""
    if not marks.any():
        return {}
    a=float(np.min(t[marks]))
    b=float(np.max(t[marks]))
    z={'marks':[a,b]}
    prev=t[t<a]
    follow=t[t>b]
    if len(prev) and len(follow):
        z['bracket']=[float(np.max(prev)),float(np.min(follow))]
    return z


def overview(t,y,cut,windows):
    def stats(v):
        return dict(n=len(v),median=median(v),mad=float(np.median(np.abs(v-np.median(v)))) if len(v) else None)
    a=int(np.argmin(y))
    b=int(np.argmax(y))
    return dict(train=stats(y[:cut]),later=stats(y[cut:]),min=[a,float(y[a])],max=[b,float(y[b])],
                coverage={k:interval(t,y,*v) for k,v in windows.items()})
