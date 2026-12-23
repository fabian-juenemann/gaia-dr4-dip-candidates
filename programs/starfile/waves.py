"""One and two sine waves. Fitted on the search part only, scored on the later part without a new fit.
"""
import math
import numpy as np
from astropy.timeseries import LombScargle

TAU=math.tau


def window(t,f):
    return float(abs(np.mean(np.exp((TAU*1j*f)*(t-t[0])))))


def phase_gap(x):
    p=np.sort(x%1)
    return float(np.max(np.diff(p,append=p[0]+1)))


def weights(tr):
    # Avoid a single accidentally tiny reported flux error driving the search.
    e=tr.e[:tr.cut]
    floor=np.median(e)/2
    return np.maximum(e,floor)


def bounds(span):
    return 1/min(span/2,1000.),4.


def peak(t,y,e):
    if np.ptp(y)<=0 or len(t)<25:
        return None
    span=float(t[-1]-t[0])
    if span<5.:
        return None
    lo,hi=bounds(span)
    grid=np.linspace(lo,hi,min(150000,math.ceil((hi-lo)*span*5)+1))
    with np.errstate(all='ignore'):
        v=LombScargle(t-t[0],y,dy=e,fit_mean=True,center_data=True).power(
            grid,method='fast' if len(grid)>200 else 'cython',assume_regular_frequency=True)
    mask=np.isfinite(v)&(v>0)&(v<=1.05)
    if not mask.any():
        return None
    return float(grid[np.argmax(np.where(mask,v,-np.inf))])


def design(t,freq):
    cols=[np.ones_like(t)]
    for f in freq:
        a=(TAU*f)*t
        cols.extend((np.cos(a),np.sin(a)))
    return np.column_stack(cols)


def solve(x,y,e):
    a=x/e[:,None]
    b,_,rank,_=np.linalg.lstsq(a,y/e,rcond=None)
    if rank<len(b) or not np.all(np.isfinite(b)):
        return None
    error=float(np.sum(((y-x@b)/e)**2))
    return error,b


def tune(t,y,e,start):
    """Direct weighted fits refine the best grid point. Frequencies are cycles per TDB day."""
    T=t[-1]-t[0]
    lo,hi=bounds(T)
    best=None
    for width in (.15,.03,.006):
        center=start if best is None else best[1]
        for f in np.linspace(center-width/T,center+width/T,11):
            if not lo-1e-8<=f<=hi+1e-8:
                continue
            r=solve(design(t,[f]),y,e)
            if r and (best is None or r[0]<best[0]):
                best=r[0],float(f)
    return best and best[1]


def score(y,a,b,t=None):
    # Reduction in out-of-sample absolute error, relative to reference a.
    before=np.abs(y-a)
    after=np.abs(y-b)
    total=float(before.sum())
    if not len(y) or total<=0:
        return dict(n=len(y),gain=None,blocks=0,
                    reference_mae=float(before.mean()) if len(y) else None,
                    mae=float(after.mean()) if len(y) else None)
    boundary=len(y)//2 if t is None else int(np.searchsorted(t,t[len(t)//2]))
    return dict(n=len(y),gain=1-float(after.sum())/total,
                blocks=sum(int(np.sum(chunk)>0.) for chunk in np.split(before-after,[boundary])),
                reference_mae=float(before.mean()),mae=float(after.mean()))


def local_cov(t,y,e,freq,beta):
    # Last columns differentiate the sinusoidal model with respect to frequency.
    A=design(t,freq)
    terms=[]
    for j in range(len(freq)):
        i=1+2*j
        terms.append(TAU*t*(A[:,i]*beta[i+1]-A[:,i+1]*beta[i]))
    J=np.column_stack([A,*terms])/e[:,None]
    try:
        _,s,v=np.linalg.svd(J,full_matrices=False)
    except np.linalg.LinAlgError:
        return None
    if not len(s) or s[-1]<=s[0]*max(J.shape)*np.finfo(float).eps:
        return None
    cov=(v.T/s**2)@v
    scale=max(1.,float(np.sum(((y-A@beta)/e)**2))/(len(y)-J.shape[1]))
    return cov*scale if np.isfinite(cov).all() and np.isfinite(scale) else None


def component(t,y,e,freq,beta,cov,j,origin):
    f=freq[j]
    i=1+2*j
    a,b=map(float,beta[i:i+2])
    amp=math.hypot(a,b)
    if amp<=0:
        return None
    p=1./f
    # epoch nearest training midpoint, phase zero is minimum light
    epoch=p*((math.atan2(b,a)/TAU+1.)%1.-.5)
    err=err_t=cp=None
    if cov is not None:
        lp=len(beta)+j
        derivative=np.zeros(len(cov))
        derivative[i:i+2]=np.array([-b,a])*(p/(TAU*amp**2))
        derivative[lp]=-epoch*p
        var=float(derivative@cov@derivative)
        if var>0 and cov[lp,lp]>0:
            err=p*p*math.sqrt(cov[lp,lp])
            err_t=math.sqrt(var)
            cp=float(-p*p*(derivative@cov[:,lp]))
    # Separately fitted amplitudes/phase coherence in early and late halves of training
    resid=y-design(t,freq)@beta+beta[0]+a*np.cos(TAU*f*t)+b*np.sin(TAU*f*t)
    checks=[]
    cut=int(np.searchsorted(t,t[len(t)//2]))
    for seg in (slice(0,cut),slice(cut,None)):
        r=solve(design(t[seg],[f]),resid[seg],e[seg])
        if r:
            x,z=map(float,r[1][1:])
            checks.append(dict(amplitude=math.hypot(x,z),
                               shift=math.atan2(a*z-b*x,a*x+b*z)/TAU))
    # A single large isolated visit can create a high-frequency peak even when both half-fits align.
    # Drop every duplicate at the strongest scaled deviation and refit the same frequencies jointly.
    weight=((resid-np.median(resid))/e)**2
    leave=t!=t[int(np.argmax(weight))]
    fraction=float(weight[~leave].sum()/weight.sum()) if weight.sum()>0 else 1.
    without=solve(design(t[leave],freq),y[leave],e[leave]) if int(leave.sum())>=len(beta) else None
    influence=dict(strongest_fraction=fraction,ratio=None,shift=None,stable=False)
    if without:
        x,z=map(float,without[1][i:i+2])
        ratio=math.hypot(x,z)/amp
        delta=math.atan2(a*z-b*x,a*x+b*z)/TAU
        influence.update(ratio=ratio,shift=delta,stable=bool(fraction<.5 and .5<=ratio<=2 and abs(delta)<=.125))
    cycles=np.rint((t-epoch)/p).astype(int)
    phase=(t-epoch)/p-cycles
    pmin=(np.abs(phase)<=.125)&(resid<beta[0])
    pmax=(np.abs(phase)>=.375)&(resid>beta[0])
    highcycles=np.rint((t-epoch)/p-.5).astype(int)
    return dict(period_d=p,epoch_mjd=origin+epoch,period_sigma_d=err,epoch_sigma_d=err_t,
                grid_step_per_day=.0012/float(np.ptp(t)),sigma_status='local' if err else 'ill_conditioned',
                cov_t_p_d2=cp,amplitude=amp,phase_gap=phase_gap(phase),
                sampled_cycles=len(np.unique(cycles)),min_cycles=len(np.unique(cycles[pmin])),
                max_cycles=len(np.unique(highcycles[pmax])),training_halves=checks,
                strongest_visit=influence,
                coherent=influence['stable'] and len(checks)==2 and all(abs(q['shift'])<=.125 and .33*amp<=q['amplitude']<=3*amp for q in checks),
                window=window(t,f))


def strongest_window(t):
    T=float(np.ptp(t))
    grid=np.linspace(2/T,4.,min(150000,math.ceil((4-2/T)*T*5)+1))
    # Fit a constant series with no mean subtraction. Rank by projection then verify the Fourier window.
    with np.errstate(all='ignore'):
        v=LombScargle(t-t[0],np.ones_like(t),fit_mean=False,center_data=False).power(
            grid,method='fast' if len(grid)>200 else 'cython',assume_regular_frequency=True)
    mask=np.isfinite(v)&(v>0)&(v<=1.05)
    if not mask.any():
        return None
    h=float(grid[np.argmax(np.where(mask,v,-np.inf))])
    return dict(per_day=h,amplitude=window(t,h))


def aliases(t,y,e,f,chi,null,w):
    baseline=float(np.ptp(t))
    choices=[]
    for factor in (.5,1/3,2.,3.):
        choices.append(('harmonic',factor*f))
    for k in (-2,-1,1,2):
        choices.append(('daily',abs(f+k)))
    if w:
        for k in (-2,-1,1,2):
            choices.append(('window',abs(f+k*w['per_day'])))
    out=[]
    for kind,g in choices:
        if g<1/baseline or abs(g-f)<.5/baseline:
            continue
        r=solve(design(t,[g]),y,e)
        if not r:
            continue
        out.append(dict(kind=kind,period_d=1/g,power=1-r[0]/null,
                        comparable=bool(null-r[0]>=.9*(null-chi))))
    return out


def evaluate(tr,extra=True,from_scratch=False):
    try:
        with np.errstate(over='raise',invalid='raise',divide='raise',under='ignore'):
            return _evaluate(tr,extra,from_scratch)
    except (np.linalg.LinAlgError,OverflowError,FloatingPointError,ZeroDivisionError):
        return dict(status='numerical_failure')


def _evaluate(tr,extra,from_scratch):
    """All eligible groups receive a primary fit. The designated groups also get a residual search."""
    c=tr.cut
    ref=float((tr.t[0]+tr.t[c-1])/2)
    t=tr.t-ref
    x=t[:c]
    y=tr.y[:c]
    e=weights(tr)
    null=float(np.sum(((y-np.average(y,weights=1/e**2))/e)**2))
    if null<=0 or np.ptp(y)==0:
        return dict(status='constant')
    # An earlier period may only be reused when it was found on exactly this search part.
    reuse=not from_scratch and tr.prior is not None and tr.prior>0
    f0=1/tr.prior if reuse else peak(x,y,e)
    f=tune(x,y,e,f0) if f0 else None
    if not f:
        return dict(status='no_frequency')
    mat=design(t,[f])
    r=solve(mat[:c],y,e)
    if not r:
        return dict(status='rank')
    chi,b=r
    pred=mat@b
    one=component(x,y,e,[f],b,local_cov(x,y,e,[f],b),0,ref)
    if one is None:
        return dict(status='zero')
    test=score(tr.y[c:],tr.dm,pred[c:],tr.t[c:])
    w=strongest_window(x) if extra else None
    rivals=aliases(x,y,e,f,chi,null,w)
    lo,hi=bounds(tr.span)
    one.update(power=1-chi/null,mean=float(b[0]),rivals=rivals,test=test,seed='prior_train' if reuse else 'LS',
               near_edge=bool(min(f-lo,hi-f)<.2/tr.span),
               ambiguous=any(k['comparable'] for k in rivals))
    out=dict(status='fit',one=one,two=None,residual='not_primary_track',observing_window=w)
    if not extra:
        return out
    resid=y-pred[:c]
    g0=peak(x,resid,e)
    g=tune(x,resid,e,g0) if g0 else None
    if not g:
        out.update(residual='no_frequency')
        return out
    mat=design(t,[f,g])
    pair=solve(mat[:c],y,e)
    if pair is None:
        out.update(residual='rank')
        return out
    loss,b2=pair
    cov=local_cov(x,y,e,[f,g],b2)
    both=[component(x,y,e,[f,g],b2,cov,j,ref) for j in range(2)]
    if None in both:
        out.update(residual='zero')
        return out
    sep=abs(g-f)*tr.span
    harmonic=min(abs(m*f-n*g)*tr.span for m,n in ((1,2),(1,3),(2,1),(3,1),(2,3),(3,2)))
    alias=max(window(x,abs(g-f)),window(x,g+f))
    pred2=mat@b2
    single2=solve(design(x,[g]),resid,e)
    rivals2=aliases(x,resid,e,g,single2[0] if single2 else loss,max(chi,1.e-30),w)
    both[1].update(near_edge=bool(min(g-lo,hi-g)<.2/tr.span),
                   rivals=rivals2,ambiguous=any(k['comparable'] for k in rivals2))
    out.update(residual='fit',two=dict(components=both,power=1-loss/null,mean=float(b2[0]),
                   test=score(tr.y[c:],pred[c:],pred2[c:],tr.t[c:]),vs_median=score(tr.y[c:],tr.dm,pred2[c:],tr.t[c:]),
                   separation=sep,nearest_harmonic=harmonic,alias=alias,
                   distinct=bool(sep>=2 and harmonic>1 and alias<.6)))
    return out
