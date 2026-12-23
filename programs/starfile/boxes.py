"""Search for repeated short dips and brightenings (boxes), on the search part only.
"""
import math
import numpy as np
from astropy.timeseries import BoxLeastSquares
from . import waves as fit

# These bounds are a targeted computational budget, not completeness claims.
WIDTHS=np.array([.025,.06,.12])
OVERSAMPLE=6
SEARCH_WIDTHS=np.r_[WIDTHS,.18]


def coherent_grid(t,strong):
    """Integer cycle search between distant extremes, ranked by the other extreme phases."""
    if len(strong)<3:
        return np.empty(0)
    x=np.sort(t[strong])
    x=x-x[0]
    dt=x[-1]
    if dt<=0:
        return np.empty(0)
    lo,hi=fit.bounds(t[-1]-t[0])
    a=max(1,math.ceil(dt*lo))
    b=math.floor(dt*hi)
    if a>b:
        return np.empty(0)
    # Keep memory bounded also on very long time baselines.
    f=np.rint(np.linspace(a,b,min(16384,b-a+1)))/dt
    raw=x[None,1:-1]*f[:,None]
    penalty=np.minimum(np.abs(raw-np.rint(raw)),.1)
    score=np.sum(penalty**2,axis=1)
    idx=np.argsort(score,kind='stable')[:64]
    trial=f[idx]
    cycles=np.rint(x[None,:]*trial[:,None])
    # Refine the linear timing law on the actual timestamps of the clustered extremes.
    keep=np.abs(cycles-x[None,:]*trial[:,None])<=.1
    k=cycles-(keep*cycles).sum(axis=1,keepdims=True)/keep.sum(axis=1,keepdims=True)
    refit=(keep*k*x).sum(axis=1)/(keep*k*k).sum(axis=1)
    return np.r_[trial,1./refit]


def candidate_grid(t,strong,seed):
    """Candidates are integer cycle counts between the strongest extreme times + regular grid."""
    T=t[-1]-t[0]
    fmin,fmax=fit.bounds(T)
    chunks=[np.linspace(fmin,fmax,min(1025,math.ceil((fmax-fmin)*T*20)+1))]
    if seed is not None:
        chunks.append(np.array([1.,.5,2.,3.,1/3])/seed)
    chunks.append(coherent_grid(t,strong))
    for j,k in enumerate(strong[:6]):
        for other in strong[:j]:
            dt=abs(t[k]-t[other])
            start=max(1,math.ceil(dt*fmin))
            stop=math.floor(dt*fmax)
            if stop>=start:
                ids=np.rint(np.linspace(start,stop,min(64,stop-start+1)))
                chunks.append(ids/dt)
    f=np.unique(np.concatenate(chunks))
    return np.sort(1./f[(f>=fmin)&(f<=fmax)])


def witnesses(x,t,y,e,sgn,gain,depth,se,p,width,epoch):
    cyc=np.rint((t-epoch)/p).astype(int)
    inside=abs((t-epoch)-p*cyc)<=width/2
    if not inside.any() or inside.all():
        return None
    ref=float(np.median(y[~inside]))
    # A cycle needs a stand-alone excursion in the right direction.
    support=inside&(sgn*(y-ref)>=3*e)
    cycles=np.unique(cyc[support])
    if len(cycles)<2:
        return None
    counts=[]
    parts=[]
    for k in cycles:
        indices=inside&(cyc==k)
        part=sgn*(y[indices]-ref)
        counts.append([int(k),int(indices.sum()),float(np.median(part))])
        parts.append(float(np.dot(part,1/e[indices]**2)))
    if min(parts)<=0:
        return None
    # Conditional timing resolution, one independent uniform position per sampled cycle.
    center=int(np.rint(np.mean(cycles)))
    b=cycles-center
    A=np.column_stack((np.ones(len(b)),b))
    cov=(width**2/12)*np.linalg.inv(A.T@A)
    medians=[float(np.median([r[2] for r in counts if r[0]%2==parity]))
             if any(r[0]%2==parity for r in counts) else None for parity in (0,1)]
    odd_warning=bool(None not in medians and min(medians)<.5*max(medians))
    med_error=float(np.median(e))
    offsets=np.abs(t-(epoch+cyc*p))
    controls=[int((np.abs(offsets-u*p)<=width/2).sum()) for u in (.25,.5)]
    # Limit storage: one triple per supported cycle. Recenter the cycle numbers on the reported epoch.
    for r in counts:
        r[0]-=center
    if center%2:
        medians.reverse()
    delta=float(np.median(sgn*(y[inside]-ref)))
    hit_ratio=float(np.sum(support)/np.sum(inside))
    return dict(direction='bright' if sgn>0 else 'dip',period_d=p,epoch_mjd=float(x+epoch+center*p),
                duration_d=width,amplitude=depth,depth_error=se,depth_snr=depth/se,
                median_contrast=delta,reference=ref,window=fit.window(t,1/p),
                n_cycles=len(cycles),n_in=int(inside.sum()),n_out=int((~inside).sum()),
                cycle_support=counts,parity_amplitudes=medians,parity_warning=odd_warning,
                period_sigma_d=math.sqrt(cov[1,1]),epoch_sigma_d=math.sqrt(cov[0,0]),
                cov_t_p_d2=float(cov[0,1]),resolution_d=width/int(np.ptp(cycles)),
                controls_quarter_half=controls,hit_fraction=hit_ratio,
                dominance=float(max(parts)/sum(parts)),gap=fit.phase_gap((t-epoch)/p),gain=gain,
                median_error=med_error)


def detect(tr,direction,seed=None):
    """Positive and negative searches are separate. A single isolated impulse cannot create a period."""
    if tr.status!='ok' or not tr.eligible:
        return dict(status='ineligible')
    sgn=1 if direction=='bright' else -1
    n=tr.cut
    x=float(tr.t[0])
    t=tr.t[:n]-x
    y=tr.y[:n]
    e=fit.weights(tr)
    strong=[]
    for k in np.argsort(-sgn*tr.z[:n],kind='stable'):
        if sgn*tr.z[k]<3.:
            break
        if all(abs(t[k]-t[m])>=.125 for m in strong):
            strong.append(int(k))
            if len(strong)==10:
                break
    if len(strong)<2:
        return dict(status='few_excursions',n_seed=len(strong))
    grid=candidate_grid(t,strong,seed)
    model=BoxLeastSquares(t,-sgn*y,dy=e)
    def search(g):
        candidates=[]
        left=.25
        while left<=g[-1]:
            sub=g[(g>=left)&(g<left*2)]
            if sub.size:
                with np.errstate(all='ignore'):
                    r=model.power(sub,SEARCH_WIDTHS*left,oversample=OVERSAMPLE,objective='likelihood',method='fast')
                ok=np.isfinite(r.power)&(r.power>0)&np.isfinite(r.depth_err)&(r.depth_err>0)
                ks=np.flatnonzero(ok)
                chosen=[]
                for k in ks[np.argsort(-r.power[ks],kind='stable')]:
                    frequency=1./float(r.period[k])
                    if any(abs(frequency-g)*tr.span<.25 for g in chosen):
                        continue
                    chosen.append(frequency)
                    candidates.append(tuple(float(v[k]) for v in
                        (r.power,r.depth,r.depth_err,r.period,r.duration,r.transit_time)))
                    if len(chosen)==8:
                        break
            left*=2
        return sorted(candidates,reverse=True)
    trials=search(grid)
    result=[]
    for v in trials:
        point=witnesses(x,t,y,e,sgn,*v)
        if point and not any(abs(1/z['period_d']-1/point['period_d'])*tr.span<.25 for z in result):
            result.append(point)
            if len(result)==3:
                break
    if not result:
        return dict(status='no_repeated_box',n_grid=len(grid))
    q=result[0]
    p=q['period_d']
    # Audit the favored cycle count against half/double, 1/3, triple, daily aliases, shifted cadence.
    alt=[1/p*k for k in (1/3,.5,2.,3.)]+[abs(1/p+j) for j in (-2,-1,1,2)]
    lo,hi=fit.bounds(tr.span)
    g=np.unique([1/f for f in alt if lo<=f<=hi and abs(f-1/p)*tr.span>=.25])
    other=result[1:]
    if len(g):
        for v in search(g):
            point=witnesses(x,t,y,e,sgn,*v)
            if point:
                other.append(point)
    q['rivals']=[{k:z[k] for k in ('period_d','n_cycles','duration_d','gain')} for z in other]
    q['ambiguous']=any(z['gain']>=.9*q['gain'] for z in other)
    q['n_grid']=len(grid)
    return dict(status='fit',box=q)


def search(tr,seed=None):
    out={}
    for s in ('dip','bright'):
        try:
            with np.errstate(over='raise',invalid='raise',divide='raise',under='ignore'):
                out[s]=detect(tr,s,seed)
        except (FloatingPointError,np.linalg.LinAlgError,ZeroDivisionError,OverflowError):
            out[s]=dict(status='numerical_failure')
    return out
