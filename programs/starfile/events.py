"""Measurement series, their zero point and scatter, and the strong single deviations.

A positive deviation means more light, for every telescope. Only the first four fifths of a series (the search
part) set its zero point and scatter. The last fifth is kept back as a test.
"""
from itertools import groupby
import math
import numpy as np
from .common import need

MODES=('base','asassn','ztf','tess')
# Working limits, not false alarm probabilities.
MIN=25
SIG=5.
CHECK=3.
ZTF_D=9./1440


def mad(v):
    return float(1.4826*np.median(np.abs(v-np.median(v))))


def split(t):
    # All observations of the same timestamp are on the same side.
    marks=np.flatnonzero(np.r_[True,t[1:]>t[:-1]])
    return int(marks[4*len(marks)//5]) if len(t) else 0


def base_sigma(y,e):
    return max(mad(y),float(np.median(e)),1e-12)


class Track:
    """No testing values establish a zero point, error floor or searchable frequency."""
    def __init__(self,mode,g,earlier=None,full=None):
        self.mode=mode
        self.group=g['group']
        self.kind=g['kind']
        self.tag=f'{mode}.{self.group}'
        self.raw=g
        self.prior=(earlier or {}).get('train_period_d')
        self.clock=ZTF_D if mode=='ztf' else 0.
        self.t=np.asarray(g['time'],float)
        self.n=len(self.t)
        self.cut=split(self.t)
        self.status=g['status']
        if self.status!='ok':
            return
        need(np.all(np.diff(self.t)>=0))
        c=self.cut
        if c<2:
            self.status='few_times'
            return
        y=np.asarray(g['value'],float)
        center=float(np.median(y[:c]))
        self.center=center
        e=None if g['error'] is None else np.asarray(g['error'],float)
        if g['value_scale']=='mag':
            # Flux relative to the TRAINING median, linearized uncertainty.
            if mode=='ztf' and (center<13.5 or self.n<15):
                self.status='ztf_bright_or_sparse'
                return
            a=math.log(10)/2.5
            with np.errstate(over='ignore',invalid='ignore'):
                self.y=np.exp(-a*(y-center))-1
                self.e=(self.y+1)*a*(np.maximum(e,.005) if mode=='ztf' else e)
        elif center>0:
            self.y=y/center-1
            if e is None:
                rms=mad(np.diff(self.y[:c]))/math.sqrt(2)
                if rms<=0:
                    rms=mad(self.y[:c])
                self.e=np.full(self.n,max(rms,1.e-12))
            else:
                self.e=e/center
        else:
            self.status='no_positive_flux'
            return
        if not (np.all(np.isfinite(self.y)) and np.all(np.isfinite(self.e)) and np.all(self.e>0)):
            self.status='numeric'
            return
        self.rows=np.asarray(g.get('rows',range(self.n)),int)
        self.clean=np.ones(self.n,bool)
        self.mark=np.zeros(self.n,bool)
        if full is not None:
            self.clean=np.array([full['mask_failed'][i] is False and full['phot_bit7'][i] is False
                                and (full['g_n_obs'][i] or 0)>=3 for i in self.rows])
            self.mark=np.asarray(full['marked'],bool)[self.rows]
        self.dm=float(np.median(self.y[:c]))
        self.floor=base_sigma(self.y[:c],self.e[:c])
        self.noise=np.maximum(self.e,self.floor)
        self.z=(self.y-self.dm)/self.noise
        self.span=float(self.t[c-1]-self.t[0])
        self.eligible=c>=MIN and self.span>=5 and np.unique(self.t[:c]).size>=MIN
        self.epochs=int(np.unique(self.t).size)

    def brief(self):
        data=dict(ref=self.tag,kind=self.kind,status=self.status,n=self.n,train=self.cut)
        if self.status=='ok':
            data.update(center=self.center,mad_floor=self.floor,searchable=bool(self.eligible),
                        first_mjd=float(self.t[0]),test_mjd=float(self.t[self.cut]),
                        last_mjd=float(self.t[-1]),clock_pad_d=self.clock)
        return data


def prepare(star):
    """All usable series, and one line per series on why it was used or not. One TESS series per sector."""
    ready=[]
    audit=[]
    for mode in MODES:
        pool=[]
        for g in star['series'][mode]:
            tr=Track(mode,g,star['earlier'].get(f"{mode}.{g['group']}"),star['full'] if mode=='base' else None)
            audit.append(dict(tr.brief(),selected=tr.status=='ok'))
            if tr.status=='ok':
                pool.append((tr,audit[-1]))
        if mode=='tess':
            def order(pair):
                u=pair[0]
                b=u.raw['provenance']
                return (b['sector'],not u.eligible,b['priority'],b['provider'],u.kind!='det',u.group)
            for _,items in groupby(sorted(pool,key=order),key=lambda p: order(p)[0]):
                keep,*rest=items
                ready.append(keep[0])
                for _,entry in rest:
                    entry.update(status='same_sector',selected=False)
        else:
            ready.extend(tr for tr,_ in pool)
    return ready,audit


def bursts(tr):
    """Report contiguous sampled excursions. No interpolation through a gap."""
    idx=np.flatnonzero(np.abs(tr.z)>=SIG)
    if not len(idx):
        return []
    cuts=np.flatnonzero((np.diff(idx)>1)|(np.diff(np.sign(tr.z[idx]))!=0))+1
    result=[]
    # Borders use the preceding/following below-3 point in the same direction.
    for block in np.split(idx,cuts):
        a,b=int(block[0]),int(block[-1])
        k=int(block[np.argmax(np.abs(tr.z[block]))])
        s=1 if tr.z[k]>0 else -1
        left=a-1
        while left>=0 and (tr.t[left]==tr.t[a] or s*tr.z[left]>=CHECK):
            left-=1
        right=b+1
        while right<tr.n and (tr.t[right]==tr.t[b] or s*tr.z[right]>=CHECK):
            right+=1
        t0=float(tr.t[left]) if left>=0 else None
        t1=float(tr.t[right]) if right<tr.n else None
        usable=tr.clean[block]
        result.append(dict(ref=tr.tag,direction='bright' if s==1 else 'dip',
            amplitude=float(tr.y[k]-tr.dm),error=float(tr.e[k]),z=float(tr.z[k]),
            first_mjd=float(tr.t[a]),peak_mjd=float(tr.t[k]),last_mjd=float(tr.t[b]),
            n=len(block),span_d=float(tr.t[b]-tr.t[a]),peak_row=int(tr.rows[k]),
            previous_mjd=t0,next_mjd=t1,bracket_d=t1-t0 if t1 is not None and t0 is not None else None,
            clean_n=int(usable.sum()),marked=bool(tr.mark[block].any()),
            unmarked_clean=int(np.sum(usable&~tr.mark[block])) if tr.mode=='base' else None))
    return result


def alarms(star):
    """Every marked visit, also bad and weak ones, against the unmarked visits."""
    q=star['full']
    t=q['time']
    y=q['g_flux']
    e=q['g_flux_error']
    signs=star['signs']
    usable=[i for i in range(len(t)) if q['mask_failed'][i] is False and not q['marked'][i]]
    sample=np.array([y[i] for i in usable])
    ref=float(np.median(sample)) if usable else None
    scale=base_sigma(sample,np.array([e[i] for i in usable])) if usable else None
    out=[]
    for i,yes in enumerate(q['marked']):
        if not yes:
            continue
        sign=signs.get(i)
        clear=q['mask_failed'][i] is False and q['phot_bit7'][i] is False and (q['g_n_obs'][i] or 0)>=3
        valid=ref is not None and ref>0 and len(usable)>=3
        z=(y[i]-ref)/max(scale,e[i]) if valid else None
        out.append(dict(row=i,mjd=t[i],flux=y[i],flux_error=e[i],clean=clear,
                        mask=q['mask_failed'][i],bit7=q['phot_bit7'][i],ccds=q['g_n_obs'][i],scan=q['scan'][i],
                        sign=sign,
                        signed_fraction=y[i]/ref-1 if valid else None,
                        fraction_error=e[i]/ref if valid else None,z_without_marks=z,
                        agrees=None if sign is None or z is None else bool(z>=CHECK if sign=='bright' else z<=-CHECK)))
    return dict(control_n=len(usable),reference=ref,scatter=scale,points=out)
