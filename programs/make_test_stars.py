"""Makes five invented stars, so that everything here can be tried without real data.

python make_test_stars.py OUT_FOLDER
Every number comes from a formula and a fixed random seed. No star of this name exists. What was put in stands in
truth.csv, so that everyone can compare it with what the programs find.

TEST-1  two stars that eclipse each other, two different depths
TEST-2  one single long dip, as dust could make it, and no second one
TEST-3  a star with dark spots that turns
TEST-4  a quiet star with one faulty Gaia measurement
TEST-5  a quiet star, its mark is only a chance deviation
"""
import argparse
import csv
import json
import math
import zlib
from pathlib import Path
import numpy as np

START=57000.0      # MJD (TDB) of the first Gaia visit, invented
GAIA_DAYS=1900.0
SEED=20
GAIA=['time','g_flux','g_flux_error','marked','sign','mask_failed','phot_bit7','g_n_obs','scan','epoch_blended','epoch_multipeak',
      'bp_flux','bp_flux_error','bp_offset_s','bp_clean','rp_flux','rp_flux_error','rp_offset_s','rp_clean']


def eclipse(t,period,centre,depth,width):
    """A dip with sloping sides. width is the total length in days."""
    x=np.abs((t-centre+period/2)%period-period/2)
    return -depth*np.clip((width/2-x)/(0.25*width),0,1)


STARS={
 'TEST-1':dict(g=13.6,t_eff=6100,what='eclipsing pair',period=4.1837,centre=START+301.2,width=0.30,depth=0.24,depth2=0.10,
               light=lambda t,c:eclipse(t,4.1837,START+301.2,0.24*c,0.30)+eclipse(t,4.1837,START+301.2+4.1837/2,0.10*c,0.30)),
 'TEST-2':dict(g=13.9,t_eff=5200,what='single dust dip',period='',centre=START+905.0,width=80.0,depth=0.18,depth2='',
               # Dust takes away more blue than red light: c is 1.25 in BP and 0.7 in RP.
               light=lambda t,c:-0.18*c*np.exp(-0.5*((t-START-905.0)/np.where(t<START+905.0,14.0,22.0))**2)),
 'TEST-3':dict(g=13.2,t_eff=4700,what='spotted star',period=11.42,centre=START+400.0,width='',depth=0.06,depth2='',
               light=lambda t,c:-0.03*c*(1+np.cos(math.tau*(t-START-400.0)/11.42))),
 'TEST-4':dict(g=14.1,t_eff=5700,what='faulty measurement',period='',centre='',width='',depth='',depth2='',light=lambda t,c:0*t),
 'TEST-5':dict(g=13.8,t_eff=5900,what='quiet star',period='',centre='',width='',depth='',depth2='',light=lambda t,c:0*t),
}
COLOUR=dict(G=1.0,BP=1.0,RP=1.0)
DUST=dict(G=1.0,BP=1.25,RP=0.7)
SPOTS=dict(G=1.0,BP=1.2,RP=0.8)


def gaia_times(rng):
    """Gaia passes a star in short groups: two visits 1.8 hours apart, sometimes four, then weeks without any."""
    out=[]
    for start in np.sort(rng.uniform(0,GAIA_DAYS,24)):
        out+=[start,start+0.074]+([start+0.25,start+0.324] if rng.random()<0.4 else [])
    return START+np.unique(np.round(out,6))


def gaia_rows(name,star,rng,tint):
    t=gaia_times(rng)
    if name=='TEST-1':      # Gaia happens to see one deep and one shallow eclipse
        t=np.sort(np.append(t,[star['centre']+0.02,star['centre']+0.094,star['centre']+4.1837*7.5+0.01,star['centre']+4.1837*133]))
    if name=='TEST-2':
        t=np.sort(np.append(t,star['centre']+np.array([-20.0,-19.926,2.0,2.074,31.0])))
    n=len(t)
    level=10**(-0.4*(star['g']-25.69))
    error=0.0011
    rel={b:star['light'](t,tint[b])+rng.normal(0,s,n) for b,s in (('G',error),('BP',0.005),('RP',0.004))}
    bit7,ccds=np.zeros(n,int),rng.integers(8,10,n)
    if name=='TEST-4':      # one visit with a rejected detector reading: only G drops, BP and RP do not
        rel['G'][n//2]=-0.21
        bit7[n//2],ccds[n//2]=1,2
    if name=='TEST-5':
        rel['G'][n//3]=-0.0062
    usual=1.4826*np.median(np.abs(rel['G']-np.median(rel['G'])))
    limit=max(3*usual,5*error)      # the waves of TEST-3 are usual for that star, so none of its visits is marked
    marked=rel['G']-np.median(rel['G'])<=-limit
    scan=rng.uniform(0,360,n)
    for i in range(n):
        yield dict(time=f'{t[i]:.6f}',g_flux=f'{level*(1+rel["G"][i]):.4f}',g_flux_error=f'{level*error:.4f}',marked=int(marked[i]),
                   sign='dip' if marked[i] else '',mask_failed=0,phot_bit7=bit7[i],g_n_obs=ccds[i],scan=f'{scan[i]:.3f}',
                   epoch_blended=0,epoch_multipeak=0,bp_flux=f'{0.45*level*(1+rel["BP"][i]):.4f}',bp_flux_error=f'{0.45*level*0.005:.4f}',
                   bp_offset_s='36.2',bp_clean=1,rp_flux=f'{0.7*level*(1+rel["RP"][i]):.4f}',rp_flux_error=f'{0.7*level*0.004:.4f}',
                   rp_offset_s='41.9',rp_clean=1)


def nights(rng,first,last,step):
    """One picture every few nights, a gap of four months every year, always at night."""
    day=np.arange(first,last,step)
    day=day[(day%365.25)<245]+rng.uniform(-0.15,0.15,np.sum((day%365.25)<245))
    return np.round(day[rng.random(len(day))<0.75],6)


def ground_and_space(name,star,rng,tint):
    """(description, times, values, errors) of the invented series of three other telescopes."""
    def mag(t,scatter,c,zero):
        rel=star['light'](t,c)+rng.normal(0,scatter,len(t))
        return zero-2.5*np.log10(np.maximum(1+rel,1e-3))
    for group,kind,first,last,step,scatter in ((1,'V',56700,58350,3.0,0.012),(2,'g',58100,60100,2.0,0.012)):
        t=nights(rng,first,last,step)
        yield dict(survey='asassn',group=group,kind=kind,scale='mag',status='ok'),t,mag(t,scatter,1.0,star['g']+0.2),np.full(len(t),scatter)
    for group,kind,step,c in ((1,'zg',2.7,tint['BP']),(2,'zr',2.3,tint['RP'])):
        t=nights(rng,58200,60000,step)
        yield dict(survey='ztf',group=group,kind=kind,scale='mag',status='ok'),t,mag(t,0.011,c,star['g']+0.1),np.full(len(t),0.011)
    t=np.round(58700.0+np.arange(0,26.0,0.02083),6)
    t=t[(t<58712.2)|(t>58713.4)]
    slow=star['light'](t,tint['RP'])
    if name in ('TEST-2','TEST-3'):     # TESS data are used with slow changes taken out
        slow=slow*0.0
    yield dict(survey='tess',group=1,kind='det',scale='flux',status='ok',sector=15,priority=0,provider=1),t,1+slow+rng.normal(0,0.0012,len(t)),None


def write(path,rows,columns):
    with open(path,'w',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,columns,delimiter=';',lineterminator='\n')
        w.writeheader()
        w.writerows(rows)


def make(name,star,folder):
    rng=np.random.default_rng([SEED,zlib.crc32(name.encode())])
    tint=dict(DUST if name=='TEST-2' else SPOTS if name=='TEST-3' else COLOUR)
    folder.mkdir(parents=True,exist_ok=True)
    write(folder/'gaia.csv',gaia_rows(name,star,rng,tint),GAIA)
    described,rows=[],[]
    for d,t,y,e in ground_and_space(name,star,rng,tint):
        described.append(d)
        rows+=[dict(survey=d['survey'],group=d['group'],time=f'{a:.6f}',value=f'{b:.6f}',error='' if e is None else f'{e[i]:.6f}')
               for i,(a,b) in enumerate(zip(t,y))]
    write(folder/'series.csv',rows,['survey','group','time','value','error'])
    facts=dict(star=name,as_of='2026-12-22',
        note='Invented star. Every number comes from make_test_stars.py.',
        stellar=dict(temperature_k=dict(xp=float(star['t_eff'])),logg=dict(xp=4.4),radius_solar=1.0,distance_model_pc=900.0,
                     parallax_snr=40.0,orbit_count=0,resolved=False,optical_pair=False,evolution=dict(track='main')),
        field=dict(field_linked=True,scan_passed=True,neighbor_passed=True,neighbor_flagged_scan=False,neighbours=[]),
        catalogue_periods=[dict(source='ecl',role='eclipse',period_d=4.18371,error_d=0.00002)] if name=='TEST-1' else [],series=described)
    (folder/'facts.json').write_text(json.dumps(facts,indent=1)+'\n',encoding='utf-8',newline='\n')
    return dict(star=name,**{k:star[k] for k in ('what','period','centre','width','depth','depth2')})


if __name__=='__main__':
    a=argparse.ArgumentParser(description=__doc__,formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument('out',type=Path)
    out=a.parse_args().out
    truth=[make(name,star,out/name) for name,star in STARS.items()]
    write(out/'truth.csv',truth,['star','what','period','centre','width','depth','depth2'])
    print('5 invented stars in',out)
