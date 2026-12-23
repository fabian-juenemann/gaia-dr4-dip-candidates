"""Writes the results of one star as kopf.txt (overview) and werte.txt (every measurement).

kopf.txt is the legend, then one JSON object per line. werte.txt holds one page of up to 96 measurements per line.
No name, no position and no absolute time go into the files, all times are relative to one visit.
"""
import json
import math
import re
from pathlib import Path
import numpy as np
from . import events
from . import questions as qu
from .common import need,pack,unique

PAGE=96
LEGEND=(Path(__file__).parent/'legend.txt').read_bytes()
# A long number could name a star. The other words would name a star, a place or an absolute time.
BAD=re.compile(rb'(?<![.0-9])\d{15,}|source_id|mjd|https?://|@|[^\x20-\x7e\n]|"(?:ra|dec)":',re.I)
MASS='m1 m1_lower m1_upper m2 m2_lower m2_upper fluxratio fluxratio_lower fluxratio_upper'


def guard(b):
    m=BAD.search(b)
    need(not m,'the star file would hold a name, a place, an absolute time or a sign that is not ASCII')


def num(x):
    if x is None or type(x) is bool:
        return x
    need(type(x) in (float,int) and math.isfinite(x) and abs(x)<10**14,'a value is not a usable number')
    return float(format(x,'.10g')) if type(x) is float else x


def take(x,names):
    return {k:num(x[k]) for k in names.split() if k in x and x[k] is not None}


def word(x):
    """Only short plain words pass, never a long number or an address."""
    if x is None:
        return None
    s=str(x)
    return s if re.fullmatch(r'[A-Za-z0-9._| +()/:-]{1,40}',s) and not re.search(r'\d{6}',s) else None


def dt(x,t0):
    return None if x is None else num(round(float(x-t0),8))


def colours(g,light):
    """Reference and values of BP and RP, from unmarked visits that passed all checks."""
    ref={}
    values={i:{} for i in range(len(g['time']))}
    for b in ('bp','rp'):
        y,e,late=light[b+'_flux'],light[b+'_flux_error'],light[b+'_offset_s']
        good=[j for j in range(len(y)) if light[b+'_clean'][j] is True and g['mask_failed'][j] is False
              and late[j] is not None and (e[j] or 0)>0 and y[j] is not None]
        unmarked=[j for j in good if not g['marked'][j]]
        ref[b]=dict(n=len(unmarked),flux=None,noise=None)
        if len(unmarked)<5:
            continue
        v=np.asarray([y[j] for j in unmarked])
        center=float(np.median(v))
        if center<=0:
            continue
        noise=events.base_sigma(v,np.array([e[j] for j in unmarked]))
        ref[b].update(flux=center,noise=noise)
        for i in good:
            values[i][b]=dict(fraction=y[i]/center-1,offset_s=late[i])
    return ref,values


def gaia(star,alarm,t0):
    """Every Gaia visit. Without a usable reference the G values stay empty and the colours remain."""
    g,l=star['full'],star['light']
    m,scatter=alarm['reference'],alarm['scatter']
    usable=(m or 0)>0 and (scatter or 0)>0
    refs,vals=colours(g,l)
    out=[]
    for i in range(len(g['time'])):
        def band(b):
            if b not in vals[i]:
                return None
            v=vals[i][b]
            return [num(v['fraction']),num(l[b+'_flux_error'][i]/refs[b]['flux']),num(v['offset_s'])]
        out.append([i,dt(g['time'][i],t0),num(g['g_flux'][i]/m-1) if usable else None,
                    num(g['g_flux_error'][i]/m) if usable else None,int(bool(g['marked'][i])),num(g['mask_failed'][i]),
                    num(g['phot_bit7'][i]),num(g['g_n_obs'][i]),num(l['epoch_blended'][i]),num(l['epoch_multipeak'][i]),
                    band('bp'),band('rp')])
    need([z[0] for z in out if z[4]]==[p['row'] for p in alarm['points']])
    floors={'G':[alarm['control_n'],num(scatter/m) if usable else None]}
    for b,r in refs.items():
        floors[b]=[r['n'],num(r['noise']/r['flux']) if r['flux'] else None]
    return dict(control_n_floor=floors,visits=out)


def band_guide(g):
    """Which visits to look at first. A reading aid, no selection and no test."""
    visits=g['visits']
    result=dict(read='Gaia visits from 0. min_row and max_row are the first extreme values. check_rows have an abs(flux deviation) '
                'from factor times max(error,scatter) on, also unmarked visits. G before the strict selection, BP and RP only where checked '
                'values exist. Compare all colours, neighbouring times and the quality. This is no proof.',factor=events.SIG)
    for name,j in (('G',2),('bp',10),('rp',11)):
        floor=g['control_n_floor'].get(name,[0,None])[1]
        flux,selected,valid={},[],0
        for v in visits:
            if v[j] is None:
                continue
            y,e=v[2:4] if name=='G' else v[j][:2]
            flux[v[0]]=y
            if (e or 0)>0 and (floor or 0)>0:
                valid+=1
                if abs(y)>=events.SIG*max(e,floor):
                    selected.append(v[0])
        result[name]=dict(min_row=min(flux,key=flux.get,default=None),max_row=max(flux,key=flux.get,default=None),
                          seen=len(flux),scaled=valid,check_rows=selected)
    return result


def stellar(s):
    d=take(s,'radius_solar luminosity_solar mass_solar distance_model_pc parallax_proxy_pc parallax_snr bp_rp_0 m_g_0 '
             'orbit_count resolved optical_pair eb radial_velocity_kms radial_velocity_error_kms temperature_spread_k')
    for k in ('temperature_k','logg'):
        d[k]=take(s.get(k,{}),'xp rvs hot')
    for k in ('spectral_tag','variability','dr3_variability','emission'):
        d[k]=word(s.get(k))
    a=s.get('evolution',{})
    d['evolution']=dict(track=word(a.get('track','missing')),stage_index=num(a.get('stage_index')),age_gyr=num(a.get('age_gyr')),
                        mh=num(a.get('mh')),flame_flag=word(a.get('flame_flag')),masses=[take(z,MASS) for z in a.get('masses',[])])
    orbit='period period_error eccentricity eccentricity_error inclination inclination_error arg_periastron arg_periastron_error'
    d['orbits']=[v for z in s.get('orbits',[]) if (v:=take(z,orbit))]
    return d


def field(f,main,marked):
    """Neighbours of the star and the position shift at each marked visit. What is not given stays empty."""
    pairs=[take(z,'index q projected') for z in f.get('neighbours',[])]
    given={p['row']:p for p in f.get('positions',[])}
    need(set(given)<=set(marked),'positions are only for marked visits')
    positions=[]
    for row in marked:
        g=given.get(row,{})
        proj=g.get('projected_mas')
        need(proj is None or len(proj)==len(pairs),'one projected distance per neighbour')
        positions.append(dict(row=row,status=word(g.get('status','epoch_quality_or_missing')),projected_mas=proj,
            controls_mas=[c['delta_al_mas'] for c in g.get('controls') or []],
            controls=[take(c,'row phot_bit7 same_ccd_row same_gates') for c in g.get('controls') or []],
            **take(g,'delta_al_mas n_control_times n_same_setup')))
    at=given.get(main) or {}
    return dict(row=main,**take(f,'field_linked scan_passed neighbor_passed neighbor_flagged_scan'),
                **take(at,'delta_al_mas n_control_times'),controls_mas=[num(c['delta_al_mas']) for c in at.get('controls') or []],
                pairs=pairs,positions=positions)


def preview(t,y,near,maximum):
    """Points for a first look: both extremes of every block, the ends and what lies beside an alarm."""
    if len(t)<=maximum:
        return np.arange(len(t))
    keep={0,len(t)-1}
    edges=np.linspace(0,len(t),maximum//2+1,dtype=int)
    for lo,hi in zip(edges[:-1],edges[1:]):
        keep.add(int(lo+np.argmax(y[lo:hi])))
        keep.add(int(lo+np.argmin(y[lo:hi])))
    for x in near:
        j=int(np.searchsorted(t,x))
        for i in (j-1,j):
            if 0<=i<len(t) and abs(t[i]-x)<=1:
                keep.add(i)
    return np.array(sorted(keep),int)


def series(star,s,t0,windows):
    """The list of all series and the pages with every measurement."""
    ready,audit=events.prepare(star)
    byref={tr.tag:tr for tr in ready}
    nearest=[z['mjd'] for z in s['alarms']['points']]
    out,pages,place=[],[],{}
    for tr in ready:
        rows=qu.full_rows(tr.t,tr.y-tr.dm,tr.e,tr.rows if tr.mode=='base' else np.arange(tr.n),t0)
        first=len(pages)
        pages.extend(dict(ref=tr.tag,start=i,rows=rows[i:i+PAGE]) for i in range(0,len(rows),PAGE))
        place[tr.tag]=dict(first_page=first,end_page=len(pages))
    for r in audit:
        d=dict(ref=word(r['ref']),kind=word(r['kind']),state=word(r['status']),**take(r,'n train searchable'))
        need(d['ref'] is not None)
        if r['selected']:
            tr=byref[r['ref']]
            reference=tr.tag in s['reference_tracks'].values()
            y=tr.y-tr.dm
            d.update(first_d=dt(tr.t[0],t0),test_d=dt(tr.t[tr.cut],t0),last_d=dt(tr.t[-1],t0),
                     floor=num(float(tr.floor)),pad_d=num(float(tr.clock)),reference=reference)
            if tr.mode=='base':
                d['rows']=[int(i) for i in tr.rows]
            else:
                d['points']=[[int(i),dt(tr.t[i],t0),num(float(y[i])),num(float(tr.e[i]))]
                             for i in preview(tr.t,tr.y,nearest,112 if reference else 48)]
            d.update(overview=qu.overview(tr.t-t0,y,tr.cut,windows),n_all=tr.n,unique_times=tr.epochs,
                     errors_estimated=tr.raw['error'] is None,**place[tr.tag])
        out.append(d)
    peaks=[dict(ref=word(x['ref']),peak_d=dt(x['peak_mjd'],t0),**take(x,'amplitude error z n span_d peak_row bracket_d clean_n marked'))
           for x in s['full_events']]
    near=[dict(ref=word(x['ref']),**take(x,'row offset_d index delta_flux effective_z')) for x in s['direct']]
    dips=[]
    for a in s['searches']:
        q=a['short'].get('dip',{})
        if q.get('status')!='fit':
            continue
        b,tr=q['box'],byref[a['ref']]
        h=b['duration_d']/2.
        if 0<h<b['period_d']/2:
            dips.append(dict(qu.alternate(tr.t-t0,tr.y-tr.dm,tr.clean,tr.cut,b['period_d'],b['epoch_mjd']-t0,h),ref=a['ref']))
        else:
            dips.append(dict(ref=a['ref'],state='invalid_width'))
    return dict(tracks=out,peaks=peaks,nearby=near,alternate_dips=dips),pages


def test(q):
    v=take(q,'clean_epochs centers unsampled timing_unresolved sampled_cycles sensitive_cycles hits missed mixed unresolved '
             'control_cycles control_hits paired paired_hits paired_control_hits same_period')
    v.update(ref=word(q['ref']),**take(q['fixed'],'gain blocks'))
    v['shift_gains']=[num(g) for g in q['shifts']]
    v.update(take(q,'boundary_centers nominal_gap weak_samples drift_samples bad_samples on_samples n'))
    if q.get('unsampled') is not None:
        need(q['sampled_cycles']+q['unsampled']==q['centers']+q['boundary_centers'])
    return v


def model(q,t0):
    v=take(q,'period_d period_sigma_d epoch_sigma_d amplitude duration_d power gain n_cycles min_cycles max_cycles '
             'phase_gap dominance grid_step_per_day window parity_warning near_edge')
    v['epoch_d']=dt(q.get('epoch_mjd'),t0)
    v['rivals_d']=[num(r['period_d']) for r in q.get('rivals',[]) if r.get('period_d')]
    return v


def periods(study,t0):
    """Catalogue periods, all searches, all tested periods and the check anchored at a marked dip."""
    s=study['series']
    searches=[]
    for q in s['searches']:
        a=q['smooth']
        r=dict(ref=word(q['ref']),span_train_d=num(q['span_d']),wave_status=word(a['status']))
        if a['status']=='fit':
            r.update(wave=model(a['one'],t0),wave_test=take(a['one']['test'],'gain blocks n'),residual=word(a.get('residual')))
            if a['two']:
                b=a['two']
                r['two']=dict(components=[model(z,t0) for z in b['components']],vs_one=take(b['test'],'gain blocks n'),
                              vs_median=take(b['vs_median'],'gain blocks n'),
                              **take(b,'power distinct alias nearest_harmonic separation'))
        for label,b in q['short'].items():
            r[label]=model(b['box'],t0) if b['status']=='fit' else word(b['status'])
        searches.append(r)
    checks=[]
    for c in s['candidates']+s['fixed']:
        v=dict(ref=word(c['ref']),kind=word(c.get('kind','fixed')),source=word(c.get('source')),
               **take(c,'period_d period_sigma_d epoch_sigma_d amplitude sampled history_match duplicates prior'))
        if 'internal' in c:
            v.update(epoch_d=dt(c['epoch_mjd'],t0),test=test(c['internal']),peers=[test(x) for x in c['external'].values()],
                     history=[dict(mode=word(z['mode']),period_d=num(z['period_d']),relation=word(z['relation']))
                              for z in c.get('historical_comparison',[])])
        elif c['status']=='fit':
            v.update(model=model(c['model'],t0),test=test(c['test']))
        else:
            v['state']=word(c['status'])
        if c.get('outside_gaia'):
            v['apart']=take(c['outside_gaia'],'samples samples_without_gaia cycles_without_gaia')
        if c.get('gaia_sensitivity'):
            v['gaia']=take(c['gaia_sensitivity'],'epochs in_window sampled_cycles sensitive_cycles stable_cycles trial_phases recovered preexisting')
        if 'next_check' in c:
            n=c['next_check']
            v['next']=dict(center_d=dt(n['center_mjd'],t0),**take(n,'error_d halfwidth_d timing_open'))
        if 'mark_tests' in c:
            v['at_marks']=[take(z,'row time_offset_d expected_fraction timing_error_d reserved near') for z in c['mark_tests']]
        checks.append(v)
    anchored=[]
    for q in study['anchored']:
        runs=[]
        for z in q['runs']:
            a=dict(ref=word(z['ref']),state=word(z['status']),
                   **take(z,'halfwidth_d off_n off_hits hits_without_gaia held_without_gaia after_cut_hits missing_period_error'))
            if z.get('center'):
                a['center']=take(z['center'],'n hits misses')
            runs.append(a)
        anchored.append(dict(runs=runs,**take(q,'row prior period_d')))
    known=[dict(source=word(x['source']),role=word(x['role']),**take(x,'period_d error_d')) for x in study['known']]
    return dict(catalogue=known,search=searches,checks=checks,anchored=anchored)


def masked(star,study,t0,reference):
    """Does a wave fitted without the marked visits already explain them?"""
    if reference is None:
        return []
    g,s=star['full'],study['series']
    marks=np.asarray(g['marked'],bool)
    clean=np.array([g['mask_failed'][i] is False and g['phot_bit7'][i] is False and (g['g_n_obs'][i] or 0)>=3
                    for i in range(len(marks))])
    found={q['period_d'] for q in s['candidates']+study['known'] if (q.get('period_d') or 0)>0}
    for v in s['searches']:
        if v['ref'].startswith('base.'):
            if v['smooth']['status']=='fit':
                found.add(v['smooth']['one']['period_d'])
            found|={z['box']['period_d'] for z in v['short'].values() if z['status']=='fit'}
    t,y=np.asarray(g['time'])-t0,np.asarray(g['g_flux'])/reference-1.
    return [qu.masked_wave(t,y,clean,marks,p) for p in sorted(found)]


def anchor(g,main):
    """The visit at t = 0: the main marked visit, else the first marked one, else the first of all."""
    if main is not None:
        need(0<=main<len(g['time']) and g['marked'][main],'the main visit must be a marked one')
        return main,'primary'
    return next(((j,'first_mark') for j,m in enumerate(g['marked']) if m),(0,'first_visit'))


def body(star,study):
    g,s=star['full'],study['series']
    i,kind=anchor(g,study['main_row'])
    t0=g['time'][i]
    obs=gaia(star,s['alarms'],t0)
    marked=[j for j,z in enumerate(g['marked']) if z]
    windows=qu.event_ranges(np.asarray(g['time'])-t0,np.asarray(g['marked'],bool))
    tracks,pages=series(star,s,t0,windows)
    ref=s['alarms']['reference'] if obs['control_n_floor']['G'][1] is not None else None
    doc=dict(band_guide=band_guide(obs),zero=dict(row=i,kind=kind),stellar=stellar(star['stellar']),gaia=obs,
             field=field(star['field'],study['main_row'],marked),windows=windows,scan=take(s['scan'] or {},'n power'),
             **tracks,**periods(study,t0),masked_G=masked(star,study,t0,ref))
    return doc,pages


def encode(doc,pages):
    """The bytes of kopf.txt and werte.txt."""
    head=LEGEND+b''.join(pack({k:v}) for k,v in doc.items())
    data=b''.join(pack(dict(p,page=j)) for j,p in enumerate(pages))
    guard(head)
    guard(data)
    return head,data


def decode(head,data):
    """Read both files back and check that every series is complete."""
    need(head.startswith(LEGEND),'another legend')
    doc={}
    for line in head[len(LEGEND):].splitlines():
        obj=json.loads(line)
        need(len(obj)==1 and not doc.keys()&obj.keys())
        doc.update(obj)
    pages=[json.loads(line) for line in data.splitlines()]
    names,total=unique(a['ref'] for a in doc['tracks']),0
    for a in doc['tracks']:
        if 'n_all' not in a:
            need(a['state']!='ok')
            continue
        n=0
        for j in range(a['first_page'],a['end_page']):
            q=pages[j]
            need(q['page']==j and q['ref']==a['ref'] and q['start']==n and q['rows'])
            n+=len(q['rows'])
        need(n==a['n']==a['n_all'],'a series is not complete')
        total+=a['end_page']-a['first_page']
    need(total==len(pages) and all(q['ref'] in names for q in pages))
    return doc,[{k:v for k,v in p.items() if k!='page'} for p in pages]
