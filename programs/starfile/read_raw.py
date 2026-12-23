"""Reads the three input files of one star: gaia.csv, series.csv and facts.json. See INPUT.md for every column.

Times are MJD in TDB. An empty field means unknown and stays unknown.
"""
import csv
import json
import math
from pathlib import Path
from astropy.time import Time
from .common import need

GAIA=dict(time='f',g_flux='f',g_flux_error='f',marked='b',sign='s',mask_failed='b',phot_bit7='b',g_n_obs='i',scan='f',
          epoch_blended='b',epoch_multipeak='b',bp_flux='f',bp_flux_error='f',bp_offset_s='f',bp_clean='b',
          rp_flux='f',rp_flux_error='f',rp_offset_s='f',rp_clean='b')
SCALE={'mag':'mag','flux':'normalized_flux'}
FACTS={'star','as_of','stellar','field','catalogue_periods','series'}


def value(text,kind,where):
    text=text.strip()
    if text=='':
        return None
    if kind=='s':
        return text
    if kind=='b':
        need(text in ('0','1'),f'{where}: only 0, 1 or empty')
        return text=='1'
    x=float(text)
    need(math.isfinite(x),f'{where}: not a finite number')
    return int(x) if kind=='i' else x


def table(path,columns):
    with open(path,encoding='utf-8-sig',newline='') as f:
        rows=csv.DictReader(f,delimiter=';')
        missing=[c for c in columns if c not in (rows.fieldnames or ())]
        need(not missing,f'{path}: missing columns {missing}')
        return [{c:value(r[c],k,f'{path} line {n} {c}') for c,k in columns.items()} for n,r in enumerate(rows,2)]


def gaia(path):
    rows=table(path,GAIA)
    need(rows,f'{path}: no visits')
    col={c:[r[c] for r in rows] for c in GAIA}
    need(None not in col['time']+col['g_flux']+col['g_flux_error']+col['marked'],f'{path}: time, G and mark are needed in every row')
    need(all(a<=b for a,b in zip(col['time'],col['time'][1:])),f'{path}: rows must be sorted by time')
    signs={i:s for i,s in enumerate(col.pop('sign')) if s}
    need(set(signs.values())<={'dip','bright'} and all(col['marked'][i] for i in signs),f'{path}: sign is dip or bright, only at marked visits')
    full={k:col[k] for k in ('time','marked','mask_failed','g_n_obs','g_flux','g_flux_error','phot_bit7','scan')}
    light={k:col[k] for k in GAIA if k not in full and k!='sign'}
    keep=[i for i,m in enumerate(full['mask_failed']) if m is not True and full['g_flux_error'][i]>0]
    base=dict(group=1,kind='g',status='ok' if keep else 'mask_failed',value_scale='electron/s',rows=keep,provenance={},
              time=[full['time'][i] for i in keep],value=[full['g_flux'][i] for i in keep],error=[full['g_flux_error'][i] for i in keep])
    return full,light,signs,base


def series(path,described):
    """One entry per series of facts.json, with its measurements sorted by time."""
    rows=table(path,dict(survey='s',group='i',time='f',value='f',error='f')) if path.exists() else []
    out=dict(asassn=[],ztf=[],tess=[])
    used=0
    for d in described:
        name=f"{d['survey']}.{d['group']}"
        need(d['survey'] in out and d['scale'] in SCALE,f'{name}: unknown survey or scale')
        mine=sorted((r for r in rows if (r['survey'],r['group'])==(d['survey'],d['group'])),key=lambda r:r['time'])
        used+=len(mine)
        need(mine or d['status']!='ok',f'{name}: no measurements')
        need(all(r['value'] is not None for r in mine),f'{name}: a value is missing')
        need(d['survey']=='tess' or all((r['error'] or 0)>0 for r in mine),f'{name}: an error is missing')
        source=dict(sector=d['sector'],priority=d['priority'],provider=d['provider']) if d['survey']=='tess' else {}
        out[d['survey']].append(dict(group=d['group'],kind=d['kind'],status=d['status'],value_scale=SCALE[d['scale']],provenance=source,
            time=[r['time'] for r in mine],value=[r['value'] for r in mine],
            error=None if d['survey']=='tess' else [r['error'] for r in mine]))
    need(used==len(rows),f'{path}: rows of a series that facts.json does not describe')
    return out


def read(folder):
    folder=Path(folder)
    facts=json.loads((folder/'facts.json').read_text(encoding='utf-8'))
    need(FACTS<=facts.keys(),f'facts.json: missing {sorted(FACTS-facts.keys())}')
    full,light,signs,base=gaia(folder/'gaia.csv')
    known=[dict(source=k['source'],role=k['role'],period_d=float(k['period_d']),error_d=k.get('error_d')) for k in facts['catalogue_periods']]
    return dict(name=facts['star'],full=full,light=light,signs=signs,series=dict(base=[base],**series(folder/'series.csv',facts['series'])),
                stellar=facts['stellar'],field=facts['field'],known=known,earlier=facts.get('earlier_periods',{}),
                main_row=facts.get('main_row'),accepted_by_colour=set(facts.get('accepted_by_colour',[])),
                as_of=float(Time(facts['as_of'],scale='tdb').mjd))
