"""Builds the star file of one star or of many.

python -m starfile.build RAW_FOLDER OUT_FOLDER [--only NAME ...]
RAW_FOLDER holds one folder per star with gaia.csv, series.csv and facts.json. OUT_FOLDER gets one folder per star
with kopf.txt (overview), werte.txt (every measurement) and lesen.py (prints pages of werte.txt).
"""
import argparse
import json
from pathlib import Path
import numpy as np
from . import anchored,read_raw,search,write
from .common import need


def plain(x):
    if isinstance(x,(np.integer,np.floating,np.bool_)):
        return x.item()
    raise TypeError(type(x).__name__)


def main_visit(star,alarm):
    """The marked visit at t = 0. When the input does not name one: the strongest mark that has a direction."""
    if star['main_row'] is not None:
        return star['main_row']
    strong=[p for p in alarm['points'] if p['sign'] and p['z_without_marks'] is not None]
    return max(strong,key=lambda p:abs(p['z_without_marks']))['row'] if strong else None


def analyse(star):
    """All searches and tests for one star, as plain numbers and texts."""
    found=search.process(star)
    search.compare_earlier(found['candidates'],found['searches'],star['earlier'])
    study=dict(series=found,anchored=anchored.evaluate(star,found),known=star['known'],main_row=main_visit(star,found['alarms']))
    return json.loads(json.dumps(study,default=plain,sort_keys=True,allow_nan=False))


def build(raw,out):
    """One star. The files are read back and compared before they count."""
    star=read_raw.read(raw)
    doc,pages=write.body(star,analyse(star))
    head,data=write.encode(doc,pages)
    need(write.decode(head,data)==(doc,pages),'reading back gives another result')
    out.mkdir(parents=True,exist_ok=True)
    (out/'kopf.txt').write_bytes(head)
    (out/'werte.txt').write_bytes(data)
    (out/'lesen.py').write_bytes((Path(__file__).parent/'lesen.py').read_bytes())
    return star['name'],len(doc['gaia']['visits']),sum(a.get('n_all',0) for a in doc['tracks']),len(pages)


def main():
    a=argparse.ArgumentParser(description=__doc__,formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument('raw',type=Path),a.add_argument('out',type=Path),a.add_argument('--only',nargs='*')
    a=a.parse_args()
    folders=sorted(p.parent for p in a.raw.glob('*/facts.json') if not a.only or p.parent.name in a.only)
    need(folders,f'no star in {a.raw}')
    for f in folders:
        name,visits,values,pages=build(f,a.out/f.name)
        print(f'{name}: {visits} Gaia visits, {values} measurements, {pages} pages',flush=True)


if __name__=='__main__':
    main()
