"""APA 7 entries from public metadata. Family and given names as the registers keep them, organisations as they are, all Zenodo types, journals, no dashes, no e-mail addresses. Nothing is guessed: what is missing is reported by the caller."""
import re,html,unicodedata
KIND={"dataset":"Data set","software":"Computer software","software-computationalnotebook":"Computational notebook","publication-preprint":"Preprint","publication-article":"Article","publication-report":"Report","publication-workingpaper":"Working paper","publication-technicalnote":"Technical note","publication-conferencepaper":"Conference paper","publication-conferenceproceeding":"Conference proceedings","publication-dissertation":"Thesis","publication-datapaper":"Data paper","publication-book":"Book","publication-section":"Book section","publication-journal":"Journal","publication-softwaredocumentation":"Software documentation","publication-peerreview":"Peer review","publication-patent":"Patent","publication-annotationcollection":"Annotation collection","publication-datamanagementplan":"Data management plan","publication-deliverable":"Project deliverable","publication-milestone":"Project milestone","publication-proposal":"Proposal","publication-standard":"Standard","publication-other":"Publication","publication":"Publication","poster":"Poster","presentation":"Presentation slides","image-figure":"Figure","image-plot":"Plot","image-photo":"Photograph","image-drawing":"Drawing","image-diagram":"Diagram","image-other":"Image","image":"Image","video":"Video","audio":"Audio","lesson":"Lesson","model":"Model","physicalobject":"Physical object","event":"Event","workflow":"Workflow","other":"Other work"}
ORG=re.compile(r"\b(Inc|LLC|Ltd|GmbH|Collaborations?|Team|Consortium|Institute|Institut|Laboratory|Laboratories|Group|University|Project|Survey|Foundation|Observatory|Center|Centre|Network|Society|Association|Committee|Agency|Working|Partnership|Council|Department|Technologies|Studios?|Systems|Labs?|Research|Community|Mission|Organization|Organisation|Archive)\b",re.I)
MAIL=re.compile(r"[\w.+-]+@[\w-]+(\.[\w-]+)+"); CJK=re.compile(r"[\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af]")
GREEK=dict(zip("alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi pi rho sigma tau upsilon phi chi psi omega".split(),"\u03b1\u03b2\u03b3\u03b4\u03b5\u03b6\u03b7\u03b8\u03b9\u03ba\u03bb\u03bc\u03bd\u03be\u03c0\u03c1\u03c3\u03c4\u03c5\u03c6\u03c7\u03c8\u03c9")); SIGN={"sim":"~","odot":"\u2609","circ":"\u00b0","times":"\u00d7","equiv":" \u2261 ","Rightarrow":" \u21d2 ","prime":"'","leq":"\u2264","geq":"\u2265","pm":"\u00b1","uparrow":"\u2191","sin":" sin ","ae":"\u00e6","Delta":"\u0394","Sigma":"\u03a3","Omega":"\u03a9","Lambda":"\u039b","Gamma":"\u0393","quad":" ","approx":"\u2248","rightarrow":"\u2192","mathring":""}
MATH=r"\$(?:[^$]*[\\^_{}=<>~][^$]*|[^$\s]{1,12})\$"
def plain(t):
    """Formula marks of a title as plain text: $\\nu_{\\max}$ becomes \u03bd_max. A lone dollar sign stays."""
    if not re.search(r"\\[A-Za-z,&;(]|"+MATH,t): return t
    t=re.sub(r"\\(?:text(?:it|bf|rm|sc|tt)?|emph|mathrm|mathbf|mathit|rm|it|bf)(?![A-Za-z])\s*","",t); t=re.sub(r"\\([A-Za-z]+)\s*",lambda m:SIGN.get(m[1],GREEK.get(m[1],m[1])),t); t=re.sub(r"\\[,;:! ]"," ",t); t=re.sub(r"\\([&%#_()\[\]])",lambda m:"" if m[1] in "()[]" else m[1],t)
    return re.sub(r"\^\s*(?=[\u00b0'])|(?<=/) (?=sin )","",re.sub(r"[{}]","",re.sub(MATH,lambda m:m[0][1:-1],t)))
def clean(t):
    """Plain text: no tags, no dashes other than the hyphen, no e-mail address, single spaces."""
    t=plain(html.unescape(html.unescape(str(t or "")))); t=re.sub(r"</?[a-zA-Z][^<>]{0,60}>","",t); t=re.sub(r"\{(\w{1,3})\}",r"\1",MAIL.sub("[e-mail removed]",t)); t=re.sub(r"\s+-{2,3}\s+"," - ",t)
    t=re.sub(r"(?<=\S)\s+[\u2012-\u2015\u2e3a\u2e3b]\s*|(?<=\S)\s*[\u2012-\u2015\u2e3a\u2e3b]\s+"," - ",t); t=re.sub(r"\s*[\u2014\u2015\u2e3a\u2e3b]\s*"," - ",t); t=re.sub(r"[\u2010-\u2013\u2212\ufe58\ufe63\uff0d]","-",t)
    t=re.sub(r"\$([^$\\{}^_]{1,12})\$",r"\1",t)
    return " ".join(re.sub(r"[\u200b-\u200f\u202a-\u202e\u2060\ufeff\u00ad\x00-\x08\x0b-\x1f]"," ",t).split())
SUF=re.compile(r"^(Jr|Sr|II|III|IV)\.?$",re.I); PART={"van","von","de","der","den","del","della","di","da","dos","das","du","la","le","ter","ten","zu","zur","el","al","bin","ben"}
def initials(g):
    out=[]
    for w in re.sub(r"[(\[\"\u201c].*?([)\]\"\u201d]|$)"," ",g).replace(","," ").replace("."," ").split():
        if not any(c.isalpha() for c in w): continue
        if len(w)==2 and w.isalpha() and w.isupper() and not re.search(r"[AEIOU]",w): out+=[c+"." for c in w]; continue
        if w.lower() in PART and out: out.append(w.lower()); continue
        q=[x for x in re.split(r"-",w) if x and x[0].isalpha()]
        if q: out.append("-".join(x[0].upper()+"." for x in q))
    return " ".join(out)
FIXED={}   # (family, given) as a register splits it -> as it should be; the few entries we needed are not here
TEX={"'":"\u0301","`":"\u0300","^":"\u0302",'"':"\u0308","~":"\u0303"}
def tex(t):
    """LaTeX accents and ties that a register left inside a name."""
    t=re.sub(r"\\(['`^\"~])\{?\\?([A-Za-z\u0131])\}?",lambda m:unicodedata.normalize("NFC",m[2].replace("\u0131","i")+TEX[m[1]]),str(t or "")); return t.replace("~"," ")
def repaired(fam,giv):
    """Moves what a register put on the wrong side: turned names and lost family words by the table, initials in front of the family name, small words such as 'ten' or 'le' at the end of the given names."""
    fam,giv=tex(fam),tex(giv); q=FIXED.get((fam,giv)); 
    if q: fam,giv=q
    m=re.match(r"\s*((?:[A-Z]\.\s*)+)(?=[^\W\d_]{2})",fam)
    if m and giv.strip(): fam=fam[m.end():]; giv=giv.strip()+" "+m[1].strip()
    p=giv.split()
    if len(p)>1 and p[-1]=="Mc": p.pop(); fam="Mc"+fam
    while len(p)>1 and p[-1] in BACK: fam=p.pop()+" "+fam
    return fam," ".join(p) if p else giv
UNSPLIT=set()
BACK={"Le","le","Dos","dos","El","el","das","do","Al","al","van","Van","ten","von","der","den","de","del","della","di","la"}   # read through for this list: at the end of the given names these always belong to the family name
def person(fam,giv):
    """Family, F. M. - both parts as the register keeps them, after the repairs above. A family part of one letter is no family name for APA: then the name stays unsplit."""
    if (fam,giv) in UNSPLIT: return clean(giv+" "+fam)
    fam,giv=repaired(fam,giv); last=bool(re.search(r"\s[A-Z]\.$",clean(fam))); one=clean(fam).strip(" ,;")
    if giv.strip() and len(re.sub(r"[\W\d_]","",one))==1 and not CJK.search(one): return f"{clean(giv).strip(' ,;')} {one}"
    fam=clean(fam).strip(" ,;.")+("." if last else ""); giv=clean(giv).strip(" ,;"); suf=""
    if CJK.search(giv) or CJK.search(fam): return fam+giv if not re.search(r"[A-Za-z]",fam) else f"{fam}, {giv}".strip(", ")
    p=giv.replace(","," ").split()
    if p and SUF.match(p[-1]): suf=p[-1]; giv=" ".join(p[:-1])
    p=fam.replace(","," ").split()
    if len(p)>1 and SUF.match(p[-1]): suf=p[-1]; fam=" ".join(p[:-1]).strip(" ,")
    fam=re.sub(r"\s+,",",",fam); i=initials(giv); return ", ".join(x for x in(fam,i,suf) if x)
def split(n):
    """Free text name to 'Family, F.' when it plainly is one personal name in western order, otherwise as printed. Returns (text, note)."""
    n=clean(n).strip(" ,;"); 
    if len(n)>120: return re.split(r"\bSteward\b|\bCorrespondence\b|:|;",n)[0].strip(" ,;")[:100],"the author field holds a long text, shortened"
    if ORG.search(n) or re.search(r"[(\[\d@/&+]",n) or CJK.search(n) or n.count(",")>1: return n,""
    if "," in n and SUF.match(n.split(",",1)[1].strip()): a,b=n.split(",",1); p=a.split(); return person(p[-1]," ".join(p[:-1])+", "+b.strip()),"name order read from free text"
    if "," in n: a,b=n.split(",",1); return (person(a,b) if b.strip() else a),""
    n=re.sub(r"^(Dr|Prof|Mr|Mrs|Ms)\b\.?\s+(?=\S+\s)","",n); n1=re.sub(r"\.(?=[^\s.])",". ",n); p=n1.split()
    if len(p)==2 and re.fullmatch(r"[A-Z]",p[1]): return n,""   # first name and one letter
    if len(p)<2 or len(p)>5 or re.search(r"o['\u2018\u2019`]g['\u2018\u2019`]li|qizi",n) or not re.fullmatch(r"[^\W\d_][\w.'\u2018\u2019`\- ]*",n1): return n,""
    if re.fullmatch(r"[A-Z]\.?",p[-1]) and len(p)==2: return person(p[0],p[1]),"name order read from free text"
    k=len(p)-1
    if SUF.match(p[-1]) and len(p)>2: k-=1
    while k>1 and p[k-1].lower() in PART and p[k-1] not in ("Al",): k-=1
    if k==1 and p[0] and len(p)>2 and p[1].lower() in PART: pass
    fam=" ".join(p[k:]); return person(fam," ".join(p[:k])),"name order read from free text"
def creator(c):
    """One creator of the InvenioRDM format."""
    o=c.get("person_or_org") or c; n=o.get("name") or ""; f,g=o.get("family_name") or o.get("familyName") or "",o.get("given_name") or o.get("givenName") or ""
    if (o.get("type") or o.get("nameType") or "").lower().startswith("organi"): return clean(n).strip(" ,;")[:160],""
    if f and g:
        t=f"{g} {f}"
        if re.fullmatch(r"\s*(Inc|LLC|Ltd|GmbH)\.?\s*",g): return clean(n).strip(" ;"),""
        if ORG.search(f) and re.search(r"[Cc]ollab|Team|Institute|Consort",t) or "(" in f or re.search(r"\d",f) or len(t)>120 or t.count(",")>2: return split(n if len(t)>120 or "," not in n else clean(t))
        return person(f,g),""
    return split(n or f or g)
def join(L):
    L=[x for x in L if x]
    if len(L)<2: return "".join(L)
    if len(L)>20: return ", ".join(L[:19])+", . . . "+L[-1]
    return ", ".join(L[:-1])+", & "+L[-1]
dot=lambda a:a if a.endswith(".") else a+"."
end=lambda t:t if t[-1:] in "?!" else t.rstrip(".")
def tail(t,extra=""):
    """Title with its bracketed parts and one closing mark."""
    if extra: return f"{t.rstrip(' .')} {extra}."
    return t if t[-1:] in "?!" else t.rstrip(".")+"."
def ver(v):
    v=clean(v); v=re.sub(r"^(version|ver\.?|v\.?)\s*(?=\d)","",v,flags=re.I).strip(); return v
