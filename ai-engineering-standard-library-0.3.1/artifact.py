"""Local technical DOCX and PNG profile, trusted in-process callers."""
import json
import warnings
from io import BytesIO
from slcore import digest, milli

from docx import Document
from docx.shared import Inches
from docx.oxml.ns import qn
from matplotlib.figure import Figure
from matplotlib.backends.backend_agg import FigureCanvasAgg
from slcore import check, keys, validate, ContractError



def fingerprint(q):
    return digest(json.dumps(q,sort_keys=True,allow_nan=False,separators=(',',':')).encode())

def plan(q):
    fields='request_id generation profile profile_rev locale format delivery quality_contract source_refs content'.split()
    keys(q,fields,fields)
    for k in fields[:-2]:
        validate(q[k],'string')
        check(q[k].strip() and q[k].isprintable(),k)
    check((q['profile'],q['profile_rev'],q['quality_contract'])==
          ('technical-local','0.1','structure-values'),'profile','UNSUPPORTED')
    check(q['locale'] in ('ja-JP','en','pt-BR'),'locale','UNSUPPORTED')
    check(q['format'] in ('docx','png') and q['delivery'] in ('file','display','none'),
          'output','UNSUPPORTED')
    check(q['delivery']!='display' or q['format']=='png','display','UNSUPPORTED')
    src=q['source_refs']
    check(type(src) is list and src,'source')
    for s in src:
        validate(s,'string')
        check(s.strip() and s.isprintable(),'source')
    c=q['content']
    keys(c,['title','rows'],['title','rows'])
    validate(c['title'],'string')
    check(c['title'].strip() and c['title'].isprintable(),'title')
    rows=c['rows']
    check(type(rows) is list and 1<=len(rows)<=12,'rows')
    data=[]
    for pair in rows:
        check(type(pair) is list and len(pair)==2,'pair')
        x,y=pair
        validate(x,'int')
        validate(y,'int',True)
        check(abs(x)<=10**6 and (not data or x>data[-1][0]),'hour')
        check(y is None or abs(y)<=10**9,'mV')
        data.append((x,None if y is None else milli(y)))
    return data

def chart(data,title):
    f=Figure(figsize=(6,3),layout='constrained')
    canvas=FigureCanvasAgg(f)
    ax=f.subplots()
    x,y=zip(*data)
    ax.plot(x,[float(v) if v is not None else float('nan') for v in y],
            marker='o',color='#116978',linewidth=2)
    ax.set(xlabel='t (h)',ylabel='U (V)',xticks=x)
    ax.set_title(title,fontfamily=['DejaVu Sans','Noto Sans CJK JP'],parse_math=False)
    ax.grid(axis='y',alpha=.25)
    buf=BytesIO()
    with warnings.catch_warnings():
        warnings.filterwarnings("error", message="Glyph .* missing from font.*")
        try:
            canvas.print_png(buf)
        except UserWarning as exc:
            raise ContractError("UNSUPPORTED","font coverage") from exc
    return buf.getvalue()

def structure(q,data):
    label,table,missing={'ja-JP':('図1','表1','欠測'),'en':('Figure 1','Table 1','Missing'),
                         'pt-BR':('Figura 1','Tabela 1','Ausente')}[q['locale']]
    paragraphs=[(q['content']['title'],'Title'),(label+' / '+table,'Normal'),
                ('','Normal'),(label+'  U (V)','Caption'),(table+'  t (h) / U (V)','Caption')]
    paragraphs.extend((s,'Normal') for s in q['source_refs'])
    cells=[['t (h)','U (V)']]+[[str(x),missing if v is None else format(v,'f')] for x,v in data]
    return paragraphs,cells

def document(q,data,png):
    d=Document()
    d.core_properties.language=q['locale']
    paragraphs,cells=structure(q,data)
    for i,(text,style) in enumerate(paragraphs):
        if i==2:
            d.add_picture(BytesIO(png),width=Inches(5.8))
        else:
            d.add_paragraph(text,style)
        if i==4:
            t=d.add_table(rows=0,cols=2,style='Table Grid')
            for row in cells:
                for cell,value in zip(t.add_row().cells,row):
                    cell.text=value
    b=BytesIO()
    d.save(b)
    return b.getvalue()

def inspect(raw,q,data,image_hash):
    def require(ok):
        check(ok,'artifact','INTEGRITY_ERROR')
    if q['format']=='png':
        require(raw.startswith(b'\x89PNG\r\n\x1a\n') and digest(raw)==image_hash)
        return
    d=Document(BytesIO(raw))
    paragraphs,cells=structure(q,data)
    require(d.core_properties.language==q['locale'])
    require([(p.text,p.style.name) for p in d.paragraphs]==paragraphs)
    require(len(d.tables)==1 and [[c.text for c in r.cells] for r in d.tables[0].rows]==cells)
    require(len(d.inline_shapes)==1)
    blips=d.paragraphs[2]._p.xpath('.//a:blip')
    require(len(blips)==1)
    rel=blips[0].get(qn('r:embed'))
    require(digest(d.part.related_parts[rel].blob)==image_hash)

def generate(q,current):
    """current must be taken from the trusted, confirmed request store."""
    try:
        from copy import deepcopy
        q=deepcopy(q)
        data=plan(q)
        key=fingerprint(q)
        check(key==current,'confirmation','CONFLICT')
        png=chart(data,q['content']['title'])
        raw=png if q['format']=='png' else document(q,data,png)
        image_hash=digest(png)
        inspect(raw,q,data,image_hash)
        h=digest(raw)
        evidence=dict(request_id=q['request_id'],generation=q['generation'],input_sha256=key,
                      artifact_id=h,rev=h,image_sha256=image_hash,
                      sources=list(q['source_refs']),format=q['format'],locale=q['locale'],
                      delivery=q['delivery'],profile=q['profile'],profile_rev=q['profile_rev'],
                      count=len(data),missing=sum(y is None for _,y in data),
                      structure='PASS',visual='NOT_RUN',independent='NOT_RUN',delivered=False)
        return dict(status='OK',evidence=evidence,
                    artifact=raw if q['delivery']!='none' else None)
    except ContractError as e:
        return dict(status='ERROR',error=dict(code=e.code,message=str(e),retryable=False))
    except Exception:
        return dict(status='ERROR',error=dict(code='INTERNAL_ERROR',message='render or inspection',retryable=False))
