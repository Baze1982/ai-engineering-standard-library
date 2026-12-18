"""Local, trusted-process queue. No external I/O except its own SQLite file."""
import sqlite3
from uuid import uuid4
from functools import wraps
from slcore import ContractError, check, validate

class CommitUnknown(Exception):
    pass

def atomic(fn):
    @wraps(fn)
    def call(self,*args,**kw):
        db=self.db
        db.execute('BEGIN IMMEDIATE')
        try:
            result=fn(self,*args,**kw)
            try:
                db.commit()
            except sqlite3.Error as e:
                raise CommitUnknown('inspect durable record') from e
            return result
        except BaseException:
            db.rollback()
            raise
    return call

class Queue:
    def __init__(self,path,directory,routes,revision):
        # fixed id -> unique endpoint
        for v in [revision,*directory,*directory.values()]:
            validate(v,'string')
            check(v.strip(),'empty binding')
        check(len(set(directory.values()))==len(directory),'ambiguous','CONFLICT')
        self.directory=dict(directory)
        self.rev=revision
        self.routes=frozenset(routes)
        self.enabled=False
        self.db=sqlite3.connect(path,isolation_level=None)
        self.db.row_factory=sqlite3.Row
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS cl_msg(
          id TEXT PRIMARY KEY, src TEXT NOT NULL, dst TEXT NOT NULL,
          rev TEXT, origin TEXT, endpoint TEXT, kind TEXT, rid TEXT,
          parent TEXT UNIQUE, subject TEXT, body TEXT, state TEXT, attempt TEXT,
          evidence TEXT, UNIQUE(src,rid));
        CREATE UNIQUE INDEX IF NOT EXISTS cl_busy ON cl_msg(dst)
          WHERE state IN ('IN_PROGRESS','HOLD');
        CREATE INDEX IF NOT EXISTS cl_inbox ON cl_msg(dst,state);
        """)
    def close(self):
        self.db.close()

    def resolve(self,src,dst,kind):
        check(src in self.directory and dst in self.directory,'directory','NOT_FOUND')
        check((src,dst,kind) in self.routes,'route','ACCESS_DENIED')
        return self.directory[dst]

    def get(self,mid):
        row=self.db.execute('SELECT * FROM cl_msg WHERE id=?',(mid,)).fetchone()
        check(row,'message','NOT_FOUND')
        return dict(row)

    def inbox(self,dst,limit=20):
        check(type(limit) is int and 0<=limit<=100,'limit')
        return [dict(r) for r in self.db.execute("""SELECT id,src,kind,state,subject
          FROM cl_msg WHERE dst=? AND state NOT IN ('COMPLETED','DELIVERED')
          ORDER BY rowid LIMIT ?""",(dst,limit))]

    def _bound(self,m):
        endpoint=self.resolve(m['src'],m['dst'],m['kind'])
        check((self.rev,self.directory[m['src']],endpoint)==
              (m['rev'],m['origin'],m['endpoint']),'binding','CONFLICT')

    def _insert(self,src,dst,kind,subject,body,rid=None,parent=None):
        mid=str(uuid4())
        self.db.execute('INSERT INTO cl_msg VALUES(?,?,?,?,?,?,?,?,?,?,?,?,NULL,NULL)',
          (mid,src,dst,self.rev,self.directory[src],self.directory[dst],kind,rid,
           parent,subject,body,'QUEUED' if parent is None else 'PENDING'))
        return mid

    @atomic
    def send(self,src,dst,rid,subject,body):
        for v in (src,dst,rid,subject,body):
            validate(v,'string')
        check(rid.strip(),'request_id')
        self.resolve(src,dst,'REQUEST')
        old=self.db.execute('SELECT * FROM cl_msg WHERE src=? AND rid=?',(src,rid)).fetchone()
        if old:
            self._bound(old)
            check((dst,subject,body)==(old['dst'],old['subject'],old['body']),'request','CONFLICT')
            return old['id']
        return self._insert(src,dst,'REQUEST',subject,body,rid)

    @atomic
    def start(self,mid,*,approved):
        check(approved is True,'start','ACCESS_DENIED')
        m=self.get(mid)
        self._bound(m)
        check(m['state']=='QUEUED','state','CONFLICT')
        self.db.execute("UPDATE cl_msg SET state='READY' WHERE id=?",(mid,))

    @atomic
    def claim(self,dst,mid):
        check(self.enabled is True,'stopped','ACCESS_DENIED')
        m=self.get(mid)
        check(dst==m['dst'],'recipient','ACCESS_DENIED')
        self._bound(m)
        if m['state'] not in ('READY','PENDING'):
            return dict(acquired=False,state=m['state'])
        if self.db.execute("SELECT 1 FROM cl_msg WHERE dst=? AND state IN ('IN_PROGRESS','HOLD')",(dst,)).fetchone():
            return dict(acquired=False,state='BUSY')
        token=str(uuid4())
        self.db.execute("UPDATE cl_msg SET state='IN_PROGRESS',attempt=? WHERE id=?",(token,mid))
        return dict(acquired=True,message=self.get(mid))

    def _owner(self,dst,mid,token):
        m=self.get(mid)
        check(token and token==m['attempt'] and m['dst']==dst,'owner','CONFLICT')
        return m

    @atomic
    def hold(self,dst,mid,token,*,reason="UNKNOWN"):
        validate(reason,"string")
        m=self._owner(dst,mid,token)
        check(m['state']=='IN_PROGRESS','state','CONFLICT')
        self.db.execute("UPDATE cl_msg SET state='HOLD',evidence=? WHERE id=?",(reason,mid))

    @atomic
    def retry(self,dst,mid,token,*,unsent,safe,approved,evidence):
        m=self._owner(dst,mid,token)
        self._bound(m)
        check(m['state']=='HOLD','state','CONFLICT')
        validate(evidence,'string')
        check(unsent is safe is approved is True and evidence.strip(),'retry','ACCESS_DENIED')
        state='READY' if m['kind']=='REQUEST' else 'PENDING'
        self.db.execute('UPDATE cl_msg SET state=?,attempt=NULL,evidence=? WHERE id=?',
                        (state,evidence,mid))

    @atomic
    def finish(self,dst,mid,token,*,result=None,evidence=None):
        m=self._owner(dst,mid,token)
        reply=m['kind']=='RETURN'
        if reply:
            check(result is None,'ack only')
        else:
            validate(result,'string')
        final='DELIVERED' if reply else 'COMPLETED'
        if m['state']==final:
            if reply:
                return mid
            old=self.db.execute('SELECT id,body FROM cl_msg WHERE parent=?',(mid,)).fetchone()
            check(old and old['body']==result,'result','CONFLICT')
            return old['id']
        check(m['state'] in ('IN_PROGRESS','HOLD'),'state','CONFLICT')
        if evidence is not None:
            validate(evidence,'string')
        if m['state']=='HOLD':
            check(evidence and evidence.strip(),'confirmation required','CONFLICT')
        self.db.execute('UPDATE cl_msg SET state=?,evidence=coalesce(?,evidence) WHERE id=?',
                        (final,evidence,mid))
        if reply:
            return mid
        self._bound(m)
        self.resolve(dst,m['src'],'RETURN')
        return self._insert(dst,m['src'],'RETURN',m['subject'],result,parent=mid)
