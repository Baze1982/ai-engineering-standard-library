"""Boundary and compatibility checks for the trusted-schema codec."""
from datetime import date, datetime, timezone, timedelta
from decimal import Decimal
from unittest import TestCase
from unittest.mock import patch

from slcore import ContractError
from typed_io import decode, encode, loads, validate_native, SAFE


class TypedIO(TestCase):
    def test_roundtrip(self):
        schema = {'type':'record', 'id':'p.record', 'version':'1.0.0',
                  'fields':{k:{'type':k} for k in
                            ['date','datetime','decimal','bool','float','int','bytes','string','null']}}
        values = dict(date=date(2024,2,29),
                      datetime=datetime(2024,2,29,0,1,2,3,tzinfo=timezone(timedelta(hours=9))),
                      decimal=Decimal('1.2300'), bool=True, float=1.25,
                      int=-(2**63), bytes=b'\x00\xff', string='電圧', null=None)
        raw = encode(values,schema)
        self.assertEqual(loads(raw)['bytes'],'AP8=')
        self.assertEqual(loads(raw)['int'],str(-(2**63)))
        self.assertEqual(loads(raw)['decimal'],'1.2300')
        self.assertEqual(decode(raw,schema),values)
        self.assertEqual(decode(b'"2026-12-18T00:00:00Z"',{'type':'datetime'}).utcoffset(),
                         timedelta(0))

    def test_int_boundaries(self):
        schema = {'type':'int'}
        for n in [-(2**63), -SAFE-1, -SAFE, 0, SAFE, SAFE+1, 2**63-1]:
            raw = encode(n,schema)
            self.assertEqual(decode(raw,schema),n)
            self.assertIs(type(loads(raw)), str if abs(n)>SAFE else int)
        for raw in [b'1.0',b'true',b'"42"',b'"-0"',b'"+9007199254740992"',
                    b'"09223372036854775807"',b'"9223372036854775808"']:
            with self.assertRaises(ContractError):
                decode(raw,schema)

    def test_strict_load(self):
        for raw in [b'9007199254740992',b'NaN',b'-Infinity',b'1e500',b'1e-500',
                    b'{"a":{"v":0,"v":1}}',b'"\xff"',b'"\\uD800"',b'{"\\uDC00":0}',
                    b'1 2', b'\xff\xfe1\x00','not bytes']:
            with self.subTest(raw=raw), self.assertRaises(ContractError):
                loads(raw)

    def test_type_errors(self):
        for t,x in [('int',True),('float',0),('float',float('inf')),
                    ('decimal',Decimal('NaN')),('bytes','1'),('bool',0),
                    ('date',datetime.now()),('datetime',datetime(2026,12,18)),
                    ('int',2**63), ('int',-2**63-1)]:
            with self.subTest(t=t), self.assertRaises(ContractError):
                encode(x,{'type':t})
        for t,raw in [('bytes',b'"AB=="'),('bytes',b'"@@"'),('decimal',b'1.23'),
                      ('decimal',b'"1_000"'),('decimal',b'"Infinity"'),
                      ('date',b'"2026-02-29"'),('datetime',b'"2026-12-18T00:00:00"'),
                      ('datetime',b'"2026-12-18T00:00:00.1234567Z"')]:
            with self.subTest(raw=raw), self.assertRaises(ContractError):
                decode(raw,{'type':t})

    def test_defaults_and_unknown(self):
        fields = {'i':{'type':'int','nullable':True},
                  'j':{'type':'int','nullable':True,'required':False,'default':3},
                  'k':{'type':'string','required':False}}
        schema = {'type':'record','fields':fields}
        orig = {'i':0}
        self.assertEqual(validate_native(orig,schema),{'i':0,'j':3})
        self.assertEqual(orig,{'i':0})
        self.assertEqual(decode(b'{"i":null,"j":null}',schema),{'i':None,'j':None})
        self.assertEqual(decode(b'{"i":1}',schema),{'i':1,'j':3})
        with self.assertRaises(ContractError):
            decode(b'{}',schema)
        with self.assertRaises(ContractError) as e:
            decode(b'{"i":0,"extra":2}',schema)
        self.assertEqual(e.exception.code,'UNSUPPORTED')

    def test_table_axes(self):
        s = {'type':'table','fields':{'i':{'type':'int'},'v':{'type':'decimal','nullable':True}}}
        rows = [dict(i=SAFE+1,v=Decimal('-0.00')),dict(i=0,v=None)]
        cols = dict(i=[SAFE+1,0],v=[Decimal('-0.00'),None])
        for mode,data in [('rows',rows),('columns',cols)]:
            s['layout']=mode
            self.assertEqual(decode(encode(data,s),s),data)
            with patch('typed_io.json.dumps',side_effect=AssertionError):
                self.assertIs(validate_native(data,s),data)
        with self.assertRaises(ContractError):
            encode(dict(i=[1],v=[]),s)
        with self.assertRaises(ContractError):
            encode(cols,dict(s,constraints={'max_length':1}))

    def test_reference(self):
        s = {'type':'reference','fields':{'asset':{'type':'string'},'rev':{'type':'string'},
             'route':{'type':'string','constraints':{'enum':['local']}},
             'range':{'type':'array','items':{'type':'int','constraints':{'min':0}},
                      'constraints':{'min_length':2,'max_length':2}}}}
        ref = dict(asset='A',rev='1',route='local',range=[0,4])
        self.assertEqual(decode(encode(ref,s),s),ref)
        for patch_ref in [dict(route='other'),dict(range=[-1,0]),dict(range=[0])]:
            with self.assertRaises(ContractError):
                encode(dict(ref,**patch_ref),s)

    def test_schema_and_precision(self):
        s={'type':'decimal','unit':'V','precision':3}
        self.assertEqual(encode(Decimal('1.20'),s),b'"1.20"')
        with self.assertRaises(ContractError):
            decode(b'"1.200"',s)
        for bad in [{'type':'object'},{'type':'int','extra':True},
                    {'type':'int','constraints':{'min':3,'max':2}},
                    {'type':'array','items':{'type':'unknown'}},
                    {'type':'int','constraints':{'enum':[True]}},
                    {'type':'table','fields':{'x':{'type':'date','nullable':1}}}]:
            with self.assertRaises(ContractError):
                validate_native([],bad)
