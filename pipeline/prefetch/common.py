# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
"""base-prefetch common: free-RPC client with call counting, stream keys, store/manifest I/O.
Endpoints = exactly the free public Base endpoints the nightly already uses (rpc.py EPS + publicnode hosts used by
propamm_discover_v2/propamm_v2). No keys, no paid RPC."""
import json,gzip,os,time,urllib.request,hashlib,threading,itertools,collections,sys
R=WS+'/base-recount'
EPS=['https://base.publicnode.com','https://base-rpc.publicnode.com','https://mainnet.base.org']
HDR={'Content-Type':'application/json','User-Agent':'Mozilla/5.0'}
STORE_ROOT=os.environ.get('BPF_ROOT',WS+'/scratch/base-prefetch/store')
TRANSFER='0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
PM='0x498581ff718922c3f8e6a244956af099b2652b2b'
SING=['0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f','0x04206ad2b7c0f463bff3dd4f33c5735b0f2957a351e4f79763a4fa9e775dd237','0x3e8aae37f890eb1f9d63dd4d2062f3f0be757848a0f0760e4f3e53dad556e861']
PCS=['0xa0ffb9c1ce1fe56963b0321b32e7a0302114058b','0xc697d2898e0d09264376196696c51d7abbbaa4a9']
BAL='0xba1333333333a1ba1108e8412f11850a5c319ba9'; BALT='0x0874b2d545cb271cdbda4e093020c452328b24af12382ed62c4d00f5c26709db'
INIT='0xdd466e674ea557f56295e2d0218a125ea4b4f0f6f3307b95f85e6110838d6438'
FAM=['0xcad09799f755048f0fd388c6b2fcc8e0cebefd15756c6903522cc2a95f661f70','0x9734819749a91fc3be03ea83205f924ee08479bd3f0da48efc91d94d050cac1e']

def canon(topics):
  """canonical topic filter (positional; str -> [str]; lists sorted; lowercase; trailing nulls dropped) as JSON"""
  t=[]
  for p in (topics or []):
    if p is None: t.append(None)
    elif isinstance(p,str): t.append([p.lower()])
    else: t.append(sorted({x.lower() for x in p}))
  while t and t[-1] is None: t.pop()
  return json.dumps(t,separators=(',',':'))
def skey(addr,topics): return addr.lower()+'|'+canon(topics)
def tmatch(lt,ct):
  for i,p in enumerate(ct):
    if p is None: continue
    if i>=len(lt) or lt[i].lower() not in p: return False
  return True

class Rpc:
  """round-robin over EPS, 60 s cool-down on failure (600 s on 429/limit); counts every HTTP request by endpoint/method"""
  def __init__(s):
    s.calls=collections.Counter(); s.errors=collections.Counter(); s.lk=threading.Lock(); s.rr=itertools.count(); s.cool={}
  def _order(s):
    now=time.time(); k=next(s.rr)%len(EPS); rot=EPS[k:]+EPS[:k]
    with s.lk: ok=[e for e in rot if s.cool.get(e,0)<=now]
    return ok or [min(EPS,key=lambda e:s.cool.get(e,0))]
  def post(s,body,timeout=90,eps=None):
    m=body[0]['method']+'[batch]' if isinstance(body,list) else body['method']; err=None
    for ep in (eps or s._order()):
      with s.lk: s.calls[(ep,m)]+=1
      try:
        j=json.loads(urllib.request.urlopen(urllib.request.Request(ep,json.dumps(body).encode(),HDR),timeout=timeout).read())
        if isinstance(j,dict) and 'error' in j: raise Exception('rpcerr '+str(j['error'])[:160])
        return ep,j
      except Exception as e:
        err=e; st=str(e).lower()
        with s.lk: s.errors[(ep,m)]+=1; s.cool[ep]=time.time()+(600 if ('429' in st or 'too many' in st) else 20)
    raise err
  def call(s,m,p,tries=6):
    err=None
    for k in range(tries):
      try: ep,j=s.post({'jsonrpc':'2.0','id':1,'method':m,'params':p}); return j['result'],ep
      except Exception as e: err=e; time.sleep(min(20,1+k*3))
    raise err
  def header(s,n):
    for k in range(10):
      b,ep=s.call('eth_getBlockByNumber',[n if isinstance(n,str) else hex(n),False])
      if b: return {'number':int(b['number'],16),'hash':b['hash'],'parentHash':b['parentHash'],'timestamp':int(b['timestamp'],16)}
      time.sleep(3)
    raise RuntimeError(f'no header {n}')
  def logs(s,flt,a,b,step):
    """adaptive eth_getLogs over [a,b]; window halves on any error/limit (min 1 block); returns (logs, endpoints used)"""
    out=[]; eps=collections.Counter(); todo=[(x,min(b,x+step-1)) for x in range(a,b+1,step)]
    from concurrent.futures import ThreadPoolExecutor
    def one(r):
      x,y=r
      for k in range(3):
        try: res,ep=s.call('eth_getLogs',[{**flt,'fromBlock':hex(x),'toBlock':hex(y)}],tries=1); return res,ep,None
        except Exception as e:
          if y>x: break
          time.sleep(2+3*k)
      if y==x: raise RuntimeError(f'getLogs failed at single block {x}')
      m=(x+y)//2; return None,None,[(x,m),(m+1,y)]
    with ThreadPoolExecutor(6) as ex:
      while todo:
        res=list(ex.map(one,todo)); todo=[]
        for r,ep,sp in res:
          if sp: todo+=sp
          else: out+=r; eps[ep]+=1
    out.sort(key=lambda l:(int(l['blockNumber'],16),int(l['logIndex'],16)))
    for l in out: assert a<=int(l['blockNumber'],16)<=b, ('log outside window',a,b,l['blockNumber'])
    return out,dict(eps)
  def stats(s): return {'calls':{f'{e} {m}':n for (e,m),n in sorted(s.calls.items())},'errors':{f'{e} {m}':n for (e,m),n in sorted(s.errors.items())},
                        'totalCalls':sum(s.calls.values()),'totalErrors':sum(s.errors.values())}

def sdir(day): return f'{STORE_ROOT}/{day}'
def load_manifest(day):
  p=f'{sdir(day)}/manifest.json'
  return json.load(open(p)) if os.path.exists(p) else None
def save_manifest(day,M):
  p=f'{sdir(day)}/manifest.json'; t=p+f'.{os.getpid()}.tmp'; json.dump(M,open(t,'w'),indent=1); os.replace(t,p)
def write_seg(path,logs):
  t=path+f'.{os.getpid()}.tmp'
  with gzip.open(t,'wt') as f:
    for l in logs: f.write(json.dumps(l,separators=(',',':'))+'\n')
  os.replace(t,path); return hashlib.sha256(open(path,'rb').read()).hexdigest()
def read_seg(path):
  with gzip.open(path,'rt') as f:
    for line in f: yield line.rstrip('\n')
def keyhash(keys):
  h=hashlib.sha256()
  for tx,i in sorted(keys): h.update(f'{tx.lower()},{i}\n'.encode())
  return h.hexdigest()
