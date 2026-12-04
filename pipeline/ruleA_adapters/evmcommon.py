# Curated excerpt from the private Stocks on the Blockchain pipeline (stocksontheblockchain.com).
# Machine paths were replaced with PIPELINE_ROOT-relative paths and config with environment variables (see .env.example). Not runnable on its own.
import os as _os; WS=_os.environ.get('PIPELINE_ROOT','.')
import json,gzip,ijson
TRANSFER='0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
def stream_logs(path,key='logs.item'):
  with gzip.open(path,'rb') as f:
    for l in ijson.items(f,key,use_float=True): yield l
def net_groups(transfers):
  """transfers: iterable of (tok,frm,to,raw_int,tx,block,logindex) -> {(tx,tok):{addr:raw}}, {tx:block}"""
  import collections as C
  net=C.defaultdict(C.Counter); blk={}
  for tok,f,t,v,tx,b,i in transfers:
    c=net[(tx,tok)]; c[f]-=v; c[t]+=v
    if tx not in blk or b<blk[tx]: blk[tx]=b
  return net,blk
def tr_logs(path,toks):
  for l in stream_logs(path):
    t=l['t']
    if len(t)<3 or t[0]!=TRANSFER or len(l['d'])<66: continue
    a=l['a'].lower()
    if a not in toks: continue
    v=int(l['d'][:66],16)
    if v: yield a,'0x'+t[1][-40:],'0x'+t[2][-40:],v,l['tx'],int(l['b']),int(l.get('i') or 0)
def s256(h):
  v=int(h,16); return v-(1<<256) if v>>255 else v
def words(d): d=d[2:]; return [d[i:i+64] for i in range(0,len(d),64)]
