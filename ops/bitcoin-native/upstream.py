"""OmegaPi public Bitcoin Esplora adapter: fixed read-only endpoints, no node/data duplication."""
import asyncio, collections, datetime, json, re, time, hashlib
from decimal import Decimal
import httpx
from fastmcp.exceptions import ToolError
HEX=re.compile(r'^[0-9a-fA-F]{64}$')
BTCADDR=re.compile(r'^(?:[13][1-9A-HJ-NP-Za-km-z]{25,34}|bc1[ac-hj-np-z02-9]{11,87})$')
BASES=(('Mempool.space','https://mempool.space/api'),('Blockstream Esplora','https://blockstream.info/api'))
hits=collections.deque(); lock=asyncio.Lock(); CACHE=collections.OrderedDict()
def now():return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')
def btc(n):return format(Decimal(n).scaleb(-8),'f')
def txid(x):
 if not isinstance(x,str) or not HEX.fullmatch(x):raise ToolError('Expected 64-hex Bitcoin hash')
 return x.lower()
def address(x):
 if not isinstance(x,str) or not BTCADDR.fullmatch(x):raise ToolError('Expected Bitcoin mainnet address')
 return x
class Retry(Exception):pass
async def read(c,base,path,plain=False):
 # All paths built from fixed routes and validated identifiers, never caller URLs.
 t=time.monotonic();key=(base,path,plain);bulk_page=bool(re.fullmatch(r'/block/[0-9a-f]{64}/txs/[0-9]+',path))
 cached=CACHE.get(key)
 if cached and t-cached[0]<(300 if re.fullmatch(r'/tx/[0-9a-f]{64}',path) else 60):
  CACHE.move_to_end(key);return cached[1]
 async with lock:
  while hits and t-hits[0]>60:hits.popleft()
  if len(hits)>=12:raise ToolError('Bitcoin public API budget reached; wait one minute')
  hits.append(t)
 try:
  async with c.stream('GET',base+path,headers={'Accept':'text/plain' if plain else 'application/json'}) as r:
   if r.status_code in (429,502,503,504) or (r.status_code==404 and path.startswith('/scripthash/')):raise Retry('public provider temporarily limited')
   if r.status_code!=200:raise ToolError(f'Bitcoin provider response HTTP {r.status_code}')
   parts=[];n=0
   async for chunk in r.aiter_bytes():
    n+=len(chunk)
    if n>(8000000 if bulk_page else 1500000):raise ToolError('Bitcoin response exceeds safe limit')
    parts.append(chunk)
   content=b''.join(parts)
   value=content.decode().strip() if plain else json.loads(content)
   if not bulk_page:
    CACHE[key]=(t,value);CACHE.move_to_end(key)
    while len(CACHE)>96:CACHE.popitem(last=False)
   return value
 except (httpx.TimeoutException,httpx.NetworkError):raise Retry('public provider unavailable')
async def operation(fn):
 for pname,base in BASES:
  try:
   async with httpx.AsyncClient(timeout=8,follow_redirects=False,trust_env=False) as c:
    result=await fn(c,base)
    return {'ok':True,'network':'bitcoin','source':'OmegaPi via '+pname+' (external public API, not own full node)','observed_at':now(),'asset':'BTC',**result}
  except Retry:continue
  except (ValueError,KeyError,TypeError):raise ToolError('Malformed public Bitcoin data')
 raise ToolError('Both public Bitcoin providers unavailable/limited')
async def block_meta(c,base,block):
 if block=='latest':h=txid(await read(c,base,'/blocks/tip/hash',True))
 elif HEX.fullmatch(block):h=txid(block)
 elif re.fullmatch(r'[0-9]{1,9}',block):h=txid(await read(c,base,'/block-height/'+block,True))
 else:raise ToolError('Use latest, height or block hash')
 d=await read(c,base,'/block/'+h)
 if d['id']!=h:raise ValueError()
 if block.isdigit() and len(block)<10 and d['height']!=int(block):raise ValueError()
 return {'block_hash':h,'block_number':int(d['height']),'transaction_count':int(d['tx_count']),'timestamp':datetime.datetime.fromtimestamp(int(d['timestamp']),datetime.timezone.utc).isoformat(),'age_seconds':max(0,int(time.time()-d['timestamp'])),'size_bytes':d['size'],'weight':d['weight'],'merkle_root':d.get('merkle_root'),'explorer_url':'https://mempool.space/block/'+h}
def script_meta(x):
 raw=x.get('scriptpubkey')
 if not isinstance(raw,str) or not re.fullmatch(r'(?:[0-9a-fA-F]{2})*',raw):return {'script_type':x.get('scriptpubkey_type'),'script_hash':None,'script_hex':None}
 digest=hashlib.sha256(bytes.fromhex(raw)).hexdigest()
 return {'script_type':x.get('scriptpubkey_type'),'script_hash':digest,'script_hex':raw[:20000], 'script_hex_truncated':len(raw)>20000}
def output_record(h,i,x):
 return {'txid':h,'vout':i,'outpoint':f'{h}:{i}','address':x.get('scriptpubkey_address'),'value_satoshi':str(x['value']),'value_btc':btc(int(x['value'])),**script_meta(x)}
def input_record(i,x):
 prev=x.get('prevout') or {};h=x.get('txid');v=x.get('vout');coin=bool(x.get('is_coinbase'))
 return {'vin':i,'txid':h,'vout':v,'outpoint':None if coin else f'{h}:{v}','coinbase':coin,'address':prev.get('scriptpubkey_address'),'value_satoshi':str(prev['value']) if prev.get('value') is not None else None,**script_meta(prev)}
def register(mcp,brand,A):
 hints={**A,'openWorldHint':True}
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin node status'))
 async def get_bitcoin_status()->dict:
  """Actual Bitcoin mainnet chain tip with timestamp from a public Esplora API via OmegaPi, not own node."""
  return await operation(lambda c,b:block_meta(c,b,'latest'))
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin block'))
 async def get_bitcoin_block(block:str='latest',offset:int=0,limit:int=50)->dict:
  """Read Bitcoin block metadata and paged actual transaction IDs (up to 100). Full tx data individually through get_bitcoin_transaction."""
  if not 0<=offset<=100000 or not 1<=limit<=100:raise ToolError('Invalid pagination')
  async def fn(c,b):
   d=await block_meta(c,b,block)
   hashes=await read(c,b,'/block/'+d['block_hash']+'/txids')
   if len(hashes)!=d['transaction_count'] or len(hashes)>30000 or not all(HEX.fullmatch(x) for x in hashes):raise ValueError()
   return {**d,'offset':offset,'next_offset':offset+limit if offset+limit<len(hashes) else None,'transaction_ids':hashes[offset:offset+limit]}
  return await operation(fn)
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin balance'))
 async def get_bitcoin_balance(address_value:str)->dict:
  """Calculate confirmed Bitcoin balance and pending change from public address UTXO totals. Exact satoshi; no wallet ownership or private key access."""
  a=address(address_value)
  async def fn(c,b):
   d=await read(c,b,'/address/'+a)
   if d['address']!=a:raise ValueError()
   s=d['chain_stats'];m=d['mempool_stats'];confirmed=int(s['funded_txo_sum'])-int(s['spent_txo_sum']);pending=int(m['funded_txo_sum'])-int(m['spent_txo_sum'])
   if confirmed<0:raise ValueError()
   return {'address':a,'confirmed_satoshi':str(confirmed),'confirmed_btc':btc(confirmed),'unconfirmed_delta_satoshi':str(pending),'unconfirmed_delta_btc':btc(pending),'including_mempool_btc':btc(confirmed+pending),'confirmed_transaction_count':s['tx_count'],'mempool_transaction_count':m['tx_count'],'explorer_url':'https://mempool.space/address/'+a}
  return await operation(fn)
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin transaction'))
 async def get_bitcoin_transaction(tx_hash:str,offset:int=0,limit:int=30)->dict:
  """Public Bitcoin UTXO transaction, exact fee and sum of outputs (includes change, not net payment), confirmation and paginated inputs/outputs."""
  h=txid(tx_hash)
  if not 0<=offset<=100000 or not 1<=limit<=100:raise ToolError('Invalid pagination')
  async def fn(c,b):
   d=await read(c,b,'/tx/'+h)
   if d['txid']!=h:raise ValueError()
   outs=d['vout'];ins=d['vin'];total=sum(int(x['value']) for x in outs);fee=int(d['fee'])
   if fee<0 or total<0:raise ValueError()
   vv=[output_record(h,i,x) for i,x in enumerate(outs[offset:offset+limit],offset)]
   ii=[input_record(i,x) for i,x in enumerate(ins[offset:offset+limit],offset)]
   return {'transaction_hash':h,'status':d['status'],'fee_satoshi':str(fee),'fee_btc':btc(fee),'sum_output_satoshi':str(total),'sum_output_btc':btc(total),'scope':'sum of UTXO outputs including change, not one payment','input_count':len(ins),'output_count':len(outs),'inputs':ii,'outputs':vv,'offset':offset,'next_offset':offset+limit if offset+limit<max(len(ins),len(outs)) else None,'explorer_url':'https://mempool.space/tx/'+h}
  return await operation(fn)
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin address history'))
 async def get_bitcoin_address_history(address_value:str,after_txid:str|None=None)->dict:
  """One page of confirmed Bitcoin address transaction history (up to 25), exact fees; use after_txid to page. No assertion of total net transfer."""
  a=address(address_value);suffix='/'+txid(after_txid) if after_txid else ''
  async def fn(c,b):
   rows=await read(c,b,'/address/'+a+'/txs/chain'+suffix)
   if not isinstance(rows,list) or len(rows)>25:raise ValueError()
   return {'address':a,'confirmed_transactions':[{'txid':txid(x['txid']),'status':x['status'],'fee_satoshi':str(x['fee']),'fee_btc':btc(int(x['fee']))} for x in rows],'next_after_txid':rows[-1]['txid'] if len(rows)==25 else None,'scope':'confirmed history page only'}
  return await operation(fn)

 @mcp.tool(annotations=hints,**brand('pi','Bitcoin output spending status'))
 async def get_bitcoin_output_spend(tx_hash:str,vout:int)->dict:
  """Get exact UTXO output spending status, spender txid and vin from Esplora."""
  h=txid(tx_hash)
  if type(vout) is not int or not 0<=vout<=100000:raise ToolError('Invalid vout')
  async def fn(c,b):
   d=await read(c,b,f'/tx/{h}/outspend/{vout}')
   if not isinstance(d.get('spent'),bool):raise ValueError()
   return {'txid':h,'vout':vout,'outpoint':f'{h}:{vout}','spent':d['spent'],'spending_txid':txid(d['txid']) if d['spent'] else None,'spending_vin':int(d['vin']) if d['spent'] else None,'status':d.get('status')}
  return await operation(fn)
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin block output spending status'))
 async def get_bitcoin_output_spends(tx_hash:str,offset:int=0,limit:int=10)->dict:
  """Get actual output spending states, paginated; no transaction broadcast."""
  h=txid(tx_hash)
  if not 0<=offset<=100000 or not 1<=limit<=50:raise ToolError('Invalid pagination')
  async def fn(c,b):
   rows=await read(c,b,f'/tx/{h}/outspends')
   if not isinstance(rows,list) or len(rows)>100000:raise ValueError()
   out=[]
   for i,d in enumerate(rows[offset:offset+limit],offset):
    if not isinstance(d.get('spent'),bool):raise ValueError()
    out.append({'txid':h,'vout':i,'outpoint':f'{h}:{i}','spent':d['spent'],'spending_txid':txid(d['txid']) if d['spent'] else None,'spending_vin':int(d['vin']) if d['spent'] else None,'status':d.get('status')})
   return {'txid':h,'outputs':out,'count':len(rows),'next_offset':offset+limit if offset+limit<len(rows) else None}
  return await operation(fn)
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin graph history page'))
 async def get_bitcoin_graph_history(node_type:str,node_value:str,after_txid:str|None=None)->dict:
  """Read one actual Esplora address or script-hash history page and relevant UTXOs (not all address history)."""
  if node_type=='address':v=address(node_value);path='/address/'+v
  elif node_type=='script':v=txid(node_value);path='/scripthash/'+v
  else:raise ToolError('Expected address or script')
  suffix='/'+txid(after_txid) if after_txid else ''
  def matched(x):return x.get('scriptpubkey_address')==v if node_type=='address' else script_meta(x)['script_hash']==v
  async def fn(c,b):
   rows=await read(c,b,path+'/txs/chain'+suffix)
   if not isinstance(rows,list) or len(rows)>25:raise ValueError()
   out=[]
   for t in rows:
    h=txid(t['txid'])
    ii=[input_record(i,x) for i,x in enumerate(t['vin']) if not x.get('is_coinbase') and matched(x.get('prevout') or {})]
    vv=[output_record(h,i,x) for i,x in enumerate(t['vout']) if matched(x)]
    if ii or vv:out.append({'txid':h,'status':t['status'],'inputs':ii[:50],'outputs':vv[:50],'truncated':len(ii)>50 or len(vv)>50})
   return {'node_type':node_type,'node_value':v,'transactions':out,'provider_rows':len(rows),'next_after_txid':rows[-1]['txid'] if len(rows)==25 else None,'scope':'one confirmed source-history page only'}
  return await operation(fn)

 @mcp.tool(annotations=hints,**brand('pi','Bitcoin complete block manifest (internal)'))
 async def get_bitcoin_block_manifest(block:str='latest')->dict:
  """Internal bulk manifest; exact hash, height, ordered transaction identifiers."""
  async def fn(c,b):
   d=await block_meta(c,b,block); hashes=await read(c,b,'/block/'+d['block_hash']+'/txids')
   if len(hashes)!=d['transaction_count'] or len(hashes)>30000 or len(set(hashes))!=len(hashes) or not all(HEX.fullmatch(x) for x in hashes):raise ValueError('block manifest inconsistent')
   return {**d,'transaction_ids':hashes}
  return await operation(fn)
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin block transaction page (internal)'))
 async def get_bitcoin_block_transaction_page(block_hash:str,start_index:int)->dict:
  """Internal Esplora page of up to 25 full transactions, previous output and output script/address data."""
  h=txid(block_hash)
  if type(start_index) is not int or not 0<=start_index<30000 or start_index%25:raise ToolError('Page must be a multiple of 25')
  async def fn(c,b):
   rows=await read(c,b,f'/block/{h}/txs/{start_index}')
   if not isinstance(rows,list) or not 1<=len(rows)<=25:raise ValueError('missing transaction page')
   result=[]
   for t in rows:
    tid=txid(t['txid']);st=t['status']
    if st.get('confirmed') is not True or st.get('block_hash')!=h:raise ValueError('transaction membership mismatch')
    vin=[input_record(i,x) for i,x in enumerate(t['vin'])]
    vout=[output_record(tid,i,x) for i,x in enumerate(t['vout'])]
    # Minimal raw evidence: script hashes/types and native values, not bulky witnesses.
    for row in vin+vout:row.pop('script_hex',None);row.pop('script_hex_truncated',None)
    result.append({'txid':tid,'status':st,'fee_satoshi':str(t['fee']) if t.get('fee') is not None else None,'inputs':vin,'outputs':vout})
   return {'block_hash':h,'start_index':start_index,'transactions':result}
  return await operation(fn)
