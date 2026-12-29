"""OmegaPi native Bitcoin JSON-RPC entrypoint, peer of non-EVM native gateway."""
import json,inspect,time
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.responses import JSONResponse
from fastmcp.exceptions import ToolError
import upstream
class Collector:
 def __init__(self):self.functions={}
 def tool(self,**kwargs):
  def deco(f):self.functions[f.__name__]=f;return f
  return deco
c=Collector();upstream.register(c,lambda *args:{},{})
async def get_network_statistics():
 from pathlib import Path
 return json.loads(Path(__file__).with_name('stats-snapshot.json').read_text())
c.functions['get_network_statistics']=get_network_statistics
INTERNAL={'getNetworkStatistics':'get_network_statistics','getBlockManifest':'get_bitcoin_block_manifest','getBlockTransactionPage':'get_bitcoin_block_transaction_page'}
ROUTES={'getNetworkStatus':'get_bitcoin_status','getBalance':'get_bitcoin_balance','getBlock':'get_bitcoin_block','getTransaction':'get_bitcoin_transaction','getAddressHistory':'get_bitcoin_address_history','getOutputSpend':'get_bitcoin_output_spend','getOutputSpends':'get_bitcoin_output_spends','getGraphHistory':'get_bitcoin_graph_history'}
async def health(req):return JSONResponse({'status':'ready','service':'OmegaPi Bitcoin native adapter','scope':'read-only external sources'})
async def rpc(req):
 ident=None
 def err(code,msg):return JSONResponse({'jsonrpc':'2.0','id':ident,'error':{'code':code,'message':msg}})
 try:
  if int(req.headers.get('content-length','0'))>8192:return err(-32600,'Request too large')
  body=await req.body()
  if len(body)>8192:return err(-32600,'Request too large')
  q=json.loads(body);ident=q.get('id')
  if q.get('jsonrpc')!='2.0' or type(ident) not in (str,int):return err(-32600,'Invalid JSON-RPC request')
  methods=INTERNAL if req.url.path=='/internal/bitcoin' else ROUTES
  if q.get('method') not in methods:return err(-32601,'Read-only native method not supported')
  f=c.functions[methods[q['method']]];p=q.get('params',[])
  try:a=inspect.signature(f).bind(*p) if isinstance(p,list) else inspect.signature(f).bind(**p)
  except TypeError:return err(-32602,'Invalid parameters')
  a.apply_defaults();result=await f(*a.args,**a.kwargs)
  return JSONResponse({'jsonrpc':'2.0','id':ident,'result':result})
 except ToolError as e:return err(-32000,str(e))
 except Exception:return err(-32602,'Invalid request or provider response')
app=Starlette(routes=[Route('/healthz',health),Route('/main/native/bitcoin',rpc,methods=['POST']),Route('/internal/bitcoin',rpc,methods=['POST'])])
