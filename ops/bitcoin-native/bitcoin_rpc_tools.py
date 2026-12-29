"""MCP tool wrappers. Bitcoin data comes ONLY through OmegaPi native RPC adapter."""
import httpx
from fastmcp.exceptions import ToolError
URL='http://127.0.0.1:18678/main/native/bitcoin'
async def native(method,params):
 try:
  async with httpx.AsyncClient(timeout=20,trust_env=False,follow_redirects=False) as c:
   r=await c.post(URL,json={'jsonrpc':'2.0','id':1,'method':method,'params':params})
   r.raise_for_status();d=r.json()
   if d.get('id')!=1 or d.get('jsonrpc')!='2.0':raise ValueError()
   if 'error' in d:raise ToolError(d['error']['message'])
   v=d['result']
   if 'explorer_url' in v:
    v['provider_explorer_url']=v['explorer_url']
    if 'transaction_hash' in v:v['explorer_url']='https://rpcnode.ir/xi/#/btc/tx/'+v['transaction_hash']
    elif 'address' in v:v['explorer_url']='https://rpcnode.ir/xi/#/btc/address/'+v['address']
    elif 'block_number' in v:v['explorer_url']='https://rpcnode.ir/xi/#/btc/block/'+str(v['block_number'])
   return v
 except ToolError:raise
 except Exception:raise ToolError('OmegaPi Bitcoin native RPC adapter unavailable')
def register(mcp,brand,A):
 # Public source is accessed through Pi and is disclosed in response.
 hints={**A,'openWorldHint':True}
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin network status'))
 async def get_bitcoin_status()->dict:
  """Get latest Bitcoin mainnet block via OmegaPi native RPC and external public provider, not an owned full node."""
  return await native('getNetworkStatus',{})
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin block'))
 async def get_bitcoin_block(block:str='latest',offset:int=0,limit:int=50)->dict:
  """Get one Bitcoin block and paginated transactions by hash/height/latest through Pi native RPC."""
  return await native('getBlock',{'block':block,'offset':offset,'limit':limit})
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin balance'))
 async def get_bitcoin_balance(address_value:str)->dict:
  """Confirmed Bitcoin address balance and pending difference; exact satoshi and BTC, through Pi native RPC."""
  return await native('getBalance',{'address_value':address_value})
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin transaction'))
 async def get_bitcoin_transaction(tx_hash:str,offset:int=0,limit:int=30)->dict:
  """Get Bitcoin UTXO transaction, input/output addresses, exact fee and confirmation; output totals include change."""
  return await native('getTransaction',{'tx_hash':tx_hash,'offset':offset,'limit':limit})
 @mcp.tool(annotations=hints,**brand('pi','Bitcoin address history'))
 async def get_bitcoin_address_history(address_value:str,after_txid:str|None=None)->dict:
  """One page of confirmed Bitcoin address history, exact transaction fees, through Pi native RPC."""
  return await native('getAddressHistory',{'address_value':address_value,'after_txid':after_txid})
