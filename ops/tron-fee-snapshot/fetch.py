"""OmegaPi native chain-parameter snapshot (read-only)."""
import json,urllib.request,datetime,pathlib,os
OUT=pathlib.Path(os.environ.get("OMEGA_FEE_DIR",str(pathlib.Path(__file__).resolve().parent)))
def get(path):
    with urllib.request.urlopen("http://127.0.0.1:8090"+path,timeout=6) as r:return json.loads(r.read(2_000_000))
head=get("/wallet/getnowblock")["block_header"]["raw_data"]
params=get("/wallet/getchainparameters")["chainParameter"]
keys={"getTransactionFee":"bandwidth_sun_per_unit","getEnergyFee":"energy_sun_per_unit","getCreateNewAccountFeeInSystemContract":"account_creation_sun","getCreateAccountFee":"account_bandwidth_fallback_sun"}
values={keys[x["key"]]:x["value"] for x in params if x.get("key") in keys and isinstance(x.get("value"),int) and x["value"]>=0}
if not all(k in values for k in ("bandwidth_sun_per_unit","energy_sun_per_unit","account_creation_sun")):raise ValueError("Incomplete verified fee parameters")
d={"source":"OmegaPi native Tron chain parameters","chain_id":728126428,"block":head["number"],"block_timestamp":head["timestamp"],"fetched_at":datetime.datetime.now(datetime.timezone.utc).isoformat(),"parameters":values,"unit":"SUN","note":"Prices per resource when quota is insufficient; actual transaction fees depend on resource usage."}
p=OUT/"fee-parameters.json.tmp";p.write_text(json.dumps(d,separators=(",",":")));os.replace(p,OUT/"fee-parameters.json")
print(d)
