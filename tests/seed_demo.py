"""Idempotent on a fresh or unchanged demo dataset; never overwrites changed records."""
import json
import sys
import urllib.parse
import urllib.request
BASE=sys.argv[1] if len(sys.argv)>1 else 'http://127.0.0.1:8080'
assets=[('frame-01','assembly','steel',120),('bracket-02','component','aluminum',2.5),('housing-03','component','aluminum',6.2),('beam-04','assembly','steel',72),('panel-05','component','composite',4.8)]
for ident,cat,mat,mass in assets:
    body=urllib.parse.urlencode({'category':cat,'material':mat,'massKg':mass,'expectedVersion':0}).encode()
    req=urllib.request.Request(BASE+'/v1/assets/'+ident,data=body,method='PUT',headers={'Content-Type':'application/x-www-form-urlencoded'})
    with urllib.request.urlopen(req,timeout=8) as r: print(json.load(r))
with urllib.request.urlopen(BASE+'/v1/assets?sort=massDesc&limit=3',timeout=8) as r: print(json.dumps(json.load(r),indent=2))
