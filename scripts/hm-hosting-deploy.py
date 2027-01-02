import base64, gzip, hashlib, json, os, subprocess, time, urllib.request, urllib.parse, zlib
from pathlib import Path

home = Path.home()
site = 'sites/hailmoneymap'
base = 'https://firebasehosting.googleapis.com/v1beta1/'
sha = lambda b: hashlib.sha256(b).hexdigest()
def check(ok, message):
    if not ok:
        raise SystemExit('STOP: ' + message)
def live_html():
    return subprocess.check_output(['curl','-fsSL','--max-time','60','-H','Cache-Control: no-cache','https://hail.money/?hm_layout_check='+str(time.time_ns())])
old = site+'/versions/3674dbae7c58ea72'
original = live_html()
if sha(original) == 'b76990a71979a98985d3db6519d590054f9ac1abc2f6574e947f33d6fa2b9d5a':
    print('DEPLOYED AND VERIFIED: hail.money (already live)',flush=True)
    raise SystemExit(0)
check(sha(original) == '92f275794d6d558c6c1463223fd57f30678d57c30dca2af16443f33a661132e8', 'Original HTML differs from the inspected file. Nothing deployed.')
# Compressed, locally tested CSS data only; no executable code.
css = zlib.decompress(base64.b64decode('eNq1V9tu4zYQfc9XsFgUsFPRazl7SShg0Yc+9bk/QIkjmwlFqiRl2bvYf++QlBw5cS6wtwjgSDQ558zMmeH44zX5h5cKPPnblOQv8Fwqx4gND5oIcA/etMTiakaasFQZ1TU6I1wLYuV64wmvvNxKvyc1gFiQ649XfzYgJCeusgA67pw1UtNeCr9hX7/ctrv5sMp3w+rd7TKs/rgipDRiv1DABRWRDm35GmhEAfKDUKoE9ZEzDYiMVIo37Wy1+tTuMrK62/YZuVkGcwX5+Za9b2TB25a6DSgVXgbOgQchLRdC6jUjW25nlG4aukEzYPFf8DzL8+jKEv9+k01rrOfaF/FoaXbUye/xdGlsOIRL4bs3KX2IL5NvF6Pv0XLCRq+5qmb5cim2G0JfZzhPnEIOxtPLgpgt2FqZnpGNFAL0eeTI4r6mtVEBtLe8PWaJ/H4vpsCI23C7ljo9jenXRkNxHPMcM5icTL4dZ31O/iD5KkQ/pH26r7JNSicNqqV9lq8+h33D/oQy+k53bHD+cWnPeOdNEeRrlCq5pevOe7DMRfz3hGmBieg0PljHBx5b6SSefk8AxxjgrhpDiKyL/w3RSQHoIoIK6VrF9zEVUzlfqIkDQMqucdJLo1ktdyAKgs2FvSrdgsQgoFhK471p8CkaSrJ5NePFKMKUziMRHotgzPgJVXynUgvYsZvP55ZHYDcpjDHMayvR//BJPTS45IGm3uoYUsXSmC2zvLbzYVNgSK3pXeIabXEl15pKPO+COC0mKy1VRnvQflxMwXqsxfS+vNijb+QahTO1mLgmP1heXGo+6Gi8XmjFrThfRnZsPy/r6EmHOY7VW2KaNPxJvz+KRzoaVzCRkzw+dsSx+6WiHwxZLmTnwtejGj/dPe9X53fvQ4SHyCG57EJL/3ayegiGUB8vqe9iulOQWsGOCmmhirpIEb8copbKp4ggxn3nvKz3h+qKmEOJXQoUxR2l/4iNIqRKOj+4x3KSkxPye97HziDzAcUvdW2GKnsixHO8Q4P3phxeXdQWGkTT065VYRzBFs9C61peAS3B9xC68Jq37PYXEfHSqzBH1ggVKhZYmh/zrzg+rhY3OD6ubt43PJ4OowBsIRAxS69DLMduhVrxsipSNsPUmNI1xvoLDjJ3F3jZWomdZB83GT0tjNBOWfg42zZeWabzo+nk1xNR9hvMKY2ZwyHCNlxdlC8sPXAD4BTsFzWSUGrDztCREeH0XWyhBe5nq+zoUp4fNEnOr5AJhS1XXRDloZRjxrje9xuw8I7xL81A3GLL6JE+Rt8+vAjNWAm1seMvijhhvTFKpevz9D2Z7j9ePayt6bQYigrLC38vFtMvDoWQyj5c2+na+nn1H6kd9Xw='))
needle = b'\r\n</head>'
patch = b'\r\n<style id="hm-job-detail-tablet-fix">\r\n'+css.replace(b'\n',b'\r\n')+b'</style>'
check(original.count(needle) == 1, 'Could not locate the HTML head.')
fixed = original.replace(needle, patch+needle, 1)
check(sha(fixed) == 'b76990a71979a98985d3db6519d590054f9ac1abc2f6574e947f33d6fa2b9d5a', 'Patch differs from the tested HTML.')
(home/'hailmoney-job-detail-fixed.html').write_bytes(fixed)
(home/'hailmoney-job-detail-tablet.css').write_bytes(css)

token = os.environ.get('GOOGLE_OAUTH_ACCESS_TOKEN') or subprocess.check_output(['gcloud','auth','print-access-token'],text=True).strip()
def api(path, method='GET', body=None, raw=None):
    url = path if path.startswith('https://') else base+path
    headers = {'Authorization':'Bearer '+token}
    data = None
    if raw is not None:
        data = raw
        headers['Content-Type'] = 'application/octet-stream'
    elif body is not None:
        data = json.dumps(body).encode()
        headers['Content-Type'] = 'application/json'
    with urllib.request.urlopen(urllib.request.Request(url,data=data,headers=headers,method=method),timeout=90) as r:
        result = r.read()
    return json.loads(result) if result and raw is None else {}
def current():
    return api(site+'/releases?pageSize=1')['releases'][0]['version']['name']
def manifest(version):
    files, page = {}, ''
    while True:
        q = urllib.parse.urlencode({'pageSize':1000, **({'pageToken':page} if page else {})})
        r = api(version+'/files?'+q)
        for f in r.get('files',[]):
            path = '/'+f['path'].lstrip('/')
            check(path not in files, 'Duplicate manifest path.')
            files[path] = f['hash']
        page = r.get('nextPageToken','')
        if not page:
            return files
check(current() == old, 'A newer release exists. Nothing deployed.')
config = api(old)
check(config['status']=='FINALIZED', 'Original version is not finalized.')
files = manifest(old)
check('/index.html' in files and len(files) == int(config.get('fileCount',len(files))), 'Original file manifest is incomplete.')
(home/'hailmoney-original-hosting-manifest.json').write_text(json.dumps({'version':old,'config':config.get('config',{}),'files':files},indent=2))
compressed = gzip.compress(fixed,mtime=0)
new_hash = sha(compressed)
expected = dict(files)
expected['/index.html'] = new_hash
print('Preserving',len(files)-1,'other files and all hosting configuration.',flush=True)
new = api(site+'/versions','POST',{'config':config.get('config',{})})['name']
print('Candidate:',new,flush=True)
items = list(expected.items())
for i in range(0,len(items),1000):
    r = api(new+':populateFiles','POST',{'files':dict(items[i:i+1000])})
    required = set(r.get('uploadRequiredHashes',[]))
    check(required <= {new_hash}, 'An unchanged file requires upload. Production not released.')
    if new_hash in required:
        url = r['uploadUrl']+'/'+new_hash
        check(url.startswith('https://upload-firebasehosting.googleapis.com/'), 'Unexpected upload destination.')
        api(url,'POST',raw=compressed)
api(new+'?updateMask=status','PATCH',{'status':'FINALIZED'})
verified = api(new)
check(verified['status']=='FINALIZED' and verified.get('config',{})==config.get('config',{}), 'Candidate configuration differs.')
check(manifest(new)==expected, 'Candidate file manifest differs. Production not released.')
check(current()==old and live_html()==original, 'Live site changed during preparation. Production not released.')
api(site+'/releases?'+urllib.parse.urlencode({'versionName':new}),'POST',{'message':'Tablet Job Details layout only; preserve all other assets'})
print('Released:',new,'\nRollback:',old,flush=True)
check(current()==new, 'Release could not be confirmed. Inspect Firebase Hosting.')
for i in range(5):
    try:
        if live_html()==fixed:
            print('DEPLOYED AND VERIFIED: hail.money',flush=True)
            break
    except Exception:
        pass
    time.sleep(3)
else:
    raise SystemExit('RELEASED, but public HTML verification is pending. Check Firebase Hosting before retrying.')

# Run the approved Hosting-only tablet layout deployment with its existing release and manifest guards.
