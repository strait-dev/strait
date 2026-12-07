import re,glob,collections
sigs={}
for p in glob.glob('internal/store/*.go'):
    if p.endswith('_test.go'): continue
    for m in re.finditer(r'^func \(\w+ \*Queries\) ([A-Z]\w*)\(([^{]*?)\)[^{\n]*\{',open(p).read(),re.M):
        sigs[m[1]]=(p.split('/')[-1],' '.join(m[2].split()))
scoped=re.compile(r'\b(ProjectScope|TenantScope|Scope|OrgScope|SystemScope)\b')
api=''
calls=collections.Counter()
for p in glob.glob('internal/**/*.go',recursive=True)+glob.glob('cmd/**/*.go',recursive=True):
    if p.endswith('_test.go') or p.startswith('internal/store/'): continue
    s=open(p).read()
    mod=p.split('/')[1]
    for name in re.findall(r'\.([A-Z]\w*)\(',s):
        if name in sigs and not scoped.search(sigs[name][1]):
            calls[(name,mod)]+=1
read=re.compile(r'^(Get|List|Count|Has|Is|Find|Search|Sum|Fetch|Load|Lookup)')
by=collections.defaultdict(list)
for (n,mod),c in calls.items():
    if mod=='api' and not read.match(n):
        by[sigs[n][0]].append(f'{n}({sigs[n][1].replace("ctx context.Context, ","").replace("ctx context.Context","")}) x{c}')
for f,v in sorted(by.items()):
    print('##',f); print('\n'.join(sorted(v)))
