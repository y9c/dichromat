import subprocess,sys,json,os,pysam,itertools,collections
def run(name,version,mode,bam):
    args=a.copy()
    args[a.index('-i')+1]=bam
    args[a.index('-o')+1]=name
    subprocess.run([sys.executable,'-c','from countmut.cli import main;main()',*args,'--engine',mode],env=dict(os.environ,PYTHONPATH='/checks/new' if version==5 else ''),check=True)
def compare(x,y):
    c=collections.Counter()
    def rows(f):
        with open(f) as h:
            next(h)
            for l in h:
                r=l.split()
                yield (r[0],int(r[1]),r[2]),r[3],list(map(int,r[4:]))
    for u,v in itertools.zip_longest(rows(x),rows(y)):
        if u!=v:
            c['different']+=1
            if c['different']<=2:print('DIFF',u,v)
            if u is None or v is None or u[0]!=v[0]:c['key']+=1
            elif u[2]!=v[2]:
                c['counts']+=1
                c['gated']+=int(u[2][1::2]!=v[2][1::2])
        for name,row in [(x,u),(y,v)]:
            if row:c[name]+=sum(row[2]);c[name+'1']+=sum(row[2][1::2])
    print('AUDIT',x,y,dict(c),flush=True)
for line in open('args.jsonl'):
    a=json.loads(line)
    bam=a[a.index('-i')+1]
    print('AUDIT',a)
    c=collections.Counter()
    with pysam.AlignmentFile(bam) as b,pysam.AlignmentFile('swap.bam','wb',template=b) as w:
        for r in b:
            c['records']+=1
            if r.is_read1 and r.is_proper_pair and 0<abs(r.template_length)<2*r.query_length:c['possible_overlap']+=1
            y,z=(r.get_tag(t) if r.has_tag(t) else None for t in ['Yc','Zc'])
            if (y,z)!=(None,None):c['tagged']+=1
            if y!=z:c['changed']+=1
            r.set_tag('Yc',z);r.set_tag('Zc',y)
            w.write(r)
    print('AUDIT',dict(c))
    pysam.index('swap.bam')
    for i in (4,5):
        run(str(i),i,'auto',bam)
        run('p'+str(i),i,'pileup',bam)
        run('s'+str(i),i,'auto','swap.bam')
        compare(str(i),'s'+str(i));compare(str(i),'p'+str(i))
    compare('4','5');compare('p4','p5')
