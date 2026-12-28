"""Shared navigation for local reports and the benchmark gallery."""

MAIN = {
    "summary": "Overview",
    "trim": "Read QC",
    "mapping": "Mapping",
    "rna": "Genome QC",
    "sites": "Sites & motifs",
}
SUB = {
    "mapping": "Assignment & dedup",
    "length": "By length",
    "unmapped": "Unmapped reads",
}

STYLE = """<style>
#steps a.section{border-color:var(--accent);color:var(--accent)}
#steps,#mapping-tabs{display:flex}
#mapping-tabs{background:#eff6f6;gap:18px;position:static;border:0}
#mapping-tabs[hidden]{display:none}
#summary .stats a{color:inherit;display:block;text-decoration:none}
#summary .stats a:hover strong{text-decoration:underline}
#summary .stats a:after{content:"↗";position:absolute;top:6px;right:8px;color:#417578}
#summary .stats>div{position:relative}
#mapping-tabs a{background:transparent;font-size:13px;padding:7px 0;border-bottom:2px solid transparent}
#mapping-tabs a[aria-current]{border-color:var(--accent)}
@media screen and (min-width:720px) and (max-width:1280px){
 header,main,#steps,#mapping-tabs{padding-inline:clamp(14px,1.8vw,24px)}
 header{padding-block:9px 6px}
 main{padding-block:8px}
 #steps a{padding-block:7px}
 .stats{grid-template-columns:repeat(5,minmax(0,1fr));padding:8px 0;gap:8px}
 .stats>div{padding:6px 8px}
 .stats strong{font-size:clamp(19px,2vw,24px)}
 .plots,.flags{gap:6px 14px}
 .plots{margin:6px 0 10px}
 .plots>article,.plots>figure{padding-top:2px}
 .plots article h2,figure h3{font-size:13px;padding:4px 0}
 .plots:has(>:nth-child(2):last-child),.spread{grid-template-columns:repeat(2,minmax(0,1fr))}
 .plots:has(>:only-child){grid-template-columns:1fr}
 .plots>article:only-child{max-width:660px}
 .plots>figure:only-child svg{max-height:185px}
 .plots>figure:only-child figcaption{text-align:center}
}
@media screen and (min-width:880px) and (max-width:1030px){
 .plots,.flags{grid-template-columns:repeat(3,minmax(0,1fr))}
 figure text{font-size:12px}
}
@media screen and (min-width:720px) and (max-width:879px){
 #summary .stats a:after{display:none}
 :is(#trim,#unmapped,#sites,#rna) .plots>figure:last-child:nth-child(odd){grid-column:1/-1}
 :is(#trim,#unmapped,#sites,#rna) .plots>figure:last-child:nth-child(odd) svg{max-height:158px}
 #sites .plots>article:last-child:nth-child(odd){grid-column:1/-1}
 #summary .plots,#length .plots{grid-template-columns:repeat(3,minmax(0,1fr));gap:8px}
 #summary figure text{font-size:13px}
 #length figure text{font-size:14px}
 #summary figcaption,#length figcaption{font-size:11px}
}
@media(max-width:640px){
#steps,#mapping-tabs{justify-content:space-between;gap:4px;padding:0 2%}
#steps a,#summary .stats a{color:inherit;display:block;text-decoration:none}
#summary .stats a:hover strong{text-decoration:underline}
#summary .stats a:after{content:"↗";position:absolute;top:6px;right:8px;color:#417578}
#summary .stats>div{position:relative}
#mapping-tabs a{background:transparent;font-size:clamp(10px,3vw,13px)}
}
.mobile-control{display:none}
@media screen and (max-width:719px){
 header{display:grid;grid-template-columns:1fr auto;gap:2px 8px;padding:6px 10px 2px}
 header h1{font-size:15px;grid-column:1/-1}
 header b{margin-right:9px}
 header .meta{font-size:10px;text-align:left}
 header .series{padding:0;background:none;font-size:10px;gap:6px}
 header .series a{padding:6px 0}
 main{padding:5px 10px}
 #steps,#mapping-tabs{padding-block:0}
 #steps a,#mapping-tabs a{padding-block:9px}
 .context,.note,.panel p{font-size:11px;line-height:1.4}
 .stats{grid-template-columns:repeat(6,minmax(0,1fr));gap:4px;padding:6px 0}
 .stats>div{grid-column:span 2;padding:4px 6px}
 .stats>div:nth-child(n+4){grid-column:span 3}
 .stats span{font-size:10px}
 .stats strong{font-size:17px}
 #summary .stats a:after{display:none}
 .panel h2{font-size:14px;margin:6px 0;padding:3px 0}
 #sites section{margin:6px 0}
 #sites section:has(>details:nth-child(2):last-child)>h2{border:0;margin-bottom:0;padding-bottom:0}
 #sites details,#mapping details{margin:2px 0;font-size:12px}
 #sites details[open],#mapping details[open]{overflow:auto}
 #sites section[id^="sites-motiffig"]>div[style*="grid-template-columns"]{overflow:auto;grid-template-columns:repeat(2,minmax(270px,1fr))!important}
 .flags{font-size:11px}
 .flags div{padding:2px 0}
 .flags:not(.all) div:has(.pass):not(:has(span:not(.pass))){display:none}
 .mobile-control{display:block;border:none;background:none;color:#006e66;font:600 11px system-ui;min-height:32px;padding:2px 0}
 .plots{margin:6px 0;gap:6px 10px}
 .plots>figure,.plots>article{padding:0}
 .plots figure h3,.plots article h2{font-size:12px;padding:4px 0;line-height:1.25}
 .plots figcaption{font-size:10px;line-height:1.25}
 .plots figure svg{max-height:165px}
 .plots figure h3 button{width:100%;display:flex;align-items:center;justify-content:space-between;font:inherit;text-align:left}
 .plots figure button:after{content:"＋";font-size:14px}
 .plots figure.wide button:after{content:"−"}
 .lens button{min-width:36px}
 #length .lens [data-readout]:not([hidden]){gap:6px;padding:6px;font-size:11px}
 .lens strong,.lens b{font-size:15px}
}
@media screen and (min-width:360px) and (max-width:719px){
 .plots{grid-template-columns:repeat(2,minmax(0,1fr))}
 .plots>*:not(.compact),.plots>.wide{grid-column:1/-1}
 .plots>.compact:not(.wide) svg text{font-size:17px}
 #summary .runplot figure:last-child:nth-child(odd) svg{max-height:120px}
 #summary .runplot figure:last-child:nth-child(odd) figcaption{text-align:center}
}
@media screen and (max-width:359px){header .meta{grid-column:1/-1}.plots figure button:after{display:none}}
#sites section{min-width:0;margin:0;overflow:auto}
#sites h2{font-size:15px;margin:4px 0;padding:4px 0;border-bottom:1px solid var(--line)}
#sites .svgwrap{display:block;width:100%;box-sizing:border-box;border:none;padding:0;text-align:center}
#sites-logo .svgwrap+div{display:flex;gap:10px;justify-content:center;flex-wrap:wrap}
#sites-logo legend{margin:0}
#sites .switches{display:flex;gap:5px;flex-wrap:wrap;margin:6px 0 10px}
#sites .switches button,summary.flat{border:1px solid #dae6ea;background:white;color:#006e66;padding:7px 10px;border-radius:4px;font:600 12px system-ui;cursor:pointer}
#sites .switches button:is(:hover,[aria-pressed=true]),details[open]>summary.flat{background:#006e66;color:white}
#sites .data-pane{overflow:auto;max-height:360px}
summary.flat{display:inline-block;list-style:none}
summary.flat::-webkit-details-marker{display:none}
summary.flat:before{content:"Show "}
details[open]>summary.flat:before{content:"Hide "}
@media print{.mobile-control{display:none}#sites .data-pane[hidden]{display:block;max-height:none}#sites .switches{display:none}}
#sites .profile{display:grid;gap:12px;margin:10px 0;align-items:start}
#sites .profile svg{width:100%;height:auto}
#sites .profile:has(>section:only-child) {grid-template-columns:1fr}
#sites .profile section:only-child svg{max-height:210px}
#sites .profile section:only-child text{font-size:10px}
#sites .site-numbers{display:grid;grid-template-columns:repeat(auto-fit,minmax(115px,1fr));gap:6px;margin:6px 0}
#sites .site-numbers span{padding:5px 8px;background:#f2f7f8;color:#486278;font-size:11px}
#sites .site-numbers b{display:block;font-size:16px;color:#123747}
@media(min-width:1040px){
 #sites .profile{grid-template-columns:5fr 7fr}
 #sites .motif-grid{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,2fr);gap:18px;align-items:start}
 #sites .motif-grid .svgwrap svg{width:100%}
 #sites .motif-grid section:has(details[open]){grid-column:1/-1}
 #sites .motif-grid details[open]{overflow:auto}
 #sites .profile text{font-size:12px}
 #sites .plots:has(>figure:nth-child(2):last-child){grid-template-columns:repeat(2,minmax(0,1fr))}
}
@media print{#steps,#mapping-tabs{display:none}}
</style>"""

SCRIPT = """<script>
document.querySelectorAll('#summary .stats>div').forEach(card=>{
 const label=card.querySelector('span')?.textContent;
 const dest=label?.startsWith('Input ')?'trim':{'Trim retention':'trim','Mapping rate':'mapping','Target retention':'mapping','Candidate sites':'sites'}[label];
 if(!dest)return;
 const link=document.createElement('a');
 link.href='#'+dest;
 link.append(...card.childNodes);
 card.append(link);
});
document.querySelectorAll('.flags').forEach(group=>{
 const count=group.querySelectorAll('div:has(.pass):not(:has(span:not(.pass)))').length;
 if(!count)return;
 const button=document.createElement('button');
 button.className='mobile-control';
 function toggle(all){
   group.classList.toggle('all',all);
   button.textContent=(all?'Hide':'Show')+' '+count+' passing QC checks';
   button.setAttribute('aria-expanded',String(all));
 }
 toggle(false);button.onclick=()=>toggle(!group.classList.contains('all'));group.after(button);
});
document.querySelectorAll('.plots>figure:not(.diagnostic),.plots>figure:has(.slice)').forEach(fig=>{
 const heading=fig.querySelector('h3');
 if(!heading||!fig.querySelector('svg'))return;
 if(!fig.nextElementSibling && fig.matches(':nth-child(odd)'))return;
 fig.classList.add('compact');
 const button=document.createElement('button');
 button.className='mobile-control';
 button.textContent=heading.textContent;
 button.setAttribute('aria-expanded','false');
 button.onclick=()=>button.setAttribute('aria-expanded',String(fig.classList.toggle('wide')));
 const mobile=matchMedia('screen and (min-width:360px) and (max-width:719px)');
 function update(){heading.replaceChildren(mobile.matches?button:button.textContent)}
 mobile.addEventListener('change',update);update();
});
function foldReport(heading,body){
 const details=document.createElement('details'), title=document.createElement('summary');
 title.textContent=heading.textContent;
 heading.replaceWith(details);
 details.append(title,body);
 const small=matchMedia('screen');
 function reset(){details.open=!small.matches}
 small.addEventListener('change',reset);reset();
}
document.querySelectorAll('#mapping section>.pre,#sites section[id^="sites-motiffig"]>table').forEach(el=>{
 const heading=el.previousElementSibling;
 if(heading?.matches('h2,h3'))foldReport(heading,el);
});
const sites=document.getElementById('sites');
if(sites){
 const summary=sites.querySelector('#sites-site_summary_mqc');
 if(summary){
  const table=summary.querySelector(':scope>table');
  if(table && table.tBodies[0]?.rows.length===1){
   const cells=Array.from(table.tBodies[0].rows[0].cells);
   const cards=document.createElement('div');
   cards.className='site-numbers';
   cells.forEach((c,i)=>{
    const label=table.rows[0].cells[i].textContent;
    const item=document.createElement('span'),v=document.createElement('b');
    item.textContent=label;v.title=c.textContent;
    const n=Number(c.textContent);
    v.textContent=!i||!Number.isFinite(n)?c.textContent:
     label.endsWith('Ratio')?(n*100).toFixed(2)+'%':
     label==='Mean Depth'?n.toFixed(2)+'×':n.toLocaleString('en-US');
    item.append(v);cards.append(item);
   });
   table.before(cards);
   const details=document.createElement('details');
   details.innerHTML='<summary>Exact values</summary>';
   table.before(details);details.append(table);
  }
 }
 const sources=document.createElement('div'), controls=document.createElement('div');
 sources.className='sources';controls.className='switches';
 controls.setAttribute('role','group');controls.setAttribute('aria-label','Site tables');
 sources.append(controls);
 const names={
  'sites-site_summary_mqc':'Exact values',
  'sites-motif_conversion_mqc':'Pooled motifs',
  'sites-site_distribution_mqc':'Fraction bins',
  'sites-site_depth_mqc':'Depth bins',
  'sites-motif_ratio_genome_mqc':'Genomic motifs'
 };
 for(const section of sites.querySelectorAll(':scope>section[id$="_mqc"]')){
   const title=section.querySelector('h2'), details=section.querySelector('details'),table=details?.querySelector('table');
   if(!title||!table)continue;
   const button=document.createElement('button'),pane=document.createElement('div');
   button.textContent=(names[section.id]||title.textContent)+' · '+table.tBodies[0].rows.length;
   button.title=title.textContent;button.setAttribute('aria-pressed','false');
   pane.hidden=true;pane.id=section.id+'-data';button.setAttribute('aria-controls',pane.id);
   button.onclick=()=>{
     const show=pane.hidden;
     for(const b of controls.children)b.setAttribute('aria-pressed','false');
     for(const other of sources.querySelectorAll('.data-pane'))other.hidden=true;
     pane.hidden=!show;button.setAttribute('aria-pressed',String(show));
   };
   pane.className='data-pane';
   if(section!==summary){pane.append(title);section.remove()}
   pane.append(table);details.remove();controls.append(button);sources.append(pane);
 }
 if(controls.children.length)(summary||sites.querySelector('.plots'))?.after(sources);
 const meta=sites.querySelector('#sites-metagene'),logo=sites.querySelector('#sites-logo');
 if(meta){
   const dots=Array.from(meta.querySelectorAll('circle'));
   const ticks=Array.from(meta.querySelectorAll('g text'));
   const zero=ticks.find(t=>t.textContent==='0')?.previousElementSibling;
   if(dots.length && dots.every(d=>d.getAttribute('cy')===zero?.getAttribute('y1')) && ticks.some(t=>t.textContent==='-1')){
     const note=document.createElement('p');
     note.textContent='Metagene coverage · All reported bins are zero.';
     meta.replaceChildren(note);
   }
 }
 const profile=document.createElement('div');
 profile.className='profile';
 const graphs=[meta,logo].filter(g=>g?.querySelector('svg'));
 if(graphs.length){graphs[0].before(profile);profile.append(...graphs)}
}
const motifs=sites?.querySelector('#sites-motifconv');
const enrich=sites?.querySelectorAll('section[id^="sites-motiffig"]');
if(motifs && enrich?.length===1){
 const grid=document.createElement('div');
 grid.className='motif-grid';motifs.before(grid);grid.append(motifs,enrich[0]);
}
document.querySelectorAll('.panel details>summary').forEach(s=>s.classList.add('flat'));
function syncMapping(){
 const sub=document.getElementById('mapping-tabs');
 const inside=!!sub.querySelector('[aria-current]');
 sub.hidden=!inside;
 document.querySelector('#steps a[href="#mapping"]').classList.toggle('section',inside);
}
window.addEventListener('hashchange',syncMapping);syncMapping();
</script>"""


def navigation(online=False):
    def links(items):
        return "".join(
            f'<a href="#{k}">{v}</a>'
            for k, v in items.items()
            if online or k != "length"
        )

    return (
        f'<nav id="steps" aria-label="Analysis">{links(MAIN)}</nav>'
        f'<nav id="mapping-tabs" aria-label="Mapping details" hidden>{links(SUB)}</nav>'
    )


def gallery(html, length):
    # Released SIFs may contain the previous flat navigation.
    before, rest = html.split("<main>", 1)
    body, after = rest.split("</main>", 1)
    before = before[: before.index("<nav")] + navigation(True)
    panels = {
        item.split('"', 1)[0]: '<div class="panel" id="' + item
        for item in body.split('<div class="panel" id="')[1:]
    }
    if panels.keys() != (MAIN.keys() | {"unmapped"}):
        raise ValueError("Unexpected report sections")
    panels["length"] = length
    order = ("summary", "trim", "mapping", "length", "unmapped", "rna", "sites")
    body = "".join(panels[k] for k in order)
    if 'id="steps"' not in html:
        before = before.replace("</head>", STYLE + "</head>", 1)
        after = after.replace("</body>", SCRIPT + "</body>", 1)
    return before + "<main>" + body + "</main>" + after
