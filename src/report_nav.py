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
