"""One portable, offline view of the realized curves. No remote resources."""
import argparse
import csv
import json
from pathlib import Path


def read_rows(path):
    with path.open(encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def render(root):
    data = {}
    for mode in ("strict", "expanded"):
        daily = read_rows(root/mode/"daily.csv")
        data[mode] = {r["arm"]: dict(r, days=[d for d in daily if d["arm"] == r["arm"]])
                      for r in read_rows(root/mode/"summary.csv")}
    target = root/"curves.html"
    with target.open("x", encoding="utf8") as out:
        out.write(TEMPLATE.replace("__RESULTS__", json.dumps(data, ensure_ascii=True).replace("<", "\\u003c")))


TEMPLATE = """<!doctype html><html lang="zh-CN"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>跨日大单研究 · 已平仓净损益</title>
<style>
*{box-sizing:border-box}body{margin:auto;max-width:1060px;padding:4vw 3vw;font:16px/1.55 system-ui;color:#182e36;background:#f2f5f3}
main{background:white;padding:3%;border:1px solid #dce3df;border-radius:14px} h1{font-size:clamp(22px,3.4vw,34px);margin:6px 0}
small,p{color:#475e67}select{font:inherit;background:white;border:1px solid #9ab1ae;border-radius:6px;padding:6px}
nav,section{display:flex;gap:12px;flex-wrap:wrap;margin:20px 0}label{display:grid;gap:5px;font-size:14px}
article{flex:1;min-width:135px;padding:12px 14px;background:#f2f6f6;border-radius:8px}
b{display:block;font-size:clamp(17px,2.5vw,23px)}svg{width:100%;font-size:14px;overflow:visible}
table{width:100%;font-variant-numeric:tabular-nums;border-collapse:collapse}td,th{text-align:right;padding:8px;border-bottom:1px solid #dae3e2;white-space:nowrap}
td:first-child,th:first-child{text-align:left}#warning{background:#fff5dd;padding:12px 16px;border-left:4px solid #b1781a;color:#704512}
</style><main><small>TD-032　/　离线研究　/　美元 · 美东交易日</small>
<h1>跨日期权大单 · 已平仓净损益</h1>
<p>按平仓日累计，已扣点差与手续费。未决仓位不计入曲线。没有可核实平仓时不显示净收益。</p>
<nav><label>回放口径<select id="mode"><option value="strict">严格回放</option><option value="expanded">逐笔估算</option></select></label>
<label>筛选范围<select id="layer"><option value="L2">B · L2 合约过滤</option><option value="L1">B · L1 大单</option><option value="L3">B · L3 GEX</option><option value="known">B · L2 有 GEX 证据</option><option value="A">A · 公开规则近似</option></select></label>
<label>延迟<select id="delay"><option value="0">尽快</option><option value="60">1 分钟</option><option value="300">5 分钟</option></select></label>
<label>追踪回撤<select id="trail"><option>20%</option><option>15%</option><option>10%</option></select></label>
<label>每笔仓位<select id="qty"><option value="target">目标 $1,800</option><option value="one">固定 1 张</option></select></label></nav>
<section id="stats"></section><p id="warning"></p><svg viewBox="0 0 880 290" id="chart" role="img" aria-label="累计已平仓损益曲线"></svg>
<div style="overflow:auto"><table><thead><tr><th>日期</th><th>开仓</th><th>平仓</th><th>已平仓净额</th><th>累计已平仓</th></tr></thead><tbody id="rows"></tbody></table></div>
<p>压力情景每张往返再扣 $10。峰值成本含开仓费用，无法确认退出时继续保留占用。A 版固定等待 5 分钟、追踪回撤 10%。所有分组均未通过研究晋级门禁。</p></main>
<script>
const data=__RESULTS__;
const get=id=>document.getElementById(id),fmt=v=>v===''?'—':Number(v).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
function show(){
 const l=get('layer').value, fixed=['A','known'].includes(l), mode=get('mode').value;
 for(const id of ['delay','trail','qty']){const el=get(id);el.disabled=fixed;if(fixed)el.value=id==='qty'?'target':id==='delay'?(l==='A'?'300':'0'):(l==='A'?'10%':'20%')}
 const key=l==='A'?'A':'B-'+l+'-'+get('delay').value+'s-'+parseInt(get('trail').value)+'pct-'+get('qty').value;
 const r=data[mode][key],rows=r.days;
 get('stats').innerHTML=[['已平仓净额',fmt(r.net)],['压力净额',fmt(r.stressed)],['峰值成本',fmt(r.peak_cost)],['已平仓回撤',fmt(r.realized_dd)],['平仓 / 未决',r.closed+' / '+r.pending]].map(([k,v])=>'<article>'+k+'<b>'+v+'</b></article>').join('');
 get('warning').textContent='已平仓中跨日 '+r.cross_day+' 笔，报价间隔超限 '+r.sparse_closed+' 笔。未决入场成本合计 $'+fmt(r.pending_cost)+'。'+(mode==='strict'?'严格组主要覆盖原系统跟踪过的合约。':'逐笔报价间可能遗漏触发点，结果仅为估算。');
 const vals=[0,...rows.map(d=>+d.cumulative)], hi=Math.max(...vals),lo=Math.min(...vals), x=i=>95+755*i/(vals.length-1), y=v=>25+215*(hi-v)/(hi-lo||1);
 let svg='';
 if(+r.closed){
 for(const h of new Set([hi,0,lo]))svg+='<path stroke="#ccd8da" d="M90 '+y(h)+'H855"/><text text-anchor="end" x="84" y="'+(y(h)+5)+'">'+fmt(h)+'</text>';
 const color=+r.net>=0?'#117764':'#b1472f';
 svg+='<polyline fill="none" stroke-width="3.5" stroke="'+color+'" points="'+vals.map((v,i)=>x(i)+','+y(v)).join(' ')+'"/>';
 rows.forEach((d,i)=>{svg+='<circle r="5" fill="'+color+'" cx="'+x(i+1)+'" cy="'+y(d.cumulative)+'"><title>'+d.day+' · '+fmt(d.cumulative)+'</title></circle><text x="'+x(i+1)+'" y="270" text-anchor="middle">'+d.day.slice(5)+'</text>'});
 }else svg='<text x="440" y="145" text-anchor="middle" font-size="22">无已确认平仓</text>';
 get('chart').innerHTML=svg;
 get('rows').innerHTML=rows.map(d=>'<tr>'+[d.day,d.opens,d.exits,+d.exits?fmt(d.realized):'—',+r.closed?fmt(d.cumulative):'—'].map(v=>'<td>'+v+'</td>').join('')+'</tr>').join('');
}
document.querySelectorAll('select').forEach(s=>s.addEventListener('change',show));show();
</script></html>"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    args = parser.parse_args()
    if not args.report.replace("-", "").isalnum():
        parser.error("invalid report name")
    render(Path("review") / args.report)
