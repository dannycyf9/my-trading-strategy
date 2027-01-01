"""Generate a self-contained report. All series are realized only."""
import argparse
import json
from pathlib import Path

from .carry_data import name
from .carry_replay import read_csv

HTML = """<!DOCTYPE html><html lang="zh"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>跨日大单 ｜ 同一批交易的两种定价</title>
<style>
body{font:15px/1.6 system-ui;background:#f3f6f7;color:#182d3a;margin:3vw auto;padding:0 4%;max-width:1040px}
h1{font-size:clamp(23px,4vw,34px);margin:.35em 0}small{letter-spacing:.12em;color:#506678}
article{background:white;border:1px solid #d6e1e5;border-radius:16px;margin:18px 0;padding:20px}
select{padding:9px;border:1px solid #bccdd4;border-radius:8px;margin:4px;max-width:100%;font:inherit}
#metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(155px,1fr));gap:12px}
strong{display:block;font-size:22px}table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}
td,th{text-align:right;padding:7px;border-bottom:1px solid #e7edef;white-space:nowrap}
td:first-child,th:first-child{text-align:left}svg{width:100%;font-size:13px;min-width:600px}
.scroll{overflow:auto}p{color:#516577}b{padding-right:20px}
</style>
<small>TD-032　 /　 离线研究　 /　 美东交易日　 /　 USD</small>
<h1>跨日大单 · 同一批交易的两种定价</h1>
<p>两条线共用入场、退出和张数，每张往返扣 $1.30。只累计已平仓，未平仓不计入曲线。盘口模拟不保证能成交。</p>
<label>行情与信号 <select id="mode">
<option value="supplemented">监控信号 ＋ 补充行情</option><option value="receipts">监控信号 ＋ 直接报价</option>
<option value="expanded">全市场重建 · 截至 12/24</option><option value="extended">全市场重建 · 退出延长到 12/31</option></select></label>
<label>策略 <select id="arm"></select></label>
<article><div id="metrics"></div><p id="note"></p>
<b style="color:#007567">● 中价净额</b><b style="color:#be4d22">● Ask 买 / Bid 卖净额</b>
<div class="scroll"><svg id="plot" viewBox="0 0 940 300" aria-label="两种定价下的累计已平净额"></svg></div></article>
<article><strong>逐日已平损益</strong><div class="scroll"><table><thead><tr><th>交易日</th><th>平仓</th><th>中价净额</th><th>价差成本</th><th>买卖价净额</th><th>累计买卖价净额</th></tr></thead><tbody id="rows"></tbody></table></div></article>
<p>A 采用公开退出规则。B 的 L1、L2、L3 依次加入大单、合约与流动性、GEX 条件。known 仅要求 GEX 可判断。参数依次为延迟秒数、峰值回撤、目标仓位或单张。所有组仅供研究。</p>
<script>
const [summary,daily]=DATASET;
const id=x=>document.getElementById(x),mode=id('mode'),arm=id('arm');
for(const a of new Set(summary.map(x=>x.arm)))arm.add(new Option(a,a));
arm.value='B-L2-0s-20pct-target';
const cash=x=>x===''?'—':Number(x).toLocaleString('en-US',{style:'currency',currency:'USD'});
function draw(){
const fit=x=>x.arm==arm.value&&x.mode==mode.value;
const s=summary.find(fit),d=daily.filter(fit);
id('metrics').innerHTML=[['已平 / 未决',s.closed+' / '+s.pending],['中价净额',cash(s.mid_net)],['买卖价净额',cash(s.net)],['价差成本',cash(s.spread)],['跨日平仓',s.overnight],['跨日买卖价净额',cash(s.overnight_net)]].map(([k,v])=>'<div>'+k+'<strong>'+v+'</strong></div>').join('');
id('note').textContent='跨日平仓中，'+s.cross_no_gap120+' 笔未发现超过 120 秒的盘中报价缺口。满足逐轮直接报价和双边数量条件的跨日平仓共 '+s.complete_cross+' 笔。';
const values=d.flatMap(r=>[+r.cumulative_mid,+r.cumulative_net]),lo=Math.min(0,...values),hi=Math.max(0,...values);
const X=i=>105+i*806/d.length,Y=v=>244-215*(v-lo)/(hi-lo||1);
let g='';
if(+s.closed){
for(let i=0;i<=4;i++){const v=lo+(hi-lo)*i/4;
g+='<path d="M105 '+Y(v)+'H915" stroke="#dee7eb"/><text fill="#496376" text-anchor="end" x="98" y="'+(Y(v)+4)+'">'+Math.round(v).toLocaleString('en-US')+'</text>';}
g+='<path d="M105 '+Y(0)+'H915" stroke="#8299a5" stroke-dasharray="5 5"/>';
for(const [k,color] of [['cumulative_mid','#007567'],['cumulative_net','#be4d22']]){
const pts=[0,...d.map(r=>+r[k])].map((v,i)=>X(i)+','+Y(v)).join(' ');
g+='<polyline fill="none" stroke="'+color+'" stroke-width="3" points="'+pts+'"/>';
d.forEach((r,i)=>g+='<circle r="4" fill="'+color+'" cx="'+X(i+1)+'" cy="'+Y(+r[k])+'"><title>'+r.day+' '+cash(r[k])+'</title></circle>');}
d.forEach((r,i)=>g+='<text x="'+X(i+1)+'" y="274" text-anchor="middle" fill="#496376">'+r.day.slice(5)+'</text>');
}else g='<text x="365" y="145">没有已平仓记录</text>';
id('plot').innerHTML=g;
id('rows').innerHTML=d.map(r=>'<tr>'+[r.day,r.closed,...['mid_net','spread','net','cumulative_net'].map(k=>cash(r[k]))].map(v=>'<td>'+v+'</td>').join('')+'</tr>').join('');
}
mode.onchange=arm.onchange=draw;draw();
</script></html>"""


def build(out):
    data = [read_csv(out/f) for f in ('summary.csv','daily.csv')]
    with (out/'pricing.html').open('x') as f:
        f.write(HTML.replace('DATASET',json.dumps(data,separators=(',',':')).replace('<',r'\u003c')))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('report',type=name)
    build(Path('review')/parser.parse_args().report)
