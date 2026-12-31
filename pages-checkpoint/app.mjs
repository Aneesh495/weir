const $=id=>document.getElementById(id);
export function classify(prefix){const seen=new Set();return [...prefix].map(op=>{if(op==="X")return "Unknown operator";if(seen.has(op))return "Repeat";if(seen.size===3)return "Already completed";seen.add(op);return "First observed acknowledgement"})}
let data=null,path="";
function render(){const row=data.rows[path];if(!row)throw Error("Missing native captured prefix");const labels=classify(path);$("state").textContent=row.completed?"Complete":"Waiting";$("detail").textContent=row.completed?"Native completed manifest exists.":"No completed native manifest yet.";$("step").textContent=path.length+" of 4 events";$("status").textContent=path?("Selected native prefix: "+path.split("").join(" → ")):"Initial native checkpoint";$("receipt").textContent=row.receipt;$("source").textContent="Native source "+data.source+" · "+Object.keys(data.rows).length+" complete bounded prefixes";
 $("nodes").replaceChildren(...[["A","Source"],["B","Window"],["C","Sink"]].map(([op,title])=>{let d=document.createElement("div");d.dataset.seen=String(path.includes(op));d.textContent=title+": "+(path.includes(op)?"observed":"not observed");return d}));
 $("manifest").replaceChildren(...(row.manifest==="-"?["Not available"]:row.manifest.split("")).map(t=>{let d=document.createElement("span");d.textContent=t;return d}));
 $("history").replaceChildren(...[...path].map((op,i)=>{let d=document.createElement("li"),r=data.rows[path.slice(0,i+1)];d.textContent=op+" · "+labels[i]+(r.committedNow?" · Native completion triggered":"");return d}));
 document.querySelectorAll("[data-op]").forEach(b=>b.disabled=path.length===4);$("undo").disabled=path.length===0;$("reset").disabled=path.length===0;
}
if(typeof document!=="undefined"){document.querySelectorAll("[data-op]").forEach(b=>b.onclick=()=>{if(data&&path.length<4){path+=b.dataset.op;render()}});$("undo").onclick=()=>{path=path.slice(0,-1);render()};$("reset").onclick=()=>{path="";render()};fetch("./capture.json").then(r=>{if(!r.ok)throw Error("Capture unavailable");return r.json()}).then(d=>{data=d;render();renderFixed()}).catch(()=>{$("status").textContent="Native capture unavailable; controls disabled."; $("fixed-status").textContent="Native capture unavailable; controls disabled."});}

let fixedMode="t",fixedPath="",fixedFlush=false;
const fixedLabels=["Data a −3s / 1","Data b −1s / 3","Data a 0s / 5","Data a 2s / 7","Data b 5s / 9","Watermark −1s","Watermark 2s","Watermark 4s"];
function renderFixed(){
 const record=data.fixed[fixedMode]?.[fixedPath]; if(!record)throw Error("Missing native fixed-window prefix");
 const row=record[fixedFlush?"flush":"last"];
 $("fixed-step").textContent=fixedPath.length+" of 4 events";
 $("fixed-active").textContent=String(row?.active??0);
 $("fixed-marks").textContent=row?.watermarks.length?row.watermarks.join(", "):"None";
 $("fixed-status").textContent=fixedFlush?"Native final watermark preview":fixedPath?"Native output after event "+fixedPath.length:"Initial state: no input";
 $("fixed-receipt").textContent=row?.receipt??"No step selected; initial operator state.";
 $("fixed-no-summary").textContent=row?.summaries.length?"":"No intervals emitted by this step.";
 $("fixed-summaries").replaceChildren(...(row?.summaries??[]).map(s=>{
   const tr=document.createElement("tr"); for(const key of ["key","start","end","count","sum"]){const td=document.createElement("td");td.textContent=String(s[key]);tr.append(td)}return tr;
 }));
 $("fixed-history").replaceChildren(...[...fixedPath].map(code=>{const li=document.createElement("li");li.textContent=fixedLabels[Number(code)];return li;}));
 $("fixed-source").textContent="Native source "+data.source+" · "+data.fixed_evidence.cases.toLocaleString("en-US")+" histories · "+data.fixed_evidence.steps.toLocaleString("en-US")+" verified steps";
 for(const m of ["t","s"]){const b=$("mode-"+m);b.disabled=false;b.setAttribute("aria-pressed",String(fixedMode===m))}
 document.querySelectorAll("[data-fixed]").forEach(b=>b.disabled=fixedPath.length===4);
 $("fixed-undo").disabled=!fixedPath.length;$("fixed-reset").disabled=!fixedPath.length&&!fixedFlush;
 $("fixed-flush").disabled=false;$("fixed-flush").setAttribute("aria-pressed",String(fixedFlush));
}
if(typeof document!=="undefined"){
 for(const m of ["t","s"])$("mode-"+m).onclick=()=>{if(data){fixedMode=m;renderFixed()}};
 document.querySelectorAll("[data-fixed]").forEach(b=>b.onclick=()=>{if(data&&fixedPath.length<4){fixedPath+=b.dataset.fixed;fixedFlush=false;renderFixed()}});
 $("fixed-undo").onclick=()=>{if(data){fixedPath=fixedPath.slice(0,-1);fixedFlush=false;renderFixed()}};
 $("fixed-reset").onclick=()=>{if(data){fixedPath="";fixedFlush=false;renderFixed()}};
 $("fixed-flush").onclick=()=>{if(data){fixedFlush=!fixedFlush;renderFixed()}};
}
